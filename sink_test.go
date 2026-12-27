package rx

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestContextEndStopsSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2500*time.Millisecond)
		defer cancel()
		got, err := Interval(time.Second).Collect(ctx)
		if !errors.Is(err, context.DeadlineExceeded) || !slices.Equal(got, []int{0, 1}) {
			t.Fatalf("Collect = %v, %v", got, err)
		}
	})
}

func TestAll(t *testing.T) {
	var got []int
	for v, err := range Range(1, 5).All(t.Context()) {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		got = append(got, v)
	}
	if !slices.Equal(got, []int{1, 2, 3, 4, 5}) {
		t.Errorf("All = %v", got)
	}

	boom := errors.New("boom")
	var values []int
	var lastErr error
	failing := New(func(_ context.Context, e Emitter[int]) func() {
		e.Next(1)
		e.Next(2)
		e.Error(boom)
		return nil
	})
	for v, err := range failing.All(t.Context()) {
		if err != nil {
			lastErr = err
			continue
		}
		values = append(values, v)
	}
	if !slices.Equal(values, []int{1, 2}) || !errors.Is(lastErr, boom) {
		t.Errorf("All with error = %v, %v", values, lastErr)
	}
}

func TestAllWaitsForLoopBody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var produced int
		src := FromSeq(func(yield func([]byte) bool) {
			row := make([]byte, 1)
			for _, v := range []byte("ABC") {
				produced++
				row[0] = v
				if !yield(row) {
					return
				}
			}
		})
		var got []byte
		for row, err := range src.All(t.Context()) {
			if err != nil {
				t.Fatal(err)
			}
			synctest.Wait() // let the source advance if it can reuse row
			got = append(got, row[0])
			if len(got) == 2 {
				break
			}
		}
		if string(got) != "AB" || produced != 2 {
			t.Fatalf("All yielded %q and produced %d rows, want AB and 2", got, produced)
		}
	})
}

func TestAllAlreadyCanceled(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	cause := errors.New("already stopped")
	cancel(cause)
	src := FromSeq(func(yield func(int) bool) {
		t.Error("entered the iterator with a canceled context")
		yield(1)
	})
	for _, stream := range []Observable[int]{Empty[int](), src} {
		var errs []error
		for _, err := range stream.All(ctx) {
			errs = append(errs, err)
		}
		if len(errs) != 1 || !errors.Is(errs[0], cause) {
			t.Fatalf("All errors = %v, want the cancellation cause", errs)
		}
	}
}

func TestAllCancelDuringLoopBody(t *testing.T) {
	identity := func(_ context.Context, v int) (int, error) { return v, nil }
	for name, stream := range map[string]Observable[int]{
		"sequence": Range(1, 3),
		"take":     Range(1, 3).Take(1),
		"async":    Just(1).MapAsync(1, identity),
		"ordered":  Range(1, 3).MapAsyncOrdered(3, identity),
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var got []int
				var errs []error
				for v, err := range stream.All(ctx) {
					if err != nil {
						errs = append(errs, err)
						continue
					}
					got = append(got, v)
					// Next hasn't returned yet, so completion must follow cancellation.
					cancel()
				}
				if !slices.Equal(got, []int{1}) || len(errs) != 1 || !errors.Is(errs[0], context.Canceled) {
					t.Fatalf("All = %v, %v, want [1] and cancellation", got, errs)
				}
			})
		})
	}
}

func TestAllLoopPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		got := catchPanic(func() {
			for range Just(1, 2).All(t.Context()) {
				panic("loop bug")
			}
		})
		if got != "loop bug" {
			t.Fatalf("All panic = %#v", got)
		}
	})
}

func TestAllBreakLeavesNoGoroutine(t *testing.T) {
	// synctest.Test fails if a goroutine started in the bubble is still
	// blocked when the function returns, so this also checks for leaks.
	synctest.Test(t, func(t *testing.T) {
		var got []int
		for v, err := range Interval(time.Second).All(t.Context()) {
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got = append(got, v); len(got) == 3 {
				break
			}
		}
		if !slices.Equal(got, []int{0, 1, 2}) {
			t.Errorf("All = %v", got)
		}
	})
}

func TestAllBreakLeavesNextValueInChannel(t *testing.T) {
	ch := make(chan int, 2)
	ch <- 1
	ch <- 2
	close(ch)
	for v, err := range FromChannel(ch).All(t.Context()) {
		if v != 1 || err != nil {
			t.Fatalf("All = %d, %v", v, err)
		}
		break
	}
	if v := <-ch; v != 2 {
		t.Fatalf("next value = %d, want 2", v)
	}
}

func TestAllReportsContextEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer cancel()
		var got []int
		var lastErr error
		for v, err := range Interval(time.Second).All(ctx) {
			if err != nil {
				lastErr = err
				break
			}
			got = append(got, v)
		}
		if !slices.Equal(got, []int{0}) || !errors.Is(lastErr, context.DeadlineExceeded) {
			t.Errorf("All = %v, %v", got, lastErr)
		}
	})
}
