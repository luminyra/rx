package rx

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func collect[T any](t *testing.T, source Observable[T]) []T {
	t.Helper()
	values, err := source.Collect(t.Context())
	if err != nil {
		t.Fatalf("Collect error = %v", err)
	}
	return values
}

func TestNoEventsAfterTerminal(t *testing.T) {
	misbehaving := New(func(_ context.Context, e Emitter[int]) func() {
		e.Next(1)
		e.Complete()
		e.Next(2)
		e.Error(errors.New("late"))
		return nil
	})
	var events []string
	sub := misbehaving.Subscribe(t.Context(), Observer[int]{
		Next:     func(v int) { events = append(events, strconv.Itoa(v)) },
		Error:    func(error) { events = append(events, "error") },
		Complete: func() { events = append(events, "complete") },
	})
	<-sub.Done()
	if !slices.Equal(events, []string{"1", "complete"}) {
		t.Fatalf("events = %v", events)
	}

	// The zero Observer ignores every event.
	sub = Fail[int](errors.New("ignored")).Subscribe(t.Context(), Observer[int]{})
	<-sub.Done()
}

func TestTeardownRunsOnUnsubscribe(t *testing.T) {
	var isTorn atomic.Bool
	src := New(func(context.Context, Emitter[int]) func() {
		return func() { isTorn.Store(true) }
	})
	sub := src.Subscribe(t.Context(), Observer[int]{})
	if isTorn.Load() {
		t.Fatal("teardown ran before Unsubscribe")
	}
	sub.Unsubscribe()
	sub.Unsubscribe()
	<-sub.Done()
	if !isTorn.Load() {
		t.Fatal("teardown did not run")
	}
}

// TestTeardownMayWaitForProducer covers a producer whose teardown waits for
// its goroutine to exit while that goroutine is blocked emitting a value.
func TestTeardownMayWaitForProducer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := New(func(ctx context.Context, e Emitter[int]) func() {
			var wg sync.WaitGroup
			wg.Go(func() {
				for i := 0; ctx.Err() == nil; i++ {
					e.Next(i)
				}
			})
			return wg.Wait
		})
		got, err := src.Take(3).Collect(t.Context())
		if err != nil || !slices.Equal(got, []int{0, 1, 2}) {
			t.Fatalf("Collect = %v, %v", got, err)
		}
	})
}

// slowTail is a source whose goroutine emits one value and completes, then
// keeps working for a second after the subscription has ended.
func slowTail(finished *atomic.Bool) Observable[int] {
	return New(func(ctx context.Context, e Emitter[int]) func() {
		Go(ctx, func() {
			e.Next(1)
			e.Complete()
			<-ctx.Done()
			time.Sleep(time.Second)
			finished.Store(true)
		})
		return nil
	})
}

// TestSubscriptionWaitsForGoroutines checks that a subscription ends only
// after the goroutines that Go started for it have returned, however it is
// consumed.
func TestSubscriptionWaitsForGoroutines(t *testing.T) {
	t.Run("Unsubscribe", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var inCallback, finished atomic.Bool
			entered := make(chan struct{})
			sub := Interval(time.Millisecond).Subscribe(t.Context(), Observer[int]{Next: func(v int) {
				if v == 0 {
					inCallback.Store(true)
					close(entered)
					time.Sleep(time.Second)
					inCallback.Store(false)
					finished.Store(true)
				}
			}})
			<-entered
			sub.Unsubscribe()
			if inCallback.Load() || !finished.Load() {
				t.Fatal("Unsubscribe returned while a callback was running")
			}
		})
	})
	t.Run("Done", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var finished atomic.Bool
			sub := slowTail(&finished).Subscribe(t.Context(), Observer[int]{})
			<-sub.Done()
			if !finished.Load() {
				t.Fatal("Done closed while a goroutine of the stream was running")
			}
		})
	})
	t.Run("Collect", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var finished atomic.Bool
			got, err := slowTail(&finished).Collect(t.Context())
			if err != nil || !slices.Equal(got, []int{1}) || !finished.Load() {
				t.Fatalf("Collect = %v, %v with the goroutine finished %t; want [1], nil, true", got, err, finished.Load())
			}
		})
	})
	t.Run("All", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var finished atomic.Bool
			for range slowTail(&finished).All(t.Context()) {
			}
			if !finished.Load() {
				t.Fatal("All returned while a goroutine of the stream was running")
			}
		})
	})
	t.Run("late panic", func(t *testing.T) {
		// A panic after the stream has ended still reaches the consumer,
		// instead of crashing a goroutine that nobody watches any more.
		synctest.Test(t, func(t *testing.T) {
			src := New(func(ctx context.Context, e Emitter[int]) func() {
				Go(ctx, func() {
					e.Complete()
					<-ctx.Done()
					panicAt(1)(1)
				})
				return nil
			})
			got := catchPanic(func() { _, _ = src.Collect(t.Context()) })
			checkStreamPanic(t, got, "bug")
		})
	})
}

// TestUnsubscribeInCallback checks that a callback can unsubscribe its own
// subscription whatever goroutine delivers to it: Unsubscribe returns at
// once, nothing is delivered afterwards, and the subscription then ends.
func TestUnsubscribeInCallback(t *testing.T) {
	identity := func(_ context.Context, v int) (int, error) { return v, nil }
	tests := map[string]func() Observable[int]{
		"Interval": func() Observable[int] { return Interval(time.Millisecond) },
		"MapAsync": func() Observable[int] { return Interval(time.Millisecond).MapAsync(2, identity) },
		"MapAsyncOrdered": func() Observable[int] {
			return Interval(time.Millisecond).MapAsyncOrdered(4, identity)
		},
		"Buffer": func() Observable[int] {
			return Buffer(Interval(time.Millisecond), 2, time.Second).Map(func(b []int) int { return b[0] })
		},
		"Merge": func() Observable[int] { return Merge(Interval(time.Millisecond), Interval(time.Second)) },
	}
	for name, stream := range tests {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					sub        *Subscription
					delivered  atomic.Int32
					afterUnsub atomic.Bool
					isUnsubbed atomic.Bool
				)
				ready := make(chan struct{})
				sub = stream().Subscribe(t.Context(), Observer[int]{Next: func(int) {
					<-ready
					if isUnsubbed.Load() {
						afterUnsub.Store(true)
					}
					if delivered.Add(1) == 2 {
						sub.Unsubscribe()
						isUnsubbed.Store(true)
					}
				}})
				close(ready)
				<-sub.Done()
				time.Sleep(time.Second)
				if afterUnsub.Load() || delivered.Load() != 2 {
					t.Fatalf("delivered %d values, some after Unsubscribe: %t", delivered.Load(), afterUnsub.Load())
				}
			})
		})
	}
}

func TestOnStreamGoroutine(t *testing.T) {
	var deep func(n int) bool
	deep = func(n int) bool {
		if n == 0 {
			return onStreamGoroutine()
		}
		return deep(n - 1)
	}
	if deep(200) {
		t.Error("the test goroutine counts as a stream goroutine")
	}
	got := make(chan bool)
	Go(t.Context(), func() { got <- deep(200) })
	if !<-got {
		t.Error("a goroutine started by Go does not count as a stream goroutine")
	}
}
