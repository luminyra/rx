package rx

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestBufferSizeAndCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			source Observable[int]
			size   int
			want   [][]int
		}{
			{Empty[int](), 2, nil},
			{Just(41, 42), 1, [][]int{{41}, {42}}},
			{Just(1, 2, 3, 4), 2, [][]int{{1, 2}, {3, 4}}},
			{Just(1, 2, 3, 4, 5), 2, [][]int{{1, 2}, {3, 4}, {5}}},
		} {
			batches := Buffer(tc.source, tc.size, time.Hour)
			for range 2 {
				if got := collect(t, batches); !reflect.DeepEqual(got, tc.want) {
					t.Errorf("batches = %v, want %v", got, tc.want)
				}
			}
		}
	})
}

func TestBufferDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		input := make(chan int)
		batches := make(chan []int, 10)
		sub := Buffer(FromChannel(input), 3, time.Second).Subscribe(t.Context(), Observer[[]int]{
			Next: func(batch []int) { batches <- batch },
		})
		defer sub.Unsubscribe()
		checkCount := func(want int) {
			t.Helper()
			synctest.Wait()
			if len(batches) != want {
				t.Fatalf("received %d batches, want %d", len(batches), want)
			}
		}
		time.Sleep(10 * time.Second)
		checkCount(0)
		input <- 1
		time.Sleep(600 * time.Millisecond)
		input <- 2
		time.Sleep(399 * time.Millisecond)
		checkCount(0)
		time.Sleep(time.Millisecond)
		checkCount(1)

		input <- 3
		input <- 4
		input <- 5
		checkCount(2)
		time.Sleep(700 * time.Millisecond)
		input <- 6
		time.Sleep(999 * time.Millisecond)
		checkCount(2)
		time.Sleep(time.Millisecond)
		checkCount(3)
		close(input)
		<-sub.Done()
		close(batches)
		var got [][]int
		for batch := range batches {
			got = append(got, batch)
		}
		if want := [][]int{{1, 2}, {3, 4, 5}, {6}}; !reflect.DeepEqual(got, want) {
			t.Fatalf("batches = %v, want %v", got, want)
		}
	})
}

func TestBufferErrorAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failure := errors.New("orders unavailable")
		o := New(func(_ context.Context, e Emitter[int]) func() {
			e.Next(42)
			e.Error(failure)
			return nil
		})
		got, err := Buffer(o, 4, time.Hour).Collect(t.Context())
		if !reflect.DeepEqual(got, [][]int{{42}}) || !errors.Is(err, failure) {
			t.Fatalf("Collect = %v, %v", got, err)
		}
		var values [][]int
		input := make(chan int)
		ctx, cancel := context.WithCancel(t.Context())
		sub := Buffer(FromChannel(input), 2, time.Second).Subscribe(ctx, Observer[[]int]{
			Next: func(batch []int) { values = append(values, batch) },
		})
		input <- 1
		synctest.Wait()
		cancel()
		<-sub.Done()
		time.Sleep(2 * time.Second)
		if len(values) != 0 {
			t.Fatalf("canceled subscription emitted %v", values)
		}
		got = collect(t, Buffer(Interval(time.Second), 2, time.Hour).Take(1))
		if len(got) != 1 || !slices.Equal(got[0], []int{0, 1}) {
			t.Fatalf("Take(1) = %v", got)
		}
	})
}

func TestBufferInvalidLimits(t *testing.T) {
	for _, tc := range []struct {
		size int
		wait time.Duration
	}{{0, time.Second}, {-1, time.Second}, {2, 0}, {2, -time.Second}} {
		if catchPanic(func() { Buffer(Empty[int](), tc.size, tc.wait) }) == nil {
			t.Errorf("Buffer with size %d and wait %s did not panic", tc.size, tc.wait)
		}
	}
}

func TestBufferTimedBatchPropagatesObserverPanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		orders := make(chan int, 1)
		orders <- 42
		got := catchPanic(func() {
			_, _ = Buffer(FromChannel(orders), 2, time.Second).
				Tap(func(batch []int) { panicAt(42)(batch[0]) }).
				Collect(t.Context())
		})
		checkStreamPanic(t, got, "bug")
	})
}
