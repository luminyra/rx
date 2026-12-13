package rx

import (
	"context"
	"sync"
	"sync/atomic"
)

// lift builds an Observable that runs src with the callbacks op builds from
// the downstream Emitter. The operator is fused into the source: it adds no
// subscription, goroutine or lock, and runs under the source's guard.
//
// lift adds no latch either: every Emitter in a pipeline sends nothing after
// a terminal event, so an operator that only forwards its source's terminal
// event, such as Map or Reduce, keeps that rule without one. An operator that
// ends the stream before its source does must use liftStop instead.
func lift[T, R any](src Observable[T], op func(dst Emitter[R]) Observer[T]) Observable[R] {
	return Observable[R]{run: func(ctx context.Context, dst Emitter[R]) func() {
		obs := op(dst)
		if src.run == nil { // an empty source completes at once
			emitter[T]{obs}.Complete()
			return nil
		}
		return src.run(ctx, emitter[T]{obs})
	}}
}

// liftStop is lift for an operator that may end the stream before its
// source, such as Take. A latch between op and dst drops whatever op sends
// after its first terminal event, including the events the source keeps
// emitting, and that terminal event cancels the context src runs with, so
// the source stops too.
func liftStop[T, R any](src Observable[T], op func(dst Emitter[R]) Observer[T]) Observable[R] {
	return Observable[R]{run: func(ctx context.Context, dst Emitter[R]) func() {
		ctx, stop := context.WithCancel(ctx)
		return lift(src, op).run(ctx, &latch[R]{dst: dst, stop: stop})
	}}
}

// latch passes the events of one operator on to dst until the first terminal
// event and drops the rest. Its events are serialized by the source's guard,
// so the flag needs no lock: the pipeline still takes one lock per event.
type latch[T any] struct {
	dst    Emitter[T]
	stop   context.CancelFunc // cancels the source's context
	isDone bool
}

func (l *latch[T]) Next(v T) {
	if !l.isDone {
		l.dst.Next(v)
	}
}

func (l *latch[T]) Error(err error) {
	if l.end() {
		l.dst.Error(err)
	}
}

func (l *latch[T]) Complete() {
	if l.end() {
		l.dst.Complete()
	}
}

// end marks the latch done and stops the source. It reports whether this is
// the first terminal event.
func (l *latch[T]) end() bool {
	if l.isDone {
		return false
	}
	l.isDone = true
	l.stop()
	return true
}

// Map transforms every value with f. The result type may differ from T.
func (o Observable[T]) Map[R any](f func(T) R) Observable[R] {
	return lift(o, func(dst Emitter[R]) Observer[T] {
		return Observer[T]{Next: func(v T) { dst.Next(f(v)) }, Error: dst.Error, Complete: dst.Complete}
	})
}

// Filter emits only the values for which keep reports true.
func (o Observable[T]) Filter(keep func(T) bool) Observable[T] {
	return lift(o, func(dst Emitter[T]) Observer[T] {
		return Observer[T]{
			Next: func(v T) {
				if keep(v) {
					dst.Next(v)
				}
			},
			Error:    dst.Error,
			Complete: dst.Complete,
		}
	})
}

// Tap calls fn for every value and passes the value through unchanged.
func (o Observable[T]) Tap(fn func(T)) Observable[T] {
	return o.Filter(func(v T) bool {
		fn(v)
		return true
	})
}

// Take emits the first n values, then completes and stops the source at
// once, even when the operators after it are still emitting, as
// [Observable.MapAsync] may be.
func (o Observable[T]) Take(n int) Observable[T] {
	if n <= 0 {
		return Empty[T]()
	}
	return liftStop(o, func(dst Emitter[T]) Observer[T] {
		seen := 0
		return Observer[T]{
			Next: func(v T) {
				seen++
				dst.Next(v)
				if seen == n {
					dst.Complete()
				}
			},
			Error:    dst.Error,
			Complete: dst.Complete,
		}
	})
}

// Skip drops the first n values and emits the rest.
func (o Observable[T]) Skip(n int) Observable[T] {
	return lift(o, func(dst Emitter[T]) Observer[T] {
		skipped := 0
		return Observer[T]{
			Next: func(v T) {
				if skipped < n {
					skipped++
					return
				}
				dst.Next(v)
			},
			Error:    dst.Error,
			Complete: dst.Complete,
		}
	})
}

// Scan emits each intermediate result of combining the values with f,
// starting from seed.
func (o Observable[T]) Scan[R any](seed R, f func(acc R, v T) R) Observable[R] {
	return lift(o, func(dst Emitter[R]) Observer[T] {
		acc := seed
		return Observer[T]{
			Next: func(v T) {
				acc = f(acc, v)
				dst.Next(acc)
			},
			Error:    dst.Error,
			Complete: dst.Complete,
		}
	})
}

// Reduce combines all values with f, starting from seed, and emits the final
// result when the source completes.
func (o Observable[T]) Reduce[R any](seed R, f func(acc R, v T) R) Observable[R] {
	return lift(o, func(dst Emitter[R]) Observer[T] {
		acc := seed
		return Observer[T]{
			Next:  func(v T) { acc = f(acc, v) },
			Error: dst.Error,
			Complete: func() {
				dst.Next(acc)
				dst.Complete()
			},
		}
	})
}

// MergeWith is Merge(o, others...).
func (o Observable[T]) MergeWith(others ...Observable[T]) Observable[T] {
	return Merge(append([]Observable[T]{o}, others...)...)
}

// Merge emits the values of all sources as they arrive. It subscribes to
// every source at once, each on its own goroutine started with [Go], so a
// long or endless synchronous source does not hold back the others. It
// completes when every source has completed and fails as soon as any source
// fails.
func Merge[T any](sources ...Observable[T]) Observable[T] {
	if len(sources) == 0 {
		return Empty[T]()
	}
	return New(func(ctx context.Context, dst Emitter[T]) func() {
		var remaining atomic.Int32
		remaining.Store(int32(len(sources)))
		obs := Observer[T]{
			Next:  dst.Next,
			Error: dst.Error,
			Complete: func() {
				if remaining.Add(-1) == 0 {
					dst.Complete()
				}
			},
		}
		// Each goroutine stays until its subscription has ended, which the
		// end of ctx brings about, so waiting for them waits for every inner
		// teardown.
		var subscribed sync.WaitGroup
		for _, src := range sources {
			subscribed.Add(1)
			Go(ctx, func() {
				defer subscribed.Done()
				<-src.Subscribe(ctx, obs).Done()
			})
		}
		return subscribed.Wait
	})
}
