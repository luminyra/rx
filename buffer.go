package rx

import (
	"context"
	"time"
)

// Buffer groups values in source order. It emits a batch when it contains size
// values or when maxWait has elapsed since its first value. When the source
// completes or fails, Buffer emits any remaining values before the terminal
// event. Canceling a subscription discards its pending batch.
// Buffer panics if size or maxWait is not positive.
func Buffer[T any](o Observable[T], size int, maxWait time.Duration) Observable[[]T] {
	if size < 1 || maxWait <= 0 {
		panic("rx: Buffer size and maxWait must be positive")
	}
	if o.run == nil {
		return Empty[[]T]()
	}
	return New(func(ctx context.Context, dst Emitter[[]T]) func() {
		values := make(chan T)
		done := make(chan struct{})
		var terminal func() // published by closing values
		Go(ctx, func() {
			defer close(done)
			timer := time.NewTimer(maxWait)
			timer.Stop()
			defer timer.Stop()

			var batch []T
			var deadline time.Time
			var alarm <-chan time.Time
			flush := func() {
				dst.Next(batch)
				batch = nil // the observer owns the emitted slice
				timer.Stop()
				alarm = nil
			}
			for {
				select {
				case <-ctx.Done():
					return
				case <-alarm:
					flush()
				case v, ok := <-values:
					if !ok {
						if len(batch) > 0 {
							flush()
						}
						terminal()
						return
					}
					// An input and the timer may become ready together.
					now := time.Now()
					if alarm != nil && !now.Before(deadline) {
						flush()
					}
					batch = append(batch, v)
					if len(batch) == size {
						flush()
					} else if len(batch) == 1 {
						deadline = now.Add(maxWait)
						timer.Reset(time.Until(deadline))
						alarm = timer.C
					}
				}
			}
		})
		finish := func(notify func()) {
			terminal = notify
			close(values)
			<-done
		}
		upstream := o.Subscribe(ctx, Observer[T]{
			Next: func(v T) {
				select {
				case values <- v:
				case <-ctx.Done():
				}
			},
			Error:    func(err error) { finish(func() { dst.Error(err) }) },
			Complete: func() { finish(dst.Complete) },
		})
		return func() {
			upstream.Unsubscribe()
			<-done
		}
	})
}
