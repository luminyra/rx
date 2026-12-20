package rx

import (
	"context"
	"reflect"
	"runtime"
	"slices"
	"sync"

	"github.com/luminyra/conc"
)

// fault records how a stream ended abnormally: a panic or a runtime.Goexit in
// a goroutine that serves it, such as the goroutine of Interval or the one
// that runs a teardown. One fault serves a root subscription and every
// subscription nested in it, such as the inner subscriptions of Merge; they
// find it through the context.
//
// A consumer that waits for the stream, Collect or All, watches the fault and
// raises a panic on its own goroutine once the stream has ended; so does
// Unsubscribe on a root subscription while it runs. Without a watcher, a
// panic is raised again where it happened, as an unrecovered panic in that
// goroutine would be, so it is never lost.
//
// The fault also counts the goroutines that Go runs for the stream, so that
// the root subscription, or the consumer, can wait for them before the
// stream counts as ended.
type fault struct {
	cancel context.CancelFunc // ends the root subscription

	mu        sync.Mutex
	err       error // conc.ErrGoexit
	panic     *conc.Panic
	isWatched bool
	running   int           // goroutines started by Go that have not returned
	idle      chan struct{} // closed when running drops to zero, if anyone waits
}

type faultKey struct{}

// withFault returns a context whose streams report to f.
func withFault(ctx context.Context, f *fault) context.Context {
	return context.WithValue(ctx, faultKey{}, f)
}

// faultOf returns the fault that the streams of ctx report to, or nil.
func faultOf(ctx context.Context) *fault {
	f, _ := ctx.Value(faultKey{}).(*fault)
	return f
}

// report records the outcome of conc.Run and ends the stream if it was
// abnormal. Only the first failure is kept for the watcher; a later panic is
// dropped while the stream is watched, as conc.Group drops later panics. A nil
// fault keeps nothing, so a panic is raised again at once.
func (f *fault) report(err error, p *conc.Panic) {
	if err == nil && p == nil {
		return
	}
	if p != nil {
		// Already carried across a goroutine, such as by resil.Hedge, or
		// returned by conc.Protect or conc.Bounded and panicked again.
		switch inner := p.Value.(type) {
		case conc.Panic:
			p = &inner
		case *conc.Panic:
			if inner != nil {
				p = inner
			}
		}
	}
	isWatched := false
	if f != nil {
		f.mu.Lock()
		if f.err == nil && f.panic == nil {
			f.err, f.panic = err, p
		}
		isWatched = f.isWatched
		f.mu.Unlock()
		f.cancel()
	}
	if p != nil && !isWatched {
		panic(*p)
	}
}

// watch makes the caller the watcher until it calls take.
func (f *fault) watch() {
	f.mu.Lock()
	f.isWatched = true
	f.mu.Unlock()
}

// take stops watching and hands over the failure, so that only one watcher
// raises it. A failure reported after take is raised where it happens.
func (f *fault) take() (*conc.Panic, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, err := f.panic, f.err
	f.panic, f.err, f.isWatched = nil, nil, false
	return p, err
}

// failed returns the recorded failure without ending the watch.
func (f *fault) failed() (*conc.Panic, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.panic, f.err
}

// Go runs fn on a new goroutine that serves a stream. ctx must be the
// context a [Producer] received, or one derived from it. Use Go instead of a
// go statement in a Producer that emits from its own goroutine: a panic or
// [runtime.Goexit] in fn, including in the operators and callbacks that its
// events reach, then ends the subscription and reaches the consumer as
// described at [Observable.Subscribe], instead of crashing the program with
// nobody able to recover it.
//
// The subscription does not end until fn has returned: [Subscription.Done]
// is closed, and [Subscription.Unsubscribe], [Observable.Collect] and
// [Observable.All] return, only after every goroutine started by Go for the
// stream has returned. fn must therefore return once ctx is done.
func Go(ctx context.Context, fn func()) {
	f := faultOf(ctx)
	f.start()
	go func() {
		defer f.stop() // after report, so a waiter sees the failure
		conc.Run(func() error {
			serve(fn)
			return nil
		}, f.report)
	}()
}

// serve calls fn for Go. It is a frame of its own, so that onStreamGoroutine
// can tell from the stack that a goroutine was started by Go.
//
//go:noinline
func serve(fn func()) {
	fn()
}

// serveEntry is the entry address of serve.
var serveEntry = reflect.ValueOf(serve).Pointer()

// onStreamGoroutine reports whether the caller runs on a goroutine started by
// Go, for any stream: inside fn, or in a callback that fn delivers to. serve
// is never inlined, so its frame is on the stack of such a goroutine.
func onStreamGoroutine() bool {
	var buf [64]uintptr
	pcs := buf[:]
	for {
		n := runtime.Callers(2, pcs)
		if n < len(pcs) {
			pcs = pcs[:n]
			break
		}
		pcs = make([]uintptr, 2*len(pcs))
	}
	// serve is near the bottom of the stack, below the frames of fn.
	for _, pc := range slices.Backward(pcs) {
		// A return address may already belong to the next function.
		if fn := runtime.FuncForPC(pc - 1); fn != nil && fn.Entry() == serveEntry {
			return true
		}
	}
	return false
}

// start counts a goroutine started by Go. A nil fault counts nothing.
func (f *fault) start() {
	if f == nil {
		return
	}
	f.mu.Lock()
	f.running++
	f.mu.Unlock()
}

// stop counts a goroutine started by Go as returned.
func (f *fault) stop() {
	if f == nil {
		return
	}
	f.mu.Lock()
	f.running--
	if f.running == 0 && f.idle != nil {
		close(f.idle)
		f.idle = nil
	}
	f.mu.Unlock()
}

// wait returns once no goroutine started by Go for the stream is running.
func (f *fault) wait() {
	f.mu.Lock()
	if f.running == 0 {
		f.mu.Unlock()
		return
	}
	if f.idle == nil {
		f.idle = make(chan struct{})
	}
	idle := f.idle
	f.mu.Unlock()
	<-idle
}

// watched returns a watched fault for a consumer whose stream ends when
// cancel is called.
func watched(cancel context.CancelFunc) *fault {
	return &fault{cancel: cancel, isWatched: true}
}

// consume subscribes obs to o on the calling goroutine and waits until the
// subscription has ended. A panic anywhere in the stream, on this goroutine
// or on another one, is recorded in f instead of escaping. A runtime.Goexit
// on the calling goroutine is recorded too and still ends the goroutine,
// after the subscription has been cleaned up.
//
// consume also waits for the goroutines that Go started for the stream: the
// subscription it makes is not the root of the stream, so its Done does not
// wait for them.
func consume[T any](ctx context.Context, f *fault, o Observable[T], obs Observer[T]) {
	conc.Run(func() error {
		<-o.Subscribe(withFault(ctx, f), obs).Done()
		f.wait()
		return nil
	}, f.report)
}
