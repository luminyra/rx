# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.4] - 2026-12-29

Released as `v0.3.4`.

### Dependencies

- [`rx`](https://github.com/luminyra/rx/compare/v0.3.3...v0.3.4) updates its Go module dependencies, including `conc v0.6.0`.

## [0.3.3] - 2026-12-28

Released as `v0.3.3`.

### Fixed

- `All` waits for the loop body to finish before returning from `Next`, so a synchronous source can safely reuse a buffer. Breaking out of the loop stops `FromSeq` and `FromChannel` before they read another value.
- `All` reports cancellation even when an asynchronous operator tries to deliver more values or complete after the loop cancels. `FromSeq` skips the iterator when the context has already ended.

## [0.3.2] - 2026-12-20

Released as `v0.3.2`.

### Fixed

- A stream callback that panics with a `*conc.Panic`, such as one returned by `conc.Protect` or `conc.Bounded`, is unwrapped like a `conc.Panic` value instead of being wrapped twice.

### Changed

- rx requires conc v0.5.1.

## [0.3.1] - 2026-12-19

Released as `v0.3.1`.

### Changed

- rx requires conc v0.5.0.

## [0.3.0] - 2026-12-14

Released as `v0.3.0`.

### Changed

- **Behavior change:** a subscription ends only after every goroutine started with `Go` for it has returned, including those of `Interval` and `FromChannel` and the user's own producers. `Done` is closed, and `Unsubscribe`, `Collect` and `All` return, at that point, so no callback is still running and a later panic in such a goroutine still reaches the consumer instead of crashing the program. A producer goroutine that ignores the end of its context now keeps the subscription from ending.
- **Behavior change:** `Merge` subscribes to all sources at once, each on a goroutine started with `Go`, so it emits values as they arrive even when its sources are synchronous. Before, it subscribed to them one after another on the subscribing goroutine, so synchronous sources ran in turn and an endless one kept the others from starting. Values from synchronous sources now interleave, `Subscribe` returns before they have run, and a panic in a source reaches the consumer as for any goroutine started with `Go` instead of continuing on the subscribing goroutine.
- `Unsubscribe` called on a goroutine started with `Go`, such as from a callback of `Interval`, `MapAsync` or `Buffer`, stops delivery and returns without waiting; the rest of the shutdown runs once the callback returns.

### Fixed

- Calling `Unsubscribe` from a callback downstream of `MapAsync`, `MapAsyncOrdered` or `Buffer` no longer deadlocks.

- `Take` sends nothing after it completes and stops its source at once. Before, the values and the terminal event that the source kept emitting reached an asynchronous operator after it, so `Range(1, 10).Take(2).MapAsync(…)` emitted all ten values and `Take(n).Reduce(…).MapAsync(…)` emitted the result twice, and an endless source kept running until the subscription ended.
- `MapAsync` and `MapAsyncOrdered` ignore values that arrive after their source has completed.

## [0.2.0] - 2026-12-09

### Added

- `Buffer` groups stream values by count and elapsed time and emits a final partial batch when the source ends.

## [0.1.0] - 2026-12-01

### Added

- Reactive streams with method-based operators, `Collect`, range-over-func consumption with `All`, and context-aware subscriptions.
- Operators are fused into their source, so a pipeline takes at most one lock per value; built-in synchronous sources take none.
- A panic in a stream reaches whoever waits for it: `Collect`, the loop over `All` and `Unsubscribe` re-panic with a `conc.Panic` holding the original value and stack, even when it happened on the goroutine of `Interval`, `FromChannel` or a teardown. A `runtime.Goexit` there ends the stream with an error matching `conc.ErrGoexit` instead of a spurious zero value or a hang.
- `MapAsync` and `MapAsyncOrdered` run a transformation on up to `limit` goroutines, in completion or source order, hold back the source while every slot is busy, and fail the stream on the first error.
- `Go` starts a producer goroutine with the same guarantees.
- Every teardown runs and `Done` is closed even if a teardown panics, including the inner subscriptions of `Merge`; a synchronous source that panics is unsubscribed before the panic continues.
- `Collect` and `All` report `context.Cause` when the context ends first.
- Benchmarks (`make bench`).
- A Makefile with the development tasks (`make help`).
- Requires Go 1.27 or later. Depends on `github.com/luminyra/conc`.
