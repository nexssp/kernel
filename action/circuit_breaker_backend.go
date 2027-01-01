// Copyright 2018-2026 Marcin Polak. All rights reserved.
// Use of this source code is governed by an Apache-2.0 license
// that can be found in the LICENSE file.

package action

import (
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"strings"

	"github.com/nexssp/kernel/xerr"
)

// CircuitBreakerPermit is backend-owned admission state returned by Acquire
// and passed back unchanged to Complete.
type CircuitBreakerPermit any

// CircuitBreakerOutcome describes the result of one admitted call.
//
// Err is the handler error, or a failure synthesized for a panic or runtime
// exit. Canceled reports that the caller canceled the call context; backends
// should release a half-open probe without treating cancellation as a normal
// provider failure. As with CircuitBreakerState, xerr.IsPermanent(Err) means
// do not increment the failure count; in half-open state it closes the breaker.
type CircuitBreakerOutcome struct {
	Err      error
	Canceled bool
}

// CircuitBreakerCompletion reports the resulting breaker state after one
// completed call.
//
// Opened means this call transitioned the breaker into the open state,
// including a failing half-open probe. Closed means the breaker is closed
// after this call, including any successful closed-state call as well as a
// successful half-open probe; it does not mean a transition necessarily
// occurred. Failures is the resulting consecutive failure count.
type CircuitBreakerCompletion struct {
	Opened   bool
	Closed   bool
	Failures int
}

// CircuitBreakerBackendConfig selects one named breaker from a pluggable
// backend for action.ResilienceConfig.
type CircuitBreakerBackendConfig struct {
	Backend CircuitBreakerBackend
	Key     string
	Config  CircuitBreakerConfig
}

// CircuitBreakerBackend stores breaker state for one or more logical keys.
//
// Acquire returns allowed=false when the breaker is open. Returning err means
// the backend itself failed, not that the breaker rejected the call; the
// middleware fails closed and skips the handler. Implementations that wish to
// fail open return (nil, true, nil). Complete is called exactly once for every
// permitted call. It receives the call's original context; distributed
// backends must detach it when they need a bounded state update after
// cancellation and must expire abandoned half-open probe leases (for example
// with a TTL) so a crashed process cannot wedge a breaker open indefinitely.
//
// Complete errors do not replace a handler error. After a successful handler,
// a Complete error is surfaced as a non-transient Internal error because the
// side effect may already have happened; callers must not blindly retry it.
type CircuitBreakerBackend interface {
	Acquire(ctx context.Context, key string, config CircuitBreakerConfig) (permit CircuitBreakerPermit, allowed bool, err error)
	Complete(ctx context.Context, key string, permit CircuitBreakerPermit, outcome CircuitBreakerOutcome) error
}

var _ CircuitBreakerBackend = (*CircuitBreakerRegistry)(nil)

// CircuitBreakerReportingBackend is an optional extension for adaptive
// middleware that needs the resulting breaker state to update its local
// timeout heuristic. Callers sharing a key must use the same breaker config:
// CircuitBreakerRegistry returns a Conflict for a config mismatch.
type CircuitBreakerReportingBackend interface {
	CircuitBreakerBackend
	CompleteWithResult(ctx context.Context, key string, permit CircuitBreakerPermit, outcome CircuitBreakerOutcome) (CircuitBreakerCompletion, error)
}

var _ CircuitBreakerReportingBackend = (*CircuitBreakerRegistry)(nil)

// CircuitBreakerWithBackend wraps next with a breaker backed by an explicit
// CircuitBreakerBackend. It is the context-aware, pluggable counterpart of the
// local CircuitBreaker middleware.
func CircuitBreakerWithBackend[Req, Res any](backend CircuitBreakerBackend, key string, config CircuitBreakerConfig) Middleware[Req, Res] {
	config = config.Normalized()
	var invalid error
	switch {
	case isNilCircuitBreakerBackend(backend):
		invalid = xerr.Validation("circuit breaker: backend is nil")
	case key == "" || key != strings.TrimSpace(key):
		invalid = xerr.Validation("circuit breaker: backend key must be non-empty and have no surrounding whitespace")
	default:
		invalid = config.Validate()
	}
	if invalid != nil {
		return func(Fn[Req, Res]) Fn[Req, Res] {
			return func(context.Context, Req) (Res, error) {
				var zero Res
				return zero, invalid
			}
		}
	}
	return func(next Fn[Req, Res]) Fn[Req, Res] {
		return func(ctx context.Context, req Req) (res Res, err error) {
			permit, allowed, acquireErr := backend.Acquire(ctx, key, config)
			if acquireErr != nil {
				return res, acquireErr
			}
			if !allowed {
				return res, xerr.CircuitBreaker(fmt.Sprintf("circuit breaker %q is open", key))
			}
			completed := false
			defer func() {
				recovered := recover()
				if !completed {
					failure := error(xerr.Internal("circuit breaker: handler exited without returning"))
					if recovered != nil {
						failure = xerr.PanicRecovery(recovered)
					}
					completeErr := backend.Complete(ctx, key, permit, CircuitBreakerOutcome{
						Err: failure, Canceled: recovered == nil && callerContextCanceled(ctx),
					})
					if completeErr != nil {
						if recovered != nil || err != nil {
							slog.ErrorContext(ctx, "circuit_breaker_complete_failed",
								"key", key, "error", completeErr)
						} else {
							err = xerr.Internal("circuit breaker state update failed after handler failure", completeErr)
						}
					}
				}
				if recovered != nil {
					panic(recovered)
				}
			}()
			res, err = next(ctx, req)
			completed = true
			outcome := CircuitBreakerOutcome{Err: err, Canceled: err != nil && callerContextCanceled(ctx)}
			if completeErr := backend.Complete(ctx, key, permit, outcome); completeErr != nil {
				if err == nil {
					return res, xerr.Internal("circuit breaker state update failed after handler success; the handler may already have performed side effects", completeErr)
				}
				slog.ErrorContext(ctx, "circuit_breaker_complete_failed",
					"key", key, "handler_error", err, "error", completeErr)
			}
			return res, err
		}
	}
}

func isNilCircuitBreakerBackend(backend CircuitBreakerBackend) bool {
	if backend == nil {
		return true
	}
	value := reflect.ValueOf(backend)
	kind := value.Kind()
	return (kind == reflect.Chan || kind == reflect.Func || kind == reflect.Interface ||
		kind == reflect.Map || kind == reflect.Pointer || kind == reflect.Slice) && value.IsNil()
}

// Acquire implements the in-memory CircuitBreakerBackend contract for a
// registry. Its states are shared only within this process.
func (r *CircuitBreakerRegistry) Acquire(ctx context.Context, key string, config CircuitBreakerConfig) (CircuitBreakerPermit, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	state, err := r.GetOrCreate(key, config)
	if err != nil {
		return nil, false, err
	}
	permit, allowed := state.allow()
	return permit, allowed, nil
}

// Complete implements the in-memory CircuitBreakerBackend contract for a
// registry. Context cancellation is recorded in outcome.Canceled by the
// middleware; completion itself does not perform I/O.
func (r *CircuitBreakerRegistry) Complete(ctx context.Context, key string, permit CircuitBreakerPermit, outcome CircuitBreakerOutcome) error {
	_, err := r.CompleteWithResult(ctx, key, permit, outcome)
	return err
}

// CompleteWithResult implements the reporting extension for a registry.
// Context cancellation is carried in outcome.Canceled by the middleware;
// completion itself does not perform I/O.
func (r *CircuitBreakerRegistry) CompleteWithResult(_ context.Context, key string, permit CircuitBreakerPermit, outcome CircuitBreakerOutcome) (CircuitBreakerCompletion, error) {
	if r == nil {
		return CircuitBreakerCompletion{}, xerr.Validation("circuit breaker: registry is nil")
	}
	statePermit, ok := permit.(breakerPermit)
	if !ok {
		return CircuitBreakerCompletion{}, xerr.Validation("circuit breaker: permit was not issued by this backend")
	}
	r.mu.Lock()
	state := r.states[key]
	r.mu.Unlock()
	if state == nil {
		return CircuitBreakerCompletion{}, xerr.Validation(fmt.Sprintf("circuit breaker %q: state is not registered", key))
	}
	if statePermit.state != state {
		return CircuitBreakerCompletion{}, xerr.Validation("circuit breaker: permit was not issued for this key and backend")
	}
	result := state.complete(statePermit, outcome.Err, outcome.Canceled)
	return CircuitBreakerCompletion{Opened: result.opened, Closed: result.closed, Failures: result.failures}, nil
}
