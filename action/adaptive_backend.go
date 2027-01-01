// Copyright 2018-2026 Marcin Polak. All rights reserved.
// Use of this source code is governed by an Apache-2.0 license
// that can be found in the LICENSE file.

package action

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/nexssp/kernel/xerr"
)

type adaptiveBackendState struct {
	cfg     AdaptiveConfig
	mu      sync.RWMutex
	timeout time.Duration
}

func (s *adaptiveBackendState) currentTimeout() time.Duration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.timeout
}

func (s *adaptiveBackendState) apply(completion CircuitBreakerCompletion, err error, canceled, ok bool) {
	if !ok || canceled {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case err == nil || completion.Closed:
		s.timeout = s.cfg.InitialTimeout
	case completion.Opened:
		s.timeout = adaptiveTimeoutAfterFailures(s.cfg.InitialTimeout, completion.Failures)
	}
}

// AdaptiveWithBackend wraps an action with a dynamic timeout and a breaker
// whose admission state is owned by backend. Timeout scaling remains a local,
// eventual heuristic derived from the backend's completion reports; it is not
// itself distributed. An uninformed replica may probe with its previous
// timeout, and only the call that reports Opened scales its local timeout.
//
// Parameter order mirrors CircuitBreakerWithBackend: backend, key, config.
// The key must be non-empty and have no surrounding whitespace.
func AdaptiveWithBackend[Req, Res any](backend CircuitBreakerReportingBackend, key string, cfg AdaptiveConfig) Middleware[Req, Res] {
	cfg = cfg.Normalized()
	invalid := error(nil)
	switch {
	case isNilCircuitBreakerBackend(backend):
		invalid = xerr.Validation("adaptive configuration: circuit breaker backend is nil")
	case key == "" || key != strings.TrimSpace(key):
		invalid = xerr.Validation("adaptive configuration: backend key must be non-empty and have no surrounding whitespace")
	default:
		if err := cfg.Validate(); err != nil {
			invalid = xerr.Validation("adaptive configuration: "+err.Error(), err)
		}
	}
	if invalid != nil {
		return func(Fn[Req, Res]) Fn[Req, Res] {
			return func(context.Context, Req) (Res, error) {
				var zero Res
				return zero, invalid
			}
		}
	}
	state := &adaptiveBackendState{cfg: cfg, timeout: cfg.InitialTimeout}
	breakerConfig := CircuitBreakerConfig{
		FailureThreshold: cfg.FailureThreshold,
		ResetTimeout:     cfg.ResetTimeout,
	}
	return func(next Fn[Req, Res]) Fn[Req, Res] {
		return func(ctx context.Context, req Req) (res Res, err error) {
			permit, allowed, acquireErr := backend.Acquire(ctx, key, breakerConfig)
			if acquireErr != nil {
				return res, acquireErr
			}
			if !allowed {
				return res, xerr.CircuitBreaker(fmt.Sprintf("adaptive circuit breaker %q is open", key))
			}
			// Start the handler timeout after acquiring shared state so backend
			// network latency does not consume the handler's budget.
			timedCtx, cancel := timeoutCtx(ctx, state.currentTimeout())
			defer cancel()
			completed := false
			defer func() {
				recovered := recover()
				if !completed {
					failure := error(xerr.Internal("adaptive: handler exited without returning"))
					if recovered != nil {
						failure = xerr.PanicRecovery(recovered)
					}
					outcome := CircuitBreakerOutcome{
						Err: failure, Canceled: recovered == nil && callerContextCanceled(ctx),
					}
					completion, completeErr := backend.CompleteWithResult(ctx, key, permit, outcome)
					if completeErr != nil {
						if recovered != nil || err != nil {
							slog.ErrorContext(ctx, "circuit_breaker_complete_failed",
								"key", key, "error", completeErr)
						} else {
							err = xerr.Internal("adaptive circuit breaker state update failed after handler failure", completeErr)
						}
					} else {
						state.apply(completion, failure, outcome.Canceled, true)
					}
				}
				if recovered != nil {
					panic(recovered)
				}
			}()
			res, err = next(timedCtx, req)
			completed = true
			// Use the original ctx: a deadline from the adaptive timeout is a
			// failure, while explicit caller cancellation is not.
			outcome := CircuitBreakerOutcome{Err: err, Canceled: err != nil && callerContextCanceled(ctx)}
			completion, completeErr := backend.CompleteWithResult(ctx, key, permit, outcome)
			if completeErr != nil {
				if err == nil {
					return res, xerr.Internal("adaptive circuit breaker state update failed after handler success; the handler may already have performed side effects", completeErr)
				}
				slog.ErrorContext(ctx, "circuit_breaker_complete_failed",
					"key", key, "handler_error", err, "error", completeErr)
			} else {
				state.apply(completion, err, outcome.Canceled, true)
			}
			return res, err
		}
	}
}
