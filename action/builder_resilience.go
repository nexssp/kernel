// Copyright 2018-2026 Marcin Polak. All rights reserved.
// Use of this source code is governed by an Apache-2.0 license
// that can be found in the LICENSE file.

package action

import (
	"fmt"
	"strings"
	"time"

	"github.com/nexssp/kernel/xerr"
)

func (c *AdaptiveConfig) SetDefaults() {
	if c != nil {
		*c = c.Normalized()
	}
}

type ResilienceConfig struct {
	MaxRetries            int
	Backoff               func(attempt int) time.Duration
	Predicate             RetryPredicate
	Timeout               time.Duration
	MaxConcurrent         int32
	CircuitBreaker        *CircuitBreakerState
	CircuitBreakerBackend *CircuitBreakerBackendConfig
	Adaptive              *AdaptiveConfig
}

// validateResilienceConfig validates and normalizes cfg without depending on
// the generic Builder[Req, Res] type.
func validateResilienceConfig(cfg ResilienceConfig) (ResilienceConfig, error) {
	if cfg.MaxRetries < 0 {
		return cfg, xerr.Validation("resilience: max retries must not be negative")
	}
	if cfg.Timeout < 0 {
		return cfg, xerr.Validation("resilience: timeout must not be negative")
	}
	if cfg.MaxConcurrent < 0 {
		return cfg, xerr.Validation("resilience: max concurrent must not be negative")
	}
	if cfg.CircuitBreaker != nil && cfg.CircuitBreakerBackend != nil {
		return cfg, xerr.Validation("resilience: circuit breaker state and backend are mutually exclusive")
	}
	if cfg.CircuitBreaker != nil && cfg.Adaptive != nil {
		return cfg, xerr.Validation("resilience: standalone circuit breaker and adaptive breaker are mutually exclusive")
	}
	if cfg.CircuitBreakerBackend != nil && cfg.Adaptive != nil {
		return cfg, xerr.Validation("resilience: circuit breaker backend and adaptive breaker are mutually exclusive")
	}
	if cfg.CircuitBreaker != nil && !cfg.CircuitBreaker.valid() {
		return cfg, xerr.Validation("resilience: circuit breaker state is uninitialized")
	}
	if cfg.CircuitBreakerBackend != nil {
		backend := cfg.CircuitBreakerBackend
		if isNilCircuitBreakerBackend(backend.Backend) {
			return cfg, xerr.Validation("resilience: circuit breaker backend is nil")
		}
		if backend.Key == "" || backend.Key != strings.TrimSpace(backend.Key) {
			return cfg, xerr.Validation("resilience: circuit breaker backend key must be non-empty and have no surrounding whitespace")
		}
		normalized := backend.Config.Normalized()
		if err := normalized.Validate(); err != nil {
			return cfg, err
		}
		backendCopy := *backend
		backendCopy.Config = normalized
		cfg.CircuitBreakerBackend = &backendCopy
	}
	if cfg.Adaptive != nil {
		normalized := cfg.Adaptive.Normalized()
		if err := normalized.Validate(); err != nil {
			return cfg, fmt.Errorf("resilience: %w", err)
		}
		cfg.Adaptive = &normalized
	}
	return cfg, nil
}

// ApplyResilience validates cfg before mutating the builder. Retry and
// per-attempt timeout are nested inside middleware already registered on the
// builder; a configured breaker wraps that chain, and configured concurrency
// admission is outermost. Call it at most once per builder.
func (b *Builder[Req, Res]) ApplyResilience(cfg ResilienceConfig) error {
	if b == nil {
		return xerr.Validation("resilience: builder is nil")
	}
	if b.resilienceApplied {
		return xerr.Conflict("resilience: policies have already been applied to this builder")
	}
	cfg, err := validateResilienceConfig(cfg)
	if err != nil {
		return err
	}

	if cfg.MaxRetries > 0 {
		backoff := cfg.Backoff
		if backoff == nil {
			backoff = ExponentialJitter(200*time.Millisecond, 5*time.Second)
		}

		if cfg.Predicate != nil {
			b.RetryIf(cfg.MaxRetries, backoff, cfg.Predicate)
		} else {
			b.Retry(cfg.MaxRetries, backoff)
		}
	}

	if cfg.Timeout > 0 {
		b.Timeout(cfg.Timeout)
	}

	if cfg.CircuitBreaker != nil {
		b.UseFirst(CircuitBreaker[Req, Res](cfg.CircuitBreaker))
	}
	if cfg.CircuitBreakerBackend != nil {
		backend := cfg.CircuitBreakerBackend
		b.UseFirst(CircuitBreakerWithBackend[Req, Res](backend.Backend, backend.Key, backend.Config))
	}
	if cfg.Adaptive != nil {
		b.UseFirst(Adaptive[Req, Res](b.meta.Name, *cfg.Adaptive))
	}

	if cfg.MaxConcurrent > 0 {
		b.meta.ConcurrencyLimit = cfg.MaxConcurrent
		b.UseFirst(ConcurrencyLimitMiddleware[Req, Res](cfg.MaxConcurrent))
	}
	b.resilienceApplied = true
	return nil
}

// Resilient preserves the fluent API. Invalid settings are stored and returned
// by the built action's Do method; use ApplyResilience for immediate errors.
func (b *Builder[Req, Res]) Resilient(cfg ResilienceConfig) *Builder[Req, Res] {
	if err := b.ApplyResilience(cfg); err != nil && b.validationErr == nil {
		b.validationErr = err
	}
	return b
}

// Retry retries only transient errors detected by xerr.IsTransient.
func (b *Builder[Req, Res]) Retry(
	maxRetry int,
	backoff func(attempt int) time.Duration,
) *Builder[Req, Res] {
	b.meta.RetryMax = maxRetry
	return b.UseWithDispatcher(RetryMiddleware[Req, Res](maxRetry, backoff))
}

// RetryIf retries when the supplied predicate returns true.
func (b *Builder[Req, Res]) RetryIf(
	maxRetry int,
	backoff func(attempt int) time.Duration,
	predicate RetryPredicate,
) *Builder[Req, Res] {
	b.meta.RetryMax = maxRetry
	return b.UseWithDispatcher(
		RetryWithPredicateMiddleware[Req, Res](maxRetry, backoff, predicate),
	)
}

// RetryAll retries on ANY non-nil error.
// Use only for idempotent jobs, scripts, and safe batch operations.
func (b *Builder[Req, Res]) RetryAll(
	maxRetry int,
	backoff func(attempt int) time.Duration,
) *Builder[Req, Res] {
	b.meta.RetryMax = maxRetry
	return b.UseWithDispatcher(
		RetryWithPredicateMiddleware[Req, Res](maxRetry, backoff, AlwaysRetryPredicate),
	)
}

// SmartResilience automatically applies intelligent backoff and circuit breaking
// based entirely on the xerr.Kind of the returned error.
// It delegates to the universal RetryIf middleware to ensure 100% hook/telemetry fidelity.
func SmartResilience[Req, Res any](name string) DispatcherMiddleware[Req, Res] {
	return smartResilienceWithBreaker[Req, Res](Adaptive[Req, Res](name, AdaptiveConfig{
		FailureThreshold: 5,
		ResetTimeout:     10 * time.Second,
		InitialTimeout:   3 * time.Second,
	}))
}

// SmartResilienceWithBackend combines adaptive timeout/retry behavior with a
// shared breaker backend. The adaptive timeout wraps the complete retry
// sequence, matching SmartResilience. Parameter order mirrors
// AdaptiveWithBackend: backend, key.
func SmartResilienceWithBackend[Req, Res any](backend CircuitBreakerReportingBackend, key string) DispatcherMiddleware[Req, Res] {
	return smartResilienceWithBreaker[Req, Res](AdaptiveWithBackend[Req, Res](backend, key, AdaptiveConfig{
		FailureThreshold: 5,
		ResetTimeout:     10 * time.Second,
		InitialTimeout:   3 * time.Second,
	}))
}

func smartResilienceWithBreaker[Req, Res any](cb Middleware[Req, Res]) DispatcherMiddleware[Req, Res] {
	backoff := ExponentialJitter(100*time.Millisecond, 2*time.Second)

	// Smart predicate: retry anything that is NOT a permanent 4xx error
	predicate := func(err error) bool {
		return err != nil && !xerr.IsPermanent(err)
	}

	retry := RetryWithPredicateMiddleware[Req, Res](3, backoff, predicate)

	return func(next Fn[Req, Res], hooks HookDispatcher[Req, Res]) Fn[Req, Res] {
		// Order matters: Retry inside Circuit Breaker.
		// cb(retry(next, hooks)) -> retry failures hit the CB,
		// and the retry middleware gets the real dispatcher so OnRetry,
		// observe.Hook(sink), Instrument, etc. all fire.
		return cb(retry(next, hooks))
	}
}

func (b *Builder[Req, Res]) InferredResilient() *Builder[Req, Res] {
	return b.UseWithDispatcher(SmartResilience[Req, Res](b.meta.Name))
}

// InferredResilientWithBackend is the shared-backend counterpart of
// InferredResilient. Like InferredResilient, it captures the builder's action
// name when called; set .Name before calling this method if the breaker key
// should not be the current registration-time name.
func (b *Builder[Req, Res]) InferredResilientWithBackend(backend CircuitBreakerReportingBackend) *Builder[Req, Res] {
	return b.UseWithDispatcher(SmartResilienceWithBackend[Req, Res](backend, b.meta.Name))
}
