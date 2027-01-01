// Copyright 2018-2026 Marcin Polak. All rights reserved.
// Use of this source code is governed by an Apache-2.0 license
// that can be found in the LICENSE file.

package action

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nexssp/kernel/xerr"
)

type recordingBreakerBackend struct {
	allowed     bool
	permit      CircuitBreakerPermit
	acquireErr  error
	completeErr error
	outcomes    []CircuitBreakerOutcome
	acquires    int
}

func (b *recordingBreakerBackend) Acquire(context.Context, string, CircuitBreakerConfig) (CircuitBreakerPermit, bool, error) {
	b.acquires++
	if b.acquireErr != nil {
		return nil, false, b.acquireErr
	}
	return b.permit, b.allowed, nil
}

func (b *recordingBreakerBackend) Complete(_ context.Context, _ string, _ CircuitBreakerPermit, outcome CircuitBreakerOutcome) error {
	b.outcomes = append(b.outcomes, outcome)
	return b.completeErr
}

func TestCircuitBreakerWithBackendRecordsOutcome(t *testing.T) {
	backend := &recordingBreakerBackend{allowed: true, permit: "permit-1"}
	calls := 0
	act := New[struct{}, string]("test.backend", func(context.Context, struct{}) (string, error) {
		calls++
		return "ok", nil
	}).Use(CircuitBreakerWithBackend[struct{}, string](backend, "shared", CircuitBreakerConfig{FailureThreshold: 1, ResetTimeout: time.Second})).Build()
	got, err := act.Do(t.Context(), struct{}{})
	if err != nil || got != "ok" || calls != 1 {
		t.Fatalf("got = %q, err = %v, calls = %d", got, err, calls)
	}
	if len(backend.outcomes) != 1 || backend.outcomes[0].Err != nil || backend.outcomes[0].Canceled {
		t.Fatalf("outcomes = %#v", backend.outcomes)
	}
}

func TestCircuitBreakerWithBackendRejectsOpenAndPreservesErrors(t *testing.T) {
	backend := &recordingBreakerBackend{allowed: false}
	called := false
	act := New[struct{}, string]("test.backend", func(context.Context, struct{}) (string, error) {
		called = true
		return "ok", nil
	}).Use(CircuitBreakerWithBackend[struct{}, string](backend, "shared", CircuitBreakerConfig{})).Build()
	if _, err := act.Do(t.Context(), struct{}{}); xerr.KindFrom(err) != xerr.KindCircuitBreaker || called {
		t.Fatalf("open call err = %v, called = %v", err, called)
	}

	handlerErr := xerr.Unavailable("provider down")
	backend = &recordingBreakerBackend{allowed: true, permit: 7}
	act = New[struct{}, string]("test.backend", func(context.Context, struct{}) (string, error) {
		return "", handlerErr
	}).Use(CircuitBreakerWithBackend[struct{}, string](backend, "shared", CircuitBreakerConfig{})).Build()
	if _, err := act.Do(t.Context(), struct{}{}); !errors.Is(err, handlerErr) {
		t.Fatalf("handler error = %v", err)
	}
	if len(backend.outcomes) != 1 || !errors.Is(backend.outcomes[0].Err, handlerErr) {
		t.Fatalf("outcomes = %#v", backend.outcomes)
	}
}

func TestCircuitBreakerWithBackendReportsCanceledOutcome(t *testing.T) {
	backend := &recordingBreakerBackend{allowed: true, permit: 3}
	act := New[struct{}, string]("test.backend", func(context.Context, struct{}) (string, error) {
		return "", context.Canceled
	}).Use(CircuitBreakerWithBackend[struct{}, string](backend, "shared", CircuitBreakerConfig{})).Build()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _ = act.Do(ctx, struct{}{})
	if len(backend.outcomes) != 1 || !backend.outcomes[0].Canceled {
		t.Fatalf("outcomes = %#v", backend.outcomes)
	}
}

func TestRegistryImplementsCircuitBreakerBackend(t *testing.T) {
	registry := NewCircuitBreakerRegistry()
	calls := 0
	act := New[struct{}, string]("test.backend", func(context.Context, struct{}) (string, error) {
		calls++
		return "", xerr.Unavailable("provider down")
	}).Use(CircuitBreakerWithBackend[struct{}, string](registry, "shared", CircuitBreakerConfig{
		FailureThreshold: 2, ResetTimeout: time.Hour,
	})).Build()
	for i := range 2 {
		if _, err := act.Do(t.Context(), struct{}{}); err == nil {
			t.Fatalf("call %d unexpected success", i)
		}
	}
	if _, err := act.Do(t.Context(), struct{}{}); xerr.KindFrom(err) != xerr.KindCircuitBreaker {
		t.Fatalf("open call error = %v, want CircuitBreaker", err)
	}
	if calls != 2 {
		t.Fatalf("handler calls = %d, want 2", calls)
	}
}

func TestCircuitBreakerWithBackendReportsStateUpdateFailure(t *testing.T) {
	updateErr := errors.New("state store down")
	backend := &recordingBreakerBackend{allowed: true, permit: 1, completeErr: updateErr}
	act := New[struct{}, string]("test.backend", func(context.Context, struct{}) (string, error) {
		return "ok", nil
	}).Use(CircuitBreakerWithBackend[struct{}, string](backend, "shared", CircuitBreakerConfig{})).Build()
	_, err := act.Do(t.Context(), struct{}{})
	if err == nil || !errors.Is(err, updateErr) {
		t.Fatalf("state update error = %v", err)
	}
	if kind := xerr.KindFrom(err); kind != xerr.KindInternal || xerr.IsTransient(err) || xerr.IsPermanent(err) {
		t.Fatalf("state update error classification = %q transient=%v permanent=%v", kind, xerr.IsTransient(err), xerr.IsPermanent(err))
	}
}

func TestResilienceConfigAcceptsPluggableBreakerBackend(t *testing.T) {
	backend := &recordingBreakerBackend{allowed: true, permit: 1}
	builder := New[struct{}, string]("test.backend", func(context.Context, struct{}) (string, error) {
		return "ok", nil
	})
	err := builder.ApplyResilience(ResilienceConfig{
		CircuitBreakerBackend: &CircuitBreakerBackendConfig{
			Backend: backend, Key: "shared",
			Config: CircuitBreakerConfig{FailureThreshold: 2, ResetTimeout: time.Second},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, err := builder.Build().Do(t.Context(), struct{}{}); err != nil || got != "ok" {
		t.Fatalf("got = %q, err = %v", got, err)
	}
	if len(backend.outcomes) != 1 {
		t.Fatalf("outcomes = %#v", backend.outcomes)
	}
}

func TestCircuitBreakerWithBackendPreservesPermanentHandlerErrorWhenCompleteFails(t *testing.T) {
	updateErr := errors.New("state store down")
	backend := &recordingBreakerBackend{allowed: true, permit: 1, completeErr: updateErr}
	handlerErr := xerr.BadRequest("invalid request")
	act := New[struct{}, string]("test.backend", func(context.Context, struct{}) (string, error) {
		return "", handlerErr
	}).Use(CircuitBreakerWithBackend[struct{}, string](backend, "shared", CircuitBreakerConfig{})).Build()
	if _, err := act.Do(t.Context(), struct{}{}); !errors.Is(err, handlerErr) {
		t.Fatalf("handler error = %v, want original %v", err, handlerErr)
	}
	if xerr.KindFrom(handlerErr) != xerr.KindBadRequest || !xerr.IsPermanent(handlerErr) || xerr.IsTransient(handlerErr) {
		t.Fatalf("handler error classification changed: %v", handlerErr)
	}
	if len(backend.outcomes) != 1 || !errors.Is(backend.outcomes[0].Err, handlerErr) {
		t.Fatalf("outcomes = %#v", backend.outcomes)
	}
}

func TestCircuitBreakerWithBackendPanicOutcome(t *testing.T) {
	for _, test := range []struct {
		name   string
		cancel context.CancelFunc
	}{
		{name: "normal"},
		{name: "canceled context", cancel: func() {}},
	} {
		t.Run(test.name, func(t *testing.T) {
			backend := &recordingBreakerBackend{allowed: true, permit: 1}
			act := New[struct{}, string]("test.backend", func(context.Context, struct{}) (string, error) {
				panic("boom")
			}).Use(CircuitBreakerWithBackend[struct{}, string](backend, "shared", CircuitBreakerConfig{})).Build()
			ctx := t.Context()
			var cancel context.CancelFunc
			if test.cancel != nil {
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			_, err := act.Do(ctx, struct{}{})
			if xerr.KindFrom(err) != xerr.KindInternal {
				t.Fatalf("panic action error = %v, want Internal", err)
			}
			if len(backend.outcomes) != 1 {
				t.Fatalf("outcomes = %#v", backend.outcomes)
			}
			outcome := backend.outcomes[0]
			if xerr.KindFrom(outcome.Err) != xerr.KindInternal || outcome.Canceled {
				t.Fatalf("panic outcome = %#v", outcome)
			}
		})
	}
}

func TestCircuitBreakerRegistryBackendHalfOpenLifecycle(t *testing.T) {
	registry := NewCircuitBreakerRegistry()
	cfg := CircuitBreakerConfig{FailureThreshold: 1, ResetTimeout: 20 * time.Millisecond}
	var mode atomic.Int32
	probeEntered := make(chan struct{})
	probeRelease := make(chan struct{})
	var calls atomic.Int32
	handler := func(ctx context.Context, _ struct{}) (string, error) {
		calls.Add(1)
		switch mode.Load() {
		case 0:
			return "", xerr.Unavailable("down")
		case 1:
			close(probeEntered)
			<-probeRelease
			return "ok", nil
		default:
			return "", ctx.Err()
		}
	}
	act := New[struct{}, string]("test.backend", handler).
		Use(CircuitBreakerWithBackend[struct{}, string](registry, "shared", cfg)).Build()
	if _, err := act.Do(t.Context(), struct{}{}); xerr.KindFrom(err) != xerr.KindUnavailable {
		t.Fatalf("first failure = %v, want Unavailable", err)
	}
	time.Sleep(30 * time.Millisecond)
	mode.Store(1)
	probeDone := make(chan error, 1)
	go func() { _, err := act.Do(t.Context(), struct{}{}); probeDone <- err }()
	select {
	case <-probeEntered:
	case <-time.After(time.Second):
		t.Fatal("half-open probe did not enter handler")
	}
	if _, err := act.Do(t.Context(), struct{}{}); xerr.KindFrom(err) != xerr.KindCircuitBreaker {
		t.Fatalf("concurrent half-open call = %v, want CircuitBreaker", err)
	}
	close(probeRelease)
	if err := <-probeDone; err != nil {
		t.Fatalf("probe failed: %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("handler calls = %d, want 2", got)
	}
}

func TestCircuitBreakerWithBackendValidatesConfiguration(t *testing.T) {
	var typedNil *CircuitBreakerRegistry
	tests := []struct {
		name    string
		backend CircuitBreakerBackend
		key     string
		config  CircuitBreakerConfig
	}{
		{name: "nil backend", key: "shared"},
		{name: "typed nil backend", backend: typedNil, key: "shared"},
		{name: "empty key", backend: NewCircuitBreakerRegistry(), key: ""},
		{name: "padded key", backend: NewCircuitBreakerRegistry(), key: " shared "},
		{name: "invalid config", backend: NewCircuitBreakerRegistry(), key: "shared", config: CircuitBreakerConfig{FailureThreshold: -1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			act := New[struct{}, string]("test.backend", func(context.Context, struct{}) (string, error) {
				t.Fatal("handler called for invalid breaker configuration")
				return "", nil
			}).Use(CircuitBreakerWithBackend[struct{}, string](test.backend, test.key, test.config)).Build()
			if _, err := act.Do(t.Context(), struct{}{}); xerr.KindFrom(err) != xerr.KindValidation {
				t.Fatalf("validation error = %v, want Validation", err)
			}
		})
	}
}

func TestResilienceConfigRejectsConflictingBreakerModes(t *testing.T) {
	state, err := NewCircuitBreakerState("shared", CircuitBreakerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	backend := &recordingBreakerBackend{allowed: true, permit: 1}
	tests := []struct {
		name string
		cfg  ResilienceConfig
	}{
		{name: "state and backend", cfg: ResilienceConfig{
			CircuitBreaker: state,
			CircuitBreakerBackend: &CircuitBreakerBackendConfig{
				Backend: backend, Key: "shared",
			},
		}},
		{name: "backend and adaptive", cfg: ResilienceConfig{
			CircuitBreakerBackend: &CircuitBreakerBackendConfig{
				Backend: backend, Key: "shared",
			},
			Adaptive: &AdaptiveConfig{},
		}},
		{name: "backend nil", cfg: ResilienceConfig{
			CircuitBreakerBackend: &CircuitBreakerBackendConfig{Key: "shared"},
		}},
		{name: "backend key empty", cfg: ResilienceConfig{
			CircuitBreakerBackend: &CircuitBreakerBackendConfig{Backend: backend},
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			builder := New[struct{}, string]("test.backend", func(context.Context, struct{}) (string, error) {
				return "ok", nil
			})
			if err := builder.ApplyResilience(test.cfg); xerr.KindFrom(err) != xerr.KindValidation {
				t.Fatalf("validation error = %v, want Validation", err)
			}
		})
	}
}

func TestCircuitBreakerRegistryBackendErrorsAndPermitScope(t *testing.T) {
	cfg := CircuitBreakerConfig{FailureThreshold: 2, ResetTimeout: time.Hour}
	registry := NewCircuitBreakerRegistry()
	permit, allowed, err := registry.Acquire(t.Context(), "a", cfg)
	if err != nil || !allowed || permit == nil {
		t.Fatalf("Acquire() = (%#v, %v, %v)", permit, allowed, err)
	}
	if _, _, err := registry.Acquire(t.Context(), "a", CircuitBreakerConfig{FailureThreshold: 3, ResetTimeout: time.Hour}); xerr.KindFrom(err) != xerr.KindConflict {
		t.Fatalf("config mismatch error = %v, want Conflict", err)
	}
	if err := registry.Complete(t.Context(), "missing", permit, CircuitBreakerOutcome{}); xerr.KindFrom(err) != xerr.KindValidation {
		t.Fatalf("unregistered completion error = %v, want Validation", err)
	}
	if _, _, err := registry.Acquire(t.Context(), "b", cfg); err != nil {
		t.Fatal(err)
	}
	if err := registry.Complete(t.Context(), "b", permit, CircuitBreakerOutcome{}); xerr.KindFrom(err) != xerr.KindValidation {
		t.Fatalf("cross-key permit error = %v, want Validation", err)
	}
	if err := registry.Complete(t.Context(), "a", "foreign", CircuitBreakerOutcome{}); xerr.KindFrom(err) != xerr.KindValidation {
		t.Fatalf("foreign permit error = %v, want Validation", err)
	}
	foreignRegistry := NewCircuitBreakerRegistry()
	foreignPermit, _, err := foreignRegistry.Acquire(t.Context(), "a", cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.Complete(t.Context(), "a", foreignPermit, CircuitBreakerOutcome{}); xerr.KindFrom(err) != xerr.KindValidation {
		t.Fatalf("foreign registry permit error = %v, want Validation", err)
	}
}

func TestCircuitBreakerRegistryBackendConcurrentUse(t *testing.T) {
	registry := NewCircuitBreakerRegistry()
	cfg := CircuitBreakerConfig{FailureThreshold: 1_000, ResetTimeout: time.Hour}
	act := New[struct{}, string]("test.backend", func(context.Context, struct{}) (string, error) {
		return "ok", nil
	}).Use(CircuitBreakerWithBackend[struct{}, string](registry, "shared", cfg)).Build()
	var wait sync.WaitGroup
	var failures atomic.Int32
	for range 64 {
		wait.Go(func() {
			if _, err := act.Do(t.Context(), struct{}{}); err != nil {
				failures.Add(1)
			}
		})
	}
	wait.Wait()
	if failures.Load() != 0 {
		t.Fatalf("concurrent failures = %d", failures.Load())
	}
}

func TestApplyResilienceBackendWrapsRetryAndSitsInsideConcurrency(t *testing.T) {
	backend := &recordingBreakerBackend{allowed: true, permit: 1}
	var calls atomic.Int32
	builder := New[struct{}, string]("test.backend", func(context.Context, struct{}) (string, error) {
		calls.Add(1)
		return "", xerr.Unavailable("down")
	})
	if err := builder.ApplyResilience(ResilienceConfig{
		MaxRetries: 1,
		Backoff: func(int) time.Duration {
			return 0
		},
		CircuitBreakerBackend: &CircuitBreakerBackendConfig{
			Backend: backend, Key: "shared", Config: CircuitBreakerConfig{},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := builder.Build().Do(t.Context(), struct{}{}); xerr.KindFrom(err) != xerr.KindUnavailable {
		t.Fatalf("retry result = %v, want Unavailable", err)
	}
	if calls.Load() != 2 {
		t.Fatalf("handler calls = %d, want 2 retry attempts", calls.Load())
	}
	if backend.acquires != 1 || len(backend.outcomes) != 1 {
		t.Fatalf("breaker acquired %d times, outcomes %#v; want one outer call", backend.acquires, backend.outcomes)
	}
}

func TestApplyResilienceConcurrencyRejectsBeforeBackendAcquire(t *testing.T) {
	backend := &recordingBreakerBackend{allowed: true, permit: 1}
	entered := make(chan struct{})
	release := make(chan struct{})
	builder := New[struct{}, string]("test.backend", func(context.Context, struct{}) (string, error) {
		close(entered)
		<-release
		return "ok", nil
	})
	if err := builder.ApplyResilience(ResilienceConfig{
		MaxConcurrent: 1,
		CircuitBreakerBackend: &CircuitBreakerBackendConfig{
			Backend: backend, Key: "shared",
		},
	}); err != nil {
		t.Fatal(err)
	}
	act := builder.Build()
	done := make(chan error, 1)
	go func() { _, err := act.Do(t.Context(), struct{}{}); done <- err }()
	<-entered
	if _, err := act.Do(t.Context(), struct{}{}); !errors.Is(err, ErrConcurrencyLimit) {
		t.Fatalf("concurrent rejection = %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if backend.acquires != 1 {
		t.Fatalf("backend acquired %d times, want 1 because concurrency is outermost", backend.acquires)
	}
}

func TestApplyResilienceBackendSeesTimeoutInsideBreaker(t *testing.T) {
	backend := &recordingBreakerBackend{allowed: true, permit: 1}
	builder := New[struct{}, string]("test.backend", func(ctx context.Context, _ struct{}) (string, error) {
		<-ctx.Done()
		return "", xerr.Timeout("handler timed out")
	})
	if err := builder.ApplyResilience(ResilienceConfig{
		Timeout: 5 * time.Millisecond,
		CircuitBreakerBackend: &CircuitBreakerBackendConfig{
			Backend: backend, Key: "shared",
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := builder.Build().Do(t.Context(), struct{}{}); xerr.KindFrom(err) != xerr.KindTimeout {
		t.Fatalf("timeout call error = %v, want Timeout", err)
	}
	if backend.acquires != 1 || len(backend.outcomes) != 1 || xerr.KindFrom(backend.outcomes[0].Err) != xerr.KindTimeout {
		t.Fatalf("backend state = acquires %d outcomes %#v", backend.acquires, backend.outcomes)
	}
}
