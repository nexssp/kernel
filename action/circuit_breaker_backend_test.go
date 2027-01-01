// Copyright 2018-2026 Marcin Polak. All rights reserved.
// Use of this source code is governed by an Apache-2.0 license
// that can be found in the LICENSE file.

package action

import (
	"context"
	"errors"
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
	ctx, cancel := context.WithCancel(context.Background())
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
	for i := 0; i < 2; i++ {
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
	if _, err := act.Do(t.Context(), struct{}{}); err == nil || !errors.Is(err, updateErr) {
		t.Fatalf("state update error = %v", err)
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
