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

type reportingBreakerBackend struct {
	mu          sync.Mutex
	allowed     bool
	permit      CircuitBreakerPermit
	completion  CircuitBreakerCompletion
	completeErr error
	keys        []string
	outcomes    []CircuitBreakerOutcome
}

func (b *reportingBreakerBackend) Acquire(_ context.Context, key string, _ CircuitBreakerConfig) (CircuitBreakerPermit, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.keys = append(b.keys, key)
	return b.permit, b.allowed, nil
}

func (b *reportingBreakerBackend) Complete(ctx context.Context, key string, permit CircuitBreakerPermit, outcome CircuitBreakerOutcome) error {
	_, err := b.CompleteWithResult(ctx, key, permit, outcome)
	return err
}

func (b *reportingBreakerBackend) CompleteWithResult(_ context.Context, _ string, _ CircuitBreakerPermit, outcome CircuitBreakerOutcome) (CircuitBreakerCompletion, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.outcomes = append(b.outcomes, outcome)
	return b.completion, b.completeErr
}

func (b *reportingBreakerBackend) recordedKeys() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.keys...)
}

func (b *reportingBreakerBackend) recordedOutcomes() []CircuitBreakerOutcome {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]CircuitBreakerOutcome(nil), b.outcomes...)
}

func TestAdaptiveWithBackendScalesLocalTimeoutFromReport(t *testing.T) {
	backend := &reportingBreakerBackend{
		allowed: true, permit: 1,
		completion: CircuitBreakerCompletion{Opened: true, Failures: 20},
	}
	var timeouts []time.Duration
	act := New[struct{}, string]("test.adaptive", func(ctx context.Context, _ struct{}) (string, error) {
		deadline, ok := ctx.Deadline()
		if !ok {
			return "", errors.New("missing adaptive deadline")
		}
		timeouts = append(timeouts, time.Until(deadline))
		return "", xerr.Unavailable("down")
	}).Use(AdaptiveWithBackend[struct{}, string](backend, "shared", AdaptiveConfig{
		FailureThreshold: 1, ResetTimeout: time.Second, InitialTimeout: 100 * time.Millisecond,
	})).Build()
	for range 2 {
		if _, err := act.Do(t.Context(), struct{}{}); xerr.KindFrom(err) != xerr.KindUnavailable {
			t.Fatalf("call error = %v, want Unavailable", err)
		}
	}
	if len(timeouts) != 2 || timeouts[1] <= timeouts[0]+100*time.Millisecond {
		t.Fatalf("timeouts = %v, want second call scaled from reported failures", timeouts)
	}
}

func TestAdaptiveWithBackendCompleteErrorLeavesTimeoutUnchanged(t *testing.T) {
	updateErr := errors.New("state store down")
	backend := &reportingBreakerBackend{
		allowed: true, permit: 1,
		completion:  CircuitBreakerCompletion{Opened: true, Failures: 20},
		completeErr: updateErr,
	}
	var timeouts []time.Duration
	act := New[struct{}, string]("test.adaptive", func(ctx context.Context, _ struct{}) (string, error) {
		deadline, _ := ctx.Deadline()
		timeouts = append(timeouts, time.Until(deadline))
		return "ok", nil
	}).Use(AdaptiveWithBackend[struct{}, string](backend, "shared", AdaptiveConfig{
		FailureThreshold: 1, ResetTimeout: time.Second, InitialTimeout: 100 * time.Millisecond,
	})).Build()
	for range 2 {
		_, err := act.Do(t.Context(), struct{}{})
		if xerr.KindFrom(err) != xerr.KindInternal || xerr.IsTransient(err) {
			t.Fatalf("complete failure error = %v, want non-transient Internal", err)
		}
	}
	if len(timeouts) != 2 || timeouts[1] > 150*time.Millisecond {
		t.Fatalf("timeouts = %v, want unchanged initial timeout after Complete error", timeouts)
	}
	if len(backend.recordedOutcomes()) != 2 {
		t.Fatalf("outcomes = %#v", backend.recordedOutcomes())
	}
}

func TestAdaptiveWithBackendCompleteErrorPreservesHandlerError(t *testing.T) {
	updateErr := errors.New("state store down")
	backend := &reportingBreakerBackend{
		allowed: true, permit: 1, completeErr: updateErr,
	}
	handlerErr := xerr.BadRequest("invalid input")
	act := New[struct{}, string]("test.adaptive", func(context.Context, struct{}) (string, error) {
		return "", handlerErr
	}).Use(AdaptiveWithBackend[struct{}, string](backend, "shared", AdaptiveConfig{})).Build()
	if _, err := act.Do(t.Context(), struct{}{}); !errors.Is(err, handlerErr) || xerr.KindFrom(err) != xerr.KindBadRequest {
		t.Fatalf("handler error = %v, want original BadRequest", err)
	}
}

func TestAdaptiveWithBackendPreservesShorterCallerDeadline(t *testing.T) {
	backend := &reportingBreakerBackend{allowed: true, permit: 1}
	act := New[struct{}, string]("test.adaptive", func(ctx context.Context, _ struct{}) (string, error) {
		deadline, ok := ctx.Deadline()
		if !ok {
			return "", errors.New("missing caller deadline")
		}
		if remaining := time.Until(deadline); remaining > 200*time.Millisecond {
			return "", errors.New("adaptive timeout replaced shorter caller deadline")
		}
		return "ok", nil
	}).Use(AdaptiveWithBackend[struct{}, string](backend, "shared", AdaptiveConfig{
		InitialTimeout: 3 * time.Second,
	})).Build()
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	if got, err := act.Do(ctx, struct{}{}); err != nil || got != "ok" {
		t.Fatalf("got = %q, err = %v", got, err)
	}
}

func TestAdaptiveWithBackendValidatesConfiguration(t *testing.T) {
	var typedNil *CircuitBreakerRegistry
	tests := []struct {
		name    string
		backend CircuitBreakerReportingBackend
		key     string
		cfg     AdaptiveConfig
	}{
		{name: "nil backend", key: "shared"},
		{name: "typed nil backend", backend: typedNil, key: "shared"},
		{name: "empty key", backend: NewCircuitBreakerRegistry()},
		{name: "padded key", backend: NewCircuitBreakerRegistry(), key: " shared "},
		{name: "invalid adaptive config", backend: NewCircuitBreakerRegistry(), key: "shared", cfg: AdaptiveConfig{InitialTimeout: -time.Second}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			act := New[struct{}, string]("test.adaptive", func(context.Context, struct{}) (string, error) {
				t.Fatal("handler called for invalid adaptive backend configuration")
				return "", nil
			}).Use(AdaptiveWithBackend[struct{}, string](test.backend, test.key, test.cfg)).Build()
			if _, err := act.Do(t.Context(), struct{}{}); xerr.KindFrom(err) != xerr.KindValidation {
				t.Fatalf("validation error = %v, want Validation", err)
			}
		})
	}
}

func TestRegistryReportingCompletionSemantics(t *testing.T) {
	cfg := CircuitBreakerConfig{FailureThreshold: 1, ResetTimeout: time.Hour}
	registry := NewCircuitBreakerRegistry()
	permit, allowed, err := registry.Acquire(t.Context(), "shared", cfg)
	if err != nil || !allowed {
		t.Fatalf("Acquire() = (%#v, %v, %v)", permit, allowed, err)
	}
	completion, err := registry.CompleteWithResult(t.Context(), "shared", permit, CircuitBreakerOutcome{})
	if err != nil || !completion.Closed || completion.Opened || completion.Failures != 0 {
		t.Fatalf("success completion = %#v, err = %v", completion, err)
	}
	permit, allowed, err = registry.Acquire(t.Context(), "shared", cfg)
	if err != nil || !allowed {
		t.Fatalf("second Acquire() = (%#v, %v, %v)", permit, allowed, err)
	}
	completion, err = registry.CompleteWithResult(t.Context(), "shared", permit, CircuitBreakerOutcome{
		Err: xerr.Unavailable("down"),
	})
	if err != nil || !completion.Opened || completion.Failures != 1 {
		t.Fatalf("failure completion = %#v, err = %v", completion, err)
	}
}

func TestSmartResilienceWithBackendRetriesTransientInsideBreaker(t *testing.T) {
	backend := &reportingBreakerBackend{allowed: true, permit: 1, completion: CircuitBreakerCompletion{Closed: true}}
	var calls atomic.Int32
	act := New[struct{}, string]("test.smart", func(context.Context, struct{}) (string, error) {
		calls.Add(1)
		return "", xerr.Unavailable("provider down")
	}).UseWithDispatcher(SmartResilienceWithBackend[struct{}, string](backend, "shared")).Build()
	if _, err := act.Do(t.Context(), struct{}{}); xerr.KindFrom(err) != xerr.KindUnavailable {
		t.Fatalf("smart transient error = %v, want Unavailable", err)
	}
	if calls.Load() != 4 {
		t.Fatalf("handler calls = %d, want initial attempt plus three retries", calls.Load())
	}
	if keys := backend.recordedKeys(); len(keys) != 1 || keys[0] != "shared" {
		t.Fatalf("breaker acquired keys = %v, want one outer shared key", keys)
	}
	if outcomes := backend.recordedOutcomes(); len(outcomes) != 1 || xerr.KindFrom(outcomes[0].Err) != xerr.KindUnavailable {
		t.Fatalf("breaker outcomes = %#v, want one final transient outcome", outcomes)
	}
}

func TestSmartResilienceWithBackendDoesNotRetryPermanentError(t *testing.T) {
	backend := &reportingBreakerBackend{allowed: true, permit: 1}
	var calls atomic.Int32
	handlerErr := xerr.BadRequest("invalid request")
	act := New[struct{}, string]("test.smart", func(context.Context, struct{}) (string, error) {
		calls.Add(1)
		return "", handlerErr
	}).UseWithDispatcher(SmartResilienceWithBackend[struct{}, string](backend, "shared")).Build()
	if _, err := act.Do(t.Context(), struct{}{}); !errors.Is(err, handlerErr) || xerr.KindFrom(err) != xerr.KindBadRequest {
		t.Fatalf("smart permanent error = %v, want original BadRequest", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("handler calls = %d, want 1 for permanent error", calls.Load())
	}
	if outcomes := backend.recordedOutcomes(); len(outcomes) != 1 || xerr.KindFrom(outcomes[0].Err) != xerr.KindBadRequest {
		t.Fatalf("breaker outcomes = %#v", outcomes)
	}
}

func TestInferredResilientWithBackendCapturesNameAtRegistration(t *testing.T) {
	backend := &reportingBreakerBackend{allowed: true, permit: 1}
	act := New[struct{}, string]("first.name", func(context.Context, struct{}) (string, error) {
		return "ok", nil
	}).InferredResilientWithBackend(backend).Name("renamed").Build()
	if got, err := act.Do(t.Context(), struct{}{}); err != nil || got != "ok" {
		t.Fatalf("got = %q, err = %v", got, err)
	}
	if keys := backend.recordedKeys(); len(keys) != 1 || keys[0] != "first.name" {
		t.Fatalf("breaker keys = %v, want registration-time name first.name", keys)
	}
}
