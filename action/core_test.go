package action_test

import (
	"context"
	"strings"
	"testing"

	"github.com/nexssp/kernel/action"
)

func TestBuiltActionNilReceiverIsSafe(t *testing.T) {
	var nilAction *action.BuiltAction[int, int]
	if nilAction.GetMeta() != nil {
		t.Fatal("GetMeta on nil action must return nil")
	}
	if nilAction.Describe() != nil {
		t.Fatal("Describe on nil action must return nil")
	}
	if nilAction.GetBindings() != nil {
		t.Fatal("GetBindings on nil action must return nil")
	}
	if nilAction.GetAnyHooks() != nil {
		t.Fatal("GetAnyHooks on nil action must return nil")
	}
	if nilAction.String() != "" {
		t.Fatal("String on nil action must return empty")
	}
	if nilAction.History() != nil {
		t.Fatal("History on nil action must return nil")
	}
	nilAction.AddAnyHook(action.AnyHook{})
	if _, err := nilAction.Do(context.Background(), 1); err == nil {
		t.Fatal("Do on nil action must return an error")
	}
	if _, err := nilAction.DoAny(context.Background(), 1); err == nil {
		t.Fatal("DoAny on nil action must return an error")
	}
}

func TestBuilderNilValidateConfigIsError(t *testing.T) {
	var nilBuilder *action.Builder[int, int]
	if err := nilBuilder.ValidateConfig(); err == nil {
		t.Fatal("ValidateConfig on nil builder must return an error")
	}
}

func TestIdempotencyMiddlewareDisabledDoesNotAllocate(t *testing.T) {
	middleware := action.IdempotencyMiddleware[int, int](nil, action.IdempotencyConfig{})
	allocs := testing.AllocsPerRun(100, func() {
		wrapped := middleware(func(_ context.Context, req int) (int, error) { return req, nil })
		if res, err := wrapped(context.Background(), 1); err != nil || res != 1 {
			t.Fatalf("disabled middleware changed result: res=%d err=%v", res, err)
		}
	})
	if allocs != 0 {
		t.Fatalf("disabled IdempotencyMiddleware allocated %v objects per run", allocs)
	}
}

func TestIdempotencyMiddlewareReportsNegativeMaxConcurrentFlights(t *testing.T) {
	middleware := action.IdempotencyMiddleware[int, int](nil, action.IdempotencyConfig{
		Enabled:              true,
		MaxConcurrentFlights: -5,
	})
	wrapped := middleware(func(_ context.Context, req int) (int, error) { return req, nil })
	_, err := wrapped(context.Background(), 1)
	if err == nil || !strings.Contains(err.Error(), "got -5") {
		t.Fatalf("expected negative MaxConcurrentFlights error with value, got %v", err)
	}
}
