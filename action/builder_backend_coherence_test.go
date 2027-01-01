// Copyright 2018-2026 Marcin Polak. All rights reserved.
// Use of this source code is governed by an Apache-2.0 license
// that can be found in the LICENSE file.

package action_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nexssp/kernel/action"
	"github.com/nexssp/kernel/xctx"
	"github.com/nexssp/kernel/xerr"
)

func TestRateLimitDistributed_NilLimiterIsConfigError(t *testing.T) {
	t.Parallel()
	var runs atomic.Int32
	builder := action.New("ratelimit.nil", func(_ context.Context, req string) (string, error) {
		runs.Add(1)
		return req, nil
	}).RateLimitDistributed(nil, nil)

	if err := builder.ValidateConfig(); err == nil {
		t.Fatal("expected ValidateConfig error for nil limiter")
	} else if kind := xerr.KindFrom(err); kind != xerr.KindValidation {
		t.Fatalf("ValidateConfig kind=%v, want KindValidation (err=%v)", kind, err)
	}
	if _, err := builder.Build().Do(t.Context(), "x"); err == nil {
		t.Fatal("expected Do config error for nil limiter (must not fail open)")
	} else if kind := xerr.KindFrom(err); kind != xerr.KindValidation {
		t.Fatalf("Do kind=%v, want KindValidation (err=%v)", kind, err)
	}
	if got := runs.Load(); got != 0 {
		t.Fatalf("handler runs=%d, want 0", got)
	}
}

type stubRateLimiter struct{ allowed atomic.Bool }

func (s *stubRateLimiter) Allow(_ context.Context, _ string) (bool, error) {
	return s.allowed.Load(), nil
}

func TestRateLimitDistributed_NonNilLimiterAllowsAndRejects(t *testing.T) {
	t.Parallel()
	limiter := &stubRateLimiter{}
	limiter.allowed.Store(true)
	act := action.New("ratelimit.distributed", func(_ context.Context, req string) (string, error) {
		return req, nil
	}).RateLimitDistributed(limiter, nil).Build()

	if _, err := act.Do(t.Context(), "x"); err != nil {
		t.Fatalf("allowed call failed: %v", err)
	}
	limiter.allowed.Store(false)
	if _, err := act.Do(t.Context(), "x"); err == nil {
		t.Fatal("expected rejection when limiter returns false")
	} else if kind := xerr.KindFrom(err); kind != xerr.KindTooManyRequests {
		t.Fatalf("rejected call kind=%v, want KindTooManyRequests (err=%v)", kind, err)
	}
}

func TestIdempotentWithStore_ExplicitStoreReplays(t *testing.T) {
	t.Parallel()
	store := action.NewMemoryIdempotencyStore(time.Hour)
	var runs atomic.Int32
	act := action.New("idem.explicitstore", func(_ context.Context, req string) (string, error) {
		runs.Add(1)
		return req + "!", nil
	}).IdempotentWithStore(store).Build()

	ctx := xctx.WithIdempotencyKey(t.Context(), "explicit-key")
	res1, err := act.Do(ctx, "pay")
	if err != nil {
		t.Fatal(err)
	}
	res2, err := act.Do(ctx, "pay")
	if err != nil {
		t.Fatal(err)
	}
	if res1 != "pay!" || res2 != "pay!" {
		t.Fatalf("res1=%q res2=%q, want pay!/pay!", res1, res2)
	}
	if got := runs.Load(); got != 1 {
		t.Fatalf("handler runs=%d, want 1 (second call replayed from explicit store)", got)
	}
}

func TestIdempotentConfig_SharedStoreAndNamespaceAcrossActions(t *testing.T) {
	t.Parallel()
	// The point of an explicit store: separately configured actions (e.g.
	// two replicas, or two builders) sharing one store and namespace
	// coordinate through it — the per-builder default store cannot do
	// this because each builder gets its own isolated store. Keys are
	// namespaced per action by default, so both actions pin the same
	// namespace here.
	store := action.NewMemoryIdempotencyStore(time.Hour)
	var runsA, runsB atomic.Int32
	actA := action.New("idem.shared.a", func(_ context.Context, req string) (string, error) {
		runsA.Add(1)
		return req, nil
	}).IdempotentWithConfig(action.IdempotencyConfig{Store: store, Namespace: "shared.ns"}).Build()
	actB := action.New("idem.shared.b", func(_ context.Context, req string) (string, error) {
		runsB.Add(1)
		return req, nil
	}).IdempotentWithConfig(action.IdempotencyConfig{Store: store, Namespace: "shared.ns"}).Build()

	ctx := xctx.WithIdempotencyKey(t.Context(), "shared-key")
	if _, err := actA.Do(ctx, "x"); err != nil {
		t.Fatal(err)
	}
	if _, err := actB.Do(ctx, "x"); err != nil {
		t.Fatal(err)
	}
	if runsA.Load() != 1 || runsB.Load() != 0 {
		t.Fatalf("runsA=%d runsB=%d, want 1/0 (shared store dedupes across actions)",
			runsA.Load(), runsB.Load())
	}
}

func TestIdempotentWithStore_NilStoreIsConfigError(t *testing.T) {
	t.Parallel()
	var runs atomic.Int32
	builder := action.New("idem.nilstore", func(_ context.Context, req string) (string, error) {
		runs.Add(1)
		return req, nil
	}).IdempotentWithStore(nil)

	if err := builder.ValidateConfig(); err == nil {
		t.Fatal("expected ValidateConfig error for nil store")
	} else if kind := xerr.KindFrom(err); kind != xerr.KindValidation {
		t.Fatalf("ValidateConfig kind=%v, want KindValidation (err=%v)", kind, err)
	}
	ctx := xctx.WithIdempotencyKey(t.Context(), "k")
	if _, err := builder.Build().Do(ctx, "x"); err == nil {
		t.Fatal("expected Do config error for nil store")
	} else if kind := xerr.KindFrom(err); kind != xerr.KindValidation {
		t.Fatalf("Do kind=%v, want KindValidation (err=%v)", kind, err)
	}
	if got := runs.Load(); got != 0 {
		t.Fatalf("handler runs=%d, want 0", got)
	}
}
