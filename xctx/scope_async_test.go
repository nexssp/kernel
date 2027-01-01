package xctx_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/nexssp/kernel/xctx"
)

func TestCloneForAsync(t *testing.T) {
	t.Parallel()

	parentCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ctx, scope, release := xctx.NewScope(parentCtx)
	scope.UserID = "usr_async"
	scope.Roles = []string{"admin"}

	asyncCtx := xctx.CloneForAsync(ctx)
	release() // Release parent scope back to pool immediately

	// Cancel parent AFTER clone
	cancel()

	if ctx.Err() == nil {
		t.Fatal("expected parent context to be canceled after cancel()")
	}

	if asyncCtx.Err() != nil {
		t.Fatalf("expected async context to remain uncancelled, got %v", asyncCtx.Err())
	}

	if got := xctx.UserIDFrom(asyncCtx); got != "usr_async" {
		t.Fatalf("expected cloned scope to retain UserID, got %q", got)
	}
}

func TestCloneForAsync_AddTraceWorks(t *testing.T) {
	t.Parallel()

	ctx, parentScope, release := xctx.NewScope(context.Background())
	defer release()

	asyncCtx := xctx.CloneForAsync(ctx)
	asyncScope := xctx.ScopeFrom(asyncCtx)
	if asyncScope == nil {
		t.Fatal("CloneForAsync did not install a scope")
	}

	xctx.AddTrace(asyncCtx, "bg-1")
	xctx.AddTrace(asyncCtx, "bg-2")

	if got := len(asyncScope.TraceEvents); got != 2 {
		t.Fatalf("AddTrace on clone dropped events: got %d, want 2", got)
	}
	if asyncScope.TraceEvents[0] != "bg-1" || asyncScope.TraceEvents[1] != "bg-2" {
		t.Fatalf("trace order/content wrong: %v", asyncScope.TraceEvents)
	}

	// Writes must not leak back into the parent scope.
	if got := len(parentScope.TraceEvents); got != 0 {
		t.Fatalf("AddTrace on clone leaked into parent: got %d", got)
	}
}

type cloneTestKey struct{}

func TestWithIdempotencyKeyClonedPreservesEverythingButKey(t *testing.T) {
	t.Parallel()

	parentCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx, scope, release := xctx.NewScope(parentCtx)
	defer release()
	scope.RequestID = "req-1"
	scope.UserID = "usr-1"
	scope.TenantID = "tenant-1"
	scope.Role = "admin"
	scope.Roles = []string{"admin", "ops"}
	scope.Permissions = []string{"read"}
	scope.Features = []string{"beta"}
	scope.TraceID = "trace-1"
	scope.SpanID = "span-1"
	scope.Endpoint = "POST /x"
	scope.ClientIP = "127.0.0.1"
	scope.IdempotencyKey = "orig-key"
	xctx.AddTrace(ctx, "before-1")
	xctx.AddTrace(ctx, "before-2")
	ctx = context.WithValue(ctx, cloneTestKey{}, "value-1")

	cloned := xctx.WithIdempotencyKeyCloned(ctx, "scoped-key")

	if got := xctx.IdempotencyKeyFrom(cloned); got != "scoped-key" {
		t.Fatalf("cloned idempotency key = %q, want scoped-key", got)
	}
	if got := xctx.IdempotencyKeyFrom(ctx); got != "orig-key" {
		t.Fatalf("caller idempotency key mutated: got %q, want orig-key", got)
	}
	if got := xctx.UserIDFrom(cloned); got != "usr-1" {
		t.Fatalf("cloned UserID = %q, want usr-1", got)
	}
	if got := xctx.TenantIDFrom(cloned); got != "tenant-1" {
		t.Fatalf("cloned TenantID = %q, want tenant-1", got)
	}
	if got := xctx.RequestIDFrom(cloned); got != "req-1" {
		t.Fatalf("cloned RequestID = %q, want req-1", got)
	}
	if got := xctx.TraceIDFrom(cloned); got != "trace-1" {
		t.Fatalf("cloned TraceID = %q, want trace-1", got)
	}
	if got := xctx.SpanIDFrom(cloned); got != "span-1" {
		t.Fatalf("cloned SpanID = %q, want span-1", got)
	}
	if got := xctx.EndpointFrom(cloned); got != "POST /x" {
		t.Fatalf("cloned Endpoint = %q, want POST /x", got)
	}
	if got := xctx.ClientIPFrom(cloned); got != "127.0.0.1" {
		t.Fatalf("cloned ClientIP = %q, want 127.0.0.1", got)
	}
	// Role is mirrored from Roles[0] by the accessors; there is no
	// RoleFrom accessor, so verify the first role carries over.
	if got := xctx.RolesFrom(cloned); len(got) != 2 || got[0] != "admin" || got[1] != "ops" {
		t.Fatalf("cloned Roles = %v, want [admin ops]", got)
	}
	if got := xctx.PermissionsFrom(cloned); len(got) != 1 || got[0] != "read" {
		t.Fatalf("cloned Permissions = %v, want [read]", got)
	}
	if got := xctx.FeaturesFrom(cloned); len(got) != 1 || got[0] != "beta" {
		t.Fatalf("cloned Features = %v, want [beta]", got)
	}
	if v, _ := cloned.Value(cloneTestKey{}).(string); v != "value-1" {
		t.Fatalf("cloned context value = %q, want value-1", v)
	}
	// Cancellation is preserved (unlike CloneForAsync): canceling the
	// parent must cancel the clone.
	cancel()
	if cloned.Err() == nil {
		t.Fatal("expected cloned context to be canceled with parent")
	}
	// Pre-call trace events are carried onto the clone in order.
	events := xctx.TraceEventsFrom(cloned)
	if len(events) != 2 || events[0] != "before-1" || events[1] != "before-2" {
		t.Fatalf("cloned trace events = %v, want [before-1 before-2]", events)
	}
	// The clone owns a deep copy: appends on either scope must not leak
	// into the other, and mutating the source slices after cloning must
	// not rewrite the clone's copies.
	xctx.AddTrace(cloned, "clone-only")
	xctx.AddTrace(ctx, "caller-only")
	scope.Roles[0] = "mutated"
	scope.Permissions[0] = "mutated"
	scope.Features[0] = "mutated"
	if got := xctx.TraceEventsFrom(ctx); len(got) != 3 || got[2] != "caller-only" {
		t.Fatalf("caller trace = %v, want [before-1 before-2 caller-only]", got)
	}
	if got := xctx.TraceEventsFrom(cloned); len(got) != 3 || got[2] != "clone-only" {
		t.Fatalf("cloned trace = %v, want [before-1 before-2 clone-only]", got)
	}
	if got := xctx.RolesFrom(cloned); len(got) == 0 || got[0] != "admin" {
		t.Fatalf("cloned Roles after source mutation = %v, want [admin ops]", got)
	}
	if got := xctx.PermissionsFrom(cloned); len(got) == 0 || got[0] != "read" {
		t.Fatalf("cloned Permissions after source mutation = %v, want [read]", got)
	}
	if got := xctx.FeaturesFrom(cloned); len(got) == 0 || got[0] != "beta" {
		t.Fatalf("cloned Features after source mutation = %v, want [beta]", got)
	}
}

func TestWithIdempotencyKeyClonedTraceIsolationAndMerge(t *testing.T) {
	t.Parallel()

	ctx, scope, release := xctx.NewScope(context.Background())
	defer release()
	xctx.AddTrace(ctx, "before")

	cloned := xctx.WithIdempotencyKeyCloned(ctx, "k")
	xctx.AddTrace(cloned, "inside-1")
	xctx.AddTrace(cloned, "inside-2")

	// Copy-on-clone: inner appends must not corrupt or leak into the
	// caller's trace before an explicit merge.
	if got := xctx.TraceEventsFrom(ctx); len(got) != 1 || got[0] != "before" {
		t.Fatalf("caller trace after inner appends = %v, want [before]", got)
	}
	// Caller-side appends after cloning must not leak into the clone.
	xctx.AddTrace(ctx, "caller-after")
	if got := xctx.TraceEventsFrom(cloned); len(got) != 3 {
		t.Fatalf("cloned trace len = %d, want 3 (before, inside-1, inside-2)", len(got))
	}
	_ = scope

	// Documented merge pattern: replay the new suffix onto the caller.
	merged := xctx.TraceEventsFrom(cloned)
	for _, event := range merged[1:] {
		xctx.AddTrace(ctx, event)
	}
	got := xctx.TraceEventsFrom(ctx)
	want := []string{"before", "caller-after", "inside-1", "inside-2"}
	if len(got) != len(want) {
		t.Fatalf("merged caller trace = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("merged caller trace = %v, want %v", got, want)
		}
	}
}

func TestWithIdempotencyKeyClonedNoScopeAndNil(t *testing.T) {
	t.Parallel()

	cloned := xctx.WithIdempotencyKeyCloned(context.Background(), "k1")
	if got := xctx.IdempotencyKeyFrom(cloned); got != "k1" {
		t.Fatalf("no-scope cloned key = %q, want k1", got)
	}
	if got := xctx.TraceEventsFrom(cloned); len(got) != 0 {
		t.Fatalf("no-scope cloned trace = %v, want empty", got)
	}
	//nolint:staticcheck // nil-ctx normalization is part of the contract under test.
	fromNil := xctx.WithIdempotencyKeyCloned(nil, "k2")
	if got := xctx.IdempotencyKeyFrom(fromNil); got != "k2" {
		t.Fatalf("nil-ctx cloned key = %q, want k2", got)
	}
	if got := xctx.TraceEventsFrom(context.Background()); got != nil {
		t.Fatalf("TraceEventsFrom without scope = %v, want nil", got)
	}
}

func TestWithIdempotencyKeyClonedConcurrentAddTrace(t *testing.T) {
	t.Parallel()

	ctx, _, release := xctx.NewScope(context.Background())
	defer release()
	for i := range 4 {
		xctx.AddTrace(ctx, fmt.Sprintf("seed-%d", i))
	}
	cloned := xctx.WithIdempotencyKeyCloned(ctx, "k")

	var workers sync.WaitGroup
	start := make(chan struct{})
	for w := range 4 {
		workers.Go(func() {
			<-start
			for i := range 16 {
				xctx.AddTrace(cloned, fmt.Sprintf("w%d-%d", w, i))
				xctx.AddTrace(ctx, fmt.Sprintf("c%d-%d", w, i))
				_ = xctx.TraceEventsFrom(cloned)
			}
		})
	}
	close(start)
	workers.Wait()

	if got := len(xctx.TraceEventsFrom(cloned)); got != 4+64 {
		t.Fatalf("cloned trace len = %d, want %d", got, 4+64)
	}
	if got := len(xctx.TraceEventsFrom(ctx)); got != 4+64 {
		t.Fatalf("caller trace len = %d, want %d", got, 4+64)
	}
}

func TestWithIdempotencyKeyClonedSaturatedTraceMerge(t *testing.T) {
	t.Parallel()

	ctx, _, release := xctx.NewScope(context.Background())
	defer release()
	// Saturate the caller ring before cloning: len stops growing at
	// MaxTraceEvents while the append count keeps increasing.
	for i := range xctx.MaxTraceEvents {
		xctx.AddTrace(ctx, fmt.Sprintf("seed-%d", i))
	}
	if got := len(xctx.TraceEventsFrom(ctx)); got != xctx.MaxTraceEvents {
		t.Fatalf("saturated caller trace len = %d, want %d", got, xctx.MaxTraceEvents)
	}
	preCallCount := xctx.TraceAppendCountFrom(ctx)
	if preCallCount != xctx.MaxTraceEvents {
		t.Fatalf("pre-call append count = %d, want %d", preCallCount, xctx.MaxTraceEvents)
	}

	cloned := xctx.WithIdempotencyKeyCloned(ctx, "k")
	if got := xctx.TraceAppendCountFrom(cloned); got != preCallCount {
		t.Fatalf("cloned append count = %d, want inherited %d", got, preCallCount)
	}
	xctx.AddTrace(cloned, "inside-1")
	xctx.AddTrace(cloned, "inside-2")
	xctx.AddTrace(cloned, "inside-3")

	// Both traces stay pinned at the cap, so a length-based offset
	// would drop every in-execution event. The count delta against the
	// pre-call count gives how many events the execution appended; the
	// newest min(delta, len) survive at the tail even when saturated.
	events := xctx.TraceEventsFrom(cloned)
	appended := xctx.TraceAppendCountFrom(cloned)
	delta := appended - preCallCount
	take := min(delta, uint64(len(events)))
	// len(events) <= MaxTraceEvents, so take fits int by construction;
	// index from the tail in uint64 domain to avoid narrowing casts.
	suffix := events[uint64(len(events))-take:]
	want := []string{"inside-1", "inside-2", "inside-3"}
	if len(suffix) != len(want) {
		t.Fatalf("count-derived suffix = %v, want %v", suffix, want)
	}
	for i := range want {
		if suffix[i] != want[i] {
			t.Fatalf("count-derived suffix = %v, want %v", suffix, want)
		}
	}

	// Replay the suffix onto the saturated caller: the oldest seeds
	// are evicted (ring semantics) but the new events must land.
	for _, event := range suffix {
		xctx.AddTrace(ctx, event)
	}
	got := xctx.TraceEventsFrom(ctx)
	if len(got) != xctx.MaxTraceEvents {
		t.Fatalf("merged caller trace len = %d, want %d", len(got), xctx.MaxTraceEvents)
	}
	tail := got[len(got)-len(want):]
	for i := range want {
		if tail[i] != want[i] {
			t.Fatalf("merged caller trace tail = %v, want suffix %v", tail, want)
		}
	}
	if got := xctx.TraceAppendCountFrom(context.Background()); got != 0 {
		t.Fatalf("append count without scope = %d, want 0", got)
	}
}
