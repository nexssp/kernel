package action_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nexssp/kernel/action"
	"github.com/nexssp/kernel/xerr"
	"github.com/nexssp/kernel/xtest/ktest"
)

type scoperMarkerKey struct{}

// markerScoper prefixes the token with a per-context marker, mimicking a
// host that scopes flights per store/tenant carried in the context.
func markerScoper() action.IdempotencyTokenScoperFunc {
	return func(ctx context.Context, token string) string {
		marker, _ := ctx.Value(scoperMarkerKey{}).(string)
		if marker == "" {
			return token
		}
		return marker + "." + token
	}
}

func scoperCtx(tb testing.TB, token, marker string) context.Context {
	tb.Helper()
	ctx := ktest.IdempotencyContext(tb, token)
	return context.WithValue(ctx, scoperMarkerKey{}, marker)
}

func TestIdempotency_TokenScoperIsolatesFlightsPerScope(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	entered := make(chan struct{}, 4)
	release := make(chan struct{})
	act := action.New("idempotency.scoper-isolation", func(context.Context, int) (int, error) {
		n := calls.Add(1)
		entered <- struct{}{}
		<-release
		return int(n), nil
	}).IdempotentWithConfig(action.IdempotencyConfig{
		Enabled:     true,
		Store:       action.NewMemoryIdempotencyStore(time.Hour),
		TokenScoper: markerScoper(),
	}).Build()

	type result struct {
		value int
		err   error
	}
	run := func(marker string, out chan<- result) {
		v, err := act.Do(scoperCtx(t, "shared-token", marker), 42)
		out <- result{value: v, err: err}
	}

	resA := make(chan result, 1)
	go run("store-a", resA)
	<-entered

	resB := make(chan result, 1)
	go run("store-b", resB)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("second scoped execution never entered the handler: flights were shared across scopes")
	}
	close(release)

	a, b := <-resA, <-resB
	if a.err != nil || b.err != nil {
		t.Fatalf("results = (%v, %v), (%v, %v); want both nil errors", a.value, a.err, b.value, b.err)
	}
	if a.value == b.value {
		t.Fatalf("both scopes returned %d; want independent executions", a.value)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("handler calls = %d, want 2 (one per scope)", got)
	}
}

func TestIdempotency_TokenScoperSharesFlightWithinScope(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	entered := make(chan struct{}, 4)
	release := make(chan struct{})
	act := action.New("idempotency.scoper-shared", func(context.Context, int) (int, error) {
		n := calls.Add(1)
		entered <- struct{}{}
		<-release
		return int(n), nil
	}).IdempotentWithConfig(action.IdempotencyConfig{
		Enabled:     true,
		Store:       action.NewMemoryIdempotencyStore(time.Hour),
		TokenScoper: markerScoper(),
	}).Build()

	type result struct {
		value int
		err   error
	}
	run := func(out chan<- result) {
		v, err := act.Do(scoperCtx(t, "shared-token", "store-a"), 42)
		out <- result{value: v, err: err}
	}

	resA := make(chan result, 1)
	go run(resA)
	<-entered

	resB := make(chan result, 1)
	go run(resB)
	select {
	case <-entered:
		t.Fatal("second call in the same scope entered the handler; want one shared flight")
	case <-time.After(150 * time.Millisecond):
	}
	close(release)

	a, b := <-resA, <-resB
	if a.err != nil || b.err != nil {
		t.Fatalf("results = (%v, %v), (%v, %v); want both nil errors", a.value, a.err, b.value, b.err)
	}
	if a.value != b.value {
		t.Fatalf("same-scope results differ (%d vs %d); want one shared flight result", a.value, b.value)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("handler calls = %d, want 1", got)
	}
}

func TestIdempotency_TokenScoperInvalidScopedTokenRejected(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	act := action.New("idempotency.scoper-invalid", func(context.Context, int) (int, error) {
		calls.Add(1)
		return 1, nil
	}).IdempotentWithConfig(action.IdempotencyConfig{
		Enabled: true,
		Store:   action.NewMemoryIdempotencyStore(time.Hour),
		TokenScoper: action.IdempotencyTokenScoperFunc(func(_ context.Context, token string) string {
			return token + " has space"
		}),
	}).Build()

	_, err := act.Do(ktest.IdempotencyContext(t, "valid-token"), 42)
	if err == nil {
		t.Fatal("error = nil, want BadRequest for invalid scoped token")
	}
	if kind := xerr.KindFrom(err); kind != xerr.KindBadRequest {
		t.Fatalf("error kind = %v, want BadRequest (err: %v)", kind, err)
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("handler calls = %d, want 0", got)
	}
}

func TestIdempotency_TokenScoperNotConsultedWithoutToken(t *testing.T) {
	t.Parallel()
	var scoperCalls atomic.Int32
	act := action.New("idempotency.scoper-empty", func(context.Context, int) (int, error) {
		return 7, nil
	}).IdempotentWithConfig(action.IdempotencyConfig{
		Enabled: true,
		Store:   action.NewMemoryIdempotencyStore(time.Hour),
		TokenScoper: action.IdempotencyTokenScoperFunc(func(_ context.Context, token string) string {
			scoperCalls.Add(1)
			return token
		}),
	}).Build()

	got, err := act.Do(ktest.RequestContext(t, "no-idempotency-key"), 42)
	if err != nil || got != 7 {
		t.Fatalf("result = (%d, %v), want (7, nil)", got, err)
	}
	if n := scoperCalls.Load(); n != 0 {
		t.Fatalf("scoper calls = %d, want 0 for empty token", n)
	}
}

func TestIdempotencyTokenScoperFuncNilIsIdentity(t *testing.T) {
	t.Parallel()
	var scoper action.IdempotencyTokenScoperFunc
	if got := scoper.ScopeIdempotencyToken(context.Background(), "tok"); got != "tok" {
		t.Fatalf("nil scoper returned %q, want identity", got)
	}
}

func TestDynamic_PreservesDrainSupervisor(t *testing.T) {
	t.Parallel()
	sup := action.NewDrainSupervisor()
	var calls atomic.Int32
	inner := action.New("drain.dynamic-inner", func(context.Context, int) (int, error) {
		calls.Add(1)
		return 3, nil
	}).WithDrainSupervisor(sup).Build()

	wrapped := action.Dynamic(inner).Build()
	if wrapped.DrainSupervisor() != sup {
		t.Fatal("Dynamic wrapper does not carry the inner action's drain supervisor")
	}

	if err := sup.Drain(context.Background()); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	_, err := wrapped.DoAny(context.Background(), 42)
	if err == nil || xerr.KindFrom(err) != xerr.KindShutdown {
		t.Fatalf("wrapped DoAny after Drain error = %v, want KindShutdown", err)
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("handler calls = %d, want 0", got)
	}
}

func TestDynamic_DrainWaitsForInFlight(t *testing.T) {
	t.Parallel()
	sup := action.NewDrainSupervisor()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	inner := action.New("drain.dynamic-inflight", func(context.Context, int) (int, error) {
		entered <- struct{}{}
		<-release
		return 3, nil
	}).WithDrainSupervisor(sup).Build()
	wrapped := action.Dynamic(inner).Build()

	done := make(chan error, 1)
	go func() {
		_, err := wrapped.DoAny(context.Background(), 42)
		done <- err
	}()
	<-entered

	drainCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	drained := make(chan error, 1)
	go func() { drained <- sup.Drain(drainCtx) }()

	select {
	case err := <-drained:
		t.Fatalf("Drain returned %v while execution still in flight", err)
	case <-time.After(150 * time.Millisecond):
	}

	if _, err := wrapped.DoAny(context.Background(), 42); err == nil || xerr.KindFrom(err) != xerr.KindShutdown {
		t.Fatalf("DoAny during drain error = %v, want KindShutdown", err)
	}

	close(release)
	if err := <-done; err != nil {
		t.Fatalf("in-flight execution error = %v", err)
	}
	if err := <-drained; err != nil {
		t.Fatalf("Drain error = %v", err)
	}
	if got := sup.InFlight(); got != 0 {
		t.Fatalf("InFlight = %d after drain, want 0", got)
	}
}

func TestDynamic_DrainCountsNestedExecutionOnce(t *testing.T) {
	t.Parallel()
	sup := action.NewDrainSupervisor()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	inner := action.New("drain.dynamic-count", func(context.Context, int) (int, error) {
		entered <- struct{}{}
		<-release
		return 3, nil
	}).WithDrainSupervisor(sup).Build()
	// Two nested Dynamic wrappers over the same supervisor: the
	// outermost gate admits once, inner gates pass through.
	wrapped := action.Dynamic(action.Dynamic(inner).Build()).Build()

	done := make(chan error, 1)
	go func() {
		_, err := wrapped.DoAny(context.Background(), 42)
		done <- err
	}()
	<-entered
	if got := sup.InFlight(); got != 1 {
		t.Fatalf("InFlight during nested execution = %d, want 1 (same-supervisor gates must not double-count)", got)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("nested execution error = %v", err)
	}
	if got := sup.InFlight(); got != 0 {
		t.Fatalf("InFlight after execution = %d, want 0", got)
	}
}

func TestDynamic_DrainStartedInOuterMiddlewareDoesNotAbortAdmittedCall(t *testing.T) {
	t.Parallel()
	sup := action.NewDrainSupervisor()
	var calls atomic.Int32
	inner := action.New("drain.dynamic-admitted", func(context.Context, int) (int, error) {
		calls.Add(1)
		return 3, nil
	}).WithDrainSupervisor(sup).Build()

	// The wrapper gate admits first; the middleware then starts Drain
	// (as a host shutdown goroutine would) before delegating to the
	// inner action. Drain runs in its own goroutine because it waits
	// for this very execution to finish. The inner gate must not
	// reject the already-admitted call.
	drainDone := make(chan error, 1)
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelDrain()
	wrapped := action.Dynamic(inner).
		Use(func(next action.Fn[any, any]) action.Fn[any, any] {
			return func(ctx context.Context, req any) (any, error) {
				go func() { drainDone <- sup.Drain(drainCtx) }()
				return next(ctx, req)
			}
		}).
		Build()

	if _, err := wrapped.DoAny(context.Background(), 42); err != nil {
		t.Fatalf("admitted call aborted by Drain started in outer middleware: %v", err)
	}
	if err := <-drainDone; err != nil {
		t.Fatalf("Drain error = %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("handler calls = %d, want 1", got)
	}
	if _, err := wrapped.DoAny(context.Background(), 42); err == nil || xerr.KindFrom(err) != xerr.KindShutdown {
		t.Fatalf("post-drain DoAny error = %v, want KindShutdown", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("handler calls after drain = %d, want 1", got)
	}
}
