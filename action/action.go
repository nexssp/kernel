package action

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"time"

	"github.com/nexssp/kernel/xctx"
	"github.com/nexssp/kernel/xerr"
)

var ErrTypeAssertion = errors.New("critical type assertion failure")

type execStateKey struct{}

type execState struct {
	fromCache bool
	startedAt time.Time
}

// RecordExecutionStart stores a monotonic start time in the action's existing
// per-execution state. It returns the context unchanged when that state is
// already present; otherwise it attaches a state for direct hook invocation.
func RecordExecutionStart(ctx context.Context) context.Context {
	state, ok := ctx.Value(execStateKey{}).(*execState)
	if !ok || state == nil {
		state = &execState{}
		ctx = context.WithValue(ctx, execStateKey{}, state)
	}
	state.startedAt = time.Now()
	return ctx
}

// ExecutionDuration returns the duration since RecordExecutionStart was called.
// It returns zero if the context does not carry a recorded start time.
func ExecutionDuration(ctx context.Context) time.Duration {
	state, ok := ctx.Value(execStateKey{}).(*execState)
	if !ok || state == nil || state.startedAt.IsZero() {
		return 0
	}
	return time.Since(state.startedAt)
}

type BuiltAction[Req, Res any] struct {
	builtActionCore

	exec        Fn[Req, Res]
	baseExec    Fn[Req, Res]
	middlewares []builderMiddleware[Req, Res]

	hooks   []Hook[Req, Res]
	history *History[Req, Res]
}

type anyHookSet struct {
	hooks []AnyHook
}

// CloneWithHooks returns a fully independent action: metadata, executor,
// bindings, and existing hooks are copied, and the new hooks are appended.
//
// This is the type-erased clone primitive: it is what registries and
// plugin systems use, because they hold AnyAction and cannot call the
// generic ToBuilder. Preserving generic Req/Res types keeps the hot path
// zero-allocation.
func (a *BuiltAction[Req, Res]) CloneWithHooks(hooks ...AnyHook) AnyAction {
	builder := a.ToBuilder()
	if builder == nil {
		return nil
	}
	builder.AnyHook(hooks...)
	return builder.Build()
}

// ApplyHooks returns a new slice of actions where each action is an
// independent clone with the given hooks appended. The originals are
// never modified and remain safe to reuse in multiple registries concurrently.
func ApplyHooks(actions []AnyAction, hooks ...AnyHook) []AnyAction {
	if len(hooks) == 0 || len(actions) == 0 {
		return actions
	}

	output := make([]AnyAction, len(actions))
	for index, currentAction := range actions {
		if currentAction == nil {
			continue
		}
		output[index] = currentAction.CloneWithHooks(hooks...)
	}

	return output
}

func (a *BuiltAction[Req, Res]) GetMeta() *Meta {
	if a == nil {
		return nil
	}
	return cloneMeta(a.meta)
}

func (a *BuiltAction[Req, Res]) Describe() *Meta { return a.GetMeta() }

func (a *BuiltAction[Req, Res]) GetBindings() []Binding {
	if a == nil || len(a.bindings) == 0 {
		return nil
	}
	return slices.Clone(a.bindings)
}

func (a *BuiltAction[Req, Res]) GetAnyHooks() []AnyHook {
	if a == nil {
		return nil
	}
	return slices.Clone(a.anyHooksSnapshot())
}

func (a *BuiltAction[Req, Res]) String() string {
	if a == nil || a.meta == nil {
		return ""
	}
	return a.meta.String()
}

func (a *BuiltAction[Req, Res]) History() *History[Req, Res] {
	if a == nil {
		return nil
	}
	return a.history
}

func hasOnSuccessHook[Req, Res any](hooks []Hook[Req, Res], anyHooks []AnyHook) bool {
	for i := range hooks {
		if hooks[i].OnSuccess != nil {
			return true
		}
	}
	for i := range anyHooks {
		if anyHooks[i].OnSuccess != nil {
			return true
		}
	}
	return false
}

func (a *BuiltAction[Req, Res]) Do(ctx context.Context, req Req) (res Res, err error) {
	if a == nil {
		return res, xerr.Internal("action: cannot execute nil action")
	}
	name := a.metaName()
	if a.drain != nil {
		// Nested gates for the same supervisor (e.g. a Dynamic wrapper
		// around an action carrying the same drain) pass through: the
		// outermost gate already admitted this execution and holds it
		// in flight, so entering again would double-count and could
		// reject an admitted call if draining began in between.
		if !a.drain.admitted(ctx) {
			if !a.drain.enter() {
				return res, xerr.Shutdown("system is shutting down; request rejected")
			}
			defer a.drain.exit()
			ctx = withDrainAdmission(ctx, a.drain)
		}
	}

	if configErr := builderConfigError(name, a.validationErr, a.historyErr); configErr != nil {
		return res, configErr
	}
	anyHooks := a.anyHooksSnapshot()
	needExecState := hasOnSuccessHook(a.hooks, anyHooks) || a.trackExecutionStart

	var state *execState
	finalCtx := setupExecutionContext(ctx, &state, needExecState)

	var anyHooksRan, typedHooksRan int
	var perr error

	defer func() {
		if r := recover(); r != nil {
			err = xerr.PanicRecovery(r)
			firePanicHooks(finalCtx, anyHooks, req, r, a.meta)
		}
		fireExitHooks(finalCtx, a.hooks, anyHooks, req, res, err, state,
			typedHooksRan, anyHooksRan, a.meta)
	}()

	if finalCtx, anyHooksRan, perr = runAnyBeforeHooks(finalCtx, anyHooks, req, a.meta); perr != nil {
		return res, fmt.Errorf("action %s before-hook failed: %w", a.meta.Name, perr)
	}
	if finalCtx, typedHooksRan, perr = runTypedBeforeHooks(finalCtx, a.hooks, req, a.meta); perr != nil {
		return res, fmt.Errorf("action %s before-hook failed: %w", a.meta.Name, perr)
	}

	if a.exec == nil {
		return res, xerr.Internal("action " + name + ": no executor configured")
	}

	res, err = a.exec(finalCtx, req)
	if err != nil {
		return res, fmt.Errorf("action %s execution failed: %w", name, err)
	}
	return res, nil
}

func setupExecutionContext(ctx context.Context, state **execState, needExecState bool) context.Context {
	finalCtx := ctx
	// First action in the tree anchors the root. The check also covers
	// contexts carrying only ExecutionID (legacy scope), not just those
	// produced by WithExecutionID.
	if execID := xctx.ExecutionIDFrom(finalCtx); execID != "" && xctx.RootExecutionIDFrom(finalCtx) == "" {
		finalCtx = xctx.WithRootExecutionID(finalCtx, execID)
	}
	if needExecState {
		*state = &execState{}
		finalCtx = context.WithValue(finalCtx, execStateKey{}, *state)
	}
	return finalCtx
}

func runAnyBeforeHooks[Req any](
	ctx context.Context,
	anyHooks []AnyHook,
	req Req,
	meta *Meta,
) (context.Context, int, error) {
	for i, h := range anyHooks {
		if h.Before == nil {
			continue
		}
		var err error
		//nolint:fatcontext // bounded hook slice requires sequential context propagation
		ctx, err = h.Before(ctx, any(req), meta)
		if err != nil {
			return ctx, i, err
		}
	}
	return ctx, len(anyHooks), nil
}

func runTypedBeforeHooks[Req, Res any](
	ctx context.Context,
	hooks []Hook[Req, Res],
	req Req,
	meta *Meta,
) (context.Context, int, error) {
	for i, h := range hooks {
		if h.Before == nil {
			continue
		}
		var err error
		//nolint:fatcontext // bounded hook slice requires sequential context propagation
		ctx, err = h.Before(ctx, req, meta)
		if err != nil {
			return ctx, i, err
		}
	}
	return ctx, len(hooks), nil
}

func firePanicHooks[Req any](
	ctx context.Context,
	anyHooks []AnyHook,
	req Req,
	recovered any,
	meta *Meta,
) {
	for _, h := range anyHooks {
		if h.OnPanic == nil {
			continue
		}
		callHook4(meta, "OnPanic", h.OnPanic, ctx, any(req), recovered, meta)
	}
}

func fireExitHooks[Req, Res any](
	ctx context.Context,
	typedHooks []Hook[Req, Res],
	anyHooks []AnyHook,
	req Req,
	res Res,
	err error,
	state *execState,
	typedHooksRan, anyHooksRan int,
	meta *Meta,
) {
	if errors.Is(err, context.DeadlineExceeded) {
		for i := typedHooksRan - 1; i >= 0; i-- {
			if typedHooks[i].OnTimeout != nil {
				callHook3(meta, "OnTimeout", typedHooks[i].OnTimeout, ctx, req, meta)
			}
		}
		for i := anyHooksRan - 1; i >= 0; i-- {
			if anyHooks[i].OnTimeout != nil {
				callHook3(meta, "OnTimeout", anyHooks[i].OnTimeout, ctx, any(req), meta)
			}
		}
	}
	for i := typedHooksRan - 1; i >= 0; i-- {
		fireTypedExitHook(ctx, typedHooks[i], req, res, err, state, meta)
	}
	for i := anyHooksRan - 1; i >= 0; i-- {
		fireAnyExitHook(ctx, anyHooks[i], req, res, err, state, meta)
	}
}

func fireTypedExitHook[Req, Res any](
	ctx context.Context,
	h Hook[Req, Res],
	req Req,
	res Res,
	err error,
	state *execState,
	meta *Meta,
) {
	switch {
	case err != nil && errors.Is(err, context.DeadlineExceeded):
		if h.OnError != nil {
			callHook4(meta, "OnError", h.OnError, ctx, req, err, meta)
		}
	case err != nil && errors.Is(err, context.Canceled):
		if h.OnCancel != nil {
			callHook3(meta, "OnCancel", h.OnCancel, ctx, req, meta)
		}
	case err != nil:
		if h.OnError != nil {
			callHook4(meta, "OnError", h.OnError, ctx, req, err, meta)
		}
	case h.OnSuccess != nil && state != nil && !state.fromCache:
		callHook4(meta, "OnSuccess", h.OnSuccess, ctx, req, res, meta)
	}
	if h.After != nil {
		callHook5(meta, "After", h.After, ctx, req, res, err, meta)
	}
}

func fireAnyExitHook[Req, Res any](
	ctx context.Context,
	h AnyHook,
	req Req,
	res Res,
	err error,
	state *execState,
	meta *Meta,
) {
	switch {
	case err != nil && errors.Is(err, context.DeadlineExceeded):
		if h.OnError != nil {
			callHook4(meta, "OnError", h.OnError, ctx, any(req), err, meta)
		}
	case errors.Is(err, context.Canceled):
		if h.OnCancel != nil {
			callHook3(meta, "OnCancel", h.OnCancel, ctx, any(req), meta)
		}
	case err != nil:
		if h.OnError != nil {
			callHook4(meta, "OnError", h.OnError, ctx, any(req), err, meta)
		}
	case h.OnSuccess != nil && state != nil && !state.fromCache:
		callHook4(meta, "OnSuccess", h.OnSuccess, ctx, any(req), any(res), meta)
	}
	if h.After != nil {
		callHook5(meta, "After", h.After, ctx, any(req), any(res), err, meta)
	}
}

func (a *BuiltAction[Req, Res]) OnCacheHit(ctx context.Context, req Req, res Res) {
	if s, ok := ctx.Value(execStateKey{}).(*execState); ok && s != nil {
		s.fromCache = true
	}
	for _, h := range a.hooks {
		if h.OnCacheHit != nil {
			h.OnCacheHit(ctx, req, res, a.meta)
		}
	}
	for _, h := range a.anyHooksSnapshot() {
		if h.OnCacheHit != nil {
			h.OnCacheHit(ctx, any(req), any(res), a.meta)
		}
	}
}

func (a *BuiltAction[Req, Res]) OnCacheMiss(ctx context.Context, req Req) {
	for _, h := range a.hooks {
		if h.OnCacheMiss != nil {
			h.OnCacheMiss(ctx, req, a.meta)
		}
	}
	for _, h := range a.anyHooksSnapshot() {
		if h.OnCacheMiss != nil {
			h.OnCacheMiss(ctx, any(req), a.meta)
		}
	}
}

func (a *BuiltAction[Req, Res]) OnRetry(ctx context.Context, req Req, attempt int, err error) {
	for _, h := range a.hooks {
		if h.OnRetry != nil {
			h.OnRetry(ctx, req, attempt, err, a.meta)
		}
	}
	for _, h := range a.anyHooksSnapshot() {
		if h.OnRetry != nil {
			h.OnRetry(ctx, any(req), attempt, err, a.meta)
		}
	}
}

func (a *BuiltAction[Req, Res]) OnCoalesced(ctx context.Context, req Req) {
	for _, h := range a.hooks {
		if h.OnCoalesced != nil {
			h.OnCoalesced(ctx, req, a.meta)
		}
	}
	for _, h := range a.anyHooksSnapshot() {
		if h.OnCoalesced != nil {
			h.OnCoalesced(ctx, any(req), a.meta)
		}
	}
}

func (a *BuiltAction[Req, Res]) OnDeduplicated(ctx context.Context, req Req) {
	for _, h := range a.hooks {
		if h.OnDeduplicated != nil {
			h.OnDeduplicated(ctx, req, a.meta)
		}
	}
	for _, h := range a.anyHooksSnapshot() {
		if h.OnDeduplicated != nil {
			h.OnDeduplicated(ctx, any(req), a.meta)
		}
	}
}

func (a *BuiltAction[Req, Res]) ExecuteDecoded(ctx context.Context, decode DecodeFunc) (any, error) {
	if decode == nil {
		var zero Req
		return a.Do(ctx, zero)
	}

	rt := reflect.TypeFor[Req]()

	if rt.Kind() == reflect.Pointer {
		reqVal := reflect.New(rt.Elem()).Interface()
		req, ok := reqVal.(Req)
		if !ok {
			return nil, fmt.Errorf("%w for pointer type %T", ErrTypeAssertion, reqVal)
		}
		if err := decode(req); err != nil {
			return nil, fmt.Errorf("decode request failed: %w", err)
		}
		return a.Do(ctx, req)
	}

	var req Req
	if err := decode(&req); err != nil {
		return nil, fmt.Errorf("decode request failed: %w", err)
	}
	return a.Do(ctx, req)
}

func (a *BuiltAction[Req, Res]) AddAnyHook(h ...AnyHook) {
	if a == nil {
		return
	}
	addAnyHooks(&a.anyHooks, a.meta, reflect.TypeFor[Req](), reflect.TypeFor[Res](), h...)
}

func (a *BuiltAction[Req, Res]) ReqPayload() any { var r Req; return r }
func (a *BuiltAction[Req, Res]) ResPayload() any { var r Res; return r }
