// Copyright 2018-2026 Marcin Polak. All rights reserved.
// Use of this source code is governed by an Apache-2.0 license
// that can be found in the LICENSE file.

package action

import (
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"time"

	"github.com/nexssp/kernel/xerr"
)

type builderMiddleware[Req, Res any] struct {
	middleware       DispatcherMiddleware[Req, Res]
	afterIdempotency bool
}

// Builder[Req, Res] is the fluent construction API for an action.
// All methods return the same builder for chaining.
// Call Build() once — the result is immutable and safe for concurrent use.
type Builder[Req, Res any] struct {
	meta                Meta
	exec                Fn[Req, Res]
	middlewares         []builderMiddleware[Req, Res]
	drain               *DrainSupervisor
	hooks               []Hook[Req, Res]
	anyHooks            []AnyHook
	bindings            []Binding
	history             *History[Req, Res]
	historyErr          error
	trackExecutionStart bool
	resilienceApplied   bool
	validationErr       error
}

// ToBuilder creates a mutable configuration state from an existing action.
func (b *BuiltAction[Req, Res]) ToBuilder() *Builder[Req, Res] {
	if b == nil {
		return nil
	}

	var metaCopy Meta
	if b.meta != nil {
		metaCopy = b.meta.cloned()
	}

	return &Builder[Req, Res]{
		meta:                metaCopy,
		exec:                b.baseExec,
		middlewares:         slices.Clone(b.middlewares),
		drain:               b.drain,
		hooks:               append([]Hook[Req, Res](nil), b.hooks...),
		anyHooks:            append([]AnyHook(nil), b.anyHooksSnapshot()...),
		bindings:            append([]Binding(nil), b.bindings...),
		history:             b.history,
		historyErr:          b.historyErr,
		trackExecutionStart: b.trackExecutionStart,
		resilienceApplied:   b.resilienceApplied,
		validationErr:       b.validationErr,
	}
}

// New creates an action builder.
func New[Req, Res any](name string, exec Fn[Req, Res]) *Builder[Req, Res] {
	if name == "" {
		name = funcName(exec)
	}
	return &Builder[Req, Res]{
		meta: Meta{Name: name},
		exec: exec,
	}
}

func funcName(exec any) string {
	if exec == nil {
		return "unknown.action"
	}
	pc := reflect.ValueOf(exec).Pointer()
	if fn := runtime.FuncForPC(pc); fn != nil {
		return fn.Name()
	}
	return "unknown.action"
}

// ── Identity ──────────────────────────────────────────────────────────────────

func (b *Builder[Req, Res]) Name(name string) *Builder[Req, Res] {
	b.meta.Name = name
	return b
}

func (b *Builder[Req, Res]) Description(d string) *Builder[Req, Res] {
	b.meta.Description = d
	return b
}

// Describe returns an independent copy of the builder metadata.
func (b *Builder[Req, Res]) Describe() *Meta {
	if b == nil {
		return nil
	}
	return cloneMeta(&b.meta)
}

func (b *Builder[Req, Res]) Tag(tags ...string) *Builder[Req, Res] {
	b.meta.Tags = append(b.meta.Tags, tags...)
	return b
}

// Public exposes this action through the browser/client business contract.
// It does not weaken authentication or authorization requirements.
func (b *Builder[Req, Res]) Public() *Builder[Req, Res] {
	b.meta.Scope = ScopePublic
	return b
}

// Internal exposes this action only through an explicitly requested trusted
// service-to-service or runner contract.
func (b *Builder[Req, Res]) Internal() *Builder[Req, Res] {
	b.meta.Scope = ScopeInternal
	return b
}

// System marks a framework or operations-plane action. It is excluded from
// public and trusted business contracts.
func (b *Builder[Req, Res]) System() *Builder[Req, Res] {
	b.meta.Scope = ScopeSystem
	return b
}

func (b *Builder[Req, Res]) Node(nodeName string) *Builder[Req, Res] {
	b.meta.Node = nodeName
	return b
}

// ── Transport binding ─────────────────────────────────────────────────────────

func (b *Builder[Req, Res]) Route(bs ...Binding) *Builder[Req, Res] {
	b.bindings = append(b.bindings, bs...)
	return b
}

// ── Idempotency ───────────────────────────────────────────────────────────────

// Idempotent enables idempotent replay with a process-local in-memory
// store created for this builder. Separately configured actions do not
// share entries, and nothing survives a restart. For shared or durable
// storage across actions/replicas, pass an explicit store via
// IdempotentWithConfig or IdempotentWithStore.
func (b *Builder[Req, Res]) Idempotent() *Builder[Req, Res] {
	return b.IdempotentWithConfig(IdempotencyConfig{Enabled: true})
}

// IdempotentWithConfig enables idempotent replay with the given
// configuration. When cfg.Store is nil, a process-local in-memory store is
// created for this builder (see Idempotent); supply cfg.Store for shared
// or durable coordination.
func (b *Builder[Req, Res]) IdempotentWithConfig(cfg IdempotencyConfig) *Builder[Req, Res] {
	cfg.Enabled = true
	cfg.Store = ensureIdempotencyStore(cfg.Store, cfg.TTL)
	b.meta.Idempotency = cfg
	return b
}

// IdempotentWithStore enables idempotent replay backed by an explicit
// shared store (for example a durable IdempotencyCoordinator
// implementation). A nil store is a configuration error surfaced by
// Build().Do and ValidateConfig, matching other builder misconfiguration.
// It is shorthand for the default IdempotencyConfig with Store set: calling
// it replaces any configuration previously set via IdempotentWithConfig
// (TTL, Namespace, KeyHeader, RequestKeyFunc, LeaseTTL, ... reset to
// defaults). Use IdempotentWithConfig to combine an explicit store with
// other fields. The nil check is an interface-nil check: a typed-nil store
// passes validation and will panic on first use (recovered as Internal by
// BuiltAction.Do), so pass a plain nil or a valid store.
func (b *Builder[Req, Res]) IdempotentWithStore(store IdempotencyStore) *Builder[Req, Res] {
	if store == nil {
		if b.validationErr == nil {
			b.validationErr = xerr.Validation("idempotency store must not be nil")
		}
		return b
	}
	return b.IdempotentWithConfig(IdempotencyConfig{Enabled: true, Store: store})
}

func (b *Builder[Req, Res]) SuccessStatus(code int) *Builder[Req, Res] {
	b.meta.SuccessStatus = code
	return b
}

// ── Middleware ────────────────────────────────────────────────────────────────

// Use adds middleware to each invocation, including successful idempotency
// replays. UseOnExecution is for middleware intentionally skipped on replay.
func (b *Builder[Req, Res]) Use(m Middleware[Req, Res]) *Builder[Req, Res] {
	return b.UseWithDispatcher(func(next Fn[Req, Res], _ HookDispatcher[Req, Res]) Fn[Req, Res] {
		return m(next)
	})
}

// UseFirst inserts a middleware at the outermost position of the chain.
// It runs on every invocation, including successful idempotency replays.
// Use for recovery, circuit-breaking, or measurement that must observe every
// inner failure.
func (b *Builder[Req, Res]) UseFirst(m Middleware[Req, Res]) *Builder[Req, Res] {
	b.middlewares = slices.Insert(b.middlewares, 0, builderMiddleware[Req, Res]{
		middleware: func(next Fn[Req, Res], _ HookDispatcher[Req, Res]) Fn[Req, Res] {
			return m(next)
		},
	})
	return b
}

// UseOnExecution adds middleware inside the idempotency replay boundary. When
// idempotency is enabled, successful replays skip this middleware. Use it for
// execution memoization or side effects that must not repeat on a replay.
func (b *Builder[Req, Res]) UseOnExecution(m Middleware[Req, Res]) *Builder[Req, Res] {
	return b.UseWithDispatcherOnExecution(func(next Fn[Req, Res], _ HookDispatcher[Req, Res]) Fn[Req, Res] {
		return m(next)
	})
}

// UseWithDispatcherOnExecution is UseOnExecution with access to action hooks.
func (b *Builder[Req, Res]) UseWithDispatcherOnExecution(m DispatcherMiddleware[Req, Res]) *Builder[Req, Res] {
	b.middlewares = append(b.middlewares, builderMiddleware[Req, Res]{
		middleware:       m,
		afterIdempotency: true,
	})
	return b
}

// UseWithDispatcher adds dispatcher-aware middleware to each invocation,
// including successful idempotency replays.
func (b *Builder[Req, Res]) UseWithDispatcher(m DispatcherMiddleware[Req, Res]) *Builder[Req, Res] {
	b.middlewares = append(b.middlewares, builderMiddleware[Req, Res]{middleware: m})
	return b
}

// ── Built-in middleware shorthands ────────────────────────────────────────────

// Timeout adds middleware for positive durations. Zero adds no middleware and
// does not remove a timeout added earlier, though it resets timeout metadata;
// negative durations invalidate the builder configuration.
func (b *Builder[Req, Res]) Timeout(d time.Duration) *Builder[Req, Res] {
	b.meta.Timeout = d
	if d < 0 {
		if b.validationErr == nil {
			b.validationErr = xerr.Validation("timeout must not be negative")
		}
		return b
	}
	if d == 0 {
		return b
	}
	return b.Use(TimeoutMiddleware[Req, Res](d))
}

func (b *Builder[Req, Res]) ConcurrencyLimit(limit int32) *Builder[Req, Res] {
	b.meta.ConcurrencyLimit = limit
	return b.Use(ConcurrencyLimitMiddleware[Req, Res](limit))
}

// ── Build ─────────────────────────────────────────────────────────────────────

// ValidateConfig reports deferred configuration errors without executing the
// action or any request validators added with Validate.
func (b *Builder[Req, Res]) ValidateConfig() error {
	if b == nil {
		return xerr.Validation("action: builder is nil")
	}
	return builderConfigError(b.meta.Name, b.validationErr, b.historyErr)
}

func builderConfigError(name string, validationErr, historyErr error) error {
	if validationErr != nil {
		return fmt.Errorf("action %s configuration: %w", name, validationErr)
	}
	if historyErr != nil {
		return fmt.Errorf("action %s history configuration: %w", name, historyErr)
	}
	return nil
}

func (b *Builder[Req, Res]) Build() *BuiltAction[Req, Res] {
	metaCopy := prepareActionMeta(b.meta)

	act := &BuiltAction[Req, Res]{
		meta:                &metaCopy,
		drain:               b.drain,
		bindings:            append([]Binding(nil), b.bindings...),
		historyErr:          b.historyErr,
		trackExecutionStart: b.trackExecutionStart,
		resilienceApplied:   b.resilienceApplied,
		validationErr:       b.validationErr,
		baseExec:            b.exec,
		middlewares:         slices.Clone(b.middlewares),
		history:             b.history,
	}

	reqType := reflect.TypeFor[Req]()
	resType := reflect.TypeFor[Res]()

	if anyHooks := filterAnyHooks(&metaCopy, reqType, resType, b.anyHooks); len(anyHooks) > 0 {
		act.anyHooks.Store(&anyHookSet{hooks: anyHooks})
	}

	hooks := make([]Hook[Req, Res], 0, len(b.hooks))
	for _, hook := range b.hooks {
		if hook.OnBuild != nil && !hook.OnBuild(&metaCopy, reqType, resType) {
			continue
		}
		hooks = append(hooks, hook)
	}
	act.hooks = hooks

	exec := b.exec
	if exec != nil {
		if metaCopy.Idempotency.Enabled {
			for _, middleware := range slices.Backward(b.middlewares) {
				if middleware.afterIdempotency {
					exec = middleware.middleware(exec, act)
				}
			}
			cfg := metaCopy.Idempotency
			exec = IdempotencyMiddleware[Req, Res](cfg.Store, cfg)(exec)
			for _, middleware := range slices.Backward(b.middlewares) {
				if !middleware.afterIdempotency {
					exec = middleware.middleware(exec, act)
				}
			}
		} else {
			for _, middleware := range slices.Backward(b.middlewares) {
				exec = middleware.middleware(exec, act)
			}
		}
	}
	act.exec = exec

	return act
}

// Example attaches a real, runnable request payload to the action.
// testkit, the flow inspector, and LLM tool specs use it to build
// smoke tests, CLI hints, and function-call examples without guessing.
func (b *Builder[Req, Res]) Example(v Req) *Builder[Req, Res] {
	b.meta.Example = v
	return b
}

func (b *Builder[Req, Res]) LogSlowWhen(d time.Duration) *Builder[Req, Res] {
	b.meta.LogSlowThreshold = d
	if d > 0 {
		return b.Use(SlowLogMiddleware[Req, Res](d, b.meta.Name))
	}
	return b
}
