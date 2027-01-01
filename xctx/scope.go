package xctx

import (
	"context"
	"sync"
	"sync/atomic"
)

type (
	scopeKeyT    struct{}
	scopeGenKeyT struct{}
)

var globalGeneration atomic.Uint64

// RequestScope carries per-request metadata.
// Use xctx accessors for concurrent access; direct field access is unsynchronized.
// When both locks are needed, acquire mu before traceMu; code holding traceMu
// must not acquire mu.
//
// Execution identity (execution id, root execution id) does not live
// here — it is stored in typed context keys by WithExecutionID. Only
// fields that are inherently mutable-per-request and cheap to reset
// live on the scope.
type RequestScope struct {
	generation     atomic.Uint64
	mu             sync.RWMutex
	RequestID      string
	IdempotencyKey string
	TraceID        string
	SpanID         string
	Endpoint       string
	UserID         string
	TenantID       string
	Role           string
	ClientIP       string
	Roles          []string
	Permissions    []string
	Features       []string
	TraceEvents    []string

	// traceAppended counts successful AddTrace appends since this scope
	// was bound. Unlike len(TraceEvents) it keeps growing once the ring
	// saturates, so a consumer merging a cloned execution's trace back
	// onto its caller can compute the new-event offset even when both
	// traces are full. Guarded by traceMu.
	traceAppended uint64
	traceMu       sync.Mutex
}

// Reset clears every field, retaining slice capacity up to the trace
// ring size. It resets generation so the scope is unbound.
func (s *RequestScope) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.generation.Store(0)
	s.RequestID = ""
	s.IdempotencyKey = ""
	s.TraceID = ""
	s.SpanID = ""
	s.Endpoint = ""
	s.UserID = ""
	s.TenantID = ""
	s.Role = ""
	s.ClientIP = ""
	s.Roles = nil
	s.Permissions = nil
	s.Features = nil
	s.traceMu.Lock()
	s.traceAppended = 0
	clear(s.TraceEvents[:cap(s.TraceEvents)])
	if cap(s.TraceEvents) > MaxTraceEvents {
		s.TraceEvents = nil
	} else {
		s.TraceEvents = s.TraceEvents[:0]
	}
	s.traceMu.Unlock()
}

var scopePool = sync.Pool{New: func() any { return &RequestScope{} }}

// NewScope returns a pooled RequestScope bound to parent, plus a cleanup
// function that returns the scope to the pool. cleanup is idempotent.
func NewScope(parent context.Context) (context.Context, *RequestScope, func()) {
	if parent == nil {
		parent = context.Background()
	}
	s, ok := scopePool.Get().(*RequestScope)
	if !ok || s == nil {
		s = &RequestScope{}
		s.traceAppended = uint64(len(s.TraceEvents))
	} else {
		s.Reset()
	}
	gen := globalGeneration.Add(1)
	s.generation.Store(gen)
	ctx := context.WithValue(parent, scopeKeyT{}, s)
	ctx = context.WithValue(ctx, scopeGenKeyT{}, gen)
	var once sync.Once
	return ctx, s, func() {
		once.Do(func() {
			s.Reset()
			scopePool.Put(s)
		})
	}
}

// ScopeFrom returns the raw RequestScope bound to ctx, or nil. It verifies the
// generation so a stale context fails closed. Use accessors or SnapshotFrom for
// synchronized reads; direct field access requires caller synchronization.
func ScopeFrom(ctx context.Context) *RequestScope {
	if ctx == nil {
		return nil
	}
	s, _ := ctx.Value(scopeKeyT{}).(*RequestScope)
	if s == nil {
		return nil
	}
	gen, _ := ctx.Value(scopeGenKeyT{}).(uint64)
	if gen == 0 || s.generation.Load() != gen {
		return nil
	}
	return s
}

// WithScope binds s to ctx directly. A nil scope leaves the context unbound;
// a nil context is first normalized to context.Background(). Prefer NewScope
// for pooled scopes.
//
// Safe for concurrent use on a fresh (never-bound) scope: two goroutines
// racing to bind the same fresh scope will agree on a single generation.
// Once a scope is bound, callers must not bind it to a second context
// concurrently — that is a programming error, not a race the runtime
// can detect.
func WithScope(ctx context.Context, s *RequestScope) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil {
		return ctx
	}
	gen := s.generation.Load()
	if gen == 0 {
		candidate := globalGeneration.Add(1)
		if s.generation.CompareAndSwap(0, candidate) {
			gen = candidate
			// Fresh binding: the append counter starts at the events
			// already present so TraceAppendCountFrom stays consistent
			// with len(TraceEvents) for pre-populated scopes.
			s.traceMu.Lock()
			s.traceAppended = uint64(len(s.TraceEvents))
			s.traceMu.Unlock()
		} else {
			gen = s.generation.Load()
		}
	}
	ctx = context.WithValue(ctx, scopeKeyT{}, s)
	return context.WithValue(ctx, scopeGenKeyT{}, gen)
}

// ensureScope returns ctx with a live RequestScope bound. If the context's
// scope is stale, a fresh non-pooled scope is created rather than mutating a
// scope that may already have been reused by another request. Used by the
// With* setters so callers never need to call NewScope first.
func ensureScope(ctx context.Context) (context.Context, *RequestScope) {
	if ctx == nil {
		ctx = context.Background()
	}
	s := ScopeFrom(ctx)
	if s != nil {
		return ctx, s
	}
	s = &RequestScope{}
	gen := globalGeneration.Add(1)
	s.generation.Store(gen)
	s.traceAppended = uint64(len(s.TraceEvents))
	ctx = context.WithValue(ctx, scopeKeyT{}, s)
	ctx = context.WithValue(ctx, scopeGenKeyT{}, gen)
	return ctx, s
}

func lockScopeForMutation(ctx context.Context) (context.Context, *RequestScope) {
	ctx, scope := ensureScope(ctx)
	generation, _ := ctx.Value(scopeGenKeyT{}).(uint64)
	return lockScopeAtGeneration(ctx, scope, generation)
}

func withLockedScope(ctx context.Context, update func(*RequestScope)) context.Context {
	ctx, scope := lockScopeForMutation(ctx)
	defer scope.mu.Unlock()
	update(scope)
	return ctx
}

// lockScopeAtGeneration returns with scope.mu held; callers must unlock it.
// Use withLockedScope for mutations that do not need to retain the lock.
func lockScopeAtGeneration(ctx context.Context, scope *RequestScope, generation uint64) (context.Context, *RequestScope) {
	scope.mu.Lock()
	if scope.generation.Load() == generation {
		return ctx, scope
	}
	scope.mu.Unlock()

	scope = &RequestScope{}
	generation = globalGeneration.Add(1)
	scope.generation.Store(generation)
	ctx = context.WithValue(ctx, scopeKeyT{}, scope)
	ctx = context.WithValue(ctx, scopeGenKeyT{}, generation)
	scope.mu.Lock()
	return ctx, scope
}

func lockScopeForRead(ctx context.Context) *RequestScope {
	scope := ScopeFrom(ctx)
	if scope == nil {
		return nil
	}
	generation, _ := ctx.Value(scopeGenKeyT{}).(uint64)
	scope.mu.RLock()
	if scope.generation.Load() == generation {
		return scope
	}
	scope.mu.RUnlock()
	return nil
}
