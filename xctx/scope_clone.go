package xctx

import "context"

// WithIdempotencyKeyCloned returns a context carrying a deep copy of
// ctx's RequestScope with only the idempotency key replaced. Unlike
// CloneForAsync it preserves cancellation (deadline, Done, Err) and
// every context value; unlike SnapshotFrom + WithScope it also copies
// TraceEvents, so events recorded inside the derived execution remain
// visible on the clone without being stranded there.
//
// TraceEvents handling is copy-on-clone, matching CloneForAsync: the
// clone owns a fresh backing array, so appends on either scope never
// corrupt the other, and the caller's pre-call events stay intact.
// Because the copy is deep, events appended inside the execution do
// NOT automatically appear on the caller's scope afterwards — callers
// that need that merge must read the clone's events (ScopeFrom /
// TraceEventsFrom) and replay the new suffix onto their own context
// with AddTrace. The suffix offset must come from TraceAppendCountFrom,
// not len(TraceEventsFrom(ctx)): once the trace ring saturates at
// MaxTraceEvents the length stops growing while appends continue, so a
// length-based offset would silently drop every in-execution event.
// This is deliberate: silently sharing the backing array would let
// concurrent appends race and would make ownership of the caller's
// trace ambiguous.
//
// When ctx has no live scope, WithIdempotencyKeyCloned degrades to
// WithIdempotencyKey, which lazily creates a scope through the
// sanctioned accessor. A nil ctx is normalized to context.Background,
// matching the other scope helpers.
func WithIdempotencyKeyCloned(ctx context.Context, key string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	s := lockScopeForRead(ctx)
	if s == nil {
		return WithIdempotencyKey(ctx, key)
	}
	defer s.mu.RUnlock()

	s.traceMu.Lock()
	traceEvents := append([]string(nil), s.TraceEvents...)
	traceAppended := s.traceAppended
	s.traceMu.Unlock()

	gen := globalGeneration.Add(1)
	clone := &RequestScope{
		RequestID:      s.RequestID,
		IdempotencyKey: key,
		TraceID:        s.TraceID,
		SpanID:         s.SpanID,
		Endpoint:       s.Endpoint,
		UserID:         s.UserID,
		TenantID:       s.TenantID,
		Role:           s.Role,
		ClientIP:       s.ClientIP,
		TraceEvents:    traceEvents,
		traceAppended:  traceAppended,
	}
	clone.generation.Store(gen)
	if s.Roles != nil {
		clone.Roles = append([]string(nil), s.Roles...)
	}
	if s.Permissions != nil {
		clone.Permissions = append([]string(nil), s.Permissions...)
	}
	if s.Features != nil {
		clone.Features = append([]string(nil), s.Features...)
	}

	cloned := context.WithValue(ctx, scopeKeyT{}, clone)
	return context.WithValue(cloned, scopeGenKeyT{}, gen)
}

// TraceEventsFrom returns a defensive copy of ctx's trace events, or
// nil when ctx has no live scope. It is the read counterpart of
// AddTrace: consumers that clone a scope for an inner execution use
// it to observe events recorded inside that execution (for example,
// to merge the new suffix back onto the caller's scope).
func TraceEventsFrom(ctx context.Context) []string {
	s := lockScopeForRead(ctx)
	if s == nil {
		return nil
	}
	defer s.mu.RUnlock()
	s.traceMu.Lock()
	defer s.traceMu.Unlock()
	return append([]string(nil), s.TraceEvents...)
}

// TraceAppendCountFrom returns the total number of successful AddTrace
// appends recorded on ctx's scope since the scope was bound, or 0 when
// ctx has no live scope. Unlike len(TraceEventsFrom(ctx)) the count
// keeps growing after the trace ring saturates at MaxTraceEvents, which
// makes it the correct merge input for a cloned execution's trace: the
// execution appended (count - preCallCount) events, and the newest
// min(that delta, len(events)) of them are still present at the tail of
// TraceEventsFrom(ctx) even when the ring saturated — exactly the
// suffix a caller replays back onto its own scope.
func TraceAppendCountFrom(ctx context.Context) uint64 {
	s := lockScopeForRead(ctx)
	if s == nil {
		return 0
	}
	defer s.mu.RUnlock()
	s.traceMu.Lock()
	defer s.traceMu.Unlock()
	return s.traceAppended
}
