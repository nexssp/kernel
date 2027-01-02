package action

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/nexssp/kernel/xerr"
)

// DrainSupervisor coordinates graceful shutdown across actions. It is single-use:
// once Drain is called, new executions are rejected permanently, even if Drain
// returns because its context expires. Create a new supervisor to resume work.
type DrainSupervisor struct {
	inFlight atomic.Int64
	draining atomic.Bool
	done     chan struct{}
	once     sync.Once
}

func NewDrainSupervisor() *DrainSupervisor {
	return &DrainSupervisor{done: make(chan struct{})}
}

// DrainGuard is typed middleware for guarding the wrapped execution. To reject
// before hooks and outer middleware, attach the supervisor with
// Builder.WithDrainSupervisor.
//
// When the call context already carries an admission for the same
// supervisor (an outer gate admitted this execution), the nested guard
// passes through instead of entering again: the outer admission already
// holds the execution in flight until every outer middleware finishes,
// so re-entering would only double-count and could reject an
// already-admitted call if draining began in between.
func DrainGuard[Req, Res any](d *DrainSupervisor) Middleware[Req, Res] {
	return func(next Fn[Req, Res]) Fn[Req, Res] {
		return func(ctx context.Context, req Req) (Res, error) {
			if d.admitted(ctx) {
				return next(ctx, req)
			}
			if !d.enter() {
				var zero Res
				return zero, xerr.Shutdown("system is shutting down; request rejected")
			}
			defer d.exit()
			return next(withDrainAdmission(ctx, d), req)
		}
	}
}

// Middleware is DrainGuard for Builder[any, any].
func (d *DrainSupervisor) Middleware() Middleware[any, any] {
	return DrainGuard[any, any](d)
}

// WithDrainSupervisor rejects new Do calls before hooks and middleware once
// draining begins, and includes the whole action lifecycle in the drain wait.
//
// Composition (Dynamic wrappers, cloned actions) may nest several gates
// carrying the same supervisor on one call. Only the outermost gate
// admits: it marks the execution context, and nested gates for the same
// supervisor pass through, so InFlight counts each execution once and a
// Drain that starts while outer middleware is still running cannot
// abort an already-admitted execution at an inner gate.
func (b *Builder[Req, Res]) WithDrainSupervisor(d *DrainSupervisor) *Builder[Req, Res] {
	b.drain = d
	return b
}

// drainCarrier is implemented by built actions that carry a drain
// supervisor. Composition helpers (Dynamic) use it to preserve the
// wrapped action's shutdown gate instead of silently dropping it.
type drainCarrier interface {
	DrainSupervisor() *DrainSupervisor
}

// DrainSupervisor returns the supervisor attached with
// WithDrainSupervisor, or nil when the action is not drain-guarded.
// Safe on a nil receiver.
func (a *BuiltAction[Req, Res]) DrainSupervisor() *DrainSupervisor {
	if a == nil {
		return nil
	}
	return a.drain
}

func (d *DrainSupervisor) enter() bool {
	// Increment before checking: Drain either sees us in flight or we see draining.
	d.inFlight.Add(1)
	if d.draining.Load() {
		d.exit()
		return false
	}
	return true
}

// drainAdmissionKey marks a context whose execution has already been
// admitted by a gate carrying the stored supervisor. Gates check it
// before entering so nested same-supervisor gates on one call admit
// exactly once (see WithDrainSupervisor).
type drainAdmissionKey struct{}

func (d *DrainSupervisor) admitted(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	sup, ok := ctx.Value(drainAdmissionKey{}).(*DrainSupervisor)
	return ok && sup == d
}

func withDrainAdmission(ctx context.Context, d *DrainSupervisor) context.Context {
	if d.admitted(ctx) {
		return ctx
	}
	return context.WithValue(ctx, drainAdmissionKey{}, d)
}

func (d *DrainSupervisor) exit() {
	if d.inFlight.Add(-1) == 0 && d.draining.Load() {
		d.once.Do(func() { close(d.done) })
	}
}

// Drain rejects new requests and waits for in-flight ones or ctx expiry.
func (d *DrainSupervisor) Drain(ctx context.Context) error {
	d.draining.Store(true)

	if d.inFlight.Load() == 0 {
		d.once.Do(func() { close(d.done) })
		return nil
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-d.done:
		return nil
	}
}

func (d *DrainSupervisor) InFlight() int64 { return d.inFlight.Load() }

// Draining reports whether Drain has started.
func (d *DrainSupervisor) Draining() bool { return d.draining.Load() }
