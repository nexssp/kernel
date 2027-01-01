// Copyright 2018-2026 Marcin Polak. All rights reserved.
// Use of this source code is governed by an Apache-2.0 license
// that can be found in the LICENSE file.

package action

import (
	"context"
	"log/slog"
	"time"

	"github.com/nexssp/kernel/ringbuf"
	"github.com/nexssp/kernel/xerr"
)

// HistorySink receives one Record per executed call. Implementations must
// be safe for concurrent use. A sink error never breaks execution: the
// middleware logs it and the action's result/error are returned unchanged.
// A panicking sink is recovered, logged, and likewise ignored. Sinks that
// must not lose records under caller cancellation should detach their own
// context (context.WithoutCancel) inside Record; the middleware passes the
// caller's context, which may already be canceled when the record is made.
//
// Note: the nil check in Builder.WithHistorySink is an interface-nil check,
// not a typed-nil check. A typed-nil *History is safe (Push no-ops), but a
// custom typed-nil sink will panic on every call and be logged-and-ignored
// by the middleware. Pass a plain nil (or a valid sink) instead.
type HistorySink[Req, Res any] interface {
	Record(ctx context.Context, rec Record[Req, Res]) error
}

// HistorySinkFunc adapts a function to HistorySink.
type HistorySinkFunc[Req, Res any] func(ctx context.Context, rec Record[Req, Res]) error

// Record implements HistorySink.
func (f HistorySinkFunc[Req, Res]) Record(ctx context.Context, rec Record[Req, Res]) error {
	if f == nil {
		return xerr.Validation("history sink: func is nil")
	}
	return f(ctx, rec)
}

type Record[Req, Res any] struct {
	Time     time.Time
	Duration time.Duration
	Req      Req
	Res      Res
	Err      error
}

type History[Req, Res any] struct {
	buf *ringbuf.Buffer[Record[Req, Res]]
}

var _ HistorySink[struct{}, struct{}] = (*History[struct{}, struct{}])(nil)

// NewHistory creates a bounded execution history. It returns nil if the
// allocation exceeds the default memory budget; use NewHistoryChecked to
// inspect errors or NewHistoryWithOptions to select an explicit budget.
func NewHistory[Req, Res any](capacity int) *History[Req, Res] {
	history, err := NewHistoryChecked[Req, Res](capacity)
	if err != nil {
		return nil
	}
	return history
}

// NewHistoryChecked creates a bounded execution history using the default
// memory budget and returns an error before allocating when the budget is
// exceeded or the backing array size is not representable.
func NewHistoryChecked[Req, Res any](capacity int) (*History[Req, Res], error) {
	return NewHistoryWithOptions[Req, Res](ringbuf.BufferOptions{
		Capacity:          capacity,
		MemoryBudgetBytes: ringbuf.DefaultMemoryBudgetBytes,
	})
}

// NewHistoryWithOptions creates a bounded execution history using explicit
// buffer options and returns an error if allocation validation fails.
func NewHistoryWithOptions[Req, Res any](options ringbuf.BufferOptions) (*History[Req, Res], error) {
	buffer, err := ringbuf.NewBufferWithOptions[Record[Req, Res]](options)
	if err != nil {
		return nil, err
	}
	return &History[Req, Res]{buf: buffer}, nil
}

func (h *History[Req, Res]) Push(rec Record[Req, Res]) {
	if h == nil || h.buf == nil {
		return
	}
	h.buf.Push(rec)
}

// Record implements HistorySink by pushing into the ring buffer. It never
// fails: a nil or zero History drops the record.
func (h *History[Req, Res]) Record(_ context.Context, rec Record[Req, Res]) error {
	h.Push(rec)
	return nil
}

func (h *History[Req, Res]) Snapshot() []Record[Req, Res] {
	if h == nil || h.buf == nil {
		return nil
	}
	return h.buf.Snapshot()
}

// HistoryMiddleware records the request after the handler returns or panics
// into the ring-buffer History. It does not deep-copy Req. Reassigned value
// fields on the handler's copy are not reflected, but mutations through
// shared pointers, maps, or slices are visible.
func HistoryMiddleware[Req, Res any](hist *History[Req, Res]) Middleware[Req, Res] {
	return HistorySinkMiddleware[Req, Res](hist)
}

// HistorySinkMiddleware records every call (including panicking ones, which
// are re-panicked after recording) into sink. Sink errors and sink panics
// are logged and never change the action's result. A nil sink disables
// recording entirely.
func HistorySinkMiddleware[Req, Res any](sink HistorySink[Req, Res]) Middleware[Req, Res] {
	if sink == nil {
		return func(next Fn[Req, Res]) Fn[Req, Res] { return next }
	}
	return func(next Fn[Req, Res]) Fn[Req, Res] {
		return func(ctx context.Context, req Req) (res Res, err error) {
			start := time.Now()
			defer func() {
				rec := Record[Req, Res]{
					Time:     start,
					Duration: time.Since(start),
					Req:      req,
					Res:      res,
					Err:      err,
				}
				if r := recover(); r != nil {
					// Record panicking calls, then re-panic.
					var zero Res
					rec.Res = zero
					rec.Err = xerr.PanicRecovery(r)
					recordHistorySink(ctx, sink, rec)
					panic(r)
				}
				recordHistorySink(ctx, sink, rec)
			}()
			res, err = next(ctx, req)
			return res, err
		}
	}
}

// recordHistorySink delivers one record, converting sink errors and sink
// panics into log lines so observability can never break execution.
func recordHistorySink[Req, Res any](ctx context.Context, sink HistorySink[Req, Res], rec Record[Req, Res]) {
	defer func() {
		if r := recover(); r != nil {
			slog.ErrorContext(ctx, "history_sink_panic", "error", r)
		}
	}()
	if err := sink.Record(ctx, rec); err != nil {
		slog.ErrorContext(ctx, "history_sink_failed", "error", err)
	}
}
