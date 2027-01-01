// Copyright 2018-2026 Marcin Polak. All rights reserved.
// Use of this source code is governed by an Apache-2.0 license
// that can be found in the LICENSE file.

package action_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/nexssp/kernel/action"
)

type collectingSink struct {
	mu      sync.Mutex
	records []action.Record[int, int]
}

func (s *collectingSink) Record(_ context.Context, rec action.Record[int, int]) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, rec)
	return nil
}

func (s *collectingSink) snapshot() []action.Record[int, int] {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]action.Record[int, int](nil), s.records...)
}

func TestHistorySink_ReceivesRecordsInOrder(t *testing.T) {
	t.Parallel()
	sink := &collectingSink{}
	built := action.New("sink.order", func(_ context.Context, req int) (int, error) {
		return req * 2, nil
	}).WithHistorySink(sink).Build()

	for i := range 3 {
		res, err := built.Do(t.Context(), i)
		if err != nil || res != i*2 {
			t.Fatalf("call %d: res=%d err=%v", i, res, err)
		}
	}
	records := sink.snapshot()
	if len(records) != 3 {
		t.Fatalf("records=%d, want 3", len(records))
	}
	for i, rec := range records {
		if rec.Req != i || rec.Res != i*2 || rec.Err != nil {
			t.Fatalf("record %d = %+v, want req=%d res=%d", i, rec, i, i*2)
		}
	}
	if built.History() != nil {
		t.Fatal("History() must stay nil for sink-based recording")
	}
}

func TestHistorySink_ErrorsDoNotBreakExecution(t *testing.T) {
	t.Parallel()
	sink := action.HistorySinkFunc[int, int](
		func(context.Context, action.Record[int, int]) error { return errors.New("disk full") })
	built := action.New("sink.err", func(_ context.Context, req int) (int, error) {
		return req + 1, nil
	}).RecordHistorySink(sink).Build()

	res, err := built.Do(t.Context(), 41)
	if err != nil || res != 42 {
		t.Fatalf("res=%d err=%v, want 42/nil despite sink error", res, err)
	}
}

func TestHistorySink_PanicDoesNotBreakExecution(t *testing.T) {
	t.Parallel()
	sink := action.HistorySinkFunc[int, int](
		func(context.Context, action.Record[int, int]) error { panic("sink exploded") })
	built := action.New("sink.panic", func(_ context.Context, req int) (int, error) {
		return req, nil
	}).WithHistorySink(sink).Build()

	res, err := built.Do(t.Context(), 7)
	if err != nil || res != 7 {
		t.Fatalf("res=%d err=%v, want 7/nil despite sink panic", res, err)
	}
}

func TestHistorySink_RecordsHandlerPanic(t *testing.T) {
	t.Parallel()
	sink := &collectingSink{}
	built := action.New("sink.handlerpanic", func(_ context.Context, _ int) (int, error) {
		panic("handler boom")
	}).WithHistorySink(sink).Build()

	// BuiltAction.Do recovers handler panics into errors; the sink must
	// still have recorded the panicking call with the panic as Err.
	if _, err := built.Do(t.Context(), 1); err == nil {
		t.Fatal("expected error from panicking handler")
	}
	records := sink.snapshot()
	if len(records) != 1 || records[0].Err == nil {
		t.Fatalf("records=%+v, want one record carrying the panic error", records)
	}
}

func TestHistorySink_NilSinkIsConfigError(t *testing.T) {
	t.Parallel()
	built := action.New("sink.nil", func(_ context.Context, req int) (int, error) {
		return req, nil
	}).WithHistorySink(nil).Build()

	if _, err := built.Do(t.Context(), 1); err == nil {
		t.Fatal("expected configuration error for nil sink")
	}
}

func TestHistory_AsSinkUsesRingBuffer(t *testing.T) {
	t.Parallel()
	hist := action.NewHistory[int, int](4)
	var sink action.HistorySink[int, int] = hist
	built := action.New("sink.ringbuf", func(_ context.Context, req int) (int, error) {
		return req * 10, nil
	}).WithHistorySink(sink).Build()

	if _, err := built.Do(t.Context(), 3); err != nil {
		t.Fatal(err)
	}
	records := hist.Snapshot()
	if len(records) != 1 || records[0].Res != 30 {
		t.Fatalf("ring buffer records=%+v, want one record res=30", records)
	}
}

func TestHistorySink_DefaultRingBufferUnchanged(t *testing.T) {
	t.Parallel()
	built, hist := action.New("sink.default", func(_ context.Context, req int) (int, error) {
		return req, nil
	}).WithHistory(2)

	if _, err := built.Build().Do(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	if got := hist.Snapshot(); len(got) != 1 {
		t.Fatalf("default history records=%d, want 1", len(got))
	}
}

func TestHistorySink_ConcurrentUse(t *testing.T) {
	t.Parallel()
	sink := &collectingSink{}
	built := action.New("sink.concurrent", func(_ context.Context, req int) (int, error) {
		return req, nil
	}).WithHistorySink(sink).Build()

	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 25 {
				if _, err := built.Do(t.Context(), w*100+i); err != nil {
					t.Errorf("call failed: %v", err)
					return
				}
			}
		})
	}
	wg.Wait()
	if got := len(sink.snapshot()); got != 200 {
		t.Fatalf("records=%d, want 200", got)
	}
}

func TestHistorySinkFunc_NilFuncFailsClosed(t *testing.T) {
	t.Parallel()
	var sink action.HistorySinkFunc[int, int]
	if err := sink.Record(t.Context(), action.Record[int, int]{}); err == nil {
		t.Fatal("expected validation error from nil HistorySinkFunc")
	}
}

// Builder history methods layer middleware: WithHistory(n) followed by
// WithHistorySink records to both destinations, and History() stays nil
// because the sink path owns the history fields.
func TestHistorySink_WithHistoryLayersBothDestinations(t *testing.T) {
	t.Parallel()
	sink := &collectingSink{}
	builder, hist := action.New("sink.layered", func(_ context.Context, req int) (int, error) {
		return req, nil
	}).WithHistory(4)
	built := builder.WithHistorySink(sink).Build()
	if built.History() != nil {
		t.Fatal("History() must be nil after WithHistorySink")
	}
	if _, err := built.Do(t.Context(), 9); err != nil {
		t.Fatal(err)
	}
	if got := len(hist.Snapshot()); got != 1 {
		t.Fatalf("ring buffer records=%d, want 1 (layered middleware still runs)", got)
	}
	if got := len(sink.snapshot()); got != 1 {
		t.Fatalf("sink records=%d, want 1", got)
	}
}
