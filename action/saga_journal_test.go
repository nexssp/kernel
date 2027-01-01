// Copyright 2018-2026 Marcin Polak. All rights reserved.
// Use of this source code is governed by an Apache-2.0 license
// that can be found in the LICENSE file.

package action_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/nexssp/kernel/action"
	"github.com/nexssp/kernel/xctx"
)

func sagaCtx(t *testing.T, id string) context.Context {
	t.Helper()
	return xctx.WithExecutionID(t.Context(), id)
}

func TestSagaJournal_ResumeSkipsCompletedSteps(t *testing.T) {
	t.Parallel()
	journal := action.NewMemorySagaJournal()

	var runs [3]atomic.Int32

	saga := action.NewSaga[string, string]("order.saga").
		Journal(journal).
		AddStep("reserve", func(_ context.Context, _ string) (string, error) {
			runs[0].Add(1)
			return "reserved", nil
		}, func(context.Context, string) error { return nil }).
		AddStep("charge", func(_ context.Context, _ string) (string, error) {
			runs[1].Add(1)
			return "charged", nil
		}, func(context.Context, string) error { return nil }).
		AddStep("ship", func(_ context.Context, _ string) (string, error) {
			runs[2].Add(1)
			return "shipped", nil
		}, nil).
		Build()

	// Simulate a prior process that completed "reserve" and died during
	// "charge" (step_started recorded, no completion, no failure).
	ctx := sagaCtx(t, "exec-resume-1")
	for _, event := range []action.SagaEvent{
		{Kind: action.SagaEventStarted},
		{Kind: action.SagaEventStepStarted, Step: "reserve", StepIndex: 0},
		{Kind: action.SagaEventStepCompleted, Step: "reserve", StepIndex: 0, Result: []byte(`"reserved"`)},
		{Kind: action.SagaEventStepStarted, Step: "charge", StepIndex: 1},
	} {
		if err := journal.Append(ctx, "exec-resume-1", event); err != nil {
			t.Fatal(err)
		}
	}

	// Resume: reserve must NOT re-run; charge executes and succeeds.
	result, err := saga.Do(ctx, "req")
	if err != nil {
		t.Fatalf("resume run failed: %v", err)
	}
	if !result.Success || result.Output != "shipped" {
		t.Fatalf("unexpected resume result: %+v", result)
	}
	if got := runs[0].Load(); got != 0 {
		t.Fatalf("reserve runs = %d, want 0 (seeded completed; must not re-run)", got)
	}
	if got := runs[1].Load(); got != 1 {
		t.Fatalf("charge runs = %d, want 1 (re-executed on resume, outcome was never recorded)", got)
	}
	if got := runs[2].Load(); got != 1 {
		t.Fatalf("ship runs = %d, want 1", got)
	}
}

func TestSagaJournal_ResumeContinuesRollbackAfterCrash(t *testing.T) {
	t.Parallel()
	inner := action.NewMemorySagaJournal()
	// Journal that silently drops the finished event to simulate a crash
	// after rollback completed but before the terminal event committed.
	dropFinished := atomic.Bool{}
	dropFinished.Store(true)
	journal := action.SagaJournalFunc{
		AppendFunc: func(ctx context.Context, id string, event action.SagaEvent) error {
			if dropFinished.Load() && event.Kind == action.SagaEventFinished {
				return nil // dropped, as if the process died first
			}
			return inner.Append(ctx, id, event)
		},
		LoadFunc: inner.Load,
	}

	var undos atomic.Int32
	failCharge := atomic.Bool{}
	failCharge.Store(true)
	saga := action.NewSaga[string, string]("rollback-resume.saga").
		Journal(journal).
		AddStep("reserve", func(_ context.Context, _ string) (string, error) { return "r", nil },
			func(context.Context, string) error { undos.Add(1); return nil }).
		AddStep("charge", func(_ context.Context, _ string) (string, error) {
			if failCharge.Load() {
				return "", errors.New("payment declined")
			}
			return "c", nil
		}, func(context.Context, string) error { undos.Add(1); return nil }).
		Build()

	ctx := sagaCtx(t, "exec-rollback-resume")
	if _, err := saga.Do(ctx, "req"); err == nil {
		t.Fatal("expected first run to fail at charge")
	}
	if got := undos.Load(); got != 1 {
		t.Fatalf("undos after first run = %d, want 1 (reserve compensated)", got)
	}

	// Resume: the recorded failure must NOT be retried forward; rollback
	// is already complete, so resume finishes it without re-running Undo.
	dropFinished.Store(false)
	failCharge.Store(false) // even if the step would now succeed
	result, err := saga.Do(ctx, "req")
	if err == nil {
		t.Fatal("rollback resume must return the recorded failure, not retry forward")
	}
	if result.Success || !result.RolledBack {
		t.Fatalf("unexpected rollback-resume result: %+v", result)
	}
	if got := undos.Load(); got != 1 {
		t.Fatalf("undo re-ran on rollback resume: %d, want 1", got)
	}
}

func TestSagaJournal_ResumeDoesNotRecompensate(t *testing.T) {
	t.Parallel()
	journal := action.NewMemorySagaJournal()

	var undos atomic.Int32
	failStep3 := atomic.Bool{}
	failStep3.Store(true)

	saga := action.NewSaga[string, string]("compensate.saga").
		Journal(journal).
		AddStep("a", func(_ context.Context, _ string) (string, error) { return "a", nil },
			func(context.Context, string) error { undos.Add(1); return nil }).
		AddStep("b", func(_ context.Context, _ string) (string, error) { return "b", nil },
			func(context.Context, string) error { undos.Add(1); return nil }).
		AddStep("c", func(_ context.Context, _ string) (string, error) {
			if failStep3.Load() {
				return "", errors.New("boom")
			}
			return "c", nil
		}, nil).
		Build()

	ctx := sagaCtx(t, "exec-comp-1")
	if _, err := saga.Do(ctx, "req"); err == nil {
		t.Fatal("expected failure at step c")
	}
	if got := undos.Load(); got != 2 {
		t.Fatalf("undos after first run = %d, want 2", got)
	}

	// Replay Do with the same ID: the saga already finished (terminal
	// event recorded), so replay must reconstruct the failed result
	// without running any compensation again.
	result, err := saga.Do(ctx, "req")
	if err == nil {
		t.Fatal("expected replayed failure")
	}
	if result.Success {
		t.Fatal("replayed result must be a failure")
	}
	if got := undos.Load(); got != 2 {
		t.Fatalf("undos re-ran on replay: %d, want 2", got)
	}
}

func TestSagaJournal_FinishedSagaReplaysTerminalResult(t *testing.T) {
	t.Parallel()
	journal := action.NewMemorySagaJournal()
	var runs atomic.Int32

	saga := action.NewSaga[int, int]("ok.saga").
		Journal(journal).
		AddStep("one", func(_ context.Context, _ int) (int, error) {
			runs.Add(1)
			return 1, nil
		}, nil).
		AddStep("two", func(_ context.Context, _ int) (int, error) {
			runs.Add(1)
			return 2, nil
		}, nil).
		Build()

	ctx := sagaCtx(t, "exec-ok-1")
	result, err := saga.Do(ctx, 0)
	if err != nil || !result.Success || result.Output != 2 {
		t.Fatalf("first run: result=%+v err=%v", result, err)
	}
	if got := runs.Load(); got != 2 {
		t.Fatalf("runs = %d, want 2", got)
	}

	replayed, err := saga.Do(ctx, 0)
	if err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if !replayed.Success || replayed.Output != 2 || replayed.StepsCount != 2 {
		t.Fatalf("unexpected replayed result: %+v", replayed)
	}
	if got := runs.Load(); got != 2 {
		t.Fatalf("steps re-ran on finished replay: runs = %d, want 2", got)
	}
}

func TestSagaJournal_LoadFailureAborts(t *testing.T) {
	t.Parallel()
	journal := action.SagaJournalFunc{
		AppendFunc: func(context.Context, string, action.SagaEvent) error { return nil },
		LoadFunc: func(context.Context, string) ([]action.SagaEvent, error) {
			return nil, errors.New("store unavailable")
		},
	}
	saga := action.NewSaga[string, string]("loadfail.saga").
		Journal(journal).
		AddStep("a", func(_ context.Context, _ string) (string, error) { return "a", nil }, nil).
		Build()

	if _, err := saga.Do(sagaCtx(t, "exec-loadfail"), "req"); err == nil {
		t.Fatal("expected journal load failure to abort the saga")
	}
}

func TestSagaJournal_NoExecutionIDBehavesInMemory(t *testing.T) {
	t.Parallel()
	journal := action.NewMemorySagaJournal()
	var runs atomic.Int32
	saga := action.NewSaga[string, string]("noid.saga").
		Journal(journal).
		AddStep("a", func(_ context.Context, _ string) (string, error) {
			runs.Add(1)
			return "a", nil
		}, nil).
		Build()

	// No execution ID in context: journaling skipped, step runs every time.
	for i := range 2 {
		result, err := saga.Do(t.Context(), "req")
		if err != nil || !result.Success {
			t.Fatalf("run %d: result=%+v err=%v", i, result, err)
		}
	}
	if got := runs.Load(); got != 2 {
		t.Fatalf("runs = %d, want 2 (no resume without execution ID)", got)
	}
	// The memory journal rejects empty execution IDs outright so unrelated
	// executions can never collide in one bucket.
	if _, err := journal.Load(t.Context(), ""); err == nil {
		t.Fatal("expected validation error for empty execution ID")
	}
}

func TestSagaJournal_OptionalStepSkipIsJournaled(t *testing.T) {
	t.Parallel()
	journal := action.NewMemorySagaJournal()
	var optionalRuns atomic.Int32
	saga := action.NewSaga[string, string]("opt.saga").
		Journal(journal).
		AddStep("main", func(_ context.Context, _ string) (string, error) { return "m", nil }, nil).
		AddOptionalStep("maybe", func(_ context.Context, _ string) (string, error) {
			optionalRuns.Add(1)
			return "", errors.New("not available")
		}, nil).
		Build()

	ctx := sagaCtx(t, "exec-opt-1")
	result, err := saga.Do(ctx, "req")
	if err != nil || !result.Success {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	// Resume: optional step recorded skipped, must not re-run.
	if _, err := saga.Do(ctx, "req"); err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	if got := optionalRuns.Load(); got != 1 {
		t.Fatalf("optional step runs = %d, want 1 (skipped on resume)", got)
	}
}

func TestMemorySagaJournal_ConcurrentAppendLoad(t *testing.T) {
	t.Parallel()
	journal := action.NewMemorySagaJournal()
	ctx := t.Context()
	done := make(chan struct{}, 8)
	for w := range 8 {
		go func(w int) {
			id := fmt.Sprintf("exec-%d", w%3)
			for i := range 50 {
				_ = journal.Append(ctx, id, action.SagaEvent{Kind: action.SagaEventStepStarted, Step: "s", StepIndex: i})
				_, _ = journal.Load(ctx, id)
			}
			done <- struct{}{}
		}(w)
	}
	for range 8 {
		<-done
	}
	events, err := journal.Load(ctx, "exec-0")
	if err != nil {
		t.Fatal(err)
	}
	if len(events) == 0 {
		t.Fatal("expected events for exec-0")
	}
	for i, event := range events {
		if event.Seq != int64(i)+1 {
			t.Fatalf("event %d has seq %d, want %d", i, event.Seq, i+1)
		}
	}
}

// seedSagaJournal writes events directly, simulating a prior process.
func seedSagaJournal(t *testing.T, journal *action.MemorySagaJournal, id string, events ...action.SagaEvent) {
	t.Helper()
	for i := range events {
		if err := journal.Append(t.Context(), id, events[i]); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSagaJournal_PartialRollbackResumeUndoesOnlyRemaining(t *testing.T) {
	t.Parallel()
	journal := action.NewMemorySagaJournal()
	// Prior run: a, b completed; c failed; b already compensated; crash
	// before a was compensated (no finished event).
	seedSagaJournal(t, journal, "exec-partial",
		action.SagaEvent{Kind: action.SagaEventStarted, Saga: "partial.saga"},
		action.SagaEvent{Kind: action.SagaEventStepCompleted, Saga: "partial.saga", Step: "a", StepIndex: 0},
		action.SagaEvent{Kind: action.SagaEventStepCompleted, Saga: "partial.saga", Step: "b", StepIndex: 1},
		action.SagaEvent{Kind: action.SagaEventStepFailed, Saga: "partial.saga", Step: "c", StepIndex: 2, Error: "boom"},
		action.SagaEvent{Kind: action.SagaEventCompensationCompleted, Saga: "partial.saga", Step: "b", StepIndex: 1},
	)

	var undos [3]atomic.Int32
	saga := action.NewSaga[string, string]("partial.saga").
		Journal(journal).
		AddStep("a", func(_ context.Context, _ string) (string, error) { return "a", nil },
			func(context.Context, string) error { undos[0].Add(1); return nil }).
		AddStep("b", func(_ context.Context, _ string) (string, error) { return "b", nil },
			func(context.Context, string) error { undos[1].Add(1); return nil }).
		AddStep("c", func(_ context.Context, _ string) (string, error) { return "c", nil }, nil).
		Build()

	result, err := saga.Do(sagaCtx(t, "exec-partial"), "req")
	if err == nil {
		t.Fatal("expected recorded failure on rollback resume")
	}
	if result.Success || !result.RolledBack {
		t.Fatalf("result=%+v, want failed+rolled back", result)
	}
	if got := undos[0].Load(); got != 1 {
		t.Fatalf("a undos = %d, want 1 (remaining compensation)", got)
	}
	if got := undos[1].Load(); got != 0 {
		t.Fatalf("b undos = %d, want 0 (already compensated before crash)", got)
	}
}

func TestSagaJournal_CompensationWithoutFailureFailsClosed(t *testing.T) {
	t.Parallel()
	journal := action.NewMemorySagaJournal()
	// Corrupt journal: compensation recorded with no step failure. Resume
	// must fail closed, never run forward past the compensated step.
	seedSagaJournal(t, journal, "exec-corrupt",
		action.SagaEvent{Kind: action.SagaEventStarted, Saga: "corrupt.saga"},
		action.SagaEvent{Kind: action.SagaEventStepCompleted, Saga: "corrupt.saga", Step: "a", StepIndex: 0},
		action.SagaEvent{Kind: action.SagaEventCompensationCompleted, Saga: "corrupt.saga", Step: "a", StepIndex: 0},
	)

	var runs atomic.Int32
	saga := action.NewSaga[string, string]("corrupt.saga").
		Journal(journal).
		AddStep("a", func(_ context.Context, _ string) (string, error) {
			runs.Add(1)
			return "a", nil
		}, nil).
		AddStep("b", func(_ context.Context, _ string) (string, error) {
			runs.Add(1)
			return "b", nil
		}, nil).
		Build()

	if _, err := saga.Do(sagaCtx(t, "exec-corrupt"), "req"); err == nil {
		t.Fatal("expected fail-closed conflict on corrupt journal")
	}
	if got := runs.Load(); got != 0 {
		t.Fatalf("steps ran = %d, want 0 on corrupt journal", got)
	}
}

func TestSagaJournal_OutOfRangeAndMismatchedEventsFailClosed(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		events []action.SagaEvent
	}{
		{"out of range failed index", []action.SagaEvent{
			{Kind: action.SagaEventStepFailed, Saga: "x.saga", Step: "zzz", StepIndex: 9, Error: "boom"},
			{Kind: action.SagaEventFinished, Saga: "x.saga"},
		}},
		{"negative index", []action.SagaEvent{
			{Kind: action.SagaEventStepCompleted, Saga: "x.saga", Step: "a", StepIndex: -1},
		}},
		{"step name mismatch", []action.SagaEvent{
			{Kind: action.SagaEventStepCompleted, Saga: "x.saga", Step: "renamed", StepIndex: 0},
		}},
		{"foreign saga", []action.SagaEvent{
			{Kind: action.SagaEventStepCompleted, Saga: "other.saga", Step: "a", StepIndex: 0},
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			journal := action.NewMemorySagaJournal()
			seedSagaJournal(t, journal, "exec-bad", tc.events...)
			saga := action.NewSaga[string, string]("x.saga").
				Journal(journal).
				AddStep("a", func(_ context.Context, _ string) (string, error) { return "a", nil }, nil).
				AddStep("b", func(_ context.Context, _ string) (string, error) { return "b", nil }, nil).
				Build()
			if _, err := saga.Do(sagaCtx(t, "exec-bad"), "req"); err == nil {
				t.Fatal("expected fail-closed error, got success (or panic)")
			}
		})
	}
}

func TestSagaJournal_CanceledStepFailureIsPersisted(t *testing.T) {
	t.Parallel()
	journal := action.NewMemorySagaJournal()
	saga := action.NewSaga[string, string]("cancel.saga").
		Journal(journal).
		AddStep("a", func(_ context.Context, _ string) (string, error) { return "a", nil },
			func(context.Context, string) error { return nil }).
		AddStep("b", func(ctx context.Context, _ string) (string, error) {
			return "", ctx.Err()
		}, nil).
		Build()

	ctx, cancel := context.WithCancel(sagaCtx(t, "exec-cancel"))
	cancel() // caller cancels before/at failure: StepFailed must still persist
	if _, err := saga.Do(ctx, "req"); err == nil {
		t.Fatal("expected failure")
	}
	events, err := journal.Load(t.Context(), "exec-cancel")
	if err != nil {
		t.Fatal(err)
	}
	foundFailed := false
	for _, event := range events {
		if event.Kind == action.SagaEventStepFailed {
			foundFailed = true
		}
	}
	if !foundFailed {
		t.Fatalf("StepFailed event not persisted under canceled ctx; events=%v", events)
	}
}

func TestSagaJournal_CorruptResultJSONFailsClosed(t *testing.T) {
	t.Parallel()
	journal := action.NewMemorySagaJournal()
	seedSagaJournal(t, journal, "exec-badjson",
		action.SagaEvent{Kind: action.SagaEventStarted, Saga: "json.saga"},
		action.SagaEvent{Kind: action.SagaEventStepCompleted, Saga: "json.saga", Step: "a", StepIndex: 0, Result: []byte(`{"not":"a string"}`)},
	)
	saga := action.NewSaga[string, string]("json.saga").
		Journal(journal).
		AddStep("a", func(_ context.Context, _ string) (string, error) { return "a", nil }, nil).
		AddStep("b", func(_ context.Context, _ string) (string, error) { return "b", nil }, nil).
		Build()

	if _, err := saga.Do(sagaCtx(t, "exec-badjson"), "req"); err == nil {
		t.Fatal("expected fail-closed error on incompatible recorded result")
	}
}

func TestSagaJournal_StepCompletedAppendErrorAborts(t *testing.T) {
	t.Parallel()
	var step2Runs atomic.Int32
	journal := action.SagaJournalFunc{
		AppendFunc: func(_ context.Context, _ string, event action.SagaEvent) error {
			if event.Kind == action.SagaEventStepCompleted {
				return errors.New("disk full")
			}
			return nil
		},
		LoadFunc: func(context.Context, string) ([]action.SagaEvent, error) { return nil, nil },
	}
	saga := action.NewSaga[string, string]("appendfail.saga").
		Journal(journal).
		AddStep("a", func(_ context.Context, _ string) (string, error) { return "a", nil }, nil).
		AddStep("b", func(_ context.Context, _ string) (string, error) {
			step2Runs.Add(1)
			return "b", nil
		}, nil).
		Build()

	if _, err := saga.Do(sagaCtx(t, "exec-appendfail"), "req"); err == nil {
		t.Fatal("expected abort on step_completed append failure")
	}
	if got := step2Runs.Load(); got != 0 {
		t.Fatalf("step b ran = %d, want 0 (abort before next step)", got)
	}
}

func TestSagaJournal_PanicInStepAndUndoPersisted(t *testing.T) {
	t.Parallel()
	journal := action.NewMemorySagaJournal()
	saga := action.NewSaga[string, string]("panic.saga").
		Journal(journal).
		AddStep("a", func(_ context.Context, _ string) (string, error) { return "a", nil },
			func(context.Context, string) error { panic("undo panic") }).
		AddStep("b", func(_ context.Context, _ string) (string, error) { panic("step panic") }, nil).
		Build()

	if _, err := saga.Do(sagaCtx(t, "exec-panic"), "req"); err == nil {
		t.Fatal("expected failure from panicking step")
	}
	events, err := journal.Load(t.Context(), "exec-panic")
	if err != nil {
		t.Fatal(err)
	}
	var sawFailed, sawCompFailed bool
	for _, event := range events {
		switch event.Kind {
		case action.SagaEventStepFailed:
			sawFailed = true
		case action.SagaEventCompensationFailed:
			sawCompFailed = true
		case action.SagaEventStarted, action.SagaEventStepStarted, action.SagaEventStepCompleted,
			action.SagaEventStepSkipped, action.SagaEventCompensationStarted,
			action.SagaEventCompensationCompleted, action.SagaEventFinished:
		}
	}
	if !sawFailed || !sawCompFailed {
		t.Fatalf("expected StepFailed and CompensationFailed persisted, got failed=%v compFailed=%v events=%v", sawFailed, sawCompFailed, events)
	}
}

func TestSagaJournal_MoreThanMaxStepsResume(t *testing.T) {
	t.Parallel()
	journal := action.NewMemorySagaJournal()
	const total = action.MaxSagaSteps + 3
	builder := action.NewSaga[int, int]("big.saga").Journal(journal)
	for i := range total {
		step := i
		builder = builder.AddStep(fmt.Sprintf("s%d", step),
			func(_ context.Context, _ int) (int, error) { return step, nil }, nil)
	}
	saga := builder.Build()

	ctx := sagaCtx(t, "exec-big")
	result, err := saga.Do(ctx, 0)
	if err != nil || !result.Success {
		t.Fatalf("first run: result success=%v err=%v", result.Success, err)
	}
	if result.StepsCount != total || result.Output != total-1 {
		t.Fatalf("steps=%d output=%d, want %d/%d", result.StepsCount, result.Output, total, total-1)
	}
	replayed, err := saga.Do(ctx, 0)
	if err != nil || !replayed.Success || replayed.StepsCount != total || replayed.Output != total-1 {
		t.Fatalf("replay: %+v err=%v", replayed, err)
	}
}

func TestSagaJournal_NilJournalAndAsAction(t *testing.T) {
	t.Parallel()
	saga := action.NewSaga[string, string]("nil.saga").
		Journal(nil).
		AddStep("a", func(_ context.Context, _ string) (string, error) { return "a", nil }, nil).
		Build()
	result, err := saga.Do(sagaCtx(t, "exec-nil"), "req")
	if err != nil || !result.Success {
		t.Fatalf("nil journal must behave in-memory: %+v err=%v", result, err)
	}

	journal := action.NewMemorySagaJournal()
	saga2 := action.NewSaga[string, string]("asaction.saga").
		Journal(journal).
		AddStep("a", func(_ context.Context, _ string) (string, error) { return "a", nil }, nil).
		Build()
	act := saga2.AsAction()
	result2, err := act.Do(sagaCtx(t, "exec-asaction"), "req")
	if err != nil || !result2.Success {
		t.Fatalf("AsAction with journal: %+v err=%v", result2, err)
	}
	events, err := journal.Load(t.Context(), "exec-asaction")
	if err != nil {
		t.Fatal(err)
	}
	if len(events) == 0 {
		t.Fatal("expected journal events via AsAction")
	}
}

func TestMemorySagaJournal_BoundedAndDelete(t *testing.T) {
	t.Parallel()
	journal := action.NewMemorySagaJournalWithLimit(2)
	ctx := t.Context()
	for _, id := range []string{"e1", "e2", "e3"} {
		if err := journal.Append(ctx, id, action.SagaEvent{Kind: action.SagaEventStarted}); err != nil {
			t.Fatal(err)
		}
	}
	// Oldest (e1) evicted.
	if events, err := journal.Load(ctx, "e1"); err != nil || len(events) != 0 {
		t.Fatalf("e1 events=%d err=%v, want evicted", len(events), err)
	}
	if events, err := journal.Load(ctx, "e3"); err != nil || len(events) != 1 {
		t.Fatalf("e3 events=%d err=%v, want 1", len(events), err)
	}
	journal.Delete("e3")
	if events, err := journal.Load(ctx, "e3"); err != nil || len(events) != 0 {
		t.Fatalf("e3 after Delete events=%d err=%v, want 0", len(events), err)
	}
	if err := journal.Append(ctx, "", action.SagaEvent{Kind: action.SagaEventStarted}); err == nil {
		t.Fatal("expected validation error for empty execution ID")
	}
}

// TestSagaJournal_MoreThanMaxStepsRollbackResume exercises rollback resume
// past MaxSagaSteps: the failing step sits in the overflow region, and
// compensation must walk back across the inline/overflow boundary.
func TestSagaJournal_MoreThanMaxStepsRollbackResume(t *testing.T) {
	t.Parallel()
	journal := action.NewMemorySagaJournal()
	const total = action.MaxSagaSteps + 3
	failAt := total - 1

	var undos atomic.Int32
	builder := action.NewSaga[int, int]("bigrollback.saga").Journal(journal)
	for i := range total {
		step := i
		builder = builder.AddStep(fmt.Sprintf("s%d", step),
			func(_ context.Context, _ int) (int, error) { return step, nil },
			func(context.Context, int) error { undos.Add(1); return nil })
	}
	// Prior run: steps 0..failAt-1 completed, step failAt failed, crash
	// before any compensation or finished event.
	events := []action.SagaEvent{{Kind: action.SagaEventStarted, Saga: "bigrollback.saga"}}
	for i := range failAt {
		events = append(events, action.SagaEvent{
			Kind: action.SagaEventStepCompleted, Saga: "bigrollback.saga",
			Step: fmt.Sprintf("s%d", i), StepIndex: i, Result: []byte(strconv.Itoa(i)),
		})
	}
	events = append(events, action.SagaEvent{
		Kind: action.SagaEventStepFailed, Saga: "bigrollback.saga",
		Step: fmt.Sprintf("s%d", failAt), StepIndex: failAt, Error: "boom",
	})
	seedSagaJournal(t, journal, "exec-bigrollback", events...)

	saga := builder.Build()
	result, err := saga.Do(sagaCtx(t, "exec-bigrollback"), 0)
	if err == nil {
		t.Fatal("expected recorded failure on rollback resume")
	}
	if result.Success || !result.RolledBack {
		t.Fatalf("result success=%v rolledBack=%v, want failed+rolled back", result.Success, result.RolledBack)
	}
	if result.StepsCount != failAt+1 {
		t.Fatalf("steps=%d, want %d (completed prefix + failed step)", result.StepsCount, failAt+1)
	}
	if got := undos.Load(); got != int32(failAt) {
		t.Fatalf("undos=%d, want %d (every completed step compensated once)", got, failAt)
	}
}
