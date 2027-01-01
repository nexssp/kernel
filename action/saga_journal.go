// Copyright 2018-2026 Marcin Polak. All rights reserved.
// Use of this source code is governed by an Apache-2.0 license
// that can be found in the LICENSE file.

package action

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nexssp/kernel/xerr"
)

// SagaEventKind identifies one transition in a journaled saga execution.
type SagaEventKind string

const (
	// SagaEventStarted is recorded once, before the first forward step runs.
	SagaEventStarted SagaEventKind = "started"
	// SagaEventStepStarted is recorded before a forward step runs. It marks
	// the step as in-flight: a crash after this event but before
	// SagaEventStepCompleted leaves the step outcome unknown, and resume
	// re-executes it (steps must therefore be idempotent under replay, or
	// guard themselves with an idempotency key).
	SagaEventStepStarted SagaEventKind = "step_started"
	// SagaEventStepCompleted is recorded after a forward step succeeds.
	SagaEventStepCompleted SagaEventKind = "step_completed"
	// SagaEventStepSkipped is recorded when an optional step fails and is
	// skipped without triggering rollback.
	SagaEventStepSkipped SagaEventKind = "step_skipped"
	// SagaEventStepFailed is recorded when a mandatory step fails. It is
	// always appended with a detached (uncanceled) bounded context so a
	// canceled caller context cannot lose the failure record.
	SagaEventStepFailed SagaEventKind = "step_failed"
	// SagaEventCompensationStarted is recorded before an Undo runs.
	SagaEventCompensationStarted SagaEventKind = "compensation_started"
	// SagaEventCompensationCompleted is recorded after an Undo succeeds.
	SagaEventCompensationCompleted SagaEventKind = "compensation_completed"
	// SagaEventCompensationFailed is recorded after an Undo fails. Policy:
	// a failed compensation is NOT retried on resume (see SagaJournal).
	// Retrying a permanently broken Undo would loop forever; the failure
	// stays visible in the replayed result's CompensationErrors instead.
	SagaEventCompensationFailed SagaEventKind = "compensation_failed"
	// SagaEventFinished is recorded when the saga reaches a terminal state
	// (success, or failure after rollback).
	SagaEventFinished SagaEventKind = "finished"
)

// SagaEvent is one durable record of a journaled saga execution. Events for
// one execution are totally ordered by Seq (assigned by the journal on
// append, starting at 1). Saga names the owning saga on every event so
// resume can verify the journal belongs to this saga definition. Error
// carries the step/compensation error text for failed events. Result is the
// JSON-encoded step result for SagaEventStepCompleted events when the step
// result is JSON-marshalable; it is empty otherwise (the step is still
// skipped on resume, but its output is not replayed — on resume the running
// "last result" then still holds the previous step's output. Sagas that mix
// marshalable and non-marshalable step results should not rely on Output
// after such a step across a crash boundary.
type SagaEvent struct {
	Seq        int64         `json:"seq"`
	Kind       SagaEventKind `json:"kind"`
	Saga       string        `json:"saga,omitempty"`
	Step       string        `json:"step,omitempty"`
	StepIndex  int           `json:"step_index"`
	Error      string        `json:"error,omitempty"`
	Result     []byte        `json:"result,omitempty"`
	DurationMs int64         `json:"duration_ms,omitempty"`
	At         time.Time     `json:"at"`
}

// SagaJournal persists saga execution progress so a crashed or restarted
// process can resume a saga without re-running completed steps and without
// losing compensation obligations. Implementations must be safe for
// concurrent use and must preserve execution IDs exactly (they are opaque
// strings and may contain NUL bytes).
//
// Append is called before the transition it describes takes effect whenever
// losing the record would be unsafe (started/step_started/
// compensation_started), and after it otherwise. Errors may be ambiguous: an
// implementation can commit an event and then return an error, so callers
// must not treat a failed append as proof that no record was stored. On
// resume, Load returns the committed prefix; the saga reconciles from it
// and fails closed (Conflict) on any inconsistency: out-of-range step
// indexes, step-name mismatches, a foreign saga name, or compensation
// events without a preceding step failure.
//
// Single-writer requirement: at most one goroutine/process may execute a
// given executionID at a time. SagaJournal.Append has no optimistic-
// concurrency token, so callers running concurrent Do calls with the same
// execution ID must serialize externally (for example Builder.ExclusiveFenced
// with a per-execution key, or a database unique constraint / lease). This
// applies to MemorySagaJournal too: its mutex only guards the internal
// map/slice — two concurrent Do calls with the same executionID would both
// Load, execute steps twice, and interleave events. Durable implementations
// should additionally enforce single-writer with their store's
// transaction/lease primitives.
//
// Compensation retry policy: a step whose Undo failed
// (SagaEventCompensationFailed) is not re-undone on resume. The failure is
// surfaced in the result instead of risking an infinite retry loop against
// a permanently broken Undo.
//
// Execution identity comes from xctx.ExecutionIDFrom(ctx). When no execution
// ID is present, journaling is skipped entirely and the saga behaves exactly
// as the in-memory implementation.
type SagaJournal interface {
	Append(ctx context.Context, executionID string, event SagaEvent) error
	Load(ctx context.Context, executionID string) ([]SagaEvent, error)
}

// DefaultMemorySagaJournalMaxExecutions bounds the number of executions a
// MemorySagaJournal retains. Oldest executions are evicted (FIFO) beyond it.
const DefaultMemorySagaJournalMaxExecutions = 1024

// MemorySagaJournal is a process-local SagaJournal. It is suitable for
// tests and short-lived single-process use; distributed deployments should
// supply a durable implementation (database, object storage, WAL, ...).
// Memory is bounded: at most maxExecutions executions are retained (oldest
// evicted first), and finished executions can be dropped explicitly with
// Delete. A zero-value MemorySagaJournal uses the default bound.
//
// Eviction is FIFO by first-append order and does not distinguish finished
// from in-flight executions: if more than maxExecutions sagas overlap
// concurrently without Delete, an in-flight execution can be evicted, and
// its next Append starts over at Seq 1 without the earlier records (resume
// then re-derives state from the surviving prefix). Size the bound above
// the expected number of concurrent executions, or Delete finished
// executions promptly.
type MemorySagaJournal struct {
	mu            sync.Mutex
	events        map[string][]SagaEvent
	order         []string // execution IDs in first-append order, for FIFO eviction
	maxExecutions int
}

// NewMemorySagaJournal creates an empty in-memory saga journal retaining at
// most DefaultMemorySagaJournalMaxExecutions executions.
func NewMemorySagaJournal() *MemorySagaJournal {
	return &MemorySagaJournal{
		events:        make(map[string][]SagaEvent),
		maxExecutions: DefaultMemorySagaJournalMaxExecutions,
	}
}

// NewMemorySagaJournalWithLimit creates an in-memory saga journal retaining
// at most maxExecutions executions (oldest evicted first). A non-positive
// limit uses DefaultMemorySagaJournalMaxExecutions.
func NewMemorySagaJournalWithLimit(maxExecutions int) *MemorySagaJournal {
	if maxExecutions <= 0 {
		maxExecutions = DefaultMemorySagaJournalMaxExecutions
	}
	return &MemorySagaJournal{events: make(map[string][]SagaEvent), maxExecutions: maxExecutions}
}

func (j *MemorySagaJournal) limitLocked() int {
	if j.maxExecutions > 0 {
		return j.maxExecutions
	}
	return DefaultMemorySagaJournalMaxExecutions
}

// Append assigns the next sequence number for the execution and stores a
// copy of the event. An empty execution ID is rejected: it would collide
// unrelated executions into one bucket.
func (j *MemorySagaJournal) Append(_ context.Context, executionID string, event SagaEvent) error {
	if j == nil {
		return xerr.Validation("saga journal: journal is nil")
	}
	if executionID == "" {
		return xerr.Validation("saga journal: execution ID is required")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.events == nil {
		j.events = make(map[string][]SagaEvent)
	}
	if _, exists := j.events[executionID]; !exists {
		j.order = append(j.order, executionID)
	}
	stored := event
	stored.Seq = int64(len(j.events[executionID])) + 1
	if event.Result != nil {
		stored.Result = append([]byte(nil), event.Result...)
	}
	j.events[executionID] = append(j.events[executionID], stored)
	j.evictLocked()
	return nil
}

// evictLocked drops oldest executions until within the bound. Caller holds mu.
func (j *MemorySagaJournal) evictLocked() {
	for len(j.events) > j.limitLocked() && len(j.order) > 0 {
		oldest := j.order[0]
		j.order = j.order[1:]
		delete(j.events, oldest)
	}
}

// Load returns a copy of the committed events for the execution in order.
func (j *MemorySagaJournal) Load(_ context.Context, executionID string) ([]SagaEvent, error) {
	if j == nil {
		return nil, xerr.Validation("saga journal: journal is nil")
	}
	if executionID == "" {
		return nil, xerr.Validation("saga journal: execution ID is required")
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	stored := j.events[executionID]
	out := make([]SagaEvent, len(stored))
	for i := range stored {
		out[i] = stored[i]
		if stored[i].Result != nil {
			out[i].Result = append([]byte(nil), stored[i].Result...)
		}
	}
	return out, nil
}

// Delete drops all events for an execution, freeing its memory. Deleting an
// unknown execution is a no-op.
func (j *MemorySagaJournal) Delete(executionID string) {
	if j == nil {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	delete(j.events, executionID)
	for i, id := range j.order {
		if id == executionID {
			j.order = append(j.order[:i], j.order[i+1:]...)
			break
		}
	}
}

var (
	_ SagaJournal = (*MemorySagaJournal)(nil)
	_ SagaJournal = SagaJournalFunc{}
)

// SagaJournalFunc adapts a pair of functions to the SagaJournal interface.
type SagaJournalFunc struct {
	AppendFunc func(ctx context.Context, executionID string, event SagaEvent) error
	LoadFunc   func(ctx context.Context, executionID string) ([]SagaEvent, error)
}

// Append implements SagaJournal.
func (f SagaJournalFunc) Append(ctx context.Context, executionID string, event SagaEvent) error {
	if f.AppendFunc == nil {
		return xerr.Validation("saga journal: AppendFunc is nil")
	}
	return f.AppendFunc(ctx, executionID, event)
}

// Load implements SagaJournal.
func (f SagaJournalFunc) Load(ctx context.Context, executionID string) ([]SagaEvent, error) {
	if f.LoadFunc == nil {
		return nil, xerr.Validation("saga journal: LoadFunc is nil")
	}
	return f.LoadFunc(ctx, executionID)
}

// sagaJournalState reconciles a loaded event prefix into per-step resume
// state. Only the committed prefix matters: events after a terminal
// "finished" event are ignored, and a step with step_started but no
// completion is treated as not completed (it re-runs on resume).
type sagaJournalState struct {
	completed            map[int]SagaEvent // step index -> completion event
	skipped              map[int]SagaEvent
	compensated          map[int]bool
	compensationFailures map[int]string
	failed               *SagaEvent
	finished             bool
}

// reconcileSagaEvents validates and folds a committed event prefix.
// stepNames is the current saga definition (index -> name); sagaName is the
// expected owning saga. Any inconsistency — out-of-range index, step-name
// mismatch, foreign saga, compensation without a step failure — fails
// closed with a Conflict error instead of guessing.
func reconcileSagaEvents(events []SagaEvent, sagaName string, stepNames []string) (sagaJournalState, error) {
	state := sagaJournalState{
		completed:            make(map[int]SagaEvent),
		skipped:              make(map[int]SagaEvent),
		compensated:          make(map[int]bool),
		compensationFailures: make(map[int]string),
	}
	conflict := func(format string, args ...any) (sagaJournalState, error) {
		return sagaJournalState{}, xerr.Conflict(fmt.Sprintf("saga journal: "+format, args...))
	}
	for idx := range events {
		event := &events[idx]
		if event.Saga != "" && event.Saga != sagaName {
			return conflict("event %s belongs to saga %q, not %q", event.Kind, event.Saga, sagaName)
		}
		switch event.Kind {
		case SagaEventStarted, SagaEventStepStarted:
			// Informational only; no resume state changes.
		case SagaEventFinished:
			state.finished = true
			return state, nil
		case SagaEventStepCompleted, SagaEventStepSkipped, SagaEventStepFailed,
			SagaEventCompensationStarted, SagaEventCompensationCompleted, SagaEventCompensationFailed:
			if err := state.applyStepEvent(event, sagaName, stepNames); err != nil {
				return sagaJournalState{}, err
			}
		default:
			return conflict("unknown saga event kind %q", event.Kind)
		}
	}
	return state, nil
}

// applyStepEvent validates one step/compensation event against the current
// saga definition and folds it into the resume state. Caller guarantees
// event.Kind is one of the step/compensation kinds.
func (state *sagaJournalState) applyStepEvent(event *SagaEvent, sagaName string, stepNames []string) error {
	conflict := func(format string, args ...any) error {
		return xerr.Conflict(fmt.Sprintf("saga journal: "+format, args...))
	}
	if event.StepIndex < 0 || event.StepIndex >= len(stepNames) {
		return conflict("event %s has out-of-range step index %d for saga %q (%d steps)",
			event.Kind, event.StepIndex, sagaName, len(stepNames))
	}
	if event.Step != "" && event.Step != stepNames[event.StepIndex] {
		return conflict("event %s step %d is named %q, current definition is %q",
			event.Kind, event.StepIndex, event.Step, stepNames[event.StepIndex])
	}
	switch event.Kind {
	case SagaEventStarted, SagaEventStepStarted, SagaEventFinished:
		// Handled by the caller; unreachable here.
	case SagaEventStepCompleted:
		state.completed[event.StepIndex] = *event
		delete(state.skipped, event.StepIndex)
	case SagaEventStepSkipped:
		if _, done := state.completed[event.StepIndex]; !done {
			state.skipped[event.StepIndex] = *event
		}
	case SagaEventStepFailed:
		failed := *event
		state.failed = &failed
	case SagaEventCompensationStarted:
		if state.failed == nil {
			return conflict("compensation for step %d recorded without a step failure", event.StepIndex)
		}
	case SagaEventCompensationCompleted:
		if state.failed == nil {
			return conflict("compensation completion for step %d recorded without a step failure", event.StepIndex)
		}
		state.compensated[event.StepIndex] = true
	case SagaEventCompensationFailed:
		if state.failed == nil {
			return conflict("compensation failure for step %d recorded without a step failure", event.StepIndex)
		}
		state.compensationFailures[event.StepIndex] = event.Error
	}
	return nil
}

// DefaultSagaJournalAppendTimeout bounds a single journal append made on a
// detached context during rollback / failure recording.
const DefaultSagaJournalAppendTimeout = 30 * time.Second

// sagaJournalWriter appends events for one execution. Forward-progress
// appends (started/step_started/step_completed/step_skipped) use the caller
// context and fail the saga on error: proceeding without the record could
// lose compensation obligations. Rollback appends use a detached, bounded
// context and are logged-and-continued on error, because rollback itself
// must not be blocked by the journal — the compensation outcome events are
// best-effort once the failure is recorded, and reconciliation fails closed
// on any resulting inconsistency at resume.
type sagaJournalWriter struct {
	journal     SagaJournal
	executionID string
	saga        string
	timeout     time.Duration
}

func (w *sagaJournalWriter) append(ctx context.Context, event SagaEvent) error {
	if w == nil || w.journal == nil {
		return nil
	}
	event.Saga = w.saga
	event.At = time.Now()
	if err := w.journal.Append(ctx, w.executionID, event); err != nil {
		return xerr.Unavailable(
			fmt.Sprintf("saga journal append failed for %s %q", event.Kind, event.Step), err)
	}
	return nil
}

// appendRollback appends on a detached bounded context (caller cancellation
// must not lose failure/compensation records) and logs instead of failing.
func (w *sagaJournalWriter) appendRollback(ctx context.Context, event SagaEvent) {
	if w == nil || w.journal == nil {
		return
	}
	timeout := w.timeout
	if timeout <= 0 {
		timeout = DefaultSagaJournalAppendTimeout
	}
	appendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	if err := w.append(appendCtx, event); err != nil {
		slog.ErrorContext(ctx, "saga_journal_rollback_append_failed",
			"saga", w.saga, "kind", string(event.Kind), "step", event.Step, "error", err)
	}
}

// appendDetached appends on a detached bounded context but reports errors
// to the caller. Used for forward-progress records that must survive a
// caller cancellation landing at an unlucky moment (step_completed).
func (w *sagaJournalWriter) appendDetached(ctx context.Context, event SagaEvent) error {
	if w == nil || w.journal == nil {
		return nil
	}
	timeout := w.timeout
	if timeout <= 0 {
		timeout = DefaultSagaJournalAppendTimeout
	}
	appendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	return w.append(appendCtx, event)
}

func sagaStepResultPayload[Res any](res Res) []byte {
	payload, err := json.Marshal(res)
	if err != nil {
		return nil
	}
	return payload
}
