// Copyright 2018-2026 Marcin Polak. All rights reserved.
// Use of this source code is governed by an Apache-2.0 license
// that can be found in the LICENSE file.

package action

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nexssp/kernel/xctx"
	"github.com/nexssp/kernel/xerr"
)

// MaxSagaSteps caps the inline step-result storage. Sagas with more than
// MaxSagaSteps steps fall back to heap allocation. 32 is large enough for
// virtually all real-world distributed transactions while keeping the
// SagaResult struct a fixed-size, zero-alloc return value.
const MaxSagaSteps = 32

// DefaultSagaCompensationTimeout sets each undo callback's default context deadline.
const DefaultSagaCompensationTimeout = 2 * time.Minute

// SagaOptions controls compensation execution. A non-positive timeout uses
// DefaultSagaCompensationTimeout and applies independently to each undo step.
type SagaOptions struct {
	CompensationTimeout time.Duration
	// Journal, when non-nil, persists saga progress keyed by the execution
	// ID in context (xctx.ExecutionIDFrom). Completed steps are not re-run
	// on resume. Nil keeps the current in-memory behavior.
	Journal SagaJournal
	// JournalAppendTimeout bounds a single detached journal append made
	// during failure/rollback recording. A non-positive value uses
	// DefaultSagaJournalAppendTimeout.
	JournalAppendTimeout time.Duration
}

func (o SagaOptions) withDefaults() SagaOptions {
	if o.CompensationTimeout <= 0 {
		o.CompensationTimeout = DefaultSagaCompensationTimeout
	}
	if o.JournalAppendTimeout <= 0 {
		o.JournalAppendTimeout = DefaultSagaJournalAppendTimeout
	}
	return o
}

// StepResult captures execution metadata for a single Saga step.
type StepResult struct {
	Step       string `json:"step"`
	Success    bool   `json:"success"`
	Skipped    bool   `json:"skipped,omitempty"`
	Error      string `json:"error,omitempty"`
	DurationMs int64  `json:"duration_ms"`
}

// SagaResult captures the full execution audit and output of the Saga.
//
// Steps is a fixed-size array (not a slice) so the return value is a single,
// zero-allocation value copy. StepsCount indicates how many entries in
// Steps are populated; callers iterate Steps[:StepsCount].
//
// For sagas larger than MaxSagaSteps, Steps overflows to a heap-allocated
// slice stored in StepsOverflow. This is the rare case — most sagas have
// fewer than 32 steps.
// Output is serialized using encoding/json as supplied; saga marshaling does not
// redact sensitive fields. Use a redacted output type before exposing its JSON.
type SagaResult[Res any] struct {
	Saga          string                   `json:"saga"`
	Success       bool                     `json:"success"`
	Output        Res                      `json:"output,omitempty"`
	Steps         [MaxSagaSteps]StepResult `json:"steps"`
	StepsCount    int                      `json:"steps_count"`
	StepsOverflow []StepResult             `json:"steps_overflow,omitempty"`
	Error         string                   `json:"error,omitempty"`
	// RolledBack is true only if at least one prior successful step was
	// compensated, every prior successful step had an Undo, and all those
	// undos succeeded.
	RolledBack bool `json:"rolled_back,omitempty"`
	// CompensationErrors lists failed undos. It may be empty when RolledBack
	// is false because no undo ran or a successful step lacked an Undo.
	CompensationErrors []string `json:"compensation_errors,omitempty"`
	DurationMs         int64    `json:"duration_ms"`
}

// MarshalJSON serializes populated inline step slots and preserves the separate
// overflow field as part of the documented JSON representation.
func (r SagaResult[Res]) MarshalJSON() ([]byte, error) {
	type jsonResult struct {
		Saga               string       `json:"saga"`
		Success            bool         `json:"success"`
		Output             Res          `json:"output,omitempty"`
		Steps              []StepResult `json:"steps"`
		StepsCount         int          `json:"steps_count"`
		StepsOverflow      []StepResult `json:"steps_overflow,omitempty"`
		Error              string       `json:"error,omitempty"`
		RolledBack         bool         `json:"rolled_back,omitempty"`
		CompensationErrors []string     `json:"compensation_errors,omitempty"`
		DurationMs         int64        `json:"duration_ms"`
	}
	inlineCount := min(max(r.StepsCount, 0), MaxSagaSteps)
	return json.Marshal(jsonResult{
		Saga:               r.Saga,
		Success:            r.Success,
		Output:             r.Output,
		Steps:              r.Steps[:inlineCount],
		StepsCount:         r.StepsCount,
		StepsOverflow:      r.StepsOverflow,
		Error:              r.Error,
		RolledBack:         r.RolledBack,
		CompensationErrors: r.CompensationErrors,
		DurationMs:         r.DurationMs,
	})
}

// Step returns the i-th step result, abstracting the inline/overflow split.
func (r *SagaResult[Res]) Step(i int) StepResult {
	if i < MaxSagaSteps {
		return r.Steps[i]
	}
	return r.StepsOverflow[i-MaxSagaSteps]
}

// AllSteps returns an independent copy of all populated step results.
func (r *SagaResult[Res]) AllSteps() []StepResult {
	inlineCount := min(max(r.StepsCount, 0), MaxSagaSteps)
	overflowCount := 0
	if r.StepsCount > MaxSagaSteps {
		overflowCount = min(r.StepsCount-MaxSagaSteps, len(r.StepsOverflow))
	}
	all := make([]StepResult, inlineCount+overflowCount)
	copy(all, r.Steps[:inlineCount])
	copy(all[inlineCount:], r.StepsOverflow[:overflowCount])
	return all
}

// SagaStep represents a single operation and its compensating rollback.
type SagaStep[Req, Res any] struct {
	Name string
	Do   func(context.Context, Req) (Res, error)
	// Undo compensates for this step and receives the original request, not the Do result.
	Undo     func(context.Context, Req) error
	Optional bool
}

// SagaBuilder constructs a distributed transaction pipeline.
type SagaBuilder[Req, Res any] struct {
	name                string
	steps               []SagaStep[Req, Res]
	compensationTimeout time.Duration
	journal             SagaJournal
	journalTimeout      time.Duration
}

// NewSaga initializes an in-memory Saga pipeline.
func NewSaga[Req, Res any](name string) *SagaBuilder[Req, Res] {
	return &SagaBuilder[Req, Res]{name: name}
}

// AddStep appends a mandatory forward step with an optional compensation. If
// undo is nil and the step succeeds before a later failure, RolledBack is
// false because that completed step could not be compensated.
func (s *SagaBuilder[Req, Res]) AddStep(
	name string,
	do func(context.Context, Req) (Res, error),
	undo func(context.Context, Req) error,
) *SagaBuilder[Req, Res] {
	s.steps = append(s.steps, SagaStep[Req, Res]{Name: name, Do: do, Undo: undo, Optional: false})
	return s
}

// AddOptionalStep appends a step that skips on failure without triggering a Saga rollback.
func (s *SagaBuilder[Req, Res]) AddOptionalStep(
	name string,
	do func(context.Context, Req) (Res, error),
	undo func(context.Context, Req) error,
) *SagaBuilder[Req, Res] {
	s.steps = append(s.steps, SagaStep[Req, Res]{Name: name, Do: do, Undo: undo, Optional: true})
	return s
}

// CompensationTimeout sets the maximum context lifetime for each undo step.
// A non-positive value selects DefaultSagaCompensationTimeout. Undo callbacks
// must observe their context to stop promptly when the timeout expires.
func (s *SagaBuilder[Req, Res]) CompensationTimeout(timeout time.Duration) *SagaBuilder[Req, Res] {
	s.compensationTimeout = timeout
	return s
}

// JournalAppendTimeout sets the bound for a single detached journal append
// during failure/rollback recording. A non-positive value selects
// DefaultSagaJournalAppendTimeout (30s).
func (s *SagaBuilder[Req, Res]) JournalAppendTimeout(timeout time.Duration) *SagaBuilder[Req, Res] {
	s.journalTimeout = timeout
	return s
}

// Journal sets the durable execution log. When a journal is configured and
// the call context carries an execution ID (xctx.WithExecutionID), saga
// progress is appended to the journal and a later Do with the same
// execution ID resumes: completed steps are skipped and only steps that
// actually ran are compensated on failure. Without an execution ID in
// context, journaling is skipped and behavior is unchanged.
func (s *SagaBuilder[Req, Res]) Journal(journal SagaJournal) *SagaBuilder[Req, Res] {
	s.journal = journal
	return s
}

// BuiltSaga is the immutable, executable Saga.
type BuiltSaga[Req, Res any] struct {
	name                string
	steps               []SagaStep[Req, Res]
	compensationTimeout time.Duration
	journal             SagaJournal
	journalTimeout      time.Duration
}

// Build compiles the Saga.
func (s *SagaBuilder[Req, Res]) Build() *BuiltSaga[Req, Res] {
	options := (SagaOptions{CompensationTimeout: s.compensationTimeout, Journal: s.journal, JournalAppendTimeout: s.journalTimeout}).withDefaults()
	return &BuiltSaga[Req, Res]{name: s.name, steps: s.steps, compensationTimeout: options.CompensationTimeout, journal: options.Journal, journalTimeout: options.JournalAppendTimeout}
}

// sagaResultWriter appends StepResults into a SagaResult's inline array,
// overflowing to StepsOverflow past MaxSagaSteps. Shared by the forward
// path, finished replay, and rollback resume. It is used by value so the
// non-journaled forward path stays allocation-free.
type sagaResultWriter[Res any] struct {
	result   *SagaResult[Res]
	stepCap  int
	overflow int
}

// newSagaResultWriter creates a writer for a fresh result. stepCount is the
// total number of saga steps, used to size the overflow slice past
// MaxSagaSteps.
func newSagaResultWriter[Res any](result *SagaResult[Res], stepCount int) sagaResultWriter[Res] {
	w := sagaResultWriter[Res]{result: result}
	if stepCount > MaxSagaSteps {
		w.overflow = stepCount - MaxSagaSteps
	}
	return w
}

func (w *sagaResultWriter[Res]) append(sr StepResult) {
	if w.stepCap < MaxSagaSteps {
		w.result.Steps[w.stepCap] = sr
	} else {
		if w.result.StepsOverflow == nil {
			w.result.StepsOverflow = make([]StepResult, 0, w.overflow)
		}
		w.result.StepsOverflow = append(w.result.StepsOverflow, sr)
	}
	w.stepCap++
	w.result.StepsCount = w.stepCap
}

func (w *sagaResultWriter[Res]) at(i int) *StepResult {
	if i < MaxSagaSteps {
		return &w.result.Steps[i]
	}
	return &w.result.StepsOverflow[i-MaxSagaSteps]
}

// setupSagaJournal loads and reconciles prior journal events for this
// execution. It returns the writer (nil when journaling is inactive), the
// reconciled state, whether prior events existed, and an error when the
// journal is inconsistent or unavailable (fail closed).
func (s *BuiltSaga[Req, Res]) setupSagaJournal(ctx context.Context) (*sagaJournalWriter, sagaJournalState, bool, error) {
	if s.journal == nil {
		return nil, sagaJournalState{}, false, nil
	}
	executionID := xctx.ExecutionIDFrom(ctx)
	if executionID == "" {
		return nil, sagaJournalState{}, false, nil
	}
	events, err := s.journal.Load(ctx, executionID)
	if err != nil {
		return nil, sagaJournalState{}, false, xerr.Unavailable(
			fmt.Sprintf("saga [%s] journal load failed: %v", s.name, err), err)
	}
	stepNames := make([]string, len(s.steps))
	for i, step := range s.steps {
		stepNames[i] = step.Name
	}
	prior, err := reconcileSagaEvents(events, s.name, stepNames)
	if err != nil {
		return nil, sagaJournalState{}, false, err
	}
	writer := &sagaJournalWriter{journal: s.journal, executionID: executionID, saga: s.name, timeout: s.journalTimeout}
	return writer, prior, len(events) > 0, nil
}

// replayRecordedStep appends the journaled outcome of step i (completed or
// skipped) to the result and reports whether the step was recorded. A
// corrupt or incompatible recorded Result fails closed, mirroring Durable:
// silently keeping the previous step's output would corrupt Output.
func replayRecordedStep[Res any](w *sagaResultWriter[Res], prior *sagaJournalState, i int, stepName string) (handled bool, res Res, err error) {
	if event, done := prior.completed[i]; done {
		w.append(StepResult{Step: stepName, Success: true, DurationMs: event.DurationMs})
		if len(event.Result) > 0 {
			var replayed Res
			if jerr := json.Unmarshal(event.Result, &replayed); jerr != nil {
				return true, res, xerr.Internal(
					fmt.Sprintf("saga journal result for step %q is incompatible with current result type", stepName), jerr)
			}
			res = replayed
		}
		return true, res, nil
	}
	if event, skipped := prior.skipped[i]; skipped {
		w.append(StepResult{Step: stepName, Success: false, Skipped: true, DurationMs: event.DurationMs})
		return true, res, nil
	}
	return false, res, nil
}

// compensateSaga undoes steps [0, failedIndex) that completed successfully,
// in reverse order. priorCompleted selects which steps are compensable;
// prior carries already-recorded compensation outcomes on resume so each
// Undo runs at most once across crashes and failed compensations are not
// retried. Journal appends during rollback use detached bounded contexts.
func (s *BuiltSaga[Req, Res]) compensateSaga(
	ctx context.Context, req Req, journal *sagaJournalWriter, prior *sagaJournalState,
	failedIndex int, priorCompleted func(int) bool,
) (compensationErrors []string, ran, uncompensated bool) {
	rollbackCtx := context.WithoutCancel(ctx)
	for j := failedIndex - 1; j >= 0; j-- {
		if !priorCompleted(j) {
			continue
		}
		if prior != nil {
			if prior.compensated[j] {
				ran = true
				continue
			}
			if failure, failedBefore := prior.compensationFailures[j]; failedBefore {
				compensationErrors = append(compensationErrors, fmt.Sprintf("%s: %s", s.steps[j].Name, failure))
				ran = true
				continue
			}
		}
		if s.steps[j].Undo == nil {
			uncompensated = true
			continue
		}
		journal.appendRollback(rollbackCtx, SagaEvent{Kind: SagaEventCompensationStarted, Step: s.steps[j].Name, StepIndex: j})
		ran = true
		undoCtx, cancelUndo := context.WithTimeout(rollbackCtx, s.compensationTimeout)
		undoErr := executeSagaUndo(undoCtx, s.steps[j], req)
		cancelUndo()
		if undoErr != nil {
			journal.appendRollback(rollbackCtx, SagaEvent{Kind: SagaEventCompensationFailed, Step: s.steps[j].Name, StepIndex: j, Error: undoErr.Error()})
			compensationErrors = append(compensationErrors, fmt.Sprintf("%s: %v", s.steps[j].Name, undoErr))
			slog.Error("saga_undo_failed", "saga", s.name, "step", s.steps[j].Name, "error", undoErr)
		} else {
			journal.appendRollback(rollbackCtx, SagaEvent{Kind: SagaEventCompensationCompleted, Step: s.steps[j].Name, StepIndex: j})
		}
	}
	return compensationErrors, ran, uncompensated
}

// failSagaResult finalizes a failed result (fresh or resumed), records the
// terminal finished event on a detached bounded context, and returns the
// wrapped step error.
func (s *BuiltSaga[Req, Res]) failSagaResult(
	ctx context.Context, result *SagaResult[Res], journal *sagaJournalWriter,
	failedStep string, failedIndex int, cause error,
	compensationErrors []string, compensationRan, uncompensatedStep bool, start time.Time,
) (SagaResult[Res], error) {
	rollbackCtx := context.WithoutCancel(ctx)
	var zero Res
	result.Success = false
	result.Error = fmt.Sprintf("saga [%s] failed at step [%s]: %v", s.name, failedStep, cause)
	result.RolledBack = compensationRan && !uncompensatedStep && len(compensationErrors) == 0
	result.CompensationErrors = compensationErrors
	result.DurationMs = time.Since(start).Milliseconds()
	result.Output = zero
	journal.appendRollback(rollbackCtx, SagaEvent{Kind: SagaEventFinished, Step: failedStep, StepIndex: failedIndex, Error: result.Error})
	return *result, fmt.Errorf("saga [%s] failed at step [%s]: %w", s.name, failedStep, cause)
}

// Do executes the Saga. If a mandatory step fails, it automatically runs Undo functions for
// prior successful steps in reverse order. Each Undo receives req, not the step's Do result,
// and runs under an uncanceled context with an independent compensation timeout.
// Before each forward step, Do checks ctx. Cancellation observed before a
// step starts fails that step (even if optional), stops later steps, and
// triggers rollback of prior successes. The returned error wraps ctx.Err().
//
// When a SagaJournal is configured and the context carries an execution ID,
// progress is journaled: completed steps are not re-run on resume, a crash
// during rollback resumes compensation, and a finished saga replays its
// terminal result. At most one Do may run per execution ID concurrently;
// serialize externally (see SagaJournal).
//
// Hot-path: Do's own bookkeeping performs zero heap allocations for sagas
// with ≤ MaxSagaSteps steps when no journal is configured (verified with
// testing.AllocsPerRun using no-op steps; allocations inside user step
// callbacks are the caller's). Step results are written into the inline
// [MaxSagaSteps]StepResult array on the stack/return-value. Only sagas with
// more than MaxSagaSteps steps fall back to heap allocation via
// StepsOverflow.
func (s *BuiltSaga[Req, Res]) Do(ctx context.Context, req Req) (SagaResult[Res], error) {
	start := time.Now()
	var result SagaResult[Res]
	result.Saga = s.name

	journal, prior, hadPriorEvents, err := s.setupSagaJournal(ctx)
	if err != nil {
		result.DurationMs = time.Since(start).Milliseconds()
		result.Error = err.Error()
		return result, err
	}
	if journal != nil {
		switch {
		case prior.finished:
			return s.replayFinishedSaga(&result, &prior, start)
		case prior.failed != nil:
			// Rollback resume: never retry the failed forward step.
			return s.resumeSagaRollback(ctx, req, &result, journal, &prior, start)
		case !hadPriorEvents:
			if jerr := journal.append(ctx, SagaEvent{Kind: SagaEventStarted}); jerr != nil {
				result.DurationMs = time.Since(start).Milliseconds()
				result.Error = jerr.Error()
				return result, jerr
			}
		}
	}

	writer := newSagaResultWriter(&result, len(s.steps))
	var lastRes Res

	for i, step := range s.steps {
		stepRes, done, rerr := s.runForwardStep(ctx, req, &result, &writer, journal, &prior, i, step, start)
		if rerr != nil {
			return result, rerr
		}
		if done {
			return result, nil
		}
		if stepRes.setLast {
			lastRes = stepRes.res
		}
	}

	result.Success = true
	result.Output = lastRes
	result.DurationMs = time.Since(start).Milliseconds()
	if journal != nil {
		// Best-effort: the saga succeeded; a lost terminal event only
		// means a later replay re-derives success from step completions.
		journal.appendRollback(ctx, SagaEvent{Kind: SagaEventFinished})
	}
	return result, nil
}

// forwardStepOutcome carries a forward step's result back to Do.
type forwardStepOutcome[Res any] struct {
	res     Res
	setLast bool
}

// runForwardStep executes (or replays) one forward step. When done is true,
// result already holds the terminal outcome (a journal abort or a mandatory
// failure after rollback) and Do must return it with err.
func (s *BuiltSaga[Req, Res]) runForwardStep(
	ctx context.Context, req Req, result *SagaResult[Res], writer *sagaResultWriter[Res],
	journal *sagaJournalWriter, prior *sagaJournalState,
	i int, step SagaStep[Req, Res], start time.Time,
) (forwardStepOutcome[Res], bool, error) {
	var out forwardStepOutcome[Res]
	abort := func(err error) (forwardStepOutcome[Res], bool, error) {
		result.DurationMs = time.Since(start).Milliseconds()
		result.Error = err.Error()
		return out, true, err
	}
	if journal != nil {
		handled, replayed, rerr := replayRecordedStep(writer, prior, i, step.Name)
		if rerr != nil {
			return abort(rerr)
		}
		if handled {
			if _, done := prior.completed[i]; done && len(prior.completed[i].Result) > 0 {
				out.res, out.setLast = replayed, true
			}
			return out, false, nil
		}
		if err := journal.append(ctx, SagaEvent{Kind: SagaEventStepStarted, Step: step.Name, StepIndex: i}); err != nil {
			return abort(err)
		}
	}

	stepStart := time.Now()
	var res Res
	stepErr := ctx.Err()
	if stepErr == nil {
		res, stepErr = executeSagaDo(ctx, step, req)
	}
	dur := time.Since(stepStart).Milliseconds()

	if stepErr != nil {
		if step.Optional && ctx.Err() == nil {
			if journal != nil {
				if jerr := journal.append(ctx, SagaEvent{Kind: SagaEventStepSkipped, Step: step.Name, StepIndex: i, DurationMs: dur}); jerr != nil {
					return abort(jerr)
				}
			}
			writer.append(StepResult{Step: step.Name, Success: false, Skipped: true, DurationMs: dur})
			return out, false, nil
		}
		failed, ferr := s.failForwardStep(ctx, req, result, writer, journal, prior, i, step, stepErr, dur, start)
		*result = failed
		return out, true, ferr
	}

	if journal != nil {
		// Detached bounded context: a caller cancellation landing
		// exactly as the step succeeds must not lose the completion
		// record (which would re-run a succeeded step on resume).
		event := SagaEvent{Kind: SagaEventStepCompleted, Step: step.Name, StepIndex: i, Result: sagaStepResultPayload(res), DurationMs: dur}
		if jerr := journal.appendDetached(ctx, event); jerr != nil {
			return abort(jerr)
		}
	}
	writer.append(StepResult{Step: step.Name, Success: true, DurationMs: dur})
	out.res, out.setLast = res, true
	return out, false, nil
}

// failForwardStep records a mandatory step failure (on a detached bounded
// context, so caller cancellation cannot lose it), runs compensation for
// prior successful steps, and finalizes the failed result.
func (s *BuiltSaga[Req, Res]) failForwardStep(
	ctx context.Context, req Req, result *SagaResult[Res], writer *sagaResultWriter[Res],
	journal *sagaJournalWriter, prior *sagaJournalState,
	i int, step SagaStep[Req, Res], stepErr error, dur int64, start time.Time,
) (SagaResult[Res], error) {
	journal.appendRollback(ctx, SagaEvent{Kind: SagaEventStepFailed, Step: step.Name, StepIndex: i, Error: stepErr.Error(), DurationMs: dur})
	writer.append(StepResult{Step: step.Name, Success: false, Error: stepErr.Error(), DurationMs: dur})

	completedBefore := func(j int) bool {
		if journal != nil {
			if _, done := prior.completed[j]; done {
				return true
			}
		}
		sr := writer.at(j)
		return sr.Success && !sr.Skipped
	}
	compensationErrors, ran, uncompensated := s.compensateSaga(ctx, req, journal, prior, i, completedBefore)
	return s.failSagaResult(ctx, result, journal, step.Name, i, stepErr, compensationErrors, ran, uncompensated, start)
}

func executeSagaDo[Req, Res any](ctx context.Context, step SagaStep[Req, Res], req Req) (res Res, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = xerr.PanicRecovery(r)
		}
	}()
	return step.Do(ctx, req)
}

// replayFinishedSaga reconstructs the terminal result of an already-finished
// journaled saga without re-running any step or compensation. It is used
// when Do is called again with an execution ID whose journal already
// contains a finished event: the saga is idempotent under replay of its own
// terminal state.
func (s *BuiltSaga[Req, Res]) replayFinishedSaga(result *SagaResult[Res], prior *sagaJournalState, start time.Time) (SagaResult[Res], error) {
	writer := newSagaResultWriter(result, len(s.steps))
	var lastRes Res
	for i, step := range s.steps {
		handled, replayed, err := replayRecordedStep(&writer, prior, i, step.Name)
		if err != nil {
			result.DurationMs = time.Since(start).Milliseconds()
			result.Error = err.Error()
			return *result, err
		}
		if handled {
			if _, done := prior.completed[i]; done && len(prior.completed[i].Result) > 0 {
				lastRes = replayed
			}
			continue
		}
		break
	}

	result.DurationMs = time.Since(start).Milliseconds()
	if prior.failed != nil {
		failed := prior.failed
		// Reconcile guarantees StepIndex is in range and names match.
		failedName := s.steps[failed.StepIndex].Name
		// Ensure the failed step itself is represented even if an earlier
		// step was missing from the recorded prefix.
		if result.StepsCount == failed.StepIndex {
			writer.append(StepResult{Step: failedName, Success: false, Error: failed.Error, DurationMs: failed.DurationMs})
		}
		var compensationErrors []string
		compensationRan := false
		uncompensated := false
		for i := range s.steps {
			if failure, hasFailure := prior.compensationFailures[i]; hasFailure {
				compensationErrors = append(compensationErrors, fmt.Sprintf("%s: %s", s.steps[i].Name, failure))
				compensationRan = true
			} else if prior.compensated[i] {
				compensationRan = true
			}
		}
		for i := range failed.StepIndex {
			if _, done := prior.completed[i]; done && s.steps[i].Undo == nil {
				uncompensated = true
			}
		}
		result.Success = false
		result.Error = fmt.Sprintf("saga [%s] failed at step [%s]: %s", s.name, failedName, failed.Error)
		result.RolledBack = compensationRan && !uncompensated && len(compensationErrors) == 0
		result.CompensationErrors = compensationErrors
		var zero Res
		result.Output = zero
		return *result, fmt.Errorf("saga [%s] failed at step [%s]: %s", s.name, failedName, failed.Error)
	}

	result.Success = true
	result.Output = lastRes
	return *result, nil
}

func executeSagaUndo[Req, Res any](ctx context.Context, step SagaStep[Req, Res], req Req) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = xerr.PanicRecovery(r)
		}
	}()
	return step.Undo(ctx, req)
}

// resumeSagaRollback continues compensation for a saga whose previous run
// recorded a step failure but died before finishing rollback. Only steps
// recorded completed and not yet compensated are undone, in reverse order.
// Steps already compensated in the prior run are skipped, so each Undo runs
// at most once across crashes (an Undo interrupted mid-flight may still
// re-run on the next resume; Undos must be idempotent under that replay).
// Failed compensations are not retried (see SagaJournal policy).
func (s *BuiltSaga[Req, Res]) resumeSagaRollback(ctx context.Context, req Req, result *SagaResult[Res], journal *sagaJournalWriter, prior *sagaJournalState, start time.Time) (SagaResult[Res], error) {
	failed := *prior.failed
	writer := newSagaResultWriter(result, len(s.steps))
	for i := 0; i <= failed.StepIndex; i++ {
		step := s.steps[i]
		if _, _, err := replayRecordedStep(&writer, prior, i, step.Name); err != nil {
			result.DurationMs = time.Since(start).Milliseconds()
			result.Error = err.Error()
			return *result, err
		}
		if i == failed.StepIndex {
			if _, done := prior.completed[i]; !done {
				if _, skipped := prior.skipped[i]; !skipped {
					writer.append(StepResult{Step: step.Name, Success: false, Error: failed.Error, DurationMs: failed.DurationMs})
				}
			}
		}
	}

	completedOnly := func(j int) bool {
		_, done := prior.completed[j]
		return done
	}
	compensationErrors, ran, uncompensated := s.compensateSaga(ctx, req, journal, prior, failed.StepIndex, completedOnly)
	cause := errors.New(failed.Error)
	return s.failSagaResult(ctx, result, journal, failed.Step, failed.StepIndex, cause, compensationErrors, ran, uncompensated, start)
}

// AsAction converts the compiled Saga into a standard *BuiltAction, allowing
// it to be routed over HTTP, CLI, MCP, or composed via action.Pipe / action.Parallel.
func (s *BuiltSaga[Req, Res]) AsAction() *BuiltAction[Req, SagaResult[Res]] {
	return New(s.name, s.Do).
		Description(fmt.Sprintf("Distributed Saga workflow: %s (%d steps)", s.name, len(s.steps))).
		Tag("saga", "workflow").
		Build()
}
