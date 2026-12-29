package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/fabric"
	"github.com/Derek-X-Wang/wefty/l1"
	"github.com/Derek-X-Wang/wefty/l3"
	workloadrunner "github.com/Derek-X-Wang/wefty/runner"
	"github.com/Derek-X-Wang/wefty/runner/ocihelper"
	processrunner "github.com/Derek-X-Wang/wefty/runner/process"
)

type attemptWatchdog interface {
	Start(context.Context, localAuthority, context.CancelCauseFunc) attemptWatch
}

type attemptWatch interface {
	Renewed(localAuthority)
	Failures() <-chan error
	WakeRenewals() <-chan struct{}
	Check() error
	Stop()
}

// AttemptDeadmanRenewer is the optional agent-to-OCI-helper renewal hook. Its
// implementation queues evidence into the helper client's heartbeat pump; it
// must never perform an independent L1 renewal.
type AttemptDeadmanRenewer interface {
	QueueSuccessfulRenewal(l1.Claim, time.Time, workloadrunner.RuntimeGeneration) error
}

// AttemptDeadmanGenerationMismatchError reports that the helper session
// currently published by the boot barrier differs from the session that
// admitted the attempt. The renewal is stale evidence and must be dropped.
type AttemptDeadmanGenerationMismatchError struct {
	Expected workloadrunner.RuntimeGeneration
	Observed workloadrunner.RuntimeGeneration
}

func (failure *AttemptDeadmanGenerationMismatchError) Error() string {
	return fmt.Sprintf("OCI attempt deadman session generation mismatch: expected %+v, observed %+v", failure.Expected, failure.Observed)
}

// ValidateAttemptDeadmanSessionGeneration binds renewal evidence to the exact
// helper session that admitted the attempt. Every production adapter and
// real-seam double uses this single comparison so takeover cannot silently
// redirect stale L1 authority into a replacement helper session.
func ValidateAttemptDeadmanSessionGeneration(session *ocihelper.Session, expected workloadrunner.RuntimeGeneration) error {
	handshake := session.Handshake()
	observed := workloadrunner.RuntimeGeneration{InstanceID: handshake.HelperInstanceID, Generation: handshake.SessionGeneration}
	if observed != expected {
		return &AttemptDeadmanGenerationMismatchError{Expected: expected, Observed: observed}
	}
	return nil
}

type disabledAttemptWatchdog struct{}

func (disabledAttemptWatchdog) Start(context.Context, localAuthority, context.CancelCauseFunc) attemptWatch {
	return disabledAttemptWatch{}
}

type disabledAttemptWatch struct{}

func (disabledAttemptWatch) Renewed(localAuthority)        {}
func (disabledAttemptWatch) Failures() <-chan error        { return nil }
func (disabledAttemptWatch) WakeRenewals() <-chan struct{} { return nil }
func (disabledAttemptWatch) Check() error                  { return nil }
func (disabledAttemptWatch) Stop()                         {}

type attemptLifecycleDependencies struct {
	keepCompletionAuthority bool
	retirementEvidence      func(string, func(context.Context) (bool, error))
	upgradeEvidence         func(string, func(context.Context) error)
	upgradeRuntime          func(string, func(context.Context) (workloadrunner.ReapReceipt, error))
	verifyStoppedService    func(context.Context, l1.Claim) (workloadrunner.ReapReceipt, error)
	client                  *Client
	runtimes                workloadRuntimeSet
	outbox                  *evidenceOutbox
	logSinkFactory          attemptLogSinkFactory
	watchdog                attemptWatchdog
	clock                   Clock
	renewalInterval         time.Duration
	completionRetry         time.Duration
	finalizationTimeout     time.Duration
	outputSinkFactory       OutputSinkFactory
	managedResource         managedResourceManager
	handoffs                *handoffManager
	runLedger               runLedgerAppender
	mailboxPoll             time.Duration
	// mailboxStateRoot is the agent-owned directory under which a remote
	// mailbox keeps its bookkeeping. A remote mailbox's directory is
	// workload-writable and on the far side of a trust boundary, so its
	// accounting is deliberately not kept there.
	mailboxStateRoot       string
	nodeID                 string
	bootSessionID          string
	workflowBridge         func(context.Context, string, contract.ExecutionSpec, bool) (*workflowBridge, error)
	logf                   func(string, ...any)
	observer               *lifecycleObserver
	seatDoor               func() *seatFrontDoor
	fabric                 fabric.Fabric
	computerPolicy         *ComputerPolicyCache
	reservePublishedPort   func(l1.Claim) (net.Listener, *contract.SpawnFailure)
	prepareServiceEndpoint func(context.Context) (serviceRuntimeEndpoint, error)
	prepareAuthorityLoss   func(context.Context, string) error
	allowsStart            func(contract.JobSpec) bool
	currentOCIGeneration   func() (workloadrunner.RuntimeGeneration, bool)
	embargoOCIRuntime      func(workloadrunner.RuntimeGeneration)
	recoverOCIRuntime      func(context.Context, workloadrunner.RuntimeGeneration) error
	runtimeReaped          func(string, workloadrunner.ReapReceipt, error)
	attemptDeadman         AttemptDeadmanRenewer
	computerTokens         ComputerTokenMinter
	computerControlTokens  *computerControlTokenCodec
}

type attemptLogSink interface {
	processrunner.OutputSink
	CloseContext(context.Context) error
}

// attemptLogSinkFactory is a test seam for deterministic finalization faults.
// Production construction leaves it nil and uses the durable evidence outbox.
type attemptLogSinkFactory func(context.Context, l1.Claim) (attemptLogSink, error)

// attemptLifecycle owns one attempt from renewal startup through process/log
// finalization, fenced completion, and handoff finalization. Every dependency
// is supplied by the process or session owner; the lifecycle creates no
// shared resource itself.
type attemptLifecycle struct {
	dependencies attemptLifecycleDependencies
	// mailbox is this attempt's run mailbox, published by the workload path and
	// read by the authority and completion paths. One lifecycle owns one
	// attempt, so a single slot is the whole lifetime.
	mailbox      atomic.Pointer[runMailbox]
	fenceCause   atomic.Pointer[error]
	interruption atomic.Pointer[restartInterruption]
	completion   atomic.Pointer[l1.CompletionRequest]
	// resultsRetained latches the one retention this attempt performs. The
	// completion path records the real verdict; every other exit -- an
	// authority loss, a cancelled context, a completion that never landed --
	// falls back to the conservative one, so no path leaves a run unbounded
	// and unaccounted.
	resultsRetained atomic.Bool
	// resultUploaded latches the one result upload this attempt performs, for
	// the same reason retention is latched: several exits reach it and only
	// the first one's answer is the run's.
	resultUploaded atomic.Bool
	// resultPublished is the publication verdict the upload reached
	// (uploadRecord.publishes), separate from the latch saying an upload was
	// attempted, so a second exit reads the first one's answer.
	resultPublished atomic.Bool
	// completionAccepted retains delivery acceptance for the retirement proof,
	// including recovery after worker exit and bounded spool receipt pruning.
	completionAccepted atomic.Bool
	// capturedResult holds a result read before the runtime was reaped. An OCI
	// attempt's handoff volume is only readable while its attempt is live, so
	// the read happens at the same moment the mailbox drains and the bytes
	// wait here for the upload that follows completion.
	capturedResult   atomic.Pointer[attemptResult]
	handoffOwnership *handoffOwnership
	executionHandoff *executionHandoff
}

// attemptDeadmanAdmission holds successful L1 renewal evidence until the OCI
// helper has admitted the attempt. Unknown attempt tuples are session-fatal at
// the helper, so the renewal path must not race ahead of Run authority.
type attemptDeadmanAdmission struct {
	mu         sync.Mutex
	renewer    AttemptDeadmanRenewer
	claim      l1.Claim
	clock      Clock
	logf       func(string, ...any)
	admitted   bool
	terminal   bool
	generation workloadrunner.RuntimeGeneration
	pending    *attemptDeadmanRenewal
}

type attemptDeadmanRenewal struct {
	expiresAt time.Time
}

func newAttemptDeadmanAdmission(renewer AttemptDeadmanRenewer, claim l1.Claim, clock Clock, logf func(string, ...any)) *attemptDeadmanAdmission {
	if clock == nil {
		clock = systemClock{}
	}
	return &attemptDeadmanAdmission{renewer: renewer, claim: claim, clock: clock, logf: logf}
}

func (admission *attemptDeadmanAdmission) queue(lease l1.AttemptLease, expiresAt time.Time) error {
	if admission == nil {
		return errors.New("OCI attempt deadman admission is not wired")
	}
	// A canceled attempt keeps its helper deadman in step with its renewed
	// lease until the forced stop completes; Stop and Restart end renewal.
	if lease.Directive != "" && lease.Directive != l1.AttemptDirectiveCancel {
		return nil
	}
	admission.mu.Lock()
	defer admission.mu.Unlock()
	if admission.terminal {
		return nil
	}
	if admission.renewer == nil {
		return errors.New("OCI attempt deadman renewer is not wired")
	}
	if !admission.admitted {
		admission.pending = &attemptDeadmanRenewal{expiresAt: expiresAt}
		return nil
	}
	return admission.queueLocked(attemptDeadmanRenewal{expiresAt: expiresAt})
}

func (admission *attemptDeadmanAdmission) admit(generation workloadrunner.RuntimeGeneration) error {
	if admission == nil {
		return errors.New("OCI attempt deadman admission is not wired")
	}
	admission.mu.Lock()
	defer admission.mu.Unlock()
	if admission.terminal {
		return nil
	}
	if admission.renewer == nil {
		return errors.New("OCI attempt deadman renewer is not wired")
	}
	if generation.InstanceID == "" || generation.Generation == 0 {
		return errors.New("OCI attempt deadman admission omitted helper session generation")
	}
	admission.admitted = true
	admission.generation = generation
	if admission.pending == nil {
		return nil
	}
	renewal := *admission.pending
	admission.pending = nil
	if err := admission.queueLocked(renewal); err != nil {
		admission.terminal = true
		return err
	}
	return nil
}

func (admission *attemptDeadmanAdmission) queueLocked(renewal attemptDeadmanRenewal) error {
	remaining := renewal.expiresAt.Sub(admission.clock.Now())
	if remaining <= 0 {
		admission.log("attempt_deadman_renewal outcome=dropped reason=l1_lease_expired attempt_id=%q", admission.claim.Lease.AttemptID)
		return nil
	}
	err := queueHelperDeadman(admission.renewer, admission.claim, renewal.expiresAt, admission.generation)
	var mismatch *AttemptDeadmanGenerationMismatchError
	if errors.As(err, &mismatch) {
		admission.terminal = true
		admission.pending = nil
		admission.log(
			"attempt_deadman_renewal outcome=dropped reason=session_generation_mismatch attempt_id=%q expected_instance_id=%q expected_generation=%d observed_instance_id=%q observed_generation=%d",
			admission.claim.Lease.AttemptID, mismatch.Expected.InstanceID, mismatch.Expected.Generation, mismatch.Observed.InstanceID, mismatch.Observed.Generation,
		)
		return nil
	}
	return err
}

func (admission *attemptDeadmanAdmission) terminate() {
	if admission == nil {
		return
	}
	admission.mu.Lock()
	admission.terminal = true
	admission.pending = nil
	admission.mu.Unlock()
}

func (admission *attemptDeadmanAdmission) log(format string, args ...any) {
	if admission.logf != nil {
		admission.logf(format, args...)
	}
}

func newAttemptLifecycle(dependencies attemptLifecycleDependencies) *attemptLifecycle {
	if dependencies.watchdog == nil {
		dependencies.watchdog = disabledAttemptWatchdog{}
	}
	// A zero finalization timeout would produce an already-expired context and
	// fail every attempt's final log flush, so it defaults rather than trusting
	// each construction site to supply it.
	dependencies.finalizationTimeout = durationOrDefault(dependencies.finalizationTimeout, DefaultFinalizationTimeout)
	return &attemptLifecycle{dependencies: dependencies}
}

type completionDeliveryRoute uint8

const (
	completionRouteLive completionDeliveryRoute = iota
	completionRouteHandoff
	completionRouteInline
)

// completionRoute keeps recovery lifetime separate from cancellation provenance.
// Pending evidence needs ordered recovery; completed logs keep live retries.
// An abandoned in-flight request is routed as pending evidence.
func completionRoute(logsPending, recoveryStopping bool) completionDeliveryRoute {
	if logsPending {
		if recoveryStopping {
			return completionRouteInline
		}
		return completionRouteHandoff
	}
	return completionRouteLive
}

type runOutcome struct {
	result        contract.ProcessResult
	reapEvidence  workloadrunner.ReapEvidence
	logsPending   bool
	err           error
	durabilityErr error
}

// ociRuntimeLossLatch is written by the adapter Run goroutine and read during
// finalization. It also substitutes the generation captured when the hook was
// armed if session acquisition failed before the adapter could report one.
type ociRuntimeLossLatch struct {
	mu       sync.Mutex
	armed    workloadrunner.RuntimeGeneration
	observed *workloadrunner.RuntimeGeneration
}

func (latch *ociRuntimeLossLatch) record(generation workloadrunner.RuntimeGeneration) workloadrunner.RuntimeGeneration {
	latch.mu.Lock()
	defer latch.mu.Unlock()
	if generation.InstanceID == "" || generation.Generation == 0 {
		generation = latch.armed
	}
	copy := generation
	latch.observed = &copy
	return generation
}

func (latch *ociRuntimeLossLatch) load() (workloadrunner.RuntimeGeneration, bool) {
	latch.mu.Lock()
	defer latch.mu.Unlock()
	if latch.observed == nil {
		return workloadrunner.RuntimeGeneration{}, false
	}
	return *latch.observed, true
}

// attemptFinalization keeps log delivery alive after execution cancellation,
// but does not start its timeout until the payload has actually returned and
// finalization begins. cancel remains available to authority-loss and removal
// paths, where L1 can no longer accept the attempt's pending evidence.
type attemptFinalization struct {
	context context.Context
	cancel  context.CancelCauseFunc
	timeout time.Duration
}

func newAttemptFinalization(parent context.Context, timeout time.Duration) *attemptFinalization {
	finalizationContext, cancel := context.WithCancelCause(context.WithoutCancel(parent))
	return &attemptFinalization{context: finalizationContext, cancel: cancel, timeout: timeout}
}

func (finalization *attemptFinalization) begin() (context.Context, func()) {
	// The bounded finalization anchor must remain usable for runtime reaping
	// even when removal or authority loss canceled the upload context. Existing
	// uploads still observe finalization.context cancellation directly.
	boundedContext, cancelBound := context.WithTimeout(context.WithoutCancel(finalization.context), finalization.timeout)
	stopPropagation := context.AfterFunc(boundedContext, func() {
		// A log upload may already be retrying on the attempt-long context.
		// Propagate the finalization deadline so that operation is bounded too.
		finalization.cancel(context.Cause(boundedContext))
	})
	return boundedContext, func() {
		if cause := context.Cause(boundedContext); cause != nil && stopPropagation() {
			// CloseContext may observe the deadline before AfterFunc runs. Make
			// cancellation of an upload already using the base context synchronous.
			finalization.cancel(cause)
		}
		cancelBound()
	}
}

func (finalization *attemptFinalization) stop() {
	finalization.cancel(context.Canceled)
}

var (
	errAttemptDirectiveCancel  = errors.New("attempt directive: cancel")
	errAttemptDirectiveStop    = errors.New("attempt directive: stop")
	errAttemptDirectiveRestart = errors.New("attempt directive: restart")
)

// completionDeliveryAbandoned identifies cancellation without an independent
// L1 completion verdict. Its cause is distinct from the wrapped request error.
type completionDeliveryAbandoned struct {
	cause error
	err   error
}

func (failure *completionDeliveryAbandoned) Error() string {
	return fmt.Sprintf("attempt completion delivery abandoned after %v: %v", failure.cause, failure.err)
}

func (failure *completionDeliveryAbandoned) Unwrap() error { return failure.err }

const ociRuntimeRecoveryTimeout = 10 * time.Second

// attemptDeadlineContext preserves the caller's deadline metadata without a
// second timer that could cancel the attempt before the parent fence completes.
// The parent's own timer still drives cancellation through fencedAttemptContext.
type attemptDeadlineContext struct {
	context.Context
	deadline    time.Time
	hasDeadline bool
}

func (ctx attemptDeadlineContext) Deadline() (time.Time, bool) {
	return ctx.deadline, ctx.hasDeadline
}

// fencedAttemptContext derives an attempt context whose every cancellation —
// this lifecycle's own and the parent's alike — runs fence first. The fence
// joins admitted appends unless finalization already transferred a timed-out
// join to cleanup; cancellation must not race new publication admission.
func fencedAttemptContext(parent context.Context, fence func(error)) (context.Context, context.CancelCauseFunc, func()) {
	gate, cancelGate := context.WithCancelCause(context.WithoutCancel(parent))
	attempt, cancelAttempt := context.WithCancelCause(gate)
	released := make(chan struct{})
	go func() {
		select {
		case <-parent.Done():
			cause := context.Cause(parent)
			fence(cause)
			cancelGate(cause)
		case <-released:
		}
	}()
	deadline, hasDeadline := parent.Deadline()
	return attemptDeadlineContext{Context: attempt, deadline: deadline, hasDeadline: hasDeadline}, func(cause error) {
			fence(cause)
			cancelAttempt(cause)
		}, func() {
			close(released)
		}
}

// Latch before loading the mailbox: preparation can finish after cancellation.
func (lifecycle *attemptLifecycle) fenceMailbox(cause error) {
	lifecycle.fenceCause.CompareAndSwap(nil, &cause)
	lifecycle.mailbox.Load().fence(cause)
}

func (lifecycle *attemptLifecycle) storeMailbox(mailbox *runMailbox) {
	lifecycle.mailbox.Store(mailbox)
	if cause := lifecycle.fenceCause.Load(); cause != nil {
		mailbox.fence(*cause)
	}
}

func (lifecycle *attemptLifecycle) execute(ctx context.Context, claim l1.Claim, claimStarted time.Time) (errorDestination, error) {
	// Before anything reads the claim: the handoff directory this node manages
	// is the one every later step -- the workload's own environment, the lock,
	// retention, the result upload -- has to agree on.
	claim = lifecycle.adoptHandoffDirectory(claim)
	// The attempt context is deliberately not a direct child of ctx: every
	// route to its cancellation passes through the mailbox fence first.
	attemptContext, cancelAttempt, releaseFenceGate := fencedAttemptContext(ctx, lifecycle.fenceMailbox)
	defer releaseFenceGate()
	defer cancelAttempt(nil)
	executionContext, cancelExecution := context.WithCancel(attemptContext)
	defer cancelExecution()
	attemptID := claim.Lease.AttemptID
	if lifecycle.dependencies.upgradeEvidence != nil && claim.Job.Spec.Class == contract.JobClassService && claim.Job.Spec.Kind == contract.JobKindProcess {
		lifecycle.dependencies.upgradeEvidence(attemptID, func(ctx context.Context) error { return lifecycle.recoverUpgradeServiceEvidence(ctx, claim) })
	}
	if lifecycle.dependencies.retirementEvidence != nil {
		if lifecycle.dependencies.outbox != nil {
			lifecycle.dependencies.outbox.trackRetirementCompletion(attemptID, &lifecycle.completionAccepted)
		}
		// Keep positive settlement proof once publication is also complete.
		// The outbox transfers acceptance into this lifecycle at delivery;
		// pending publication stays a live query until it too has settled.
		var proofMu sync.Mutex
		upgradeEvidence, upgradeRuntime := lifecycle.dependencies.upgradeEvidence, lifecycle.dependencies.upgradeRuntime
		if claim.Job.Spec.Class != contract.JobClassService || claim.Job.Spec.Kind != contract.JobKindProcess {
			upgradeEvidence, upgradeRuntime = nil, nil
		}
		query := func(ctx context.Context) (bool, error) { return lifecycle.retirementEvidenceSettled(ctx, claim) }
		check := func(ctx context.Context) (bool, error) {
			proofMu.Lock()
			defer proofMu.Unlock()
			if query == nil {
				return true, nil
			}
			settled, err := query(ctx)
			if settled && err == nil {
				// Release the retained lifecycle once delivery is proved.
				query = nil
				// Recovery callbacks also retain the lifecycle. Drop them only
				// when the session has positive reap as well as this delivery proof.
				if upgradeEvidence != nil {
					upgradeEvidence(attemptID, nil)
				}
				if upgradeRuntime != nil {
					upgradeRuntime(attemptID, nil)
				}
			}
			return settled, err
		}
		lifecycle.dependencies.retirementEvidence(attemptID, check)
		defer func() {
			proofContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), lifecycle.dependencies.client.operationTimeout)
			defer cancel()
			if _, err := check(proofContext); err != nil {
				lifecycle.log("inspect terminal retirement evidence for attempt %s: %v", attemptID, err)
			}
		}()
	}

	reconcileCompletion := false
	if lifecycle.dependencies.outbox != nil {
		lifecycle.dependencies.outbox.ownAttempt(attemptID)
		defer func() { lifecycle.dependencies.outbox.releaseAttempt(attemptID, reconcileCompletion) }()
	}
	if claim.ComputerStorage != nil {
		if revoker, ok := lifecycle.dependencies.computerTokens.(ComputerTokenRevoker); ok {
			defer func() {
				revokeContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), DefaultOperationTimeout)
				defer cancel()
				if err := revoker.RevokeComputerAttemptTokens(revokeContext, l3.ComputerAttemptTokenRevocationRequest{
					ComputerID: claim.ComputerStorage.ComputerID, ComputerAttemptID: attemptID, Reason: "attempt_authority_lost",
				}); err != nil {
					lifecycle.log("revoke terminal Computer attempt token: %v", err)
				}
			}()
		}
	}
	lifecycle.dependencies.observer.beginAttempt(attemptID, claim.Job.JobID, claim.Job.Spec.Class)
	defer lifecycle.dependencies.observer.finishAttempt(attemptID)
	if lifecycle.dependencies.upgradeEvidence != nil && claim.Job.Spec.Class == contract.JobClassService && claim.Job.Spec.Kind == contract.JobKindProcess && errors.Is(context.Cause(ctx), errUpgradeServiceQuiescence) {
		return lifecycle.finalizeUnstartedUpgradeService(ctx, claim)
	}
	if lifecycle.dependencies.outbox != nil {
		initializationContext := attemptContext
		cancelInitialization := func() {}
		if lifecycle.dependencies.upgradeEvidence != nil && claim.Job.Spec.Class == contract.JobClassService && claim.Job.Spec.Kind == contract.JobKindProcess {
			initializationContext, cancelInitialization = context.WithTimeout(context.WithoutCancel(attemptContext), lifecycle.dependencies.client.operationTimeout)
		}
		err := lifecycle.dependencies.outbox.ensureAttempt(initializationContext, claim)
		cancelInitialization()
		if err != nil {
			if lifecycle.dependencies.upgradeEvidence != nil && claim.Job.Spec.Class == contract.JobClassService && claim.Job.Spec.Kind == contract.JobKindProcess && errors.Is(context.Cause(ctx), errUpgradeServiceQuiescence) {
				return lifecycle.finalizeUnstartedUpgradeService(ctx, claim)
			}
			return errorDestinationUnclassified, fmt.Errorf("agent: persist attempt evidence identity: %w", err)
		}
	}
	if lifecycle.dependencies.upgradeEvidence != nil && claim.Job.Spec.Class == contract.JobClassService && claim.Job.Spec.Kind == contract.JobKindProcess && errors.Is(context.Cause(ctx), errUpgradeServiceQuiescence) {
		return lifecycle.finalizeUnstartedUpgradeService(ctx, claim)
	}

	// Production carries all three clock samples from immediately before the
	// claim RPC. Direct lifecycle callers supply only a start time, so cannot
	// claim proved sleep between that time and admission.
	checkpoint, anchored := ctx.Value(claimCheckpointKey{}).(authorityCheckpoint)
	if !anchored {
		checkpoint = authorityCheckpoint{now: claimStarted, wall: claimStarted.Round(0)}
	}
	authority := leaseAuthority(claim.Lease.LeaseTTL, claim.Lease.SleepCreditBoot, checkpoint)
	watch := lifecycle.dependencies.watchdog.Start(attemptContext, authority, cancelAttempt)
	defer watch.Stop()
	if err := watch.Check(); err != nil {
		return errorDestinationAttemptAuthority, err
	}
	var deadmanAdmission *attemptDeadmanAdmission
	if claim.Job.Spec.Kind == contract.JobKindOCI {
		deadmanAdmission = newAttemptDeadmanAdmission(lifecycle.dependencies.attemptDeadman, claim, lifecycle.dependencies.clock, lifecycle.dependencies.logf)
	}

	// Renewal ends with the attempt, except when the attempt was canceled by
	// a Cancel directive (from renewal or heartbeat): the payload is still
	// being stopped, and its result is accepted only while the lease is held
	// (#1444). Renewal then runs until the runtime returns the final result;
	// each wait for renewalDone below stops it first, and delivery follows
	// the existing routes. L1 bounds the phase at the cancel settlement
	// deadline.
	renewalContext, stopRenewal := context.WithCancel(context.WithoutCancel(attemptContext))
	defer stopRenewal()
	stopRenewalWithAttempt := context.AfterFunc(attemptContext, func() {
		if !errors.Is(context.Cause(attemptContext), errAttemptDirectiveCancel) {
			stopRenewal()
		}
	})
	defer stopRenewalWithAttempt()
	renewalErrors := make(chan destinationError, 1)
	renewalLoopDone := make(chan struct{})
	go func() {
		defer close(renewalLoopDone)
		lifecycle.renewalLoop(renewalContext, claim, authority, renewalErrors, watch, deadmanAdmission)
	}()
	renewalDone := func() <-chan struct{} {
		stopRenewal()
		return renewalLoopDone
	}

	// The attempt-long context is uncancelable by execution shutdown so final
	// output can still be flushed. Its timeout is deliberately not attached
	// yet: payload uptime is not part of the finalization phase. Authority loss
	// and removal can still cancel this context outright below.
	finalization := newAttemptFinalization(attemptContext, lifecycle.dependencies.finalizationTimeout)
	defer finalization.stop()

	var handoffUnlock func()
	defer func() {
		if handoffUnlock != nil {
			handoffUnlock()
		}
	}()
	// The last resort, and deliberately the last defer registered before the
	// attempt runs: it fires after the completion path has had its chance to
	// record the real verdict, and before the path lock is released. Terminal
	// recording and trimming touch the run's directory, so doing either after
	// the unlock would let this attempt trim a successor's live directory.
	defer lifecycle.retainResultsFallback(claim)
	completed := make(chan runOutcome, 1)
	go func() {
		if claim.Job.Spec.Class == contract.JobClassOneShot && claim.Job.Spec.Kind != contract.JobKindOCI {
			lifecycle.dependencies.observer.setAttempt(attemptID, AttemptRunning, nil)
		}
		var reapEvidence workloadrunner.ReapEvidence
		var logsPending bool
		result, err := lifecycle.runWorkloadContexts(executionContext, finalization, claim, &reapEvidence, &logsPending, func(unlock func()) {
			handoffUnlock = unlock
		}, deadmanAdmission)
		deadmanAdmission.terminate()
		completed <- runOutcome{result: result, reapEvidence: reapEvidence, logsPending: logsPending, err: err}
	}()
	persistCompletion := func(outcome *runOutcome, agentTerminated bool) error {
		// The helper has refused expired authority. L1 may still hold a lease,
		// but replaying a payload failure would convert this lost attempt into a
		// completion. Retain other evidence and let its lease expire normally.
		// Shutdown and directives still deliver an agent-terminated completion;
		// persist it for replay even when Watch also reported attempt loss.
		var attemptLost *ocihelper.AttemptLostError
		if !agentTerminated && errors.As(outcome.err, &attemptLost) {
			return nil
		}
		if lifecycle.dependencies.outbox == nil || outcome.durabilityErr != nil {
			return outcome.durabilityErr
		}
		outcome.durabilityErr = lifecycle.dependencies.outbox.storeDurableCompletion(
			context.WithoutCancel(attemptContext), attemptID,
			durableCompletionOf(lifecycle.deliveryCompletionRequest(claim, outcome.result, outcome.reapEvidence)), lifecycle.dependencies.clock.Now(),
		)
		return outcome.durabilityErr
	}
	var outcome runOutcome
	select {
	case <-ctx.Done():
		cause := context.Cause(ctx)
		lifecycle.dependencies.observer.setAttempt(attemptID, AttemptReaping, cause)
		if claim.Job.Spec.Restartable {
			lifecycle.fenceCause.CompareAndSwap(nil, &cause)
		}
		cancelExecution()
		cancelAttempt(cause)
		if errors.Is(cause, errServiceRemovalRequested) {
			// L1 scrubbed this job's log rows in the same transaction that
			// accepted the removal request, so its pending events can never be
			// accepted again — the sequence-continuity check rejects them and
			// that rejection classifies as transient, so the uploader would
			// retry until the finalization bound expired. There is nothing to
			// deliver to a control plane that has already deleted the
			// destination; the events stay durable in the spool until the
			// removal controller purges it.
			finalization.stop()
		}
		outcome := <-completed
		<-renewalDone()
		result := agentTerminatedResult(outcome.result)
		outcome.result = result
		if err := persistCompletion(&outcome, true); err != nil {
			return errorDestinationUnclassified, fmt.Errorf("agent: persist durable completion: %w", err)
		}
		if errors.Is(cause, errUpgradeServiceQuiescence) && claim.Job.Spec.Class == contract.JobClassService {
			if outcome.reapEvidence == "" {
				return errorDestinationUnclassified, errors.New("upgrade service runtime reap did not verify quiescence")
			}
			finalizationContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), lifecycle.dependencies.client.operationTimeout)
			defer cancel()
			return errorDestinationUnclassified, lifecycle.recoverUpgradeServiceEvidence(finalizationContext, claim)
		}
		if errors.Is(cause, errServiceRemovalRequested) {
			// The removal controller persists its local removing record before
			// canceling this context and waits here for the guardian's positive
			// reap before it purges spool metadata or invokes managedroot.Remove.
			return errorDestinationUnclassified, nil
		}
		var failure destinationError
		switch completionRoute(outcome.logsPending && lifecycle.dependencies.outbox != nil,
			lifecycle.dependencies.outbox != nil && lifecycle.dependencies.outbox.recoveryStopped()) {
		case completionRouteHandoff:
			reconcileCompletion = true
		case completionRouteInline:
			reconcileCompletion = true
			recoveryContext, cancelRecovery := context.WithTimeout(context.WithoutCancel(ctx), lifecycle.dependencies.client.operationTimeout)
			failure.err = lifecycle.dependencies.outbox.recoverShutdownAttempt(recoveryContext, lifecycle.dependencies.client, claim)
			cancelRecovery()
			failure.destination = classifyAgentProtocolError(failure.err).destination
		case completionRouteLive:
			request := lifecycle.deliveryCompletionRequest(claim, result, outcome.reapEvidence)
			finalizationContext, cancelFinalization := context.WithTimeout(context.WithoutCancel(ctx), lifecycle.dependencies.client.operationTimeout)
			defer cancelFinalization()
			failure = lifecycle.completeWithRetry(finalizationContext, claim, request)
		}
		if errors.Is(failure.err, errOCIIntentDisabled) {
			return errorDestinationUnclassified, nil
		}
		if failure.err != nil && protocolErrorCode(failure.err) != contract.ErrorLeaseExpired {
			reconcileCompletion = true
			return failure.destination, fmt.Errorf("agent: shutdown completion: %w", failure.err)
		}
		if failure.err == nil {
			if destination, err := lifecycle.finishCompletedAttempt(ctx, claim, result, outcome.err); err != nil {
				return destination, err
			}
		}
		if errors.Is(cause, errAttemptDirectiveCancel) {
			return errorDestinationUnclassified, nil
		}
		return errorDestinationUnclassified, ctx.Err()
	case failure := <-renewalErrors:
		if errors.Is(failure.err, errAttemptDirectiveCancel) || errors.Is(failure.err, errAttemptDirectiveStop) || errors.Is(failure.err, errAttemptDirectiveRestart) {
			lifecycle.dependencies.observer.setAttempt(attemptID, AttemptReaping, failure.err)
			if claim.Job.Spec.Restartable {
				lifecycle.fenceCause.CompareAndSwap(nil, &failure.err)
			}
			cancelExecution()
			cancelAttempt(failure.err)
			outcome := <-completed
			<-renewalDone()
			result := agentTerminatedResult(outcome.result)
			outcome.result = result
			if err := persistCompletion(&outcome, true); err != nil {
				return errorDestinationUnclassified, fmt.Errorf("agent: persist durable completion: %w", err)
			}
			var completionFailure destinationError
			switch completionRoute(outcome.logsPending && lifecycle.dependencies.outbox != nil,
				lifecycle.dependencies.outbox != nil && lifecycle.dependencies.outbox.recoveryStopped()) {
			case completionRouteHandoff:
				reconcileCompletion = true
			case completionRouteInline:
				reconcileCompletion = true
				recoveryContext, cancelRecovery := context.WithTimeout(context.WithoutCancel(ctx), lifecycle.dependencies.client.operationTimeout)
				completionFailure.err = lifecycle.dependencies.outbox.recoverShutdownAttempt(recoveryContext, lifecycle.dependencies.client, claim)
				cancelRecovery()
				completionFailure.destination = classifyAgentProtocolError(completionFailure.err).destination
			case completionRouteLive:
				request := lifecycle.deliveryCompletionRequest(claim, result, outcome.reapEvidence)
				finalizationContext, cancelFinalization := context.WithTimeout(context.WithoutCancel(ctx), lifecycle.dependencies.client.operationTimeout)
				defer cancelFinalization()
				completionFailure = lifecycle.completeWithRetry(finalizationContext, claim, request)
			}
			if errors.Is(completionFailure.err, errOCIIntentDisabled) {
				return errorDestinationUnclassified, nil
			}
			if completionFailure.err != nil {
				reconcileCompletion = true
				return completionFailure.destination, fmt.Errorf("agent: directive completion: %w", completionFailure.err)
			}
			if errors.Is(failure.err, errAttemptDirectiveCancel) {
				return lifecycle.finishCompletedAttempt(context.WithoutCancel(ctx), claim, result, outcome.err)
			}
			return errorDestinationUnclassified, nil
		}
		lifecycle.dependencies.observer.setAttempt(attemptID, AttemptReaping, failure.err)
		cancelAttempt(failure.err)
		// Authority is gone, so L1 will not accept more of this attempt's
		// output. Leaving finalization running would retry until its bound
		// expired — and after a removal the rejection is a sequence conflict,
		// which classifies as transient and retries indefinitely. The events
		// stay durable in the spool either way.
		finalization.stop()
		outcome := <-completed
		<-renewalDone()
		var attemptLost *ocihelper.AttemptLostError
		if errors.As(failure.err, &attemptLost) {
			// Queueing can observe the refusal before Watch does. Preserve that
			// authority-loss fact even if Watch concurrently returned a result.
			outcome.err = errors.Join(outcome.err, failure.err)
		}
		if err := persistCompletion(&outcome, false); err != nil {
			return errorDestinationUnclassified, errors.Join(fmt.Errorf("agent: renew lease: %w", failure.err), fmt.Errorf("agent: persist durable completion: %w", err))
		}
		reconcileCompletion = true
		return failure.destination, fmt.Errorf("agent: renew lease: %w", failure.err)
	case err := <-watch.Failures():
		lifecycle.dependencies.observer.setAttempt(attemptID, AttemptReaping, err)
		cancelAttempt(err)
		finalization.stop()
		outcome := <-completed
		<-renewalDone()
		if durabilityErr := persistCompletion(&outcome, false); durabilityErr != nil {
			return errorDestinationAttemptAuthority, errors.Join(fmt.Errorf("agent: authority watchdog: %w", err), fmt.Errorf("agent: persist durable completion: %w", durabilityErr))
		}
		reconcileCompletion = true
		return errorDestinationAttemptAuthority, fmt.Errorf("agent: authority watchdog: %w", err)
	case outcome = <-completed:
		cancelExecution()
	}
	if err := persistCompletion(&outcome, false); err != nil {
		return errorDestinationUnclassified, fmt.Errorf("agent: persist durable completion: %w", err)
	}
	var attemptLost *ocihelper.AttemptLostError
	if errors.As(outcome.err, &attemptLost) {
		reconcileCompletion = true
		lifecycle.dependencies.observer.setAttempt(attemptID, AttemptReaping, outcome.err)
		cancelAttempt(outcome.err)
		<-renewalDone()
		return errorDestinationAttemptAuthority, outcome.err
	}
	var routed *routedDestinationError
	if errors.As(outcome.err, &routed) && routed.destination != errorDestinationUnclassified {
		reconcileCompletion = true
		lifecycle.dependencies.observer.setAttempt(attemptID, AttemptReaping, outcome.err)
		cancelAttempt(outcome.err)
		<-renewalDone()
		return routed.destination, outcome.err
	}
	if cause := context.Cause(attemptContext); errors.Is(cause, errAuthorityDeadlineExceeded) {
		reconcileCompletion = true
		lifecycle.dependencies.observer.setAttempt(attemptID, AttemptReaping, cause)
		<-renewalDone()
		return errorDestinationAttemptAuthority, fmt.Errorf("agent: authority watchdog: %w", cause)
	}
	lifecycle.dependencies.observer.setAttempt(attemptID, AttemptFinalizing, outcome.err)
	if outcome.err != nil {
		lifecycle.log("attempt %s execution: %v", claim.Lease.AttemptID, outcome.err)
	}
	switch completionRoute(outcome.logsPending && lifecycle.dependencies.outbox != nil && !lifecycle.dependencies.keepCompletionAuthority,
		lifecycle.dependencies.outbox != nil && lifecycle.dependencies.outbox.recoveryStopped()) {
	case completionRouteHandoff:
		reconcileCompletion = true
		cancelAttempt(nil)
		<-renewalDone()
		return lifecycle.finishCompletedAttempt(ctx, claim, outcome.result, outcome.err)
	case completionRouteInline:
		reconcileCompletion = true
		cancelAttempt(nil)
		<-renewalDone()
		recoveryContext, cancelRecovery := context.WithTimeout(context.WithoutCancel(ctx), lifecycle.dependencies.client.operationTimeout)
		err := lifecycle.dependencies.outbox.recoverShutdownAttempt(recoveryContext, lifecycle.dependencies.client, claim)
		cancelRecovery()
		if errors.Is(err, errOCIIntentDisabled) {
			return errorDestinationUnclassified, nil
		}
		if err != nil {
			return classifyAgentProtocolError(err).destination, fmt.Errorf("agent: complete attempt: %w", err)
		}
		return lifecycle.finishCompletedAttempt(ctx, claim, outcome.result, outcome.err)
	}
	request := lifecycle.deliveryCompletionRequest(claim, outcome.result, outcome.reapEvidence)
	completionDone := make(chan destinationError, 1)
	completionContext := attemptContext
	if cause := context.Cause(attemptContext); errors.Is(cause, errAttemptDirectiveCancel) || errors.Is(cause, errAttemptDirectiveStop) || errors.Is(cause, errAttemptDirectiveRestart) ||
		(errors.Is(cause, errOCIIntentDisabled) && claim.Job.Spec.Class != contract.JobClassService) {
		completionContext = context.WithoutCancel(attemptContext)
	}
	go func() {
		if lifecycle.dependencies.keepCompletionAuthority && lifecycle.dependencies.outbox != nil {
			for completionContext.Err() == nil {
				attempt := logSpoolAttempt{jobID: claim.Job.JobID, attemptID: claim.Lease.AttemptID, fencingToken: claim.Lease.FencingToken, kind: claim.Job.Spec.Kind, class: claim.Job.Spec.Class}
				err := lifecycle.dependencies.outbox.waitForLateAppends(completionContext, claim.Lease.AttemptID)
				if err == nil {
					err = lifecycle.dependencies.outbox.recoverLogs(completionContext, lifecycle.dependencies.client, attempt)
				}
				if err == nil {
					break
				}
				if classifyAgentProtocolError(err).destination != errorDestinationTransient {
					completionDone <- destinationFromError(err)
					return
				}
				timer := lifecycle.dependencies.clock.NewTimer(lifecycle.dependencies.completionRetry)
				select {
				case <-completionContext.Done():
					stopTimer(timer)
				case <-timer.C():
				}
			}
		}
		completionDone <- lifecycle.completeWithRetry(completionContext, claim, request)
	}()
	// A heartbeat may cancel the resident directly after execution has already
	// finished, without a renewal error. Join the abandoned delivery and retry
	// the identical completion now, inside the original settlement window.
	retryCanceledDelivery := func(failure destinationError) destinationError {
		var abandoned *completionDeliveryAbandoned
		if errors.As(failure.err, &abandoned) && errors.Is(abandoned.cause, errAttemptDirectiveCancel) {
			deliveryContext, cancel := context.WithTimeout(context.WithoutCancel(attemptContext), lifecycle.dependencies.client.operationTimeout)
			defer cancel()
			retryFailure := lifecycle.completeWithRetry(deliveryContext, claim, request)
			if lifecycle.dependencies.outbox != nil && (errors.Is(retryFailure.err, context.DeadlineExceeded) || retryFailure.destination == errorDestinationTransient) {
				// The bounded retry did not obtain a completion verdict. The
				// identical result is already durable; release it to recovery
				// instead of promoting a delivery outage to a node-session exit.
				reconcileCompletion = true
				lifecycle.log("attempt %s cancel completion retry released to outbox: %v", claim.Lease.AttemptID, retryFailure.err)
				return destinationError{}
			}
			return retryFailure
		}
		return failure
	}
	finishShutdownCompletion := func(completionFailure destinationError) (errorDestination, error) {
		cause := context.Cause(ctx)
		<-renewalDone()
		var abandoned *completionDeliveryAbandoned
		isAbandoned := errors.As(completionFailure.err, &abandoned)
		switch completionRoute((outcome.logsPending || isAbandoned) && lifecycle.dependencies.outbox != nil,
			lifecycle.dependencies.outbox != nil && lifecycle.dependencies.outbox.recoveryStopped()) {
		case completionRouteHandoff:
			reconcileCompletion = true
		case completionRouteInline:
			// Retry only an abandoned request. An independent delivery verdict
			// or persistence failure keeps its own meaning after cancellation.
			if isAbandoned {
				reconcileCompletion = true
				recoveryContext, cancelRecovery := context.WithTimeout(context.WithoutCancel(ctx), lifecycle.dependencies.client.operationTimeout)
				if !outcome.logsPending && cause == context.Canceled && abandoned.cause == context.Canceled {
					// Workload return can win the select just as ordinary shutdown
					// cancels delivery. Keep the same bounded transient retries as
					// shutdown before workload return, after joining ordered logs.
					completionFailure.err = lifecycle.recoverShutdownCompletionWithRetry(recoveryContext, claim)
				} else {
					completionFailure.err = lifecycle.dependencies.outbox.recoverShutdownAttempt(recoveryContext, lifecycle.dependencies.client, claim)
				}
				cancelRecovery()
				completionFailure.destination = classifyAgentProtocolError(completionFailure.err).destination
			}
		}
		if errors.Is(cause, errAttemptDirectiveCancel) {
			completionFailure = retryCanceledDelivery(completionFailure)
			if completionFailure.err == nil {
				return lifecycle.finishCompletedAttempt(context.WithoutCancel(ctx), claim, outcome.result, outcome.err)
			}
			reconcileCompletion = true
			return completionFailure.destination, fmt.Errorf("agent: cancel while completing: %w", completionFailure.err)
		}
		reconcileCompletion = true
		return errorDestinationUnclassified, ctx.Err()
	}
	var completionFailure destinationError
	select {
	case completionFailure = <-completionDone:
		var abandoned *completionDeliveryAbandoned
		if ctx.Err() != nil && errors.As(completionFailure.err, &abandoned) {
			cause := context.Cause(ctx)
			lifecycle.dependencies.observer.setAttempt(attemptID, AttemptReaping, cause)
			cancelAttempt(cause)
			return finishShutdownCompletion(completionFailure)
		}
		cancelAttempt(nil)
	case renewalFailure := <-renewalErrors:
		cancelAttempt(renewalFailure.err)
		completionFailure = retryCanceledDelivery(<-completionDone)
		<-renewalDone()
		if completionFailure.err != nil {
			reconcileCompletion = true
			if renewalFailure.err == errAttemptDirectiveCancel || renewalFailure.err == errAttemptDirectiveStop || renewalFailure.err == errAttemptDirectiveRestart {
				var abandoned *completionDeliveryAbandoned
				if lifecycle.dependencies.outbox != nil && errors.As(completionFailure.err, &abandoned) && abandoned.cause == renewalFailure.err {
					// The result and quiescence evidence were persisted before
					// completion started. This directive canceled only delivery;
					// release it to recovery without ending the node session.
					return lifecycle.finishCompletedAttempt(ctx, claim, outcome.result, outcome.err)
				}
				// A distinct completion verdict or persistence failure retains
				// its own destination; a directive cannot mask that failure.
				return completionFailure.destination, fmt.Errorf("agent: directive completion: %w", completionFailure.err)
			}
			return renewalFailure.destination, fmt.Errorf("agent: renew lease while completing: %w", renewalFailure.err)
		}
	case err := <-watch.Failures():
		lifecycle.dependencies.observer.setAttempt(attemptID, AttemptReaping, err)
		cancelAttempt(err)
		<-completionDone
		<-renewalDone()
		reconcileCompletion = true
		return errorDestinationAttemptAuthority, fmt.Errorf("agent: authority watchdog while completing: %w", err)
	case <-ctx.Done():
		cause := context.Cause(ctx)
		lifecycle.dependencies.observer.setAttempt(attemptID, AttemptReaping, cause)
		cancelAttempt(cause)
		return finishShutdownCompletion(<-completionDone)
	}
	<-renewalDone()
	completionFailure = retryCanceledDelivery(completionFailure)
	if errors.Is(completionFailure.err, errOCIIntentDisabled) {
		return errorDestinationUnclassified, nil
	}
	if cause := context.Cause(attemptContext); errors.Is(cause, errAuthorityDeadlineExceeded) {
		reconcileCompletion = true
		lifecycle.dependencies.observer.setAttempt(attemptID, AttemptReaping, cause)
		return errorDestinationAttemptAuthority, fmt.Errorf("agent: authority watchdog while completing: %w", cause)
	}
	if completionFailure.err != nil {
		reconcileCompletion = true
		return completionFailure.destination, fmt.Errorf("agent: complete attempt: %w", completionFailure.err)
	}
	return lifecycle.finishCompletedAttempt(ctx, claim, outcome.result, outcome.err)
}

func (lifecycle *attemptLifecycle) finishCompletedAttempt(ctx context.Context, claim l1.Claim, result contract.ProcessResult, runErr error) (errorDestination, error) {
	succeeded := runErr == nil && result.ExitCode != nil && *result.ExitCode == 0
	// Publication needs both halves: the result reached L1 and the run
	// mailbox drained. Either one alone leaves an only copy on this node. The
	// upload runs while the attempt still holds its handoff lease and before
	// terminal retention can make the handoff an eviction candidate.
	published := lifecycle.uploadResult(ctx, claim)
	if err := lifecycle.retainResults(claim, succeeded, published); err != nil {
		return errorDestinationUnclassified, fmt.Errorf("agent: finish handoff lifecycle: %w", err)
	}
	if succeeded {
		volumes := runtimeManagedVolumesForSuccessfulCompletion(claim.Job.Spec)
		if len(volumes) > 0 {
			runtimeAdapter, found := lifecycle.dependencies.runtimes.selectKind(claim.Job.Spec.Kind)
			finalizer, supported := runtimeAdapter.(workloadrunner.ManagedVolumeFinalizer)
			if !found || !supported {
				return errorDestinationUnclassified, errors.New("agent: OCI runtime does not support managed-volume finalization")
			}
			finalizationContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), lifecycle.dependencies.finalizationTimeout)
			defer cancel()
			if err := finalizer.FinalizeManagedVolumes(finalizationContext, workloadrunner.ManagedVolumeFinalizationRequest{
				Authority: workloadAuthority(lifecycle.dependencies.nodeID, lifecycle.dependencies.bootSessionID, claim),
				Volumes:   volumes,
			}); err != nil {
				return errorDestinationUnclassified, fmt.Errorf("agent: finish runtime-managed handoff lifecycle: %w", err)
			}
		}
	}
	return errorDestinationUnclassified, nil
}

func (lifecycle *attemptLifecycle) completeWithRetry(ctx context.Context, claim l1.Claim, request l1.CompletionRequest) destinationError {
	return lifecycle.completeWithRetryMode(ctx, claim, request, completionDeliveryLive)
}

func (lifecycle *attemptLifecycle) completeWithRetryMode(ctx context.Context, claim l1.Claim, request l1.CompletionRequest, mode completionDeliveryMode) destinationError {
	// Tests may use a lifecycle without durable storage; production borrows the
	// process-lifetime outbox, which also owns its intent gate.
	outbox := lifecycle.dependencies.outbox
	if outbox == nil {
		outbox = &evidenceOutbox{}
	}
	attempt := logSpoolAttempt{jobID: claim.Job.JobID, attemptID: claim.Lease.AttemptID,
		fencingToken: claim.Lease.FencingToken, kind: claim.Job.Spec.Kind, class: claim.Job.Spec.Class}
	return lifecycle.retryCompletion(ctx, claim, func() completionVerdict {
		return outbox.deliverCompletion(ctx, lifecycle.dependencies.client, attempt, request, mode)
	})
}

func (lifecycle *attemptLifecycle) recoverShutdownCompletionWithRetry(ctx context.Context, claim l1.Claim) error {
	outbox, client := lifecycle.dependencies.outbox, lifecycle.dependencies.client
	attempt := logSpoolAttempt{jobID: claim.Job.JobID, attemptID: claim.Lease.AttemptID,
		fencingToken: claim.Lease.FencingToken, kind: claim.Job.Spec.Kind, class: claim.Job.Spec.Class}
	if err := outbox.recoverShutdownLogs(ctx, client, attempt); err != nil {
		return err
	}
	return lifecycle.retryCompletion(ctx, claim, func() completionVerdict {
		return outbox.deliverRecoveredCompletion(ctx, client, attempt)
	}).err
}

func (lifecycle *attemptLifecycle) retryCompletion(ctx context.Context, claim l1.Claim, deliver func() completionVerdict) destinationError {
	// L1 has committed ledger refusals and still owes revocation. Replays cost
	// another ledger call, so back off while preserving the identical body.
	ledgerRefusals := 0
	for {
		verdict := deliver()
		switch verdict.kind {
		case completionSuppressed:
			return destinationError{err: errOCIIntentDisabled}
		case completionWithheld:
			lifecycle.log("attempt %s withheld completion: %v", claim.Lease.AttemptID, verdict.err)
		case completionPermanentRefusal:
			lifecycle.log("attempt %s completion permanently rejected by L1; releasing it to evidence recovery: %v", claim.Lease.AttemptID, verdict.err)
		case completionRetry, completionLedgerBackoff:
			delay := lifecycle.dependencies.completionRetry
			if verdict.kind == completionLedgerBackoff {
				ledgerRefusals++
				delay = evidenceRecoveryBackoff(delay, ledgerRefusals)
			} else {
				ledgerRefusals = 0
			}
			timer := lifecycle.dependencies.clock.NewTimer(delay)
			select {
			case <-ctx.Done():
				stopTimer(timer)
				// A transient response did not settle delivery. Keep cancellation
				// provenance so one-shot cancel retries the identical completion now.
				return destinationError{err: &completionDeliveryAbandoned{cause: context.Cause(ctx), err: ctx.Err()}}
			case <-timer.C():
			}
			continue
		}
		return destinationError{destination: verdict.destination, err: verdict.err}
	}
}

// acknowledgeStart records a payload start, a process runner's or an OCI
// helper's, through the fenced, idempotent /started call. An answer that never
// arrived is not a refusal: L1 may already have committed the start, and an
// identical retry replays it. So a transport failure, a timeout or a 5xx other
// than 501 is retried at the completion interval within one lease window, the
// budget renewal spends on its own transient failures. Every request and every
// wait ends at that window. A refusal, a canceled context, or no verdict within
// the window returns the error, and the caller stops the payload.
func (lifecycle *attemptLifecycle) acknowledgeStart(ctx context.Context, claim l1.Claim) error {
	return lifecycle.acknowledgeStartBefore(ctx, claim, time.Time{})
}

// acknowledgeStartBefore is acknowledgeStart that also ends at notAfter, when
// it is set and earlier than the lease window: no request or wait outlives it.
func (lifecycle *attemptLifecycle) acknowledgeStartBefore(ctx context.Context, claim l1.Claim, notAfter time.Time) error {
	client, clock := lifecycle.dependencies.client, lifecycle.dependencies.clock
	request := l1.StartedRequest{FencingToken: claim.Lease.FencingToken}
	if claim.Lease.LeaseTTL <= 0 {
		// A claim without a lease window gets one answer and no retry.
		_, err := client.StartAttempt(ctx, claim.Job.JobID, claim.Lease.AttemptID, request)
		return startAcknowledgementOutcome(err)
	}
	deadline := clock.Now().Add(claim.Lease.LeaseTTL)
	err := fmt.Errorf("no L1 verdict within the %s lease window", claim.Lease.LeaseTTL)
	if !notAfter.IsZero() && notAfter.Before(deadline) {
		deadline = notAfter
		err = errors.New("no L1 verdict before the OCI helper's initial deadman")
	}
	retryDelay := lifecycle.dependencies.completionRetry
	if retryDelay <= 0 {
		retryDelay = DefaultLogRetryInterval
	}
	for retried := false; ; retried = true {
		remaining := deadline.Sub(clock.Now())
		if remaining <= 0 {
			return err
		}
		requestContext, cancelRequest := context.WithTimeout(ctx, remaining)
		_, err = client.StartAttempt(requestContext, claim.Job.JobID, claim.Lease.AttemptID, request)
		cancelRequest()
		err = startAcknowledgementOutcome(err)
		if err == nil || ctx.Err() != nil || !startAcknowledgementUndecided(err) {
			return err
		}
		remaining = deadline.Sub(clock.Now())
		if remaining <= 0 {
			return err
		}
		if !retried {
			lifecycle.log("attempt %s start acknowledgement has no L1 verdict; retrying: %v", claim.Lease.AttemptID, err)
		}
		timer := clock.NewTimer(min(retryDelay, remaining))
		select {
		case <-ctx.Done():
			stopTimer(timer)
			return err
		case <-timer.C():
		}
	}
}

// receivedL1Status returns the HTTP status of an L1 answer that arrived,
// whether or not its body could be read.
func receivedL1Status(err error) (int, bool) {
	var protocolErr *ProtocolError
	if errors.As(err, &protocolErr) {
		return protocolErr.StatusCode, true
	}
	var bodyErr *responseBodyError
	if errors.As(err, &bodyErr) {
		return bodyErr.statusCode, true
	}
	return 0, false
}

// startAcknowledgementOutcome reads an acknowledgement by the status L1 sent.
// A 2xx is the committed start even when its body was lost on the way.
func startAcknowledgementOutcome(err error) error {
	if status, received := receivedL1Status(err); received && status >= 200 && status < 300 {
		return nil
	}
	return err
}

// startAcknowledgementUndecided reports that a /started failure carries no L1
// verdict: no answer arrived (a transport failure or a timeout), or the answer
// was a 5xx other than 501. Any other status that arrived, readable or not, is
// L1's verdict.
func startAcknowledgementUndecided(err error) bool {
	status, received := receivedL1Status(err)
	if !received {
		return true
	}
	return status >= http.StatusInternalServerError && status != http.StatusNotImplemented
}

func agentTerminatedResult(result contract.ProcessResult) contract.ProcessResult {
	if result.ExitCode == nil && result.Signal == "" && result.SpawnError == nil && result.RuntimeFailure == nil && result.OutputError == "" {
		return contract.ProcessResult{Signal: "terminated", TerminationCause: contract.TerminationCauseAgent, LogEvidenceIncomplete: result.LogEvidenceIncomplete, StoppedProcesses: result.StoppedProcesses}
	}
	return result
}

func (lifecycle *attemptLifecycle) runWorkload(ctx context.Context, claim l1.Claim) (contract.ProcessResult, error) {
	claim = lifecycle.adoptHandoffDirectory(claim)
	finalization := newAttemptFinalization(ctx, lifecycle.dependencies.finalizationTimeout)
	defer finalization.stop()
	return lifecycle.runWorkloadContexts(ctx, finalization, claim, nil, nil, nil, nil)
}

func (lifecycle *attemptLifecycle) runWorkloadContexts(
	ctx context.Context,
	finalization *attemptFinalization,
	claim l1.Claim,
	reapEvidence *workloadrunner.ReapEvidence,
	logsPending *bool,
	retainHandoffLock func(func()),
	deadmanAdmission *attemptDeadmanAdmission,
) (contract.ProcessResult, error) {
	if err := contract.CheckWorkloadClass(claim.Job.Spec.Class); err != nil {
		return spawnFailure(contract.SpawnFailureUnsupportedClass, err), err
	}
	if lifecycle.dependencies.allowsStart != nil && !lifecycle.dependencies.allowsStart(claim.Job.Spec) {
		return contract.ProcessResult{SpawnError: &contract.SpawnFailure{
			Code: contract.SpawnFailureRuntimeUnavailable, Message: "local capability observation suppresses this workload start",
		}}, nil
	}
	runtimeAdapter, found := lifecycle.dependencies.runtimes.selectKind(claim.Job.Spec.Kind)
	if !found {
		err := &contract.ExecutionError{Kind: claim.Job.Spec.Kind}
		return spawnFailure(contract.SpawnFailureUnsupportedKind, err), err
	}
	if params, seatRun, err := contract.ParseSeatRunParams([]byte(claim.Job.Spec.Labels[contract.LabelRunParams])); err != nil {
		return spawnFailure(contract.SpawnFailureProcessRequest, err), err
	} else if seatRun {
		if !submittedByRunLedger(claim) || claim.Job.Spec.Kind != contract.JobKindProcess || claim.Job.Spec.Class != contract.JobClassOneShot || claim.Job.Spec.Restartable {
			err := errors.New("Seat Run requires an ordinary non-restartable Run")
			return spawnFailure(contract.SpawnFailureProcessRequest, err), err
		}
		ociRuntime, _ := lifecycle.dependencies.runtimes.selectKind(contract.JobKindOCI)
		helper, _ := ociRuntime.(seatRunHelper)
		var control seatRunControl
		if lifecycle.dependencies.client != nil {
			control = lifecycle.dependencies.client
		}
		runtimeAdapter = &seatRunRuntime{control: control, helper: helper, clock: lifecycle.dependencies.clock, params: params}
	}
	if claim.Job.Spec.Kind == contract.JobKindOCI && contract.IsComputerExecution(claim.Job.Spec.Execution) && claim.ComputerStorage == nil {
		err := errors.New("Computer claim is missing its durable Storage identity")
		return spawnFailure(contract.SpawnFailureManagedResourcePreparation, err), err
	}
	// Explicit malformed owners cannot become valid on a retry. Direct OCI
	// one-shots instead use L1's server-assigned job identity.
	if err := contract.ValidateHandoffOwner(claim.Job.Spec); err != nil {
		return spawnFailure(contract.SpawnFailureHandoffPreparation, err), err
	}
	authority := workloadAuthority(lifecycle.dependencies.nodeID, lifecycle.dependencies.bootSessionID, claim)
	idlePolicy := workloadrunner.MonitorIdle
	if claim.Job.Spec.Class == contract.JobClassService {
		idlePolicy = workloadrunner.IgnoreIdle
	}
	request := workloadrunner.Request{
		Authority: authority, RuntimeHandler: claim.Job.Spec.RuntimeHandler,
		Execution: claim.Job.Spec.Execution, Limits: claim.Job.Spec.Limits,
		ManagedVolumes:        runtimeManagedVolumes(claim, lifecycle.executionOwnerKey(claim.Job.Spec)),
		MutableComputerMemory: claim.ComputerStorage != nil && claim.ComputerStorage.SeatRequestMade,
		IdlePolicy:            idlePolicy, InitialDeadman: claim.Lease.LeaseTTL,
	}
	if contract.IsComputerExecution(request.Execution) {
		request.ComputerNetwork = ocihelper.ComputerNetworkInternet
		if claim.ComputerStorage != nil && claim.ComputerStorage.ComputerSettings != nil && claim.ComputerStorage.Network != "" {
			request.ComputerNetwork = string(claim.ComputerStorage.Network)
		}
	}
	computerTokens := lifecycle.dependencies.computerTokens
	if request.ComputerNetwork == ocihelper.ComputerNetworkNone {
		computerTokens = nil
	}
	var ociRuntimeLoss ociRuntimeLossLatch
	preRunObservationRefused := false
	if claim.Job.Spec.Kind == contract.JobKindOCI {
		if lifecycle.dependencies.currentOCIGeneration != nil {
			if generation, ok := lifecycle.dependencies.currentOCIGeneration(); ok {
				ociRuntimeLoss.armed = generation
			}
		}
		request.OCIImageDeadline = time.Time{}
		if claim.PrestartDeadline != nil {
			request.OCIImageDeadline = *claim.PrestartDeadline
		}
		request.OCIImagePulling = func() {
			lifecycle.dependencies.observer.setAttempt(claim.Lease.AttemptID, AttemptPulling, nil)
		}
		request.OCIImageReady = func() {
			lifecycle.dependencies.observer.setAttempt(claim.Lease.AttemptID, AttemptStarting, nil)
		}
		// The helper arms the attempt's initial deadman no earlier than the
		// adapter reports Run, and no renewal reaches it before admission. So
		// the Started retry ends at that deadman: an acceptance after it could
		// only lose the attempt. Admission needs no gate of its own. A renewal
		// forwarded after the deadman is refused as attempt_expired, which
		// loses this attempt alone (oci-helper-protocol.md).
		var helperDeadman atomic.Pointer[time.Time]
		initialDeadman := request.InitialDeadman
		request.OCIRunRequested = func() {
			clock := lifecycle.dependencies.clock
			if clock == nil {
				clock = systemClock{}
			}
			deadman := clock.Now().Add(initialDeadman)
			helperDeadman.Store(&deadman)
		}
		if deadmanAdmission != nil {
			admitDeadman := deadmanAdmission.admit
			request.OCIHelperAdmitted = func(generation workloadrunner.RuntimeGeneration) error {
				if err := admitDeadman(generation); err != nil {
					return err
				}
				// A mailbox read through the runtime is authorized against a
				// live attempt, and the attempt is not live until the helper
				// says so. Sweeping before this point asks about an attempt
				// that is outside the session and is refused every time, which
				// is noise that reads like a fault. This is the earliest
				// moment a read can succeed.
				lifecycle.mailbox.Load().startIfRemote(ctx)
				return nil
			}
		}
		request.OCIRuntimeUnavailable = func(generation workloadrunner.RuntimeGeneration) {
			generation = ociRuntimeLoss.record(generation)
			if lifecycle.dependencies.embargoOCIRuntime != nil {
				lifecycle.dependencies.embargoOCIRuntime(generation)
			}
		}
		observeImage := func(startContext context.Context, observation workloadrunner.OCIImageObservation) error {
			if lifecycle.dependencies.client == nil {
				return errors.New("OCI image observation requires an L1 client")
			}
			_, err := lifecycle.dependencies.client.ObserveAttemptImage(startContext, claim.Job.JobID, claim.Lease.AttemptID, l1.ImageObservationRequest{
				FencingToken:           claim.Lease.FencingToken,
				SubmittedReference:     observation.SubmittedReference,
				TopLevelDigest:         observation.TopLevelDigest,
				TopLevelMediaType:      observation.TopLevelMediaType,
				IndexDigest:            observation.IndexDigest,
				PlatformManifestDigest: observation.PlatformManifestDigest,
				Platform:               l1.OCIPlatform{OS: observation.PlatformOS, Architecture: observation.PlatformArchitecture, Variant: observation.PlatformVariant},
				RuntimeHandler:         observation.RuntimeHandler, Snapshotter: observation.Snapshotter,
			})
			if err != nil {
				var protocolErr *ProtocolError
				if errors.As(err, &protocolErr) && protocolErr.StatusCode >= 400 && protocolErr.StatusCode < 500 {
					return &workloadrunner.OCIObservationRefusal{Err: fmt.Errorf("record OCI image observation: %w", err)}
				}
				return fmt.Errorf("record OCI image observation: %w", err)
			}
			return nil
		}
		request.OCIImageResolved = func(imageContext context.Context, observation workloadrunner.OCIImageObservation) error {
			err := observeImage(imageContext, observation)
			var refusal *workloadrunner.OCIObservationRefusal
			preRunObservationRefused = errors.As(err, &refusal)
			return err
		}
		request.OCIStarted = func(startContext context.Context, observation workloadrunner.OCIImageObservation) error {
			// The helper already proved payload start. Cancellation must not
			// abandon a one-shot's response for a Started transaction that
			// committed, nor the retry that recovers a lost one: L1 still
			// arbitrates cancel-before-start versus durable-start replay. The
			// observation is bounded by one operation, the acknowledgement by
			// its lease window and the helper's initial deadman, whichever
			// ends first.
			observationContext, acknowledgementContext := startContext, startContext
			if claim.Job.Spec.Class == contract.JobClassOneShot && lifecycle.dependencies.client != nil {
				acknowledgementContext = context.WithoutCancel(startContext)
				boundedContext, cancelObservation := context.WithTimeout(acknowledgementContext, lifecycle.dependencies.client.operationTimeout)
				defer cancelObservation()
				observationContext = boundedContext
			}
			if err := observeImage(observationContext, observation); err != nil {
				return err
			}
			// A lost answer to a committed Started is retried into L1's replay.
			// Without that, the adapter would stop a payload L1 records as
			// running and report a spawn_error L1 can never accept.
			var notAfter time.Time
			if deadman := helperDeadman.Load(); deadman != nil {
				notAfter = *deadman
			}
			if err := lifecycle.acknowledgeStartBefore(acknowledgementContext, claim, notAfter); err != nil {
				return fmt.Errorf("acknowledge OCI Started: %w", err)
			}
			lifecycle.dependencies.observer.setAttempt(claim.Lease.AttemptID, AttemptRunning, nil)
			return nil
		}
	}
	if claim.Job.Spec.Class == contract.JobClassService || claim.Job.Spec.Restartable {
		request.RequireGuardian = claim.Job.Spec.Restartable
		request.LifetimeBoundary = workloadrunner.AgentBootLifetime
		request.TerminationGrace = processrunner.DefaultTerminationGraceTime
	}
	if claim.Job.Spec.Restartable {
		request.StopInitiated = lifecycle.fenceMailbox
	}
	portfulService := claim.Job.Spec.Class == contract.JobClassService && claim.Job.Spec.PublishedPort != nil
	computerService := claim.Job.Spec.Kind == contract.JobKindOCI && claim.Job.Spec.Class == contract.JobClassService &&
		contract.IsComputerExecution(claim.Job.Spec.Execution)
	var ociEndpointLatch *runtimeEndpointLatch
	if endpoints := runtimeAttemptEndpoints(claim.Job.Spec); len(endpoints) > 0 {
		// Ordinary service readiness consumes the service endpoint below. The
		// Computer view/control pair is intentionally retained by this latch for
		// the atomic rfb-websocket-v1 readiness consumer.
		ociEndpointLatch = newRuntimeEndpointLatch()
		request.AttemptEndpoints = endpoints
		request.AttemptEndpointReady = ociEndpointLatch.publish
	}
	if claim.Job.Spec.Class == contract.JobClassService && !portfulService {
		request.Started = func() {
			lifecycle.dependencies.observer.setAttempt(claim.Lease.AttemptID, AttemptRunning, nil)
		}
	}
	var processStart *pendingStartAcknowledgement
	if claim.Job.Spec.Kind == contract.JobKindProcess && claim.Job.Spec.Class == contract.JobClassService && claim.Job.Spec.Restart == contract.RestartNever {
		// The runner calls Started only after spawning and establishing
		// guardian ownership. Renewal must never substitute for this fact.
		var cancelStart context.CancelCauseFunc
		ctx, cancelStart = context.WithCancelCause(ctx)
		defer cancelStart(nil)
		acknowledgementContext, stopAcknowledgement := context.WithCancel(ctx)
		defer stopAcknowledgement()
		processStart = &pendingStartAcknowledgement{stop: stopAcknowledgement}
		localStarted := request.Started
		// The hook only begins the acknowledgement: both process runners arm
		// their supervision limits after it returns, and those limits must hold
		// while L1 has not answered. A refusal cancels the payload through the
		// runner's ordinary termination path. Until L1 accepts, the attempt is
		// not running: readiness is held, so nothing is reported serving or
		// published and the front door forwards nothing.
		request.Started = func() {
			processStart.begin(func() error {
				if lifecycle.dependencies.client == nil {
					err := errors.New("acknowledge process start: an L1 client is required")
					cancelStart(err)
					return err
				}
				if err := lifecycle.acknowledgeStart(acknowledgementContext, claim); err != nil {
					if acknowledgementContext.Err() != nil {
						// The payload ended, or the attempt was canceled, first.
						return nil
					}
					err = fmt.Errorf("acknowledge process start: %w", err)
					cancelStart(err)
					return err
				}
				processStart.accept()
				if localStarted != nil {
					localStarted()
				}
				return nil
			})
		}
	} else if claim.Job.Spec.Kind == contract.JobKindProcess && claim.Job.Spec.Class == contract.JobClassOneShot && lifecycle.dependencies.client != nil {
		// A one-shot that prints nothing would otherwise stay claimed, and its
		// run queued, until the first renewal ten seconds after the claim
		// (#945). Acknowledging the runner's start makes it running as soon
		// as the payload exists. The acknowledgement is only that: renewal
		// still decides authority, so a refusal or an unanswered window
		// leaves the payload to renewal exactly as before, and an L1 without
		// process Started keeps the legacy promotion.
		acknowledgementContext, stopAcknowledgement := context.WithCancel(ctx)
		defer stopAcknowledgement()
		processStart = &pendingStartAcknowledgement{stop: stopAcknowledgement}
		localStarted := request.Started
		request.Started = func() {
			processStart.begin(func() error {
				if err := lifecycle.acknowledgeStart(acknowledgementContext, claim); err != nil && acknowledgementContext.Err() == nil {
					lifecycle.log("attempt %s start acknowledgement was not recorded; renewal keeps authority: %v", claim.Lease.AttemptID, err)
				}
				return nil
			})
			if localStarted != nil {
				localStarted()
			}
		}
	}
	if computerService {
		request.Execution = withoutComputerReservedOperatorEnvironment(request.Execution)
		if claim.ComputerStorage.SubmitEnabled && request.ComputerNetwork != ocihelper.ComputerNetworkNone {
			if computerTokens == nil {
				err := errors.New("Computer submission is enabled but the L3 token minter is unavailable")
				return spawnFailure(contract.SpawnFailurePassUnavailable, err), err
			}
			grant, err := computerTokens.MintComputerToken(ctx, l3.ComputerTokenMintRequest{
				ComputerID: claim.ComputerStorage.ComputerID, ComputerAttemptID: claim.Lease.AttemptID,
			})
			if err != nil {
				return spawnFailure(contract.SpawnFailurePassUnavailable, err), err
			}
			if grant.Token == "" || grant.ComputerID != claim.ComputerStorage.ComputerID ||
				grant.ComputerAttemptID != claim.Lease.AttemptID ||
				grant.ComputerStorageGeneration != claim.ComputerStorage.StorageGeneration ||
				grant.SubmitIntentRevision != claim.ComputerStorage.SubmitIntentRevision ||
				grant.SubmitMaxInflight != claim.ComputerStorage.SubmitMaxInflight {
				err := errors.New("L3 returned a Computer token grant outside the claimed authority")
				return spawnFailure(contract.SpawnFailurePassUnavailable, err), err
			}
			request.Execution.SensitiveEnv = cloneEnvironment(request.Execution.SensitiveEnv)
			request.Execution.SensitiveEnv[contract.EnvComputerToken] = grant.Token
		}
	}
	admission, preflightResult, preflightErr := runtimeAdapter.Preflight(ctx, request)
	if admission.Release != nil {
		defer admission.Release()
	}
	request = admission.Request
	var uploader attemptLogSink
	var redactingSink *redactingOutputSink
	var managedResources workloadrunner.ManagedResources
	var processPending bool
	var processNotSpawned func() error
	var processAcknowledged atomic.Bool
	var mailbox *runMailbox
	var handoffReader handoffFileReader
	finish := func(result contract.ProcessResult, runErr error) (contract.ProcessResult, error) {
		if claim.Job.Spec.Restartable && runErr != nil {
			lifecycle.fenceMailbox(runErr)
			cause := lifecycle.fenceCause.Load()
			if cause != nil && !controlledRestartCause(*cause) && agentInitiatedProcessStop(result) && result.SpawnError == nil && result.RuntimeFailure == nil && result.LimitReached == "" {
				result = contract.ProcessResult{OutputError: runErr.Error(), LogEvidenceIncomplete: result.LogEvidenceIncomplete}
			}
		}
		// No renewal may cross the terminal/reap boundary. Closing before
		// ReapAndVerify also discards a pre-admission renewal when Started
		// validation failed and the helper is withdrawing the attempt.
		deadmanAdmission.terminate()
		var recoveryErr error
		recoverRuntime := func(generation workloadrunner.RuntimeGeneration) {
			if lifecycle.dependencies.recoverOCIRuntime == nil {
				return
			}
			recoveryContext, cancelRecovery := context.WithTimeout(context.WithoutCancel(finalization.context), ociRuntimeRecoveryTimeout)
			defer cancelRecovery()
			if err := lifecycle.dependencies.recoverOCIRuntime(recoveryContext, generation); err != nil {
				recoveryErr = errors.Join(recoveryErr, fmt.Errorf("recover OCI runtime: %w", err))
				if lifecycle.dependencies.logf != nil {
					lifecycle.dependencies.logf("agent: OCI runtime recovery before attempt completion: %v", err)
				}
			}
		}
		if generation, lost := ociRuntimeLoss.load(); lost {
			recoverRuntime(generation)
		}
		finalizationContext, cancelFinalization := finalization.begin()
		if preRunObservationRefused && claim.Job.Spec.Class == contract.JobClassOneShot {
			// The adapter did not call helper Run, so this attempt has no
			// result or mailbox to read. In particular, never publish an older
			// document from the same handoff owner as this attempt's result.
			absent := attemptResult{skip: contract.ResultUploadSkipAbsent}
			lifecycle.capturedResult.Store(&absent)
			handoffReader = nil
			if mailbox.readsThroughRuntime() {
				lifecycle.mailbox.Store(nil)
				mailbox = nil
			}
		}
		// A mailbox the agent reads through the runtime is authorized against
		// the live attempt, and ReapAndVerify is what ends that attempt. The
		// drain therefore happens here, with the workload already returned and
		// the runtime not yet reaped -- the only window in which every event
		// the workload wrote is both complete and still reachable. If the
		// attempt was already reaped (a deadman guardian that won the race),
		// the drain fails, publication is marked incomplete, and the handoff
		// volume is retained rather than expiring as a clean success.
		if mailbox.readsThroughRuntime() {
			mailbox.finalize(finalizationContext)
		}
		// Capture every OCI handoff result while its exact attempt is still live,
		// including attempts with no L3 mailbox. Upload follows completion.
		if handoffReader != nil {
			lifecycle.captureRemoteResult(finalizationContext, handoffReader)
		}
		reapRequest := workloadrunner.ReapRequest{Authority: authority, ManagedResources: managedResources}
		if lifecycle.dependencies.upgradeRuntime != nil && claim.Job.Spec.Class == contract.JobClassService && claim.Job.Spec.Kind == contract.JobKindProcess {
			lifecycle.dependencies.upgradeRuntime(claim.Lease.AttemptID, func(ctx context.Context) (workloadrunner.ReapReceipt, error) {
				receipt, err := runtimeAdapter.ReapAndVerify(ctx, reapRequest)
				if err != nil && lifecycle.dependencies.verifyStoppedService != nil {
					// The first runtime verification may have consumed a negative
					// receipt. Recheck the exact durable process-group identity;
					// no missing map entry or elapsed time supplies positive proof.
					return lifecycle.dependencies.verifyStoppedService(ctx, claim)
				}
				return receipt, err
			})
		}
		reapReceipt, reapErr := runtimeAdapter.ReapAndVerify(finalizationContext, reapRequest)
		var reapLoss *workloadrunner.RuntimeLossError
		if errors.As(reapErr, &reapLoss) {
			cancelFinalization()
			generation := ociRuntimeLoss.record(reapLoss.Generation)
			if lifecycle.dependencies.embargoOCIRuntime != nil {
				lifecycle.dependencies.embargoOCIRuntime(generation)
			}
			recoverRuntime(generation)
			if recoveryErr == nil {
				finalizationContext, cancelFinalization = finalization.begin()
				reapReceipt, reapErr = runtimeAdapter.ReapAndVerify(finalizationContext, workloadrunner.ReapRequest{
					Authority: authority, ManagedResources: managedResources,
				})
			}
		}
		defer cancelFinalization()
		if reapErr == nil && !reapReceipt.RuntimeQuiesced {
			reapErr = errors.New("workload runtime did not verify quiescence")
		}
		if reapErr == nil && reapReceipt.Evidence == "" {
			reapErr = errors.New("workload runtime reap receipt has no evidence kind")
		}
		if reapErr == nil && execJobVersion(claim.Job.Spec) == 1 && lifecycle.dependencies.handoffs != nil {
			lifecycle.dependencies.handoffs.noteExecSweepReaped(claim.Lease.AttemptID)
		}
		// Group absence does not cover descendants that escaped the wrapper.
		// Sweep while the retained root and run stderr are still open. Keep this
		// evidence separate until the wrapper's result document has been read.
		var agentStoppedProcesses []contract.StoppedProcess
		if reapErr == nil && mailbox != nil && mailbox.captureSweep != nil {
			agentStoppedProcesses = mailbox.captureSweep(finalizationContext)
		}
		// A positive runtime receipt plus no started acknowledgement and a spawn
		// failure proves no payload existed. Guardian loss never supplies this proof.
		if reapErr == nil && processPending && !processAcknowledged.Load() && result.SpawnError != nil && result.SpawnError.Code != contract.SpawnFailureProcessWait && result.SpawnError.Code != contract.SpawnFailureStartupReadinessTimeout && processNotSpawned != nil {
			if err := processNotSpawned(); err != nil {
				// This write helps future boots; it cannot withdraw this boot's
				// positive receipt. The pending record still refuses safely later.
				lifecycle.log("agent: resolve pending process inventory for attempt %s: %v", claim.Lease.AttemptID, err)
			}
		}
		if reapErr == nil && reapEvidence != nil {
			*reapEvidence = reapReceipt.Evidence
		}
		if lifecycle.dependencies.runtimeReaped != nil {
			lifecycle.dependencies.runtimeReaped(claim.Job.JobID, reapReceipt, reapErr)
		}
		// The runtime's reap has returned and the handoff directory still
		// exists. For process jobs a successful receipt proves group absence, not
		// containment of descendants that left the group. Drain this Attempt's
		// available events now. finishCompletedAttempt may remove the directory once this
		// returns, so the final sweep is not optional and not asynchronous. A
		// mailbox read through the runtime has already drained above, while its
		// attempt was still live.
		if !mailbox.readsThroughRuntime() {
			mailbox.finalize(finalizationContext)
		}
		if reapErr != nil {
			reapErr = fmt.Errorf("reap and verify workload runtime: %w", reapErr)
		}
		var outputErr error
		if interruption := lifecycle.restartCompletionRequest(claim, result, reapReceipt.Evidence); reapErr == nil && interruption.InterruptionReason != "" && redactingSink != nil {
			outputErr = redactingSink.WriteOutput(finalizationContext, contract.LogEvent{AttemptID: claim.Lease.AttemptID, Stream: contract.LogStderr, Timestamp: lifecycle.dependencies.clock.Now(), Bytes: []byte(fmt.Sprintf("wefty: attempt %s interrupted; restart pending (reason=%s)\n", claim.Lease.AttemptID, interruption.InterruptionReason))})
		}
		if redactingSink != nil {
			outputErr = errors.Join(outputErr, redactingSink.Flush(finalizationContext))
		}
		var uploadErr error
		if uploader != nil {
			uploadErr = uploader.CloseContext(finalizationContext)
		}
		if outputErr != nil {
			outputErr = fmt.Errorf("flush redacted output: %w", outputErr)
		}
		if uploadErr != nil {
			uploadErr = fmt.Errorf("upload logs: %w", uploadErr)
		}
		outputIncomplete, outputStage, outputErr := classifyLogFinalizationError(outputErr)
		uploadIncomplete, uploadStage, uploadErr := classifyLogFinalizationError(uploadErr)
		if outputIncomplete {
			lifecycle.log("agent: %s exceeded the bounded finalization deadline for attempt %s", outputStage, claim.Lease.AttemptID)
		}
		if uploadIncomplete {
			lifecycle.log("agent: %s exceeded the bounded finalization deadline for attempt %s", uploadStage, claim.Lease.AttemptID)
		}
		if outputIncomplete || uploadIncomplete {
			if logsPending != nil {
				*logsPending = true
			}
			// The spool retains unacknowledged events for later recovery. A busy
			// destination consuming the bounded finalization window is therefore
			// evidence incompleteness, not a replacement for the payload's
			// already-observed terminal result. Keep the local routing fact even
			// for a pre-Started spawn failure, whose wire result cannot carry
			// additive runtime evidence.
			if result.SpawnError == nil {
				result.LogEvidenceIncomplete = true
			}
		}
		finalizationErr := errors.Join(recoveryErr, reapErr, outputErr, uploadErr)
		if finalizationErr != nil {
			if result.RuntimeFailure == nil && result.SpawnError == nil {
				result = contract.ProcessResult{OutputError: finalizationErr.Error(), LimitReached: result.LimitReached, LogEvidenceIncomplete: result.LogEvidenceIncomplete}
			}
		}
		// Captured exec's wrapper records retirement evidence in its result
		// document. Carry just that optional list into the fenced completion;
		// the command verdict still comes from the runtime, never the document.
		if claim.Job.Spec.Kind == contract.JobKindProcess && submittedByRunLedger(claim) {
			var params struct {
				Version int    `json:"exec_version"`
				Storage string `json:"snapshot_storage"`
			}
			if json.Unmarshal([]byte(claim.Job.Spec.Labels[contract.LabelRunParams]), &params) == nil && (params.Version == 2 || params.Storage != "") {
				if document, available := lifecycle.attemptResult(claim); available {
					var evidence struct {
						StoppedProcesses []contract.StoppedProcess `json:"stopped_processes"`
					}
					if json.Unmarshal(document.document, &evidence) == nil {
						result.StoppedProcesses = evidence.StoppedProcesses
					}
				}
			}
		}
		result.StoppedProcesses = append(result.StoppedProcesses, agentStoppedProcesses...)
		return result, errors.Join(runErr, finalizationErr)
	}
	if preflightErr != nil {
		return finish(preflightResult.Outcome, preflightErr)
	}
	if claim.Job.Spec.Kind == contract.JobKindOCI && claim.Job.Spec.Class == contract.JobClassService && lifecycle.dependencies.outbox != nil {
		provider, supported := runtimeAdapter.(workloadrunner.RuntimeRemovalManifestProvider)
		if !supported {
			err := errors.New("OCI runtime does not provide removal manifests")
			return finish(spawnFailure(contract.SpawnFailureManagedResourcePreparation, err), err)
		}
		manifest, err := provider.RemovalResourceManifest(request)
		if err != nil {
			err = fmt.Errorf("derive OCI removal resource manifest: %w", err)
			return finish(spawnFailure(contract.SpawnFailureManagedResourcePreparation, err), err)
		}
		if err := lifecycle.dependencies.outbox.storeRuntimeResourceManifest(finalization.context, manifest); err != nil {
			err = fmt.Errorf("persist OCI removal resource manifest: %w", err)
			return finish(spawnFailure(contract.SpawnFailureManagedResourcePreparation, err), err)
		}
	}
	var handoffLease *handoffLease
	if lifecycle.dependencies.handoffs != nil && usesAgentHandoffLifecycle(claim.Job.Spec) {
		lease, err := lifecycle.dependencies.handoffs.lockExecution(ctx, *lifecycle.executionHandoff)
		if err != nil {
			return finish(spawnFailure(contract.SpawnFailureHandoffPreparation, err), err)
		}
		handoffLease = lease
		if retainHandoffLock != nil {
			retainHandoffLock(lease.release)
		} else {
			// This path owns the lock for its own duration and never reaches a
			// completion verdict, so the fallback belongs here, registered
			// after the unlock so it runs before it and while the path is
			// still owned.
			defer lease.release()
			defer lifecycle.retainResultsFallback(claim)
		}
	}
	// An OCI one-shot's results live in a helper-owned volume, so this agent
	// prepares no directory for it -- but it is still the node that admits the
	// volume, and the node budget must not give up a volume an attempt is
	// about to write into. The lease and the admission record are taken here,
	// before the runtime request that registers ownership with the helper, and
	// held for as long as the process root's are: through the workload, the
	// verdict, and the result upload that binds this attempt's publication.
	if handoffs := lifecycle.dependencies.handoffs; handoffs != nil && usesOCIHandoffLifecycle(claim.Job.Spec) {
		lease, err := handoffs.lockOCIHandoff(ctx, lifecycle.executionOwnerKey(claim.Job.Spec))
		if err != nil {
			return finish(spawnFailure(contract.SpawnFailureHandoffPreparation, err), err)
		}
		if retainHandoffLock != nil {
			retainHandoffLock(lease.release)
		} else {
			defer lease.release()
			defer lifecycle.retainResultsFallback(claim)
		}
		if err := handoffs.admitOCIHandoff(lease, *lifecycle.executionHandoff,
			lifecycle.dependencies.nodeID, claim.Lease.AttemptID); err != nil {
			return finish(spawnFailure(contract.SpawnFailureHandoffPreparation, err), err)
		}
	}
	executionSpec := request.Execution
	var publishedListener net.Listener
	var endpoint serviceRuntimeEndpoint
	if claim.Job.Spec.Class == contract.JobClassService {
		if lifecycle.dependencies.managedResource == nil {
			err := errors.New("managed resource is not configured for service jobs")
			return finish(spawnFailure(contract.SpawnFailureManagedResourcePreparation, err), err)
		}
		resource, cleanupResource, err := lifecycle.dependencies.managedResource.prepareAttempt(claim.Job.JobID, claim.Lease.AttemptID)
		if err != nil {
			return finish(spawnFailure(contract.SpawnFailureManagedResourcePreparation, err), err)
		}
		defer cleanupResource()
		managedResources = resource
		request.ManagedResources = resource
		if claim.Job.Spec.Kind == contract.JobKindProcess && resource.prepareProcess != nil {
			processPending = true
			processNotSpawned = resource.processNotSpawned
			if err := resource.prepareProcess(); err != nil {
				return finish(spawnFailure(contract.SpawnFailureManagedResourcePreparation, err), err)
			}
			localStarted := request.Started
			request.Started = func() {
				// The unguarded runner reports payload existence through Started.
				processAcknowledged.Store(true)
				if localStarted != nil {
					localStarted()
				}
			}
			request.ProcessStarted = func(pgid int) error {
				// Set before persistence: a failed write still means a payload exists.
				processAcknowledged.Store(true)
				if resource.processStarted != nil {
					return resource.processStarted(pgid)
				}
				return nil
			}
		}
		executionSpec.Env = cloneEnvironment(executionSpec.Env)
		executionSpec.SensitiveEnv = cloneEnvironment(executionSpec.SensitiveEnv)
		delete(executionSpec.SensitiveEnv, contract.EnvServiceDir)
		serviceDirectory := resource.dataDirectory
		if claim.Job.Spec.Kind == contract.JobKindOCI {
			serviceDirectory = contract.OCIContainerServiceDirectory
		}
		executionSpec.Env[contract.EnvServiceDir] = serviceDirectory
	}
	if portfulService {
		if lifecycle.dependencies.reservePublishedPort == nil {
			err := errors.New("published-port reservation is not configured")
			return finish(spawnFailure(contract.SpawnFailureProcessRequest, err), err)
		}
		var failure *contract.SpawnFailure
		publishedListener, failure = lifecycle.dependencies.reservePublishedPort(claim)
		if failure != nil {
			return finish(contract.ProcessResult{SpawnError: failure}, nil)
		}
		if publishedListener == nil {
			err := errors.New("published-port reservation returned no listener")
			return finish(spawnFailure(contract.SpawnFailureProcessRequest, err), err)
		}
		defer publishedListener.Close()
		if claim.Job.Spec.Kind != contract.JobKindOCI && lifecycle.dependencies.prepareServiceEndpoint == nil {
			err := errors.New("service runtime endpoint adapter is not configured")
			return finish(spawnFailure(contract.SpawnFailureProcessRequest, err), err)
		}
		if claim.Job.Spec.Kind == contract.JobKindOCI {
			endpoint = ociEndpointLatch.endpoint(workloadrunner.AttemptEndpointService)
		} else {
			var err error
			endpoint, err = lifecycle.dependencies.prepareServiceEndpoint(ctx)
			if err != nil {
				return finish(spawnFailure(contract.SpawnFailureProcessRequest, err), err)
			}
		}
		executionSpec.Env = cloneEnvironment(executionSpec.Env)
		executionSpec.SensitiveEnv = cloneEnvironment(executionSpec.SensitiveEnv)
		for name, value := range endpoint.environment {
			delete(executionSpec.SensitiveEnv, name)
			executionSpec.Env[name] = value
		}
		lifecycle.dependencies.observer.configurePortfulAttempt(claim.Lease.AttemptID)
	}
	if handoffs := lifecycle.dependencies.handoffs; handoffs != nil && usesAgentHandoffLifecycle(claim.Job.Spec) {
		// Which of the two this is decides whether the run has results at all,
		// so it is decided here, in the open, rather than inside a preparation
		// that would otherwise have to answer "prepared, owned by nobody".
		if lifecycle.executionHandoff.ownerKey != "" {
			owner, err := handoffs.prepareExecution(handoffLease, *lifecycle.executionHandoff, lifecycle.dependencies.nodeID, claim.Lease.AttemptID)
			if err != nil {
				return finish(spawnFailure(contract.SpawnFailureHandoffPreparation, err), err)
			}
			lifecycle.handoffOwnership = owner
		} else if err := handoffs.prepareUnownedDirectory(claim.Job.Spec); err != nil {
			return finish(spawnFailure(contract.SpawnFailureHandoffPreparation, err), err)
		}
	}
	if claim.Job.Spec.Restartable && lifecycle.dependencies.handoffs != nil {
		if err := prepareRestartableResults(claim.Job.Spec, claim.Lease.AttemptID); err != nil {
			return finish(spawnFailure(contract.SpawnFailureHandoffPreparation, err), err)
		}
		executionSpec.Env = cloneEnvironment(executionSpec.Env)
		directory := filepath.Join(claim.Job.Spec.Execution.HandoffDirectory, restartableResultPath(claim.Lease.AttemptID))
		executionSpec.Env[contract.EnvHandoffDir] = directory
	}
	// The run mailbox is prepared before the workload starts, so a job that
	// writes its first event immediately has somewhere to write it. Mailbox
	// reporting does not require or use the workload's credential, which is
	// why a run that only reports is dispatched without one at all.
	// L1 derived this from the authenticated identity that submitted the job,
	// so it is the one L3-provenance answer nothing in the JobSpec can forge.
	ledgerDispatched := submittedByRunLedger(claim)
	if lifecycle.dependencies.runLedger != nil && ledgerDispatched && runMailboxAvailable(claim.Job.Spec) {
		prepared, err := prepareRunMailbox(claim.Job.Spec, claim.Lease.AttemptID, lifecycle.dependencies.runLedger,
			lifecycle.dependencies.mailboxPoll, lifecycle.dependencies.clock, lifecycle.dependencies.logf)
		if err != nil {
			return finish(spawnFailure(contract.SpawnFailureHandoffPreparation, err), err)
		}
		mailbox = prepared
		if execJob(claim.Job.Spec) {
			var grace time.Duration
			if runtime, ok := runtimeAdapter.(interface{ TerminationGraceTime() time.Duration }); ok {
				grace = runtime.TerminationGraceTime()
			}
			mailbox.execScanDeadline = execScanDeadline(grace)
			executionSpec.Env = cloneEnvironment(executionSpec.Env)
			executionSpec.Env[execScanDeadlineEnv] = execScanDeadlineSeconds(mailbox.execScanDeadline)
			if execJobVersion(claim.Job.Spec) == 1 && lifecycle.dependencies.handoffs != nil {
				executionSpec.Env[execSweepNotebookEnv] = lifecycle.dependencies.handoffs.execSweepNotebook()
				executionSpec.Env[execSweepAttemptEnv] = claim.Lease.AttemptID
			}
		}
		mailbox.captureStderr = func(ctx context.Context, output []byte) error {
			if redactingSink == nil {
				return errors.New("run stderr is unavailable")
			}
			return redactingSink.WriteOutput(ctx, contract.LogEvent{AttemptID: claim.Lease.AttemptID, Stream: contract.LogStderr, Timestamp: lifecycle.dependencies.clock.Now(), Bytes: output})
		}
		defer mailbox.close()
		lifecycle.storeMailbox(mailbox)
		hasCapture, err := seedExecCapture(ctx, claim.Job.Spec, mailbox)
		if err != nil {
			return finish(spawnFailure(contract.SpawnFailureHandoffPreparation, err), err)
		}
		if hasCapture {
			defer mailbox.removeExecCapture()
		}
		executionSpec.Env = cloneEnvironment(executionSpec.Env)
		executionSpec.Env[contract.EnvRunDir] = mailbox.directory
	} else if lifecycle.dependencies.runLedger != nil && ledgerDispatched && remoteRunMailboxAvailable(claim.Job.Spec) {
		// The OCI handoff volume is helper-owned inside the node, so the agent
		// cannot open it. The runtime serves a bounded, attempt-scoped read of
		// it instead, and the runtime seeds the directory itself because only
		// it knows which uid the container will run as. WEFTY_RUN_DIR is minted
		// inside that trust boundary, which is why nothing is set here.
		runtime, served := runtimeAdapter.(workloadrunner.RunMailboxRuntime)
		switch {
		case !served:
			lifecycle.log("agent: run mailbox publication is unavailable for kind=oci attempt %s; this runtime exposes no read path", claim.Lease.AttemptID)
		default:
			prepared, err := prepareRemoteRunMailbox(claim, lifecycle.dependencies.mailboxStateRoot, runtime, authority,
				lifecycle.dependencies.runLedger, lifecycle.dependencies.mailboxPoll,
				lifecycle.dependencies.clock, lifecycle.dependencies.logf)
			if err != nil {
				return finish(spawnFailure(contract.SpawnFailureHandoffPreparation, err), err)
			}
			mailbox = prepared
			defer mailbox.close()
			// Bookkeeping for a drained attempt has nothing left to protect.
			// One that ended incomplete keeps its reservations, so a later
			// republication replays rather than charging the same document a
			// second time.
			defer func() {
				if mailbox.publicationIncomplete() {
					return
				}
				if err := discardRemoteRunMailboxState(lifecycle.dependencies.mailboxStateRoot, claim.Lease.AttemptID); err != nil {
					lifecycle.log("agent: discard run mailbox bookkeeping for attempt %s: %v", claim.Lease.AttemptID, err)
				}
			}()
			lifecycle.storeMailbox(mailbox)
			request.RunMailbox = runMailboxSeed(claim.Job.Spec)
		}
	}
	if usesOCIHandoffLifecycle(claim.Job.Spec) {
		if runtime, served := runtimeAdapter.(workloadrunner.HandoffFileRuntime); served {
			handoffReader = &helperHandoffReader{runtime: runtime, reference: workloadrunner.HandoffFileReference{
				Authority: authority, OwnerKey: lifecycle.executionOwnerKey(claim.Job.Spec),
			}}
		} else if reader, served := mailbox.handoffFiles(); served {
			// Existing mailbox runtimes can still serve their original read path.
			handoffReader = reader
		}
	}
	var err error
	var computerBridge *computerAttemptBridgeController
	if computerService && request.ComputerNetwork != ocihelper.ComputerNetworkNone {
		computerBridge = newComputerAttemptBridgeController(ctx, lifecycle.dependencies.workflowBridge, claim.Job.Spec.Kind, executionSpec)
		defer computerBridge.disable(errComputerAttemptClosed)
		if claim.ComputerStorage.SubmitEnabled {
			endpoint, bridgeErr := computerBridge.enable(executionSpec.SensitiveEnv[contract.EnvComputerToken])
			if bridgeErr != nil {
				return finish(spawnFailure(contract.SpawnFailureWorkflowBridgeCreation, bridgeErr), bridgeErr)
			}
			executionSpec.Env = cloneEnvironment(executionSpec.Env)
			// A Computer has its own pass and its own door; it receives no
			// attempt-credential surface in v1.
			delete(executionSpec.Env, contract.EnvL1Endpoint)
			executionSpec.Env[contract.EnvL3Endpoint] = endpoint
		}
		request.HostBridgeDial = computerBridge.dial
		request.HostBridgeEndpointReady = computerBridge.setGuestEndpoint
		request.HostBridgeFallbackActive = true
	} else if claim.Job.Spec.Class == contract.JobClassOneShot && lifecycle.dependencies.workflowBridge != nil {
		bridge, bridgeErr := lifecycle.dependencies.workflowBridge(ctx, claim.Job.Spec.Kind, executionSpec, ledgerDispatched)
		if bridgeErr != nil {
			return finish(spawnFailure(contract.SpawnFailureWorkflowBridgeCreation, bridgeErr), bridgeErr)
		}
		if bridge != nil {
			defer bridge.close()
			// A bridge now exists for every one-shot attempt, so the L3 endpoint
			// must be published only when L3 actually dispatched this job.
			executionSpec.Env = cloneEnvironment(executionSpec.Env)
			executionSpec.SensitiveEnv = cloneEnvironment(executionSpec.SensitiveEnv)
			// Reserved names carry attempt-local truth, never submitter input.
			for _, name := range []string{contract.EnvL1Endpoint, contract.EnvAttemptToken} {
				delete(executionSpec.Env, name)
				delete(executionSpec.SensitiveEnv, name)
			}
			if ledgerDispatched {
				executionSpec.Env[contract.EnvL3Endpoint] = bridge.l3Endpoint
			} else {
				delete(executionSpec.Env, contract.EnvL3Endpoint)
			}
			if bridge.l1Endpoint != "" && claim.AttemptToken != "" {
				executionSpec.Env[contract.EnvL1Endpoint] = bridge.l1Endpoint
				executionSpec.SensitiveEnv[contract.EnvAttemptToken] = claim.AttemptToken
			}
			if bridge.hostBridgeFallback {
				request.HostBridgeDial = bridge.dial
			}
		}
	}
	// Credential delivery is opt-in from here on. The run token and the attempt
	// credential have both reached this point — the mailbox publisher needs the
	// first and L1 minted the second at claim — and this is the last moment
	// before either could enter the workload's environment.
	withheldCredentials := withholdWorkloadCredentials(&executionSpec, claim)
	var sinks multiOutputSink
	if lifecycle.dependencies.logSinkFactory != nil {
		var candidate attemptLogSink
		candidate, err = lifecycle.dependencies.logSinkFactory(finalization.context, claim)
		if err != nil {
			return finish(spawnFailure(contract.SpawnFailureLogSinkSetup, err), err)
		}
		uploader = candidate
		sinks = append(sinks, uploader)
	} else if lifecycle.dependencies.client != nil && lifecycle.dependencies.outbox != nil {
		var candidate *batchingLogSink
		candidate, err = lifecycle.dependencies.outbox.newLogSink(finalization.context, lifecycle.dependencies.client, claim)
		if err != nil {
			return finish(spawnFailure(contract.SpawnFailureLogSinkSetup, err), err)
		}
		uploader = candidate
		sinks = append(sinks, uploader)
	}
	var localSink processrunner.OutputSink
	if lifecycle.dependencies.outputSinkFactory != nil {
		localSink = lifecycle.dependencies.outputSinkFactory(claim)
	}
	if localSink != nil {
		if claim.Job.Spec.Class == contract.JobClassService {
			localSink = bestEffortOutputSink{
				sink: localSink,
				report: func(err error) {
					if lifecycle.dependencies.logf != nil {
						lifecycle.dependencies.logf("service console mirror: %v", err)
					}
				},
			}
		}
		sinks = append(sinks, localSink)
	}
	var sink processrunner.OutputSink
	if len(sinks) == 1 {
		sink = sinks[0]
	} else if len(sinks) > 1 {
		sink = sinks
	}
	// The mailbox holds the run token on the run's behalf, and a withheld
	// credential is no longer in SensitiveEnv for the redactor to find. Naming
	// both here is what keeps the redaction guarantee from lapsing silently the
	// moment a credential stops travelling in the job environment.
	redactingSink = newRedactingOutputSink(sink, executionSpec.SensitiveEnv,
		append(mailbox.secrets(), withheldCredentials...)...)
	if claim.Job.Spec.Restartable && redactingSink == nil && sink != nil {
		redactingSink = &redactingOutputSink{sink: sink, streams: make(map[contract.LogStream]*redactionStream)}
	}
	if redactingSink != nil {
		sink = redactingSink
	}
	if facts := claim.Job.RestartRecovery; claim.Job.Spec.Restartable && facts != nil && facts.Count > 0 && facts.PreviousAttemptID != nil && facts.LastReason != nil && sink != nil {
		if err := sink.WriteOutput(ctx, contract.LogEvent{AttemptID: claim.Lease.AttemptID, Stream: contract.LogStderr, Timestamp: lifecycle.dependencies.clock.Now(), Bytes: []byte(fmt.Sprintf("wefty: restart %d/10 attempt=%s previous_attempt=%s reason=%s\n", facts.Count, claim.Lease.AttemptID, *facts.PreviousAttemptID, *facts.LastReason))}); err != nil {
			return finish(spawnFailure(contract.SpawnFailureLogSinkSetup, err), err)
		}
	}
	if mailbox != nil && !mailbox.readsThroughRuntime() {
		// A mailbox this process opened can be swept immediately: the
		// directory exists and nothing else gates reading it.
		mailbox.start(ctx)
	}
	request.Execution = executionSpec
	var result contract.ProcessResult
	var runErr error
	if computerService && computerTakesSeats(claim.ComputerStorage) {
		seatRuntime, ok := runtimeAdapter.(computerSeatRuntime)
		if !ok {
			err := errors.New("Computer runtime does not support Seat observations")
			return finish(spawnFailure(contract.SpawnFailureProcessRequest, err), err)
		}
		authority := request.Authority
		controller := newComputerSeatController(lifecycle.dependencies.client, seatRuntime, ocihelper.AttemptAuthority{
			NodeID: authority.NodeID, BootSessionID: authority.BootSessionID,
			JobID: authority.JobID, AttemptID: authority.AttemptID, FencingToken: authority.FencingToken,
			Class: authority.WorkloadClass, RemovalGeneration: authority.RemovalGeneration,
		}, claim.ComputerStorage.ComputerID, lifecycle.dependencies.clock, lifecycle.dependencies.logf)
		copyRuntime, ok := runtimeAdapter.(seatCopyRuntime)
		if !ok {
			err := errors.New("Computer runtime does not support Seat copies")
			return finish(spawnFailure(contract.SpawnFailureProcessRequest, err), err)
		}
		screenRuntime, ok := runtimeAdapter.(seatScreenRuntime)
		if !ok {
			err := errors.New("Computer runtime does not support Seat screens")
			return finish(spawnFailure(contract.SpawnFailureProcessRequest, err), err)
		}
		var door *seatFrontDoor
		if lifecycle.dependencies.seatDoor != nil {
			door = lifecycle.dependencies.seatDoor()
		}
		result, runErr = runComputerSeats(ctx, runtimeAdapter, request, sink, controller, seatComputerServiceConfig{
			screen: &seatScreenConfig{
				fabric: lifecycle.dependencies.fabric, authorizer: lifecycle.dependencies.computerPolicy,
				clock: lifecycle.dependencies.clock, runtime: screenRuntime, control: lifecycle.dependencies.client,
				computer: claim.ComputerStorage.ComputerID, storage: claim.ComputerStorage.StorageID,
				storageGeneration: claim.ComputerStorage.StorageGeneration, authority: controller.authority,
			},
			clock: lifecycle.dependencies.clock, router: door, copyRuntime: copyRuntime, copyControl: lifecycle.dependencies.client,
			publish: func(publishContext context.Context, ready bool, endpoint string) error {
				if ready && ctx.Err() != nil {
					return ctx.Err()
				}
				publication := l1.PublicationRequest{FencingToken: claim.Lease.FencingToken, Ready: &ready}
				if ready {
					publication.DisplayEndpoint = &endpoint
				}
				_, err := lifecycle.dependencies.client.SetAttemptPublication(publishContext, claim.Job.JobID, claim.Lease.AttemptID, publication)
				return err
			},
		})
	} else if computerService {
		if ociEndpointLatch == nil || claim.ComputerStorage == nil {
			err := errors.New("Computer attempt is missing runtime endpoints or Computer authority")
			return finish(spawnFailure(contract.SpawnFailureProcessRequest, err), err)
		}
		result, runErr = runComputerService(ctx, runtimeAdapter, request, sink, computerServiceConfig{
			clock: lifecycle.dependencies.clock, fabric: lifecycle.dependencies.fabric,
			publicationOperation: lifecycle.dependencies.client.boundedContext,
			authorizer:           lifecycle.dependencies.computerPolicy, auditor: lifecycle.dependencies.client,
			computerTokens: computerTokens, computerBridge: computerBridge,
			controlTokens: lifecycle.dependencies.computerControlTokens,
			submission: ComputerSubmissionAuthority{ComputerID: claim.ComputerStorage.ComputerID,
				Enabled: claim.ComputerStorage.SubmitEnabled && request.ComputerNetwork != ocihelper.ComputerNetworkNone, SubmitIntentRevision: claim.ComputerStorage.SubmitIntentRevision,
				SubmitMaxInflight: claim.ComputerStorage.SubmitMaxInflight, SubmitPolicyRevision: claim.ComputerStorage.SubmitPolicyRevision},
			computerID: claim.ComputerStorage.ComputerID, jobID: claim.Job.JobID,
			storageID: claim.ComputerStorage.StorageID, storageGeneration: claim.ComputerStorage.StorageGeneration,
			attemptID: claim.Lease.AttemptID, fencingToken: claim.Lease.FencingToken,
			dial: func(dialContext context.Context, endpointName string) (net.Conn, error) {
				return ociEndpointLatch.endpoint(endpointName).dial(dialContext)
			},
			publish: func(publishContext context.Context, ready bool, endpoint string, submitIntentRevision int64) error {
				request := l1.PublicationRequest{FencingToken: claim.Lease.FencingToken, Ready: &ready}
				if ready {
					request.DisplayEndpoint = &endpoint
					request.SubmitIntentRevision = &submitIntentRevision
				}
				_, err := lifecycle.dependencies.client.SetAttemptPublication(publishContext, claim.Job.JobID, claim.Lease.AttemptID, request)
				return err
			},
		})
	} else if portfulService {
		config := serviceSupervisorConfig{
			clock: lifecycle.dependencies.clock,
			onReadiness: func(startupSatisfied, ready bool) {
				lifecycle.dependencies.observer.setServiceReadiness(claim.Lease.AttemptID, startupSatisfied, false)
			},
			onForwarding: func(ready bool) {
				// Teardown withdraws forwarding even when it never began, so
				// only enabling it says startup was satisfied: a service that
				// never became ready, or whose start L1 has not accepted, must
				// not read as running then.
				if processStart != nil && !processStart.accepted.Load() {
					return
				}
				lifecycle.dependencies.observer.setServiceReadiness(claim.Lease.AttemptID, ready, ready)
			},
		}
		if lifecycle.dependencies.client != nil {
			config.publish = func(ctx context.Context, ready bool) error {
				_, err := lifecycle.dependencies.client.SetAttemptPublication(
					ctx,
					claim.Job.JobID,
					claim.Lease.AttemptID,
					l1.PublicationRequest{FencingToken: claim.Lease.FencingToken, Ready: &ready},
				)
				return err
			}
		}
		serviceRuntime := runtimeAdapter
		if processStart != nil {
			serviceRuntime = startGatedRuntime{WorkloadRuntime: runtimeAdapter, acknowledgement: processStart}
		}
		result, runErr = runPortfulService(
			ctx, serviceRuntime, request, sink, publishedListener, endpoint, config,
		)
	} else {
		runtimeResult, err := runtimeAdapter.Run(ctx, request, sink)
		result, runErr = runtimeResult.Outcome, err
	}
	if processStart != nil {
		if err := processStart.finish(); err != nil {
			runErr = errors.Join(runErr, err)
		}
	}
	return finish(result, runErr)
}

// pendingStartAcknowledgement is a process start acknowledgement running
// alongside its payload. Once the payload's run returns, an acknowledgement
// still in flight is stopped and joined, so none outlives its attempt.
type pendingStartAcknowledgement struct {
	stop     context.CancelFunc
	mu       sync.Mutex
	finished bool
	running  sync.WaitGroup
	err      error

	// The runner's readiness reports wait here until L1 accepts the start.
	// Each report is absolute, so only the latest is held.
	readinessMu sync.Mutex
	// accepted is read without readinessMu: delivering held readiness reaches
	// the publication controller, whose forwarding callback reads it.
	accepted atomic.Bool
	ended    bool
	deliver  func(startupSatisfied, ready bool)
	held     *readinessReport
}

type readinessReport struct{ startupSatisfied, ready bool }

// gateReadiness returns the readiness callback the runner sees: it reaches
// deliver only after L1 accepts the start, and never after the run ends.
func (acknowledgement *pendingStartAcknowledgement) gateReadiness(deliver func(startupSatisfied, ready bool)) func(startupSatisfied, ready bool) {
	if deliver == nil {
		return nil
	}
	acknowledgement.readinessMu.Lock()
	acknowledgement.deliver = deliver
	acknowledgement.readinessMu.Unlock()
	return func(startupSatisfied, ready bool) {
		acknowledgement.readinessMu.Lock()
		defer acknowledgement.readinessMu.Unlock()
		switch {
		case acknowledgement.ended:
		case acknowledgement.accepted.Load():
			deliver(startupSatisfied, ready)
		default:
			acknowledgement.held = &readinessReport{startupSatisfied: startupSatisfied, ready: ready}
		}
	}
}

// accept records L1's acceptance and applies the readiness held until now.
func (acknowledgement *pendingStartAcknowledgement) accept() {
	acknowledgement.readinessMu.Lock()
	defer acknowledgement.readinessMu.Unlock()
	acknowledgement.accepted.Store(true)
	if held := acknowledgement.held; held != nil && !acknowledgement.ended && acknowledgement.deliver != nil {
		acknowledgement.deliver(held.startupSatisfied, held.ready)
	}
	acknowledgement.held = nil
}

// endReadiness drops held readiness once the run has returned: a refused or
// unanswered start never reaches serving or publication.
func (acknowledgement *pendingStartAcknowledgement) endReadiness() {
	acknowledgement.readinessMu.Lock()
	acknowledgement.ended = true
	acknowledgement.held = nil
	acknowledgement.readinessMu.Unlock()
}

// startGatedRuntime gives the runner a readiness callback gated on L1
// accepting the process start. It wraps only Run, so it is handed only to the
// portful service supervisor, whose sole use of the runtime is Run.
type startGatedRuntime struct {
	WorkloadRuntime
	acknowledgement *pendingStartAcknowledgement
}

func (runtime startGatedRuntime) Run(ctx context.Context, request workloadrunner.Request, sink workloadrunner.OutputSink) (workloadrunner.Result, error) {
	request.ReadinessChanged = runtime.acknowledgement.gateReadiness(request.ReadinessChanged)
	defer runtime.acknowledgement.endReadiness()
	return runtime.WorkloadRuntime.Run(ctx, request, sink)
}

func (acknowledgement *pendingStartAcknowledgement) begin(acknowledge func() error) {
	acknowledgement.mu.Lock()
	defer acknowledgement.mu.Unlock()
	if acknowledgement.finished {
		return
	}
	acknowledgement.running.Add(1)
	go func() {
		defer acknowledgement.running.Done()
		acknowledgement.err = acknowledge()
	}()
}

// finish stops and joins the acknowledgement. Its error is the refusal or
// exhausted window that canceled the payload, if one did.
func (acknowledgement *pendingStartAcknowledgement) finish() error {
	acknowledgement.mu.Lock()
	acknowledgement.finished = true
	acknowledgement.mu.Unlock()
	acknowledgement.stop()
	acknowledgement.running.Wait()
	return acknowledgement.err
}

func classifyLogFinalizationError(err error) (bool, logFinalizationStage, error) {
	var deadline *logFinalizationDeadlineError
	if errors.As(err, &deadline) {
		return true, deadline.stage, nil
	}
	return false, "", err
}

// withoutComputerReservedOperatorEnvironment removes every tenant-supplied
// reserved value before later Computer lifecycle steps inject the authoritative
// service directory and the helper injects its allocated ports. Ordinary L3
// OCI Runs retain their separately minted run-token execution context.
func withoutComputerReservedOperatorEnvironment(execution contract.ExecutionSpec) contract.ExecutionSpec {
	execution.Env = cloneEnvironment(execution.Env)
	execution.SensitiveEnv = cloneEnvironment(execution.SensitiveEnv)
	for name := range execution.Env {
		if contract.IsOCIReservedEnvironmentName(name) {
			delete(execution.Env, name)
		}
	}
	for name := range execution.SensitiveEnv {
		if contract.IsOCIReservedEnvironmentName(name) {
			delete(execution.SensitiveEnv, name)
		}
	}
	return execution
}

func workloadAuthority(nodeID, bootSessionID string, claim l1.Claim) workloadrunner.AttemptAuthority {
	removalGeneration := "attempt"
	if claim.Job.Spec.Class == contract.JobClassService {
		removalGeneration = fmt.Sprint(l1.InitialServiceRemovalGeneration)
	}
	return workloadrunner.AttemptAuthority{
		NodeID: nodeID, BootSessionID: bootSessionID,
		JobID: claim.Job.JobID, AttemptID: claim.Lease.AttemptID, FencingToken: claim.Lease.FencingToken,
		WorkloadClass: claim.Job.Spec.Class, RemovalGeneration: removalGeneration,
	}
}

func usesAgentHandoffLifecycle(spec contract.JobSpec) bool {
	return spec.Kind == contract.JobKindProcess && spec.Class == contract.JobClassOneShot
}

// adoptHandoffDirectory resolves execution ownership once before the attempt
// uses it. OCI keeps its opaque volume key; a process path is adopted onto the
// root this node manages.
//
// It happens at the claim rather than inside the handoff manager because the
// path is not only the agent's: the workload is told it in WEFTY_HANDOFF_DIR
// and writes its result there, the run mailbox is opened under it, and the
// attempt's lock, retention record and result read are all keyed by it. One
// answer for all of them is the only arrangement in which the directory the
// workload writes into is the directory the node sweeps and uploads from.
//
// A path this node cannot adopt is left exactly as it arrived. Preparation
// refuses it with the typed error, which completes the attempt with a named
// handoff-preparation failure — a verdict a reader can act on, rather than an
// unexplained refusal from here.
func (lifecycle *attemptLifecycle) adoptHandoffDirectory(claim l1.Claim) l1.Claim {
	handoffs := lifecycle.dependencies.handoffs
	if usesOCIHandoffLifecycle(claim.Job.Spec) {
		execution := handoffs.resolveExecutionHandoff(claim.Job.Spec, claim.Job.JobID)
		lifecycle.executionHandoff = &execution
		return claim
	}
	if handoffs == nil || !usesAgentHandoffLifecycle(claim.Job.Spec) {
		return claim
	}
	execution := handoffs.resolveExecutionHandoff(claim.Job.Spec, claim.Job.JobID)
	lifecycle.executionHandoff = &execution
	if execution.err != nil || execution.ownerKey == "" {
		return claim
	}
	spec := claim.Job.Spec
	spec.Execution.HandoffDirectory = execution.directory
	spec.Execution.Env = cloneEnvironment(spec.Execution.Env)
	spec.Execution.SensitiveEnv = cloneEnvironment(spec.Execution.SensitiveEnv)
	delete(spec.Execution.SensitiveEnv, contract.EnvHandoffDir)
	spec.Execution.Env[contract.EnvHandoffDir] = execution.directory
	claim.Job.Spec = spec
	return claim
}

// executionOwnerKey names uploads with the same resolved identity as execution
// and retention, for both process directories and OCI volumes.
func (lifecycle *attemptLifecycle) executionOwnerKey(spec contract.JobSpec) string {
	if lifecycle.executionHandoff != nil {
		return lifecycle.executionHandoff.ownerKey
	}
	return handoffOwnerRunID(spec)
}

func runtimeManagedVolumes(claim l1.Claim, ownerKey string) []workloadrunner.ManagedVolume {
	spec := claim.Job.Spec
	if spec.Kind != contract.JobKindOCI {
		return nil
	}
	switch spec.Class {
	case contract.JobClassOneShot:
		return []workloadrunner.ManagedVolume{{Kind: workloadrunner.ManagedVolumeHandoff, OwnerKey: ownerKey}}
	case contract.JobClassService:
		if contract.IsComputerExecution(spec.Execution) {
			if claim.ComputerStorage == nil {
				return nil
			}
			return []workloadrunner.ManagedVolume{{Kind: workloadrunner.ManagedVolumeComputerDisk, ComputerStorage: &workloadrunner.ComputerStorage{
				ComputerID: claim.ComputerStorage.ComputerID, StorageID: claim.ComputerStorage.StorageID,
				StorageGeneration: claim.ComputerStorage.StorageGeneration, IntentRevision: claim.ComputerStorage.IntentRevision,
				DiskBytes: claim.ComputerStorage.DiskBytes, Chown: claim.ComputerStorage.Chown,
			}}}
		}
		return []workloadrunner.ManagedVolume{{Kind: workloadrunner.ManagedVolumeServiceData}}
	default:
		return nil
	}
}

func runtimeAttemptEndpoints(spec contract.JobSpec) []string {
	if spec.Kind != contract.JobKindOCI || spec.Class != contract.JobClassService {
		return nil
	}
	if contract.IsComputerExecution(spec.Execution) {
		return []string{workloadrunner.AttemptEndpointView, workloadrunner.AttemptEndpointControl}
	}
	if spec.PublishedPort != nil {
		return []string{workloadrunner.AttemptEndpointService}
	}
	return nil
}

// runtimeManagedVolumesForSuccessfulCompletion names the runtime-managed
// volumes a successful one-shot gives up immediately.
//
// It is now empty, and the seam is kept rather than deleted because the answer
// is a policy that could change per volume kind, not an absence. A one-shot
// OCI job's only managed volume is its handoff volume, and that is precisely
// what this milestone stopped throwing away on success: the results live there,
// and the helper's own boot sweep expires them on the same retention window the
// agent applies to a process run's directory.
// retainResults records this run's retention and then collects. It is latched:
// whichever path reaches it first owns the verdict, and the fallback on the
// error paths cannot overwrite a completion that already recorded the truth.
//
// Collection runs here rather than only at startup because this is the moment
// a node's retained bytes actually change, and because the per-run bound has to
// apply to a run that ended without a clean completion just as much as to one
// that ended with one.
// retainResultsFallback records the conservative outcome for an attempt that
// never reached a verdict -- a completion that never landed, an authority loss,
// a cancelled context. It is latched behind the completion path, so it does
// nothing at all when a real verdict was already recorded.
func (lifecycle *attemptLifecycle) retainResultsFallback(claim l1.Claim) {
	published := lifecycle.uploadResult(context.Background(), claim)
	if err := lifecycle.retainResults(claim, false, published); err != nil {
		lifecycle.log("agent: retain results for attempt %s: %v", claim.Lease.AttemptID, err)
	}
}

func (lifecycle *attemptLifecycle) retainResults(claim l1.Claim, succeeded, published bool) error {
	if lifecycle.dependencies.handoffs == nil {
		return nil
	}
	if usesOCIHandoffLifecycle(claim.Job.Spec) {
		// The volume is the helper's, so there is no directory to trim and no
		// sweep to run here: what finish owes an OCI run is its terminal facts
		// on this node's own record, which is what stops the budget treating
		// an admitted volume as idle and what binds this attempt's publication
		// to the contents it produced.
		if !lifecycle.resultsRetained.CompareAndSwap(false, true) {
			return nil
		}
		return lifecycle.dependencies.handoffs.finishOCIHandoff(
			executionHandoff{spec: claim.Job.Spec, ownerKey: lifecycle.executionOwnerKey(claim.Job.Spec)}, lifecycle.dependencies.nodeID, claim.Lease.AttemptID, succeeded, published)
	}
	if lifecycle.handoffOwnership == nil || !usesAgentHandoffLifecycle(claim.Job.Spec) {
		return nil
	}
	if !lifecycle.resultsRetained.CompareAndSwap(false, true) {
		return nil
	}
	if err := lifecycle.dependencies.handoffs.finishExecution(
		lifecycle.handoffOwnership, *lifecycle.executionHandoff, lifecycle.dependencies.nodeID, succeeded, published); err != nil {
		return err
	}
	return lifecycle.dependencies.handoffs.collect()
}

// captureRemoteResult reads an OCI attempt's result.json through the helper
// while the attempt is still live. A failure here is not an error for the
// attempt: it becomes a named skip reason, and the document stays on the node.
func (lifecycle *attemptLifecycle) captureRemoteResult(ctx context.Context, reader handoffFileReader) {
	result := readRemoteHandoffResult(ctx, reader)
	lifecycle.capturedResult.Store(&result)
}

// uploadResult pushes this attempt's result document to the ledger, so that a
// run's conclusion outlives the node that produced it and can be read without
// one. It never fails the attempt: a result that did not travel is recorded as
// a named skip on the node and the file is retained either way.
//
// It runs on every exit that reaches a verdict and on the fallback exits that
// do not, latched so exactly one of them wins. The fallback matters: an attempt
// that lost its authority still produced whatever is in its directory, and the
// ledger refusing that upload is the answer -- no row, and the reason recorded
// here -- rather than a silence nobody can account for later.
//
// The document comes from whichever read path this kind has. A process attempt
// reads it here, through the ownership receipt it still holds. An OCI attempt
// read it before its runtime was reaped, because that was the last moment it
// could.
//
// It returns the handoff's publication verdict (uploadRecord.publishes): the
// result reached L1 and the run mailbox drained. An attempt with no read path
// to its result uploads nothing and is never published.
func (lifecycle *attemptLifecycle) uploadResult(ctx context.Context, claim l1.Claim) bool {
	if lifecycle.dependencies.client == nil {
		return false
	}
	if !lifecycle.resultUploaded.CompareAndSwap(false, true) {
		return lifecycle.resultPublished.Load()
	}
	result, found := lifecycle.attemptResult(claim)
	if !found || result.empty() {
		return false
	}
	uploadContext, cancel := context.WithTimeout(context.WithoutCancel(ctx), lifecycle.dependencies.client.operationTimeout)
	defer cancel()
	recorded, err := uploadAttemptResult(uploadContext, lifecycle.dependencies.client,
		claim.Job.JobID, claim.Lease.AttemptID, claim.Lease.FencingToken, result)
	if err != nil {
		lifecycle.log("agent: upload result for attempt %s: %v", claim.Lease.AttemptID, err)
	}
	// The drain has finished by now on every path that reaches here: the
	// workload path finalizes its mailbox before it returns, and both callers
	// run after it. So the record written here carries the whole verdict, and
	// startup recovery reads the same one if the agent dies before retention.
	outcome := lifecycle.dependencies.handoffs.newUploadRecord(
		lifecycle.executionOwnerKey(claim.Job.Spec), lifecycle.dependencies.nodeID,
		claim.Lease.AttemptID, recorded, lifecycle.mailboxDrained())
	published := outcome.publishes()
	lifecycle.resultPublished.Store(published)
	// The outcome is recorded for every runtime, not only the ones whose
	// handoff directory this agent owns. An upload that never landed leaves no
	// ledger row at all, so this record is the only place the reason exists.
	if lifecycle.dependencies.handoffs != nil {
		if noteErr := lifecycle.dependencies.handoffs.writeUploadRecord(outcome); noteErr != nil {
			lifecycle.log("agent: record result upload for attempt %s: %v", claim.Lease.AttemptID, noteErr)
		}
		// And, for an OCI run, onto the record eviction reads. It is bound to
		// this attempt: an upload recorded against an owner key alone would be
		// inherited by the next rerun of that owner, whose contents no ledger
		// has seen.
		if usesOCIHandoffLifecycle(claim.Job.Spec) {
			if noteErr := lifecycle.dependencies.handoffs.noteOCIHandoffUpload(
				lifecycle.executionOwnerKey(claim.Job.Spec), claim.Lease.AttemptID,
				published); noteErr != nil {
				lifecycle.log("agent: record the result upload on run %s's OCI handoff record: %v",
					lifecycle.executionOwnerKey(claim.Job.Spec), noteErr)
			}
		}
	}
	return published
}

// mailboxDrained is the drain half of publication. An attempt that never had a
// run mailbox has nothing to drain. One that had a mailbox counts only once its
// finalization ran and left nothing unpublished: those pending events are the
// only copy of what the run reported.
func (lifecycle *attemptLifecycle) mailboxDrained() bool {
	mailbox := lifecycle.mailbox.Load()
	return mailbox == nil || mailbox.drained()
}

// attemptResult returns what this attempt has to upload, reading it now for the
// kinds whose directory the agent can open itself.
func (lifecycle *attemptLifecycle) attemptResult(claim l1.Claim) (attemptResult, bool) {
	if captured := lifecycle.capturedResult.Load(); captured != nil {
		return *captured, true
	}
	if lifecycle.dependencies.handoffs == nil || lifecycle.handoffOwnership == nil ||
		!usesAgentHandoffLifecycle(claim.Job.Spec) {
		return attemptResult{}, false
	}
	return lifecycle.dependencies.handoffs.readExecutionResult(
		lifecycle.handoffOwnership, *lifecycle.executionHandoff, lifecycle.dependencies.nodeID), true
}

func runtimeManagedVolumesForSuccessfulCompletion(spec contract.JobSpec) []workloadrunner.ManagedVolume {
	return nil
}

func (lifecycle *attemptLifecycle) renewalLoop(ctx context.Context, claim l1.Claim, authority localAuthority, failures chan<- destinationError, watch attemptWatch, deadmanAdmission *attemptDeadmanAdmission) {
	defer deadmanAdmission.terminate()
	lease := claim.Lease
	cancelDelivered := false
	nextDelay := renewalDelay(authority.deadline.Sub(lifecycle.dependencies.clock.Now()), lifecycle.dependencies.renewalInterval)
	for {
		timer := lifecycle.dependencies.clock.NewTimer(nextDelay)
		select {
		case <-ctx.Done():
			stopTimer(timer)
			return
		case <-timer.C():
		case <-watch.WakeRenewals():
			stopTimer(timer)
		}
		if err := watch.Check(); err != nil {
			return
		}
		// Check may itself observe wake. This request covers that notification;
		// a second sleep during the RPC can queue the next immediate renewal.
		select {
		case <-watch.WakeRenewals():
		default:
		}
		requestCheckpoint := captureAuthorityCheckpoint(lifecycle.dependencies.clock)
		remaining := authority.deadline.Sub(requestCheckpoint.now)
		if remaining <= 0 {
			return
		}
		timeout := renewalRequestTimeout(remaining, lifecycle.dependencies.client.operationTimeout)
		if timeout <= 0 {
			return
		}
		renewContext, cancelRenew := context.WithTimeout(ctx, timeout)
		updated, err := lifecycle.dependencies.client.Renew(renewContext, claim.Job.JobID, lease.AttemptID, lease.FencingToken)
		cancelRenew()
		if err != nil {
			classification := classifyAgentProtocolError(err)
			// Conflict on this authority-only RPC is an explicit refusal, not
			// an ambiguous mutation result that could justify another retry.
			var protocolErr *ProtocolError
			if errors.As(err, &protocolErr) && protocolErr.APIError.Code == contract.ErrorConflict {
				classification.destination = errorDestinationAttemptAuthority
			}
			if classification.destination == errorDestinationTransient {
				remaining := authority.deadline.Sub(lifecycle.dependencies.clock.Now())
				if remaining > 0 {
					nextDelay = min(lifecycle.dependencies.completionRetry, remaining)
					continue
				}
				_ = watch.Check()
				return
			}
			// Close helper grant admission before removal preparation can block.
			// terminate only clears pending grants; it never signals the guardian.
			// Service cancellation still follows the durable removal barrier, or
			// the independent watchdog's deadline, whichever comes first.
			deadmanAdmission.terminate()
			if classification.destination == errorDestinationAttemptAuthority &&
				claim.Job.Spec.Class == contract.JobClassService && lifecycle.dependencies.prepareAuthorityLoss != nil {
				if prepareErr := lifecycle.dependencies.prepareAuthorityLoss(ctx, claim.Job.JobID); prepareErr != nil {
					lifecycle.log("prepare service %s authority loss for removal: %v", claim.Job.JobID, prepareErr)
				}
			}
			select {
			case failures <- destinationError{destination: classification.destination, err: err}:
			default:
			}
			return
		}
		lease = updated
		if err := watch.Check(); err != nil {
			return
		}
		authority = leaseAuthority(updated.LeaseTTL, updated.SleepCreditBoot, requestCheckpoint)
		watch.Renewed(authority)
		if err := watch.Check(); err != nil {
			return
		}
		if updated.Directive == l1.AttemptDirectiveCancel && !cancelDelivered {
			// Deliver Cancel once, then keep renewing (#1444). A payload that
			// ignores TERM needs its grace, KILL and helper release before the
			// result can complete. L1 caps every renewal at the cancel
			// settlement deadline and refuses past it, so that deadline, not
			// one lease, bounds the forced stop. The lifecycle ends this loop
			// once the runtime has returned the attempt's final result.
			cancelDelivered = true
			returnWithDirective(failures, errAttemptDirectiveCancel)
		}
		if updated.Directive == l1.AttemptDirectiveStop {
			deadmanAdmission.terminate()
			returnWithDirective(failures, errAttemptDirectiveStop)
			return
		}
		if updated.Directive == l1.AttemptDirectiveRestart {
			if claim.Job.Spec.Restartable {
				if updated.AttemptID != claim.Lease.AttemptID || updated.FencingToken != claim.Lease.FencingToken || updated.InterruptionReason != l1.InterruptionUpgrade || updated.InterruptionRequestKey == "" {
					returnWithDirective(failures, errors.New("invalid restartable interruption directive"))
					return
				}
				lifecycle.interruption.CompareAndSwap(nil, &restartInterruption{reason: updated.InterruptionReason, key: updated.InterruptionRequestKey})
			}
			deadmanAdmission.terminate()
			returnWithDirective(failures, errAttemptDirectiveRestart)
			return
		}
		if deadmanAdmission != nil {
			if err := deadmanAdmission.queue(updated, authority.deadline); err != nil {
				deadmanAdmission.terminate()
				select {
				case failures <- destinationError{destination: errorDestinationAttemptAuthority, err: err}:
				default:
				}
				return
			}
		}
		nextDelay = renewalDelay(authority.deadline.Sub(lifecycle.dependencies.clock.Now()), lifecycle.dependencies.renewalInterval)
	}
}

func queueHelperDeadman(renewer AttemptDeadmanRenewer, claim l1.Claim, expiresAt time.Time, generation workloadrunner.RuntimeGeneration) error {
	if renewer == nil {
		return nil
	}
	return renewer.QueueSuccessfulRenewal(claim, expiresAt, generation)
}

func returnWithDirective(failures chan<- destinationError, directive error) {
	select {
	case failures <- destinationError{destination: errorDestinationUnclassified, err: directive}:
	default:
	}
}

func (lifecycle *attemptLifecycle) log(format string, args ...any) {
	if lifecycle.dependencies.logf != nil {
		lifecycle.dependencies.logf(format, args...)
	}
}

func spawnFailure(code contract.SpawnFailureCode, err error) contract.ProcessResult {
	return contract.ProcessResult{SpawnError: &contract.SpawnFailure{Code: code, Message: err.Error()}}
}

func renewalDelay(remaining, configured time.Duration) time.Duration {
	halfRemaining := remaining / 2
	if halfRemaining <= 0 {
		return time.Millisecond
	}
	if configured < halfRemaining {
		return configured
	}
	return halfRemaining
}

// renewalRequestTimeout lets one renewal wait for nearly all remaining
// authority, keeping a reserve of half of it, capped at one second, before the
// local deadline. A loaded L1 can need its whole five-second SQLite busy wait to
// take the write lock; halving the timeout on every retry gave each request
// less than that near the end, so none could succeed (#1524). The reserve keeps
// every request strictly inside local authority, which the request checkpoint
// and watchdog still enforce on their own.
func renewalRequestTimeout(remaining, operationTimeout time.Duration) time.Duration {
	reserve := min(remaining/2, renewalRequestReserve)
	if reserve <= 0 {
		return 0
	}
	return min(operationTimeout, remaining-reserve)
}

// renewalRequestReserve is the most authority a renewal request leaves unused.
const renewalRequestReserve = time.Second

// completionRequest is the single place an attempt's outcome becomes its L1
// completion, so the request sent now and the one replayed from the spool
// after a restart are byte-identical. An exit code the payload gave in answer
// to a termination the agent or its guardian asked for travels beside the
// result: L1's ProcessResult names an initiator only for a signal, and without
// this fact a TERM handler's exit zero reads as the payload stopping itself.
func completionRequest(claim l1.Claim, result contract.ProcessResult, evidence workloadrunner.ReapEvidence) l1.CompletionRequest {
	request := l1.CompletionRequest{
		FencingToken: claim.Lease.FencingToken, IdempotencyKey: "completion:" + claim.Lease.AttemptID,
		Result: toL1Result(result), RuntimeQuiescenceEvidence: toL1QuiescenceEvidence(evidence),
	}
	if result.ExitCode != nil {
		request.TerminationInitiator = result.TerminationInitiator
	}
	return request
}

func toL1Result(result contract.ProcessResult) l1.ProcessResult {
	converted := l1.ProcessResult{
		LimitReached: result.LimitReached,
		SpawnError:   result.SpawnError, RuntimeFailure: result.RuntimeFailure, OutputError: result.OutputError, ExitCode: result.ExitCode,
		Signal: result.Signal, TerminationCause: result.TerminationCause, OOM: result.OOM, DiskExhausted: result.DiskExhausted,
		LogEvidenceIncomplete: result.LogEvidenceIncomplete,
	}
	if len(result.StoppedProcesses) != 0 {
		converted.StoppedProcesses = &result.StoppedProcesses
	}
	return converted
}

func toL1QuiescenceEvidence(evidence workloadrunner.ReapEvidence) l1.RuntimeQuiescenceEvidence {
	if evidence == workloadrunner.ReapEvidenceOCIRuntimeSweep {
		return l1.RuntimeQuiescenceOCISweep
	}
	return l1.RuntimeQuiescenceEvidence(evidence)
}

func (lifecycle *attemptLifecycle) retirementEvidenceSettled(ctx context.Context, claim l1.Claim) (bool, error) {
	outbox := lifecycle.dependencies.outbox
	if outbox == nil {
		return false, nil
	}
	// Publication cannot transfer through historical log/completion custody.
	published, err := lifecycle.retirementPublicationSettled(ctx, claim)
	if err != nil || !published {
		return false, err
	}
	if _, err := outbox.spool.db.ExecContext(ctx, `UPDATE spool_attempts SET publication_settled=1 WHERE attempt_id=? AND owner_generation=?`, claim.Lease.AttemptID, outbox.spool.generationID); err != nil {
		return false, err
	}
	return outbox.attemptEvidenceDelivered(ctx, claim.Lease.AttemptID, lifecycle.completionAccepted.Load())
}

func (lifecycle *attemptLifecycle) retirementPublicationSettled(ctx context.Context, claim l1.Claim) (bool, error) {
	owner := lifecycle.executionOwnerKey(claim.Job.Spec)
	if owner == "" {
		return lifecycle.mailboxDrained(), nil
	}
	if lifecycle.resultPublished.Load() {
		return true, nil
	}
	if lifecycle.dependencies.handoffs == nil {
		return false, nil
	}
	record, present, err := lifecycle.dependencies.handoffs.readUploadRecord(owner)
	if err != nil {
		return false, err
	}
	return present && record.NodeID == lifecycle.dependencies.nodeID && record.AttemptID == claim.Lease.AttemptID && record.publishes(), nil
}

// computerTakesSeats reports whether this Attempt runs the Seat controller:
// every Seat-request-made Computer, and an owner-made one with a positive
// Seat limit whose image supports Seats (#1155). Only Seat-request-made
// Computers get a mutable memory limit; owner-made Seats share a fixed one.
func computerTakesSeats(storage *l1.ComputerStorageClaim) bool {
	if storage == nil {
		return false
	}
	return storage.SeatRequestMade || storage.ComputerSettings != nil && storage.SeatLimit > 0 && storage.ImageSeatPlaces > 0
}
