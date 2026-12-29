package agent

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1"
	workloadrunner "github.com/Derek-X-Wang/wefty/runner"
)

const (
	maxEvidenceRecoveryWorkers         = 8
	maxEvidenceLogReplayBatchesPerPass = 8
	// maxEvidenceRecoveryBackoff is the ceiling of the per-attempt and spool
	// scan backoff. A failure that keeps recurring is retried at most this
	// often, so an L1 that answers every replay with a transient error sees one
	// request per attempt per ceiling rather than one per retry interval.
	maxEvidenceRecoveryBackoff = 30 * time.Second
	// A refused attempt is re-checked on its own schedule, starting at
	// evidenceRecoveryRefusalRecheck and doubling to
	// maxEvidenceRecoveryRefusalRecheck, for as long as the evidence is
	// pending. It never stops: node_session_replaced also answers a
	// completion L1 has not accepted while the replaced registration's lease
	// is still running, and that turns into lease_expired -- the result kept
	// as late evidence -- only once the lease runs out, and only within L1's
	// late-evidence window (48 h by default, configurable down to minutes;
	// after it L1 keeps a gap in place of the result). The spool does not keep
	// the lease an attempt was claimed with, so the schedule cannot be derived
	// from it. It starts short and doubles instead: every wait is the time
	// already waited plus the first step, so the first re-check after the
	// lease runs out comes at most the lease's remainder plus 10 s later, and
	// never more than the hourly cap later. That lands the result as itself on
	// any L1 whose late-evidence window is longer than its lease plus 10 s. The price is a
	// few silent requests in the first minutes; the cap keeps a completion
	// that can never land to one request an hour.
	evidenceRecoveryRefusalRecheck    = 10 * time.Second
	maxEvidenceRecoveryRefusalRecheck = time.Hour
)

// evidenceRecoveryRefusal is a typed L1 refusal of a replay that repeating
// on a retry interval cannot clear: the node session the request speaks for
// has been replaced, or the node's identity is refused. Recovery keeps
// re-checking the attempt on the slow refusal schedule, logging only the first
// refusal, and its durable evidence stays exactly as it is on disk; nothing
// about the refusal says the evidence is wrong, only that this session cannot
// deliver it now.
type evidenceRecoveryRefusal struct {
	code contract.ErrorCode
	err  error
}

func (refusal *evidenceRecoveryRefusal) Error() string { return refusal.err.Error() }

func (refusal *evidenceRecoveryRefusal) Unwrap() error { return refusal.err }

// recoveryRefusal wraps err when L1 refused it for a reason no retry from this
// session can change. Every other error is returned as is.
func recoveryRefusal(err error, code contract.ErrorCode, classification agentProtocolErrorClassification) error {
	if classification.destination == errorDestinationNodeSession &&
		classification.nodeSessionReaction == nodeSessionStopRecordAndEscalate {
		return &evidenceRecoveryRefusal{code: code, err: err}
	}
	return err
}

// evidenceRecoveryBackoff is the wait before retry number failures of the same
// recovery work: the configured retry interval, doubled per consecutive
// failure, capped at maxEvidenceRecoveryBackoff (or the interval itself, when
// that is configured larger).
func evidenceRecoveryBackoff(interval time.Duration, failures int) time.Duration {
	return doublingDelay(interval, max(maxEvidenceRecoveryBackoff, interval), failures)
}

// evidenceRecoveryRefusalDelay is the wait before re-checking an attempt L1
// has refused refusals times in a row.
func evidenceRecoveryRefusalDelay(refusals int) time.Duration {
	return doublingDelay(evidenceRecoveryRefusalRecheck, maxEvidenceRecoveryRefusalRecheck, refusals)
}

// doublingDelay is base doubled once per step after the first, capped at
// ceiling.
func doublingDelay(base, ceiling time.Duration, step int) time.Duration {
	if base <= 0 {
		return base
	}
	delay := base
	for i := 1; i < step && delay < ceiling; i++ {
		delay *= 2
	}
	return min(delay, ceiling)
}

// evidenceOutbox owns durable evidence for the lifetime of the agent process.
// Sessions borrow it; ending or replacing a session must not discard evidence
// that still needs delivery.
type evidenceOutbox struct {
	nodeID        string
	spool         *logSpool
	clock         Clock
	batchSize     int
	flushInterval time.Duration
	retryInterval time.Duration
	ociIntentGate *ociIntentCompletionGate
	// sweepDue is when recovery next sweeps one-shot spool rows L1 refused
	// for good; it is owned by the recovery goroutine.
	sweepDue time.Time
	// completionStored is a test seam for ordering cancellation against the
	// durable commit edge. Production construction leaves it nil.
	completionStored func()
	// recoveryAttemptFinished is a test seam for ordering a wake against the
	// scheduler's active-attempt retirement edge. Production leaves it nil.
	recoveryAttemptFinished func(string)
	// recoveryScanFinished orders tests against the initial scan, so startup
	// replay cannot mask a missing lifecycle wake. Production leaves it nil.
	recoveryScanFinished func()

	recoveryMu      sync.Mutex
	recoveryContext context.Context
	recoveryCancel  context.CancelFunc
	recoveryWG      sync.WaitGroup
	recoveryWake    chan struct{}
	// dispositionMu orders ownership transfer against local destructive effects.
	// Never hold ownershipMu across spool SQL: sweep consults live ownership.
	dispositionMu   sync.Mutex
	ownershipMu     sync.RWMutex
	liveAttempts    map[string]struct{}
	upgradeAttempts map[string]struct{}
	// Retain revisions after release to fence replies from an earlier owner.
	upgradeRevisions map[string]uint64
	lateEvents       map[string]int
	// lateRevision changes whenever a producer registers a late append. Evidence
	// inspection snapshots it without holding ownershipMu across spool SQL.
	lateRevision uint64
	// retirementCompletions points to enrolled Attempts' proof flags until
	// delivery transfers acceptance into them. Settled entries are removed.
	retirementCompletions map[string]*atomic.Bool
	lateMu                sync.Mutex
	lateContext           context.Context
	lateCancel            context.CancelFunc
	lateWG                sync.WaitGroup
	lateClosed            bool

	// createdHere names the spool rows this process created and has not yet
	// released, guarded by ownershipMu. The spool sweep takes an empty row
	// only when a previous process left it (#605).
	createdHere map[string]struct{}
}

func newEvidenceOutbox(directory, nodeID string, maxBytes int64, clock Clock, batchSize int, flushInterval, retryInterval time.Duration) (*evidenceOutbox, error) {
	spool, err := openLogSpool(directory, nodeID, maxBytes)
	if err != nil {
		return nil, err
	}
	lateContext, lateCancel := context.WithCancel(context.Background())
	return &evidenceOutbox{
		spool: spool, clock: clock, batchSize: batchSize, nodeID: nodeID,
		flushInterval: flushInterval, retryInterval: retryInterval,
		recoveryWake: make(chan struct{}, 1),
		liveAttempts: make(map[string]struct{}),
		lateEvents:   make(map[string]int),
		lateContext:  lateContext,
		lateCancel:   lateCancel,
	}, nil
}

func (outbox *evidenceOutbox) newLogSink(ctx context.Context, client *Client, claim l1.Claim) (*batchingLogSink, error) {
	outbox.markCreatedHere(claim.Lease.AttemptID)
	sink, err := newBatchingLogSink(ctx, client, claim, outbox.spool, outbox.clock, outbox.batchSize, outbox.flushInterval, outbox.retryInterval)
	if err != nil {
		return nil, err
	}
	sink.retainLate = outbox.retainLateEvent
	return sink, nil
}

func (outbox *evidenceOutbox) ensureAttempt(ctx context.Context, claim l1.Claim) error {
	outbox.markCreatedHere(claim.Lease.AttemptID)
	return outbox.spool.ensureAttempt(ctx, claim)
}

// markCreatedHere records, before the spool row exists, that this process
// creates it; every path that creates a row goes through here first.
func (outbox *evidenceOutbox) markCreatedHere(attemptID string) {
	outbox.ownershipMu.Lock()
	if outbox.createdHere == nil {
		outbox.createdHere = make(map[string]struct{})
	}
	outbox.createdHere[attemptID] = struct{}{}
	outbox.ownershipMu.Unlock()
}

func (outbox *evidenceOutbox) storeCompletion(ctx context.Context, attemptID string, result l1.ProcessResult, finishedAt time.Time, evidence ...l1.RuntimeQuiescenceEvidence) error {
	var quiescenceEvidence l1.RuntimeQuiescenceEvidence
	if len(evidence) > 0 {
		quiescenceEvidence = evidence[0]
	}
	return outbox.storeDurableCompletion(ctx, attemptID, durableCompletion{Result: result, RuntimeQuiescenceEvidence: quiescenceEvidence}, finishedAt)
}

func (outbox *evidenceOutbox) storeDurableCompletion(ctx context.Context, attemptID string, completion durableCompletion, finishedAt time.Time) error {
	if err := outbox.spool.storeDurableCompletion(ctx, attemptID, completion, finishedAt); err != nil {
		return err
	}
	if outbox.completionStored != nil {
		outbox.completionStored()
	}
	return nil
}

func (outbox *evidenceOutbox) completionDelivered(ctx context.Context, attemptID string, revision ...uint64) error {
	var observed uint64
	if len(revision) > 0 {
		observed = revision[0]
	}
	if err := outbox.spool.completionDelivered(ctx, attemptID, observed); err != nil {
		return err
	}
	// Every delivery path, including background recovery after worker exit,
	// records acceptance before returning from the durable acknowledgement.
	// The DB transaction has ended before we take ownershipMu.
	outbox.ownershipMu.Lock()
	if accepted := outbox.retirementCompletions[attemptID]; accepted != nil {
		accepted.Store(true)
		delete(outbox.retirementCompletions, attemptID)
	}
	outbox.ownershipMu.Unlock()
	return nil
}

func (outbox *evidenceOutbox) suppressCompletion(ctx context.Context, attemptID string, revision uint64) error {
	for {
		err := outbox.spool.recordCompletionDisposition(ctx, attemptID, "suppressed", "service_intent_stop", revision)
		if err == nil {
			return nil
		}
		timer := outbox.clock.NewTimer(outbox.retryInterval)
		select {
		case <-ctx.Done():
			stopTimer(timer)
			return errors.Join(err, ctx.Err())
		case <-timer.C():
		}
	}
}

func (outbox *evidenceOutbox) withholdCompletion(ctx context.Context, attemptID, reason string, revision uint64) error {
	return outbox.spool.recordCompletionDisposition(ctx, attemptID, "withheld", reason, revision)
}

func (outbox *evidenceOutbox) beginRemoval(ctx context.Context, removal localRemoval) error {
	return outbox.spool.beginRemoval(ctx, removal, outbox.clock.Now())
}

func (outbox *evidenceOutbox) storeRuntimeResourceManifest(ctx context.Context, manifest workloadrunner.RuntimeResourceManifest) error {
	return outbox.spool.storeRuntimeResourceManifest(ctx, manifest, outbox.clock.Now())
}

func (outbox *evidenceOutbox) runtimeRemoval(ctx context.Context, jobID string) (runtimeRemovalRecord, bool, error) {
	return outbox.spool.runtimeRemoval(ctx, jobID)
}

func (outbox *evidenceOutbox) storeReconstructedRuntimeRemoval(ctx context.Context, removal localRemoval, attempts []workloadrunner.RuntimeResourceManifest) error {
	return outbox.spool.storeReconstructedRuntimeRemoval(ctx, removal, attempts, outbox.clock.Now())
}

func (outbox *evidenceOutbox) pendingRuntimeRemovals(ctx context.Context) ([]runtimeRemovalRecord, error) {
	return outbox.spool.pendingRuntimeRemovals(ctx)
}

func (outbox *evidenceOutbox) recordRuntimeQuiesced(ctx context.Context, removal localRemoval, receipt workloadrunner.ReapReceipt) error {
	return outbox.spool.recordRuntimeQuiesced(ctx, removal, receipt, outbox.clock.Now())
}

func (outbox *evidenceOutbox) recordRuntimeRemovalFailure(ctx context.Context, removal localRemoval, refusalCode, refusalDetail, bootSessionID string) error {
	return outbox.spool.recordRuntimeRemovalFailure(ctx, removal, refusalCode, refusalDetail, bootSessionID, outbox.clock.Now())
}

func (outbox *evidenceOutbox) recordRuntimeRemovalUntypedFailure(ctx context.Context, removal localRemoval, bootSessionID string) error {
	return outbox.spool.recordRuntimeRemovalUntypedFailure(ctx, removal, bootSessionID, outbox.clock.Now())
}

func (outbox *evidenceOutbox) freezeRuntimeRemovalStallDeclaration(ctx context.Context, removal localRemoval,
	declaration []byte, key string) ([]byte, string, error) {
	return outbox.spool.freezeRuntimeRemovalStallDeclaration(ctx, removal, declaration, key)
}

func (outbox *evidenceOutbox) removalStartedAt(ctx context.Context, jobID string) (time.Time, error) {
	return outbox.spool.removalStartedAt(ctx, jobID)
}

func (outbox *evidenceOutbox) recordRuntimeRemovalStallDeclared(ctx context.Context, removal localRemoval) error {
	return outbox.spool.recordRuntimeRemovalStallDeclared(ctx, removal, outbox.clock.Now())
}

func (outbox *evidenceOutbox) recordRuntimeAttested(ctx context.Context, removal localRemoval, attestation workloadrunner.RuntimeRemovalAttestation) error {
	return outbox.spool.recordRuntimeAttested(ctx, removal, attestation, outbox.clock.Now())
}

func (outbox *evidenceOutbox) purgeJob(ctx context.Context, jobID string) error {
	return outbox.spool.purgeJob(ctx, jobID)
}

func (outbox *evidenceOutbox) removalIntent(ctx context.Context, jobID string) (localRemoval, bool, error) {
	return outbox.spool.removalIntent(ctx, jobID)
}

func (outbox *evidenceOutbox) completeRemoval(ctx context.Context, removal localRemoval) error {
	return outbox.spool.completeRemoval(ctx, removal)
}

func (outbox *evidenceOutbox) backupCopyRemovalAcknowledged(ctx context.Context, directive l1.ComputerBackupPruneDirective) (bool, error) {
	return outbox.spool.backupCopyRemovalAcknowledged(ctx, directive)
}

func (outbox *evidenceOutbox) recordBackupCopyRemovalAcknowledged(ctx context.Context, directive l1.ComputerBackupPruneDirective) error {
	return outbox.spool.recordBackupCopyRemovalAcknowledged(ctx, directive, outbox.clock.Now())
}

// startRecovery starts the durable replay scan before registration without
// waiting for any network call. Pending evidence is never a startup gate.
func (outbox *evidenceOutbox) startRecovery(ctx context.Context, client *Client, report func(error)) {
	outbox.recoveryMu.Lock()
	if outbox.recoveryCancel != nil {
		outbox.recoveryMu.Unlock()
		return
	}
	recoveryContext, cancel := context.WithCancel(ctx)
	outbox.recoveryContext = recoveryContext
	outbox.recoveryCancel = cancel
	outbox.recoveryWG.Add(1)
	refreshInventory := outbox.spool.generationID != ""
	if refreshInventory {
		outbox.recoveryWG.Add(1)
	}
	outbox.recoveryMu.Unlock()

	if refreshInventory {
		go func() {
			defer outbox.recoveryWG.Done()
			outbox.runGenerationInventoryRefresh(recoveryContext, client)
		}()
	}
	go func() {
		defer outbox.recoveryWG.Done()
		type recoveryResult struct {
			attemptID string
			err       error
		}
		active := make(map[string]struct{})
		retryAt := make(map[string]time.Time)
		// failures counts consecutive transient failures per attempt and
		// drives its backoff; refusals counts consecutive refusals and drives
		// the slow re-check, and refusalCode is the refusal already logged.
		// None of it survives the process: a restarted agent starts empty.
		failures := make(map[string]int)
		refusals := make(map[string]int)
		refusalCode := make(map[string]contract.ErrorCode)
		var scanRetryAt time.Time
		var scanFailures int
		// liveRecheckAt is when recovery looks again at a due retry it left
		// because the attempt was live, in case the attempt is released
		// without a wake; liveWaits counts the passes in a row that left one.
		var cohortRecheckAt time.Time
		var liveRecheckAt time.Time
		var liveWaits int
		var retryTimer Timer
		var retryWake <-chan time.Time
		finished := make(chan recoveryResult)
		// armRetry arms one timer for the earliest wait left by the pass that
		// began at passNow. A retry already due at passNow was looked at by
		// that pass and left only because it could not start: every worker
		// busy, the attempt live, or the spool scan backing off. A timer for
		// it would fire at once into the same answer, again and again (#927).
		// It waits instead for what unblocks it -- a worker finishing, the
		// attempt's release waking recovery, the scan's own retry, or
		// liveRecheckAt.
		armRetry := func(passNow time.Time) {
			earliest := scanRetryAt
			consider := func(deadline time.Time) {
				if deadline.After(passNow) && (earliest.IsZero() || deadline.Before(earliest)) {
					earliest = deadline
				}
			}
			for _, deadline := range retryAt {
				consider(deadline)
			}
			consider(liveRecheckAt)
			consider(cohortRecheckAt)
			if retryTimer != nil {
				stopTimer(retryTimer)
				retryTimer = nil
				retryWake = nil
			}
			if earliest.IsZero() {
				return
			}
			delay := earliest.Sub(outbox.clock.Now())
			if delay < 0 {
				delay = 0
			}
			retryTimer = outbox.clock.NewTimer(delay)
			retryWake = retryTimer.C()
		}
		var launchPending func()
		launchPending = func() {
			now := outbox.clock.Now()
			if outbox.spool.generationID != "" {
				// Another process's closure/custody does not wake this local
				// channel. Even an idle primary must discover its backlog.
				cohortRecheckAt = now.Add(generationInventoryRefreshInterval)
			}
			// Replay uses local ownership and the durable closure cache. The
			// independent inventory loop must never hold up eligible evidence.
			outbox.sweepDeadOneShotSpool(recoveryContext, now, report)
			if !scanRetryAt.IsZero() && now.Before(scanRetryAt) {
				armRetry(now)
				return
			}
			attempts, err := outbox.spool.pendingAttempts(recoveryContext)
			if err != nil {
				if recoveryContext.Err() == nil && report != nil {
					report(err)
				}
				scanFailures++
				scanRetryAt = now.Add(evidenceRecoveryBackoff(outbox.retryInterval, scanFailures))
				armRetry(now)
				return
			}
			scanRetryAt = time.Time{}
			scanFailures = 0
			pending := make(map[string]struct{}, len(attempts))
			for _, attempt := range attempts {
				pending[attempt.attemptID] = struct{}{}
			}
			for attemptID := range retryAt {
				if _, present := pending[attemptID]; !present {
					delete(retryAt, attemptID)
					delete(failures, attemptID)
				}
			}
			for attemptID := range refusals {
				if _, present := pending[attemptID]; !present {
					delete(refusals, attemptID)
					delete(refusalCode, attemptID)
				}
			}
			liveBlocked := false
			for _, attempt := range attempts {
				if _, running := active[attempt.attemptID]; running {
					continue
				}
				deadline, retrying := retryAt[attempt.attemptID]
				if retrying && now.Before(deadline) {
					continue
				}
				if len(active) >= maxEvidenceRecoveryWorkers {
					break
				}
				if outbox.attemptIsLive(attempt.attemptID) {
					liveBlocked = liveBlocked || retrying
					continue
				}
				delete(retryAt, attempt.attemptID)
				active[attempt.attemptID] = struct{}{}
				outbox.recoveryWG.Add(1)
				go func(attempt logSpoolAttempt) {
					defer outbox.recoveryWG.Done()
					result := recoveryResult{attemptID: attempt.attemptID, err: outbox.recoverOwnedAttempt(recoveryContext, client, attempt)}
					if outbox.recoveryAttemptFinished != nil {
						outbox.recoveryAttemptFinished(attempt.attemptID)
					}
					select {
					case finished <- result:
					case <-recoveryContext.Done():
					}
				}(attempt)
			}
			if liveBlocked {
				liveWaits++
				liveRecheckAt = now.Add(evidenceRecoveryBackoff(outbox.retryInterval, liveWaits))
			} else {
				liveWaits = 0
				liveRecheckAt = time.Time{}
			}
			armRetry(now)
			if outbox.recoveryScanFinished != nil {
				outbox.recoveryScanFinished()
			}
		}

		launchPending()
		for {
			select {
			case <-recoveryContext.Done():
				if retryTimer != nil {
					stopTimer(retryTimer)
				}
				return
			case <-outbox.recoveryWake:
				launchPending()
			case <-retryWake:
				retryTimer = nil
				retryWake = nil
				launchPending()
			case result := <-finished:
				delete(active, result.attemptID)
				reportErr := result.err
				var refusal *evidenceRecoveryRefusal
				switch {
				case errors.As(result.err, &refusal):
					delete(failures, result.attemptID)
					refusals[result.attemptID]++
					delay := evidenceRecoveryRefusalDelay(refusals[result.attemptID])
					retryAt[result.attemptID] = outbox.clock.Now().Add(delay)
					if refusalCode[result.attemptID] == refusal.code {
						// The same answer again: already logged.
						reportErr = nil
					} else {
						refusalCode[result.attemptID] = refusal.code
						reportErr = fmt.Errorf("%w; durable evidence left on disk, re-checking from %s backing off to hourly, further identical refusals not logged",
							result.err, delay)
					}
				default:
					if code, wasRefused := refusalCode[result.attemptID]; wasRefused {
						// The refusal is over, one way or the other.
						delete(refusals, result.attemptID)
						delete(refusalCode, result.attemptID)
						if result.err == nil {
							reportErr = fmt.Errorf("attempt %s: recovery of durable evidence L1 had refused (%s) now succeeded", result.attemptID, code)
						}
					}
					if result.err == nil {
						delete(retryAt, result.attemptID)
						delete(failures, result.attemptID)
						break
					}
					failures[result.attemptID]++
					retryAt[result.attemptID] = outbox.clock.Now().Add(
						evidenceRecoveryBackoff(outbox.retryInterval, failures[result.attemptID]))
				}
				if reportErr != nil && recoveryContext.Err() == nil && report != nil {
					if result.err == nil {
						report(reportErr)
					} else {
						report(fmt.Errorf("attempt %s: %w", result.attemptID, reportErr))
					}
				}
				// Fill the released worker slot immediately. A failed attempt is
				// skipped until its own injected-clock backoff expires, and a
				// refused one until its re-check is due.
				launchPending()
			}
		}
	}()
}

func (outbox *evidenceOutbox) ownAttempt(attemptID string) {
	if outbox == nil {
		return
	}
	outbox.ownershipMu.Lock()
	outbox.liveAttempts[attemptID] = struct{}{}
	outbox.ownershipMu.Unlock()
}

func (outbox *evidenceOutbox) releaseAttempt(attemptID string, reconcile bool) {
	if outbox == nil {
		return
	}
	outbox.ownershipMu.Lock()
	delete(outbox.liveAttempts, attemptID)
	delete(outbox.createdHere, attemptID)
	outbox.ownershipMu.Unlock()
	if reconcile {
		outbox.scheduleRecovery()
	}
}

func (outbox *evidenceOutbox) attemptIsLive(attemptID string) bool {
	outbox.ownershipMu.RLock()
	_, live := outbox.liveAttempts[attemptID]
	_, upgradeOwned := outbox.upgradeAttempts[attemptID]
	live = live || upgradeOwned || outbox.lateEvents[attemptID] > 0
	outbox.ownershipMu.RUnlock()
	return live
}

func (outbox *evidenceOutbox) attemptCreatedHere(attemptID string) bool {
	outbox.ownershipMu.RLock()
	_, created := outbox.createdHere[attemptID]
	outbox.ownershipMu.RUnlock()
	return created
}

// retainLateEvent transfers a redacted event whose first durable append was
// interrupted by the bounded finalization deadline to the process-lifetime
// outbox. The append is idempotent, and recovery treats the attempt as live
// until this retry finishes so it cannot deliver completion ahead of the log.
func (outbox *evidenceOutbox) retainLateEvent(event contract.LogEvent) {
	if outbox == nil || outbox.spool == nil {
		return
	}
	retained := event
	retained.Bytes = append([]byte(nil), event.Bytes...)
	if event.Gap != nil {
		gap := *event.Gap
		retained.Gap = &gap
	}
	outbox.lateMu.Lock()
	if outbox.lateClosed {
		outbox.lateMu.Unlock()
		return
	}
	outbox.lateWG.Add(1)
	outbox.ownershipMu.Lock()
	outbox.lateEvents[event.AttemptID]++
	outbox.lateRevision++
	outbox.ownershipMu.Unlock()
	lateContext := outbox.lateContext
	outbox.lateMu.Unlock()

	go func() {
		defer outbox.lateWG.Done()
		_ = outbox.spool.append(lateContext, retained)
		outbox.ownershipMu.Lock()
		outbox.lateEvents[event.AttemptID]--
		if outbox.lateEvents[event.AttemptID] == 0 {
			delete(outbox.lateEvents, event.AttemptID)
		}
		outbox.ownershipMu.Unlock()
		outbox.scheduleRecovery()
	}()
}

// scheduleRecovery wakes the process-lifetime outbox reconciler after the
// attempt lifecycle has decided that a durable completion is eligible for L1
// delivery. Persistence itself cannot wake recovery: OCI intent-stop may still
// suppress an outcome that raced the local stop boundary.
func (outbox *evidenceOutbox) scheduleRecovery() {
	if outbox == nil {
		return
	}
	select {
	case outbox.recoveryWake <- struct{}{}:
	default:
	}
}

func (outbox *evidenceOutbox) recoverAttempt(ctx context.Context, client *Client, attempt logSpoolAttempt) error {
	if err := outbox.recoverLogs(ctx, client, attempt); err != nil {
		return err
	}
	if err := outbox.recoverCompletion(ctx, client, attempt); err != nil {
		return err
	}
	return nil
}

// recoveryStopped distinguishes process shutdown from cancellation of a
// resident or boot session whose process-lifetime recovery loop is still up.
// A lifecycle used without that loop must also deliver shutdown inline.
func (outbox *evidenceOutbox) recoveryStopped() bool {
	outbox.recoveryMu.Lock()
	defer outbox.recoveryMu.Unlock()
	return outbox.recoveryContext == nil || outbox.recoveryContext.Err() != nil
}

// recoverShutdownAttempt borrows the lifecycle's ownership until bounded
// inline delivery ends. The canceled Run context cannot drive background
// recovery, and releasing ownership first could race that loop. Any redaction
// flush whose durable append outlived finalization must finish before replay.
func (outbox *evidenceOutbox) recoverShutdownAttempt(ctx context.Context, client *Client, claim l1.Claim) error {
	attempt := logSpoolAttempt{jobID: claim.Job.JobID, attemptID: claim.Lease.AttemptID,
		fencingToken: claim.Lease.FencingToken, kind: claim.Job.Spec.Kind, class: claim.Job.Spec.Class}
	if err := outbox.recoverShutdownLogs(ctx, client, attempt); err != nil {
		return err
	}
	return outbox.recoverCompletion(ctx, client, attempt)
}

func (outbox *evidenceOutbox) recoverShutdownLogs(ctx context.Context, client *Client, attempt logSpoolAttempt) error {
	if err := outbox.waitForLateAppends(ctx, attempt.attemptID); err != nil {
		return err
	}
	return outbox.recoverLogs(ctx, client, attempt)
}

// waitForLateAppends joins redaction tails transferred to process-lifetime
// persistence. Both live and shutdown delivery must join before reading logs;
// an empty spool alone does not prove an asynchronous append has committed.
func (outbox *evidenceOutbox) waitForLateAppends(ctx context.Context, attemptID string) error {
	for {
		outbox.ownershipMu.RLock()
		late := outbox.lateEvents[attemptID] > 0
		outbox.ownershipMu.RUnlock()
		if !late {
			return nil
		}
		timer := outbox.clock.NewTimer(outbox.retryInterval)
		select {
		case <-ctx.Done():
			stopTimer(timer)
			return ctx.Err()
		case <-timer.C():
		}
	}
}

// trackRetirementCompletion is called before an enrolled Attempt can produce
// evidence. Legacy agents retain only the existing bounded inspection receipts.
func (outbox *evidenceOutbox) trackRetirementCompletion(attemptID string, accepted *atomic.Bool) {
	outbox.ownershipMu.Lock()
	defer outbox.ownershipMu.Unlock()
	if outbox.retirementCompletions == nil {
		outbox.retirementCompletions = make(map[string]*atomic.Bool)
	}
	outbox.retirementCompletions[attemptID] = accepted
}

// attemptEvidenceDelivered reads the actual outbox state after all producers
// have joined. An ended Lease, no mailbox, or an incomplete tombstone cannot
// certify delivery of logs or a buffered completion. Never hold ownershipMu
// across SQL: spool sweep owns the DB connection when it consults ownership.
func (outbox *evidenceOutbox) attemptEvidenceDelivered(ctx context.Context, attemptID string, committed bool) (bool, error) {
	outbox.ownershipMu.RLock()
	late := outbox.lateEvents[attemptID] != 0
	revision := outbox.lateRevision
	outbox.ownershipMu.RUnlock()
	if late {
		return false, nil
	}
	receipt := outbox.spool.inspectCompletion(ctx, attemptID)
	if receipt.InspectionError != "" {
		return false, fmt.Errorf("inspect retirement evidence: %s", receipt.InspectionError)
	}
	outbox.ownershipMu.RLock()
	unchanged := outbox.lateRevision == revision && outbox.lateEvents[attemptID] == 0
	outbox.ownershipMu.RUnlock()
	// Remember only completion acceptance. Logs must still be empty, and a
	// newly buffered completion or sealed evidence must still block closure.
	delivered := receipt.State == "delivered" || (committed && receipt.State == "never_persisted")
	return unchanged && delivered && receipt.EventCount == 0, nil
}

func (outbox *evidenceOutbox) recoverLogs(ctx context.Context, client *Client, attempt logSpoolAttempt) error {
	return outbox.recoverLogsRetaining(ctx, client, attempt, false)
}

func (outbox *evidenceOutbox) recoverLogsRetaining(ctx context.Context, client *Client, attempt logSpoolAttempt, preserve bool) error {
	revision, _ := outbox.upgradeOwnership(attempt.attemptID)
	lostBatches := 0
	for {
		if lostBatches >= maxEvidenceLogReplayBatchesPerPass {
			// L1 has positively reported AttemptLost. A bounded pass may yield to
			// completion because L1 treats it as late evidence and continues to
			// admit this attempt's logs on later passes.
			return nil
		}
		batch, err := outbox.spool.pendingBatch(ctx, attempt.attemptID, outbox.batchSize)
		if err != nil {
			return err
		}
		if len(batch) == 0 {
			return nil
		}
		events := make([]contract.LogEvent, 0, len(batch))
		for _, stored := range batch {
			events = append(events, stored.event)
		}
		response, err := client.AppendLogs(ctx, attempt.jobID, attempt.attemptID, l1.AppendLogsRequest{
			FencingToken: attempt.fencingToken,
			Events:       events,
		})
		if err == nil {
			if err := validateLogAcknowledgement(events, response.Acknowledged); err != nil {
				return err
			}
			if err := outbox.spool.acknowledge(ctx, attempt.attemptID, response.Acknowledged); err != nil {
				return err
			}
			if response.AttemptState == contract.AttemptLost {
				lostBatches++
			}
			continue
		}

		// The request ran without the disposition lock. Fence its response
		// against any ownership transfer, including a transfer already released.
		retry, refusal := func() (bool, error) {
			outbox.dispositionMu.Lock()
			defer outbox.dispositionMu.Unlock()
			current, owned := outbox.upgradeOwnership(attempt.attemptID)
			if preserve || owned || current != revision {
				return false, err
			}
			code := protocolErrorCode(err)
			if permanentEvidenceRejection(code) {
				if eventsContainGap(events) {
					return false, outbox.sealIncomplete(ctx, attempt.attemptID, "replacement gap was rejected", code)
				}
				if err := outbox.spool.replaceBatchWithReplayGaps(ctx, attempt.attemptID, batch); err != nil {
					return false, outbox.sealIncomplete(ctx, attempt.attemptID, "rejected replay could not be replaced with a gap", code)
				}
				return true, nil
			}
			classification := classifyAgentProtocolError(err)
			switch classification.destination {
			case errorDestinationAttemptAuthority:
				return false, outbox.sealIncomplete(ctx, attempt.attemptID, "attempt authority no longer accepts evidence", code)
			case errorDestinationNodeSession:
				return false, recoveryRefusal(err, code, classification)
			default:
				return false, err
			}
		}()
		if !retry {
			return refusal
		}
	}
}

// deliverRecoveredCompletion reads the outstanding durable body before each
// replay, including inline retries. An absent body needs no further request.
func (outbox *evidenceOutbox) deliverRecoveredCompletion(ctx context.Context, client *Client, attempt logSpoolAttempt) completionVerdict {
	completion, _, present, err := outbox.spool.durableCompletion(ctx, attempt.attemptID)
	if err != nil {
		return completionVerdict{kind: completionLocalFailure, err: &completionPersistenceError{err: err}}
	}
	if !present {
		return completionVerdict{kind: completionDelivered}
	}
	request := l1.CompletionRequest{
		FencingToken: attempt.fencingToken, IdempotencyKey: "completion:" + attempt.attemptID,
		Result: completion.Result, RuntimeQuiescenceEvidence: completion.RuntimeQuiescenceEvidence,
		TerminationInitiator: completion.TerminationInitiator,
		InterruptionReason:   completion.InterruptionReason, InterruptionRequestKey: completion.InterruptionRequestKey,
	}
	return outbox.deliverCompletion(ctx, client, attempt, request, completionDeliveryReplay)
}

func (outbox *evidenceOutbox) recoverCompletion(ctx context.Context, client *Client, attempt logSpoolAttempt) error {
	verdict := outbox.deliverRecoveredCompletion(ctx, client, attempt)
	switch verdict.kind {
	case completionDelivered, completionSuppressed:
		return nil
	case completionRefused:
		return recoveryRefusal(verdict.err, protocolErrorCode(verdict.err), classifyAgentProtocolError(verdict.err))
	default:
		return verdict.err
	}
}

func (outbox *evidenceOutbox) sealIncomplete(ctx context.Context, attemptID, reason string, code contract.ErrorCode) error {
	if err := outbox.sealAttemptEvidence(ctx, attemptID, reason, code); err != nil {
		return err
	}
	return fmt.Errorf("durable evidence sealed incomplete: %s (%s)", reason, code)
}

func (outbox *evidenceOutbox) sealAttemptEvidence(ctx context.Context, attemptID, reason string, code contract.ErrorCode) error {
	return outbox.spool.sealIncomplete(ctx, attemptID, reason, code, outbox.clock.Now())
}

func protocolErrorCode(err error) contract.ErrorCode {
	var protocolErr *ProtocolError
	if errors.As(err, &protocolErr) {
		return protocolErr.APIError.Code
	}
	return ""
}

func permanentEvidenceRejection(code contract.ErrorCode) bool {
	switch code {
	case contract.ErrorInvalidRequest, contract.ErrorConflict, contract.ErrorIdempotencyConflict,
		contract.ErrorNotFound, contract.ErrorUnsupportedClass, contract.ErrorUnsupportedKind,
		contract.ErrorUnsupportedRuntimeHandler, contract.ErrorNotImplemented:
		return true
	default:
		return false
	}
}

func eventsContainGap(events []contract.LogEvent) bool {
	for _, event := range events {
		if event.Gap != nil {
			return true
		}
	}
	return false
}

func (outbox *evidenceOutbox) Close() error {
	if outbox == nil || outbox.spool == nil {
		return nil
	}
	outbox.lateMu.Lock()
	outbox.lateClosed = true
	outbox.lateCancel()
	outbox.lateMu.Unlock()
	outbox.lateWG.Wait()
	outbox.recoveryMu.Lock()
	if outbox.recoveryCancel != nil {
		outbox.recoveryCancel()
	}
	outbox.recoveryMu.Unlock()
	outbox.recoveryWG.Wait()
	return outbox.spool.Close()
}

func (outbox *evidenceOutbox) upgradeOwnership(attemptID string) (uint64, bool) {
	outbox.ownershipMu.RLock()
	defer outbox.ownershipMu.RUnlock()
	_, held := outbox.upgradeAttempts[attemptID]
	return outbox.upgradeRevisions[attemptID], held
}

// Upgrade barriers retain exclusive local evidence ownership across worker exit.
// Only exact barrier replay may retry it; generic recovery must not seal or
// discard a rejected completion while the coordinator still needs its proof.
func (outbox *evidenceOutbox) holdUpgradeAttempt(attemptID string) {
	outbox.dispositionMu.Lock()
	defer outbox.dispositionMu.Unlock()
	outbox.ownershipMu.Lock()
	defer outbox.ownershipMu.Unlock()
	if outbox.upgradeAttempts == nil {
		outbox.upgradeAttempts = make(map[string]struct{})
	}
	if outbox.upgradeRevisions == nil {
		outbox.upgradeRevisions = make(map[string]uint64)
	}
	if _, held := outbox.upgradeAttempts[attemptID]; !held {
		outbox.upgradeRevisions[attemptID]++
	}
	outbox.upgradeAttempts[attemptID] = struct{}{}
}
func (outbox *evidenceOutbox) releaseUpgradeAttempt(attemptID string) {
	outbox.dispositionMu.Lock()
	defer outbox.dispositionMu.Unlock()
	outbox.ownershipMu.Lock()
	if _, held := outbox.upgradeAttempts[attemptID]; held {
		outbox.upgradeRevisions[attemptID]++
	}
	delete(outbox.upgradeAttempts, attemptID)
	outbox.ownershipMu.Unlock()
	outbox.scheduleRecovery()
}
