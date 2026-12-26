package l1

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/fabric"
)

type recordingComputerTokenRevoker struct {
	revoke func(context.Context, ComputerTokenRevocation) (contract.ComputerTokenRevocationReceipt, error)
	count  func(context.Context, string) (int, error)
}

func (revoker recordingComputerTokenRevoker) RevokeComputerTokens(ctx context.Context, request ComputerTokenRevocation) (contract.ComputerTokenRevocationReceipt, error) {
	return revoker.revoke(ctx, request)
}

func (revoker recordingComputerTokenRevoker) CountComputerInflight(ctx context.Context, computerID string) (int, error) {
	if revoker.count == nil {
		return 0, nil
	}
	return revoker.count(ctx, computerID)
}

func intPointer(value int) *int { return &value }

func TestComputerSubmissionIntentDefaultsOffAndAdvancesWithAudit(t *testing.T) {
	h := newIntegrationHarnessWithPolicies(t, map[string]NodePolicy{})
	ctx := context.Background()
	admin := fabric.Identity{FabricID: "fabric-test", UserID: "admin", DeviceID: "device-1"}
	challenge, err := h.store.InitiateAdminBootstrap(ctx)
	if err != nil {
		t.Fatal(err)
	}
	policy, err := h.store.BootstrapAdmin(ctx, admin, challenge.Nonce)
	if err != nil {
		t.Fatal(err)
	}
	computer, replayed, err := h.store.CreateComputer(ctx, CreateComputerRequest{
		Name: "submission-computer", Spec: computerCapabilityJobSpec("computer:submission"), Actor: "operator",
	})
	if err != nil || replayed {
		t.Fatalf("create Computer = (%#v, %v, %v)", computer, replayed, err)
	}
	if computer.SubmitEnabled || computer.SubmitIntentRevision != 0 ||
		computer.SubmitMaxInflight != DefaultComputerSubmitMaxInflight || computer.SubmitPolicyRevision != 0 {
		t.Fatalf("default submission authority = %#v", computer)
	}
	request := ComputerSubmissionRequest{PolicyRevision: policy.Revision, SubmitIntentRevision: 0,
		SubmitEnabled: boolPointer(true), IdempotencyKey: "enable-submit"}
	enabled, replayed, applied, err := h.store.MutateComputerSubmission(ctx, admin, computer.ComputerID, request)
	if err != nil || replayed || !applied {
		t.Fatalf("enable submission = (%#v, replay=%v, applied=%v, %v)", enabled, replayed, applied, err)
	}
	if !enabled.SubmitEnabled || enabled.SubmitIntentRevision != 1 || enabled.SubmitPolicyRevision != 2 {
		t.Fatalf("enabled submission authority = %#v", enabled)
	}
	replayedComputer, replayed, applied, err := h.store.MutateComputerSubmission(ctx, admin, computer.ComputerID, request)
	if err != nil || !replayed || replayedComputer.SubmitIntentRevision != enabled.SubmitIntentRevision {
		t.Fatalf("submission replay = (%#v, %v, %v)", replayedComputer, replayed, err)
	}
	if _, _, _, err := h.store.MutateComputerSubmission(ctx, admin, computer.ComputerID,
		ComputerSubmissionRequest{PolicyRevision: 2, SubmitIntentRevision: 1, SubmitMaxInflight: intPointer(19),
			IdempotencyKey: "enable-submit"}); errorCode(err) != contract.ErrorIdempotencyConflict {
		t.Fatalf("changed idempotency replay error = %v", err)
	}
	nonAdmin := fabric.Identity{FabricID: "fabric-test", UserID: "viewer", DeviceID: "device-2"}
	if _, _, _, err := h.store.MutateComputerSubmission(ctx, nonAdmin, computer.ComputerID,
		ComputerSubmissionRequest{PolicyRevision: 2, SubmitIntentRevision: 1, SubmitEnabled: boolPointer(false),
			IdempotencyKey: "disable-submit"}); errorCode(err) != contract.ErrorAdminRequired {
		t.Fatalf("non-admin submission error = %v", err)
	}
	var rows int
	if err := h.store.db.QueryRow(`SELECT COUNT(*) FROM computer_submission_audit WHERE computer_id=?`, computer.ComputerID).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("submission audit rows = %d, want 1", rows)
	}
	if _, err := h.store.db.Exec(`UPDATE computer_submission_audit SET submit_enabled=0 WHERE computer_id=?`, computer.ComputerID); err == nil {
		t.Fatal("Computer submission audit accepted mutation")
	}
}

func TestComputerSubmissionRouteCommitsBeforeRevokingL3(t *testing.T) {
	h := newIntegrationHarnessWithPolicies(t, map[string]NodePolicy{})
	ctx := context.Background()
	admin := fabric.Identity{NodeID: "admin-device", UserID: "admin", DeviceID: "device-1"}
	client := h.client(admin)
	challenge, err := h.store.InitiateAdminBootstrap(ctx)
	if err != nil {
		t.Fatal(err)
	}
	status, _, body := h.do(client, http.MethodPost, "/v1/admin-bootstrap", BootstrapAdminRequest{Nonce: challenge.Nonce})
	if status != http.StatusCreated {
		t.Fatalf("bootstrap status=%d body=%s", status, body)
	}
	var policy AdminPolicy
	if err := json.Unmarshal(body, &policy); err != nil {
		t.Fatal(err)
	}
	computer, _, err := h.store.CreateComputer(ctx, CreateComputerRequest{
		Name: "submission-route", Spec: computerCapabilityJobSpec("computer:submission-route"), Actor: "operator",
	})
	if err != nil {
		t.Fatal(err)
	}
	h.server.computerTokenRevoker = recordingComputerTokenRevoker{}
	status, _, body = h.do(client, http.MethodGet, "/v1/computers/"+computer.ComputerID+"/submission", nil)
	if status != http.StatusOK {
		t.Fatalf("read submission state status=%d body=%s", status, body)
	}
	var state ComputerSubmissionState
	if err := json.Unmarshal(body, &state); err != nil {
		t.Fatal(err)
	}
	if state.ComputerID != computer.ComputerID || state.SubmitEnabled || state.SubmitIntentRevision != 0 ||
		state.SubmitMaxInflight != DefaultComputerSubmitMaxInflight || state.PolicyRevision != policy.Revision {
		t.Fatalf("submission state = %#v", state)
	}
	var narrow map[string]json.RawMessage
	if err := json.Unmarshal(body, &narrow); err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"grants", "current_job", "storage_id", "display_endpoint"} {
		if _, present := narrow[forbidden]; present {
			t.Fatalf("submission state leaked %q: %s", forbidden, body)
		}
	}
	revokedAfterCommit := false
	h.server.computerTokenRevoker = recordingComputerTokenRevoker{revoke: func(_ context.Context, request ComputerTokenRevocation) (contract.ComputerTokenRevocationReceipt, error) {
		current, readErr := readComputerAuthority(ctx, h.store.db, computer.ComputerID, h.clock.Now())
		if readErr != nil {
			return contract.ComputerTokenRevocationReceipt{}, readErr
		}
		// Revision-bound, never revoke-all: it must spare a pass the agent
		// re-mints at the committed revision (wefty #600).
		revokedAfterCommit = current.SubmitEnabled && current.SubmitIntentRevision == 1 && !request.RevokeAll &&
			request.ComputerID == computer.ComputerID && request.NewSubmitIntentRevision == 1
		return contract.ComputerTokenRevocationReceipt{ComputerID: request.ComputerID,
			SubmitIntentRevision: request.NewSubmitIntentRevision, CommittedAt: h.clock.Now()}, nil
	}}
	status, headers, body := h.do(client, http.MethodPut, "/v1/computers/"+computer.ComputerID+"/submission",
		ComputerSubmissionRequest{PolicyRevision: policy.Revision, SubmitIntentRevision: 0, SubmitEnabled: boolPointer(true),
			IdempotencyKey: "enable-route"})
	if status != http.StatusOK || !revokedAfterCommit || headers.Get("Idempotent-Replay") != "" {
		t.Fatalf("enable route status=%d body=%s revoked-after-commit=%t headers=%v", status, body, revokedAfterCommit, headers)
	}
	var mutation ComputerSubmissionMutationResult
	if err := json.Unmarshal(body, &mutation); err != nil || !mutation.MutationApplied || mutation.Revoked == nil ||
		mutation.Revoked.SubmitIntentRevision != 1 || mutation.PolicyRevision != 2 {
		t.Fatalf("enable route mutation = %#v err=%v body=%s", mutation, err, body)
	}
	status, headers, body = h.do(client, http.MethodPut, "/v1/computers/"+computer.ComputerID+"/submission",
		ComputerSubmissionRequest{PolicyRevision: policy.Revision, SubmitIntentRevision: 0, SubmitEnabled: boolPointer(true),
			IdempotencyKey: "enable-route"})
	mutation = ComputerSubmissionMutationResult{}
	if err := json.Unmarshal(body, &mutation); status != http.StatusOK || err != nil || headers.Get("Idempotent-Replay") != "true" ||
		mutation.MutationApplied || mutation.Revoked != nil {
		t.Fatalf("enable replay status=%d headers=%v mutation=%#v err=%v body=%s", status, headers, mutation, err, body)
	}
	h.server.computerTokenRevoker = recordingComputerTokenRevoker{revoke: func(context.Context, ComputerTokenRevocation) (contract.ComputerTokenRevocationReceipt, error) {
		return contract.ComputerTokenRevocationReceipt{}, errors.New("L3 unavailable")
	}}
	logs := &recordedLog{}
	h.server.logf = logs.record
	status, _, body = h.do(client, http.MethodPut, "/v1/computers/"+computer.ComputerID+"/submission",
		ComputerSubmissionRequest{PolicyRevision: 2, SubmitIntentRevision: 1, SubmitEnabled: boolPointer(false),
			IdempotencyKey: "disable-route"})
	// The change committed before the revocation was attempted, so it stands
	// and says so; the revocation is only not recorded (wefty #600).
	mutation = ComputerSubmissionMutationResult{}
	if err := json.Unmarshal(body, &mutation); status != http.StatusOK || err != nil || !mutation.MutationApplied ||
		mutation.Revoked != nil || !strings.Contains(mutation.RevocationNotice, "revocation was not recorded") ||
		mutation.SubmitEnabled || mutation.SubmitIntentRevision != 2 {
		t.Fatalf("disable with an unreachable run ledger status=%d mutation=%#v err=%v body=%s", status, mutation, err, body)
	}
	if !strings.Contains(logs.text(), "event=l1_submission_revocation_not_recorded computer_id="+computer.ComputerID) {
		t.Fatalf("the unrecorded submission revocation was not named in the log: %s", logs.text())
	}
	current, err := readComputerAuthority(ctx, h.store.db, computer.ComputerID, h.clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	if current.SubmitEnabled || current.SubmitIntentRevision != 2 {
		t.Fatalf("an applied change was lost with its revocation: %#v", current)
	}

	// Without a run ledger at all nothing is applied, and a retry is right.
	h.server.computerTokenRevoker = nil
	status, _, body = h.do(client, http.MethodPut, "/v1/computers/"+computer.ComputerID+"/submission",
		ComputerSubmissionRequest{PolicyRevision: 3, SubmitIntentRevision: 2, SubmitEnabled: boolPointer(true),
			IdempotencyKey: "enable-without-run-ledger"})
	assertRunLedgerUnavailable(t, status, body, true, "the submission mutation was not applied")
	if current, err = readComputerAuthority(ctx, h.store.db, computer.ComputerID, h.clock.Now()); err != nil ||
		current.SubmitEnabled || current.SubmitIntentRevision != 2 {
		t.Fatalf("a refused change mutated submission authority: %#v err=%v", current, err)
	}
}

func TestComputerSubmissionAuthorityChangeInvalidatesPublishedReadiness(t *testing.T) {
	h := newIntegrationHarness(t, map[string][]string{"computer-node": {"computer"}})
	ctx := context.Background()
	node := registerCapabilityNodeWithTags(t, h, "computer-node", map[string]bool{
		"kind:oci": true, "cgroup_v2": true, "computer": true,
	}, []string{contract.StableNodeTagPrefix + "computer-node"})
	computer, _, err := h.store.CreateComputer(ctx, CreateComputerRequest{
		Name: "readiness-revision", Spec: computerCapabilityJobSpec("computer:readiness-revision"), Actor: "operator",
	})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := h.store.ClaimJob(ctx, "fabric-computer-node", node.NodeID, node.BootSessionID, contract.JobClassService)
	if err != nil || claim == nil {
		t.Fatalf("claim Computer = %#v err=%v", claim, err)
	}
	ready := true
	endpoint := "ws://computer-node.private:43123/websockify"
	if _, err := h.store.SetAttemptPublication(ctx, "fabric-computer-node", claim.Job.JobID, claim.Lease.AttemptID,
		PublicationRequest{FencingToken: claim.Lease.FencingToken, Ready: &ready, DisplayEndpoint: &endpoint}); err != nil {
		t.Fatal(err)
	}
	admin := fabric.Identity{FabricID: "fabric-test", UserID: "admin", DeviceID: "device-1"}
	challenge, err := h.store.InitiateAdminBootstrap(ctx)
	if err != nil {
		t.Fatal(err)
	}
	policy, err := h.store.BootstrapAdmin(ctx, admin, challenge.Nonce)
	if err != nil {
		t.Fatal(err)
	}
	mutated, replayed, applied, err := h.store.MutateComputerSubmission(ctx, admin, computer.ComputerID,
		ComputerSubmissionRequest{PolicyRevision: policy.Revision, SubmitIntentRevision: 0,
			SubmitEnabled: boolPointer(true), IdempotencyKey: "invalidate-ready"})
	if err != nil || replayed || !applied || (mutated.CurrentJob.Ready != nil && *mutated.CurrentJob.Ready) || mutated.DisplayEndpoint != nil {
		t.Fatalf("mutated readiness = %#v replay=%v applied=%v err=%v", mutated, replayed, applied, err)
	}
	var publishedAttempt *string
	if err := h.store.db.QueryRow(`SELECT published_attempt_id FROM service_jobs WHERE job_id=?`, computer.CurrentJobID).Scan(&publishedAttempt); err != nil {
		t.Fatal(err)
	}
	if publishedAttempt != nil {
		t.Fatalf("published attempt survived authority change: %q", *publishedAttempt)
	}

	// Readiness earned under the superseded revision cannot restore the
	// screen the change withdrew (wefty #559).
	publish := func(revision *int64, ready bool, display *string) error {
		_, err := h.store.SetAttemptPublication(ctx, "fabric-computer-node", claim.Job.JobID, claim.Lease.AttemptID,
			PublicationRequest{FencingToken: claim.Lease.FencingToken, Ready: &ready, DisplayEndpoint: display, SubmitIntentRevision: revision})
		return err
	}
	stale, current := int64(0), mutated.SubmitIntentRevision
	err = publish(&stale, true, &endpoint)
	var typed *Error
	if !errors.As(err, &typed) || typed.Code != contract.ErrorStalePolicyRevision ||
		typed.Details["expected_revision"] != current || typed.Details["observed_revision"] != stale {
		t.Fatalf("stale-revision publication = %v, want stale_policy_revision expected=%d observed=%d", err, current, stale)
	}
	if after, err := testReads(h.store).GetComputer(ctx, computer.ComputerID); err != nil || after.DisplayEndpoint != nil {
		t.Fatalf("stale-revision publication restored the display: %v err=%v", after.DisplayEndpoint, err)
	}
	for name, err := range map[string]error{
		"withdrawal": publish(&current, false, nil),
		"negative":   publish(int64Pointer(-1), true, &endpoint),
	} {
		if !errors.As(err, &typed) || typed.Code != contract.ErrorInvalidRequest {
			t.Fatalf("%s revision publication = %v, want invalid_request", name, err)
		}
	}
	if err := publish(&current, true, &endpoint); err != nil {
		t.Fatalf("current-revision publication: %v", err)
	}
	if after, err := testReads(h.store).GetComputer(ctx, computer.ComputerID); err != nil || after.DisplayEndpoint == nil || *after.DisplayEndpoint != endpoint {
		t.Fatalf("current-revision publication display = %v err=%v", after.DisplayEndpoint, err)
	}
	// An agent that sends no revision keeps the unfenced behaviour.
	if err := publish(nil, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := publish(nil, true, &endpoint); err != nil {
		t.Fatalf("unfenced publication: %v", err)
	}
}

func int64Pointer(value int64) *int64 { return &value }

func TestComputerTokenScopeProofRequiresLiveAttemptAndInstalledPolicy(t *testing.T) {
	h := newIntegrationHarnessWithOptions(t, StoreOptions{LeaseDuration: 2 * time.Second}, map[string]NodePolicy{
		"computer-node": DefaultNodePolicy(contract.StableNodeTagPrefix + "computer-node"),
	})
	ctx := context.Background()
	node := registerCapabilityNodeWithTags(t, h, "computer-node", map[string]bool{
		"kind:oci": true, "cgroup_v2": true, "computer": true,
	}, []string{contract.StableNodeTagPrefix + "computer-node"})
	admin := fabric.Identity{FabricID: "fabric-test", UserID: "admin", DeviceID: "device-1"}
	challenge, err := h.store.InitiateAdminBootstrap(ctx)
	if err != nil {
		t.Fatal(err)
	}
	policy, err := h.store.BootstrapAdmin(ctx, admin, challenge.Nonce)
	if err != nil {
		t.Fatal(err)
	}
	computer, _, err := h.store.CreateComputer(ctx, CreateComputerRequest{Name: "scope-proof",
		Spec: computerCapabilityJobSpec("computer:scope-proof"), Actor: "operator"})
	if err != nil {
		t.Fatal(err)
	}
	computer, _, _, err = h.store.MutateComputerSubmission(ctx, admin, computer.ComputerID, ComputerSubmissionRequest{
		PolicyRevision: policy.Revision, SubmitIntentRevision: 0, SubmitEnabled: boolPointer(true),
		IdempotencyKey: "scope-enable",
	})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := h.store.ClaimJob(ctx, "fabric-computer-node", node.NodeID, node.BootSessionID, contract.JobClassService)
	if err != nil || claim == nil {
		t.Fatalf("claim = (%#v, %v)", claim, err)
	}
	if _, err := testReads(h.store).ProveComputerTokenScope(ctx, computer.ComputerID, claim.Lease.AttemptID,
		"fabric-computer-node", ""); errorCode(err) != contract.ErrorForbidden {
		t.Fatalf("scope proof before installed policy = %v", err)
	}
	snapshot, err := h.store.IssueComputerPolicySnapshot(ctx, "fabric-computer-node", "fabric-test",
		node.NodeID, node.BootSessionID, time.Minute)
	if err != nil || snapshot == nil {
		t.Fatalf("snapshot = (%#v, %v)", snapshot, err)
	}
	if err := h.store.AcknowledgeComputerPolicyInstallation(ctx, "fabric-computer-node", acknowledgementFor(*snapshot)); err != nil {
		t.Fatal(err)
	}
	proof, err := testReads(h.store).ProveComputerTokenScope(ctx, computer.ComputerID, claim.Lease.AttemptID,
		"fabric-computer-node", "")
	if err != nil || proof.ComputerStorageGeneration != computer.StorageGeneration ||
		proof.SubmitIntentRevision != computer.SubmitIntentRevision || proof.SubmitMaxInflight != 20 ||
		proof.HostBootSessionID != node.BootSessionID || proof.HostStableNodeID != node.NodeID {
		t.Fatalf("scope proof = (%#v, %v)", proof, err)
	}
	if _, err := testReads(h.store).ProveComputerTokenScope(ctx, computer.ComputerID, claim.Lease.AttemptID,
		"foreign-node", ""); errorCode(err) != contract.ErrorForbidden {
		t.Fatalf("foreign Node scope proof = %v", err)
	}
	if stableProof, err := testReads(h.store).ProveComputerTokenScope(ctx, computer.ComputerID, claim.Lease.AttemptID,
		"", node.NodeID); err != nil || stableProof.HostNodeID != "fabric-computer-node" {
		t.Fatalf("stable Node revalidation proof = (%#v, %v)", stableProof, err)
	}
	h.clock.Advance(2 * time.Second)
	if _, err := testReads(h.store).ProveComputerTokenScope(ctx, computer.ComputerID, claim.Lease.AttemptID,
		"", node.NodeID); errorCode(err) != contract.ErrorForbidden {
		t.Fatalf("expired lease scope proof = %v", err)
	}
}

// liveComputerTokenScope builds a claimed Computer whose token scope L1 proves,
// the state every authority-losing verb starts from.
func liveComputerTokenScope(t *testing.T, name string) (*integrationHarness, Computer, *Claim) {
	t.Helper()
	return liveComputerTokenScopeWithReconcileInterval(t, name, 0)
}

func liveComputerTokenScopeWithReconcileInterval(t *testing.T, name string, interval time.Duration) (*integrationHarness, Computer, *Claim) {
	t.Helper()
	h := newIntegrationHarnessWithReconcileInterval(t, StoreOptions{LeaseDuration: time.Minute}, map[string]NodePolicy{
		"computer-node": DefaultNodePolicy(contract.StableNodeTagPrefix + "computer-node"),
	}, true, interval)
	ctx := context.Background()
	node := registerCapabilityNodeWithTags(t, h, "computer-node", map[string]bool{
		"kind:oci": true, "cgroup_v2": true, "computer": true,
	}, []string{contract.StableNodeTagPrefix + "computer-node"})
	admin := fabric.Identity{FabricID: "fabric-test", UserID: "admin", DeviceID: "device-1"}
	challenge, err := h.store.InitiateAdminBootstrap(ctx)
	if err != nil {
		t.Fatal(err)
	}
	policy, err := h.store.BootstrapAdmin(ctx, admin, challenge.Nonce)
	if err != nil {
		t.Fatal(err)
	}
	computer, _, err := h.store.CreateComputer(ctx, CreateComputerRequest{Name: name,
		Spec: computerCapabilityJobSpec("computer:" + name), Actor: "operator"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := h.store.MutateComputerSubmission(ctx, admin, computer.ComputerID, ComputerSubmissionRequest{
		PolicyRevision: policy.Revision, SubmitIntentRevision: 0, SubmitEnabled: boolPointer(true),
		IdempotencyKey: name + "-enable",
	}); err != nil {
		t.Fatal(err)
	}
	claim, err := h.store.ClaimJob(ctx, "fabric-computer-node", node.NodeID, node.BootSessionID, contract.JobClassService)
	if err != nil || claim == nil {
		t.Fatalf("claim = (%#v, %v)", claim, err)
	}
	snapshot, err := h.store.IssueComputerPolicySnapshot(ctx, "fabric-computer-node", "fabric-test",
		node.NodeID, node.BootSessionID, time.Minute)
	if err != nil || snapshot == nil {
		t.Fatalf("snapshot = (%#v, %v)", snapshot, err)
	}
	if err := h.store.AcknowledgeComputerPolicyInstallation(ctx, "fabric-computer-node", acknowledgementFor(*snapshot)); err != nil {
		t.Fatal(err)
	}
	if _, err := testReads(h.store).ProveComputerTokenScope(ctx, computer.ComputerID, claim.Lease.AttemptID,
		"fabric-computer-node", ""); err != nil {
		t.Fatalf("scope proof for a live Computer = %v", err)
	}
	computer, err = testReads(h.store).GetComputer(ctx, computer.ComputerID)
	if err != nil {
		t.Fatal(err)
	}
	return h, computer, claim
}

// TestComputerTokenScopeProofRefusesAStoppingComputer closes the gap the #548
// review found: stop, and a restart of a running resource latch, leave the
// old attempt claimed or running while it drains, and L1 used to keep proving
// its scope, so an old token whose explicit revocation was lost still worked
// at L3. A Computer that is not meant to be running has no submission scope.
func TestComputerTokenScopeProofRefusesAStoppingComputer(t *testing.T) {
	for _, verb := range []struct {
		name   string
		mutate func(t *testing.T, h *integrationHarness, computer Computer) Computer
	}{
		{
			name: "stop",
			mutate: func(t *testing.T, h *integrationHarness, computer Computer) Computer {
				stopped, err := h.store.SetComputerDesiredState(context.Background(), computer.ComputerID,
					computerDesiredRequest(computer, contract.ServiceDesiredStopped, "operator"))
				if err != nil {
					t.Fatal(err)
				}
				return stopped
			},
		},
		{
			name: "restart of a running resource latch",
			mutate: func(t *testing.T, h *integrationHarness, computer Computer) Computer {
				failure, err := json.Marshal(contract.SpawnFailure{Code: contract.SpawnFailureInsufficientDisk,
					Message: "durable allocation is latched"})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := h.store.db.Exec(`UPDATE service_jobs SET last_failure=? WHERE job_id=?`,
					failure, computer.CurrentJobID); err != nil {
					t.Fatal(err)
				}
				latched, err := testReads(h.store).GetComputer(context.Background(), computer.ComputerID)
				if err != nil {
					t.Fatal(err)
				}
				restarted, _, err := h.store.RestartComputer(context.Background(), computer.ComputerID, ComputerRestartRequest{
					ComputerMutationPrecondition: computerPrecondition(latched, "operator"), IdempotencyKey: "restart-latch",
				})
				if err != nil {
					t.Fatal(err)
				}
				if restarted.DesiredState != contract.ServiceDesiredRunning {
					t.Fatalf("restart left desired state %q", restarted.DesiredState)
				}
				return restarted
			},
		},
	} {
		t.Run(verb.name, func(t *testing.T) {
			h, computer, claim := liveComputerTokenScope(t, "scope-"+strings.ReplaceAll(verb.name, " ", "-"))
			after := verb.mutate(t, h, computer)
			if after.CurrentJob.State != contract.JobStopping || after.ReconfigurationPhase != ComputerReconfigurationStable {
				t.Fatalf("%s did not leave a draining attempt behind: job=%q phase=%q", verb.name,
					after.CurrentJob.State, after.ReconfigurationPhase)
			}
			var attemptState string
			if err := h.store.db.QueryRow(`SELECT state FROM attempts WHERE attempt_id=?`, claim.Lease.AttemptID).
				Scan(&attemptState); err != nil || (attemptState != "claimed" && attemptState != "running") {
				t.Fatalf("old attempt state = %q err=%v, want it still live while it drains", attemptState, err)
			}
			if proof, err := testReads(h.store).ProveComputerTokenScope(context.Background(), computer.ComputerID,
				claim.Lease.AttemptID, "fabric-computer-node", ""); errorCode(err) != contract.ErrorForbidden {
				t.Fatalf("scope proof after %s = (%#v, %v), want forbidden", verb.name, proof, err)
			}
			if after.DesiredState == contract.ServiceDesiredRunning {
				// An accepted active restart can complete quiescence into a stopped
				// Job with running service intent. It is not an aborted reconfiguration.
				finishBackupQuiescence(t, h, claim, "active-restart-quiesced")
				quiesced, err := h.store.GetComputer(t.Context(), computer.ComputerID)
				if err != nil || quiesced.CurrentJob.State != contract.JobStopped ||
					quiesced.DesiredState != contract.ServiceDesiredRunning || quiesced.ReconfigurationPhase != ComputerReconfigurationStable ||
					quiesced.ReconfigurationRevision != nil || quiesced.CurrentJob.CurrentAttemptID != "" ||
					quiesced.CurrentJob.DesiredState != contract.ServiceDesiredRunning || quiesced.CurrentJob.NextRestartAt != nil ||
					quiesced.IntentRevision != after.IntentRevision || quiesced.AppliedRevision != after.IntentRevision ||
					len(quiesced.CurrentJob.LastFailure) != 0 {
					t.Fatalf("active restart quiescence = %#v err=%v", quiesced, err)
				}
				operator := h.client(fabric.Identity{NodeID: "operator", Tags: []string{DefaultClientPrincipalTag}})
				status, headers, body := h.do(operator, http.MethodPut, "/v1/computers/"+computer.ComputerID+"/desired-state",
					computerDesiredRequest(quiesced, contract.ServiceDesiredRunning, "operator"))
				var unchanged Computer
				if err := json.Unmarshal(body, &unchanged); err != nil || status != http.StatusAccepted ||
					headers.Get("Mutation-Applied") != "false" || unchanged.IntentRevision != quiesced.IntentRevision ||
					unchanged.CurrentJob.State != quiesced.CurrentJob.State {
					t.Fatalf("start after accepted active restart = %d %s err=%v", status, body, err)
				}
				startAllowed := false
				for _, action := range unchanged.AllowedActions {
					if action.Verb == "start" {
						startAllowed = action.RefusedBecause == nil
					}
				}
				if !startAllowed {
					t.Fatal("start action refused after accepted active restart")
				}
			}
		})
	}
}

// TestComputerTokenScopeProofRefusesAnAttemptOnADeadHost pins #623. Reconcile
// settles a dead host's owed revocations as moot on the ground that its passes
// are already refused, but lease renewal does not consult Node liveness, so a
// host marked dead can still hold an unexpired lease. The proof must refuse on
// the Node's state, and a Node that comes back by registering again must not
// revive the passes its earlier registration held.
func TestComputerTokenScopeProofRefusesAnAttemptOnADeadHost(t *testing.T) {
	h, computer, claim := liveComputerTokenScopeWithReconcileInterval(t, "dead-host", time.Hour)
	ctx := context.Background()
	prove := func() error {
		_, err := testReads(h.store).ProveComputerTokenScope(ctx, computer.ComputerID, claim.Lease.AttemptID, "fabric-computer-node", "")
		if err != nil {
			return err
		}
		_, err = testReads(h.store).ProveComputerTokenScope(ctx, computer.ComputerID, claim.Lease.AttemptID, "", "computer-node")
		return err
	}
	// The workload keeps renewing its lease while the Node's heartbeats stop,
	// until reconcile marks the Node dead.
	var lease AttemptLease
	for elapsed := time.Duration(0); elapsed <= DefaultNodeDeadAfter; elapsed += 40 * time.Second {
		h.clock.Advance(40 * time.Second)
		renewed, err := h.store.RenewLease(ctx, "fabric-computer-node", claim.Job.JobID, claim.Lease.AttemptID, claim.Lease.FencingToken)
		if err != nil {
			t.Fatalf("renew while heartbeats are silent: %v", err)
		}
		lease = renewed
	}
	operator := h.client(fabric.Identity{NodeID: "operator", Tags: []string{DefaultClientPrincipalTag}})
	status, _, body := h.do(operator, http.MethodGet, "/v1/nodes/computer-node", nil)
	var effective Node
	if err := json.Unmarshal(body, &effective); err != nil || status != http.StatusOK || effective.State != contract.NodeDead {
		t.Fatalf("effective host=%d %s err=%v", status, body, err)
	}
	if err := prove(); err != nil {
		t.Fatalf("effective-dead view revoked a still-recorded-live host: %v", err)
	}
	result, err := h.store.Reconcile(ctx)
	if err != nil || result.DeadNodes != 1 {
		t.Fatalf("reconcile = (%#v, %v), want the host marked dead", result, err)
	}
	if !lease.LeaseExpires.After(h.clock.Now()) {
		t.Fatalf("lease expires %s, not after now %s: the test needs a live lease", lease.LeaseExpires, h.clock.Now())
	}
	if err := prove(); errorCode(err) != contract.ErrorForbidden {
		t.Fatalf("scope proof on a dead host with an unexpired lease = %v, want forbidden", err)
	}

	// The same boot session registers again: the Node is alive, but under a
	// new registration the old attempt was never claimed under.
	if node := registerCapabilityNodeWithTags(t, h, "computer-node", map[string]bool{
		"kind:oci": true, "cgroup_v2": true, "computer": true,
	}, []string{contract.StableNodeTagPrefix + "computer-node"}); node.State != contract.NodeAlive {
		t.Fatalf("rejoined node state = %q, want alive", node.State)
	}
	if !lease.LeaseExpires.After(h.clock.Now()) {
		t.Fatal("the test needs the old lease still unexpired after the rejoin")
	}
	if err := prove(); errorCode(err) != contract.ErrorForbidden {
		t.Fatalf("scope proof after the dead host rejoined = %v, want forbidden", err)
	}
}
