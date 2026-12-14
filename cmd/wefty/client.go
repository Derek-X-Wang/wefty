package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/fabric"
	"github.com/Derek-X-Wang/wefty/fabric/local"
	"github.com/Derek-X-Wang/wefty/internal/httpexchange"
	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"github.com/Derek-X-Wang/wefty/internal/takeover"
	"github.com/Derek-X-Wang/wefty/l1"
	"github.com/Derek-X-Wang/wefty/l3"
)

type apiClients struct {
	participantProfile bool
	clientIdentityID   string
	localPersonSignIn  string
	oneshotLoadLimit   *float64
	readLoad           func() (float64, error)
	nodeConfigPath     string
	l1                 *apiClient
	l3                 *apiClient
	images             imageDigestResolver
	fabric             fabric.Fabric
	// Published-port traffic has person authority; L1 reads retain fabric's
	// client participant. Never substitute the client when this is absent.
	servicePerson fabric.Fabric
	wait          func(context.Context, time.Duration) error
	seatWaitNow   func() time.Time
	updateClient  *releaseverify.Client
}

type apiClient struct {
	name string
	flag string
	// address is the Fabric address this client was pointed at. It is kept so
	// `wefty status` can say where it looked, which is half of any useful
	// answer about reachability.
	address string
	client  *http.Client
}

// unavailableError preserves the cause for deadline and cancellation checks.
type unavailableError struct{ cause error }

func (e *unavailableError) Error() string { return e.cause.Error() }
func (e *unavailableError) Unwrap() error { return e.cause }

// A sandbox refusal is identified at the dial boundary, never from an HTTP
// response or an error string. Keep the cause for cancellation and errno checks.
type networkSandboxError struct {
	address string
	cause   error
}

func (e *networkSandboxError) Error() string {
	return fmt.Sprintf("the caller's sandbox blocks local network connections to wefty at %s; a sandboxed AI agent must allow these connections (see the wefty skill: skills/wefty/SKILL.md)", e.address)
}

func (e *networkSandboxError) Unwrap() error { return e.cause }

// bareStatusError is a server error answer without a decodable API error
// body, such as one from a proxy or a server outside wefty's handlers.
type bareStatusError struct {
	status  int
	message string
}

func (e *bareStatusError) Error() string { return e.message }

type apiResponseError struct {
	Service    string
	StatusCode int
	APIError   contract.APIError
}

func (e *apiResponseError) Error() string {
	return formatAPIError(&e.APIError)
}

// newAPIClients wires the L1 and L3 HTTP clients over one Fabric
// participant. L1 is mandatory: ADR-0006 makes an L1-only installation a
// complete product, so --l1 must always resolve to an address. L3 defaults
// to l3.DefaultL3Address, but an operator can opt into an L1-only
// installation by passing an explicit empty --l3 (--l3=). When l3Address is
// blank the returned apiClients still has a usable l3 field (never nil),
// but calling any of its methods fails fast with a clear, short error
// instead of dialing an empty address — see apiClient.doWithResponse.
// dialBudget bounds one dial. It matches the per-probe bound `wefty status`
// uses, so a dial can never be the reason a bounded command overruns.
const dialBudget = statusProbeBudget

func newAPIClients(participant fabric.Fabric, l1Address, l3Address string) (*apiClients, error) {
	if participant == nil {
		return nil, fmt.Errorf("fabric is required")
	}
	if strings.TrimSpace(l1Address) == "" {
		return nil, usageError(fmt.Sprintf("--l1 is required (or set %s)", l1AddressEnv))
	}
	l3Client := &apiClient{name: "L3", flag: "l3", address: strings.TrimSpace(l3Address)}
	if strings.TrimSpace(l3Address) != "" {
		l3Client = newAPIClient("L3", "l3", participant, l3Address)
	}
	return &apiClients{
		l1:     newAPIClient("L1", "l1", participant, l1Address),
		l3:     l3Client,
		images: newRegistryResolver(nil),
		fabric: participant,
		wait:   waitForContext,
	}, nil
}

func waitForContext(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-timer.C:
		return nil
	}
}

func newAPIClient(name, flagName string, participant fabric.Fabric, address string) *apiClient {
	transport := &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		// net/http detaches dial cancellation so a connection can be reused,
		// which means a dial can outlive the request that started it. A
		// command with a deadline needs its dials to share one, so the dial is
		// bounded here too. Without this, `wefty status` could report inside
		// its budget while a dial kept running behind it.
		dialCtx, cancel := context.WithTimeout(ctx, dialBudget)
		defer cancel()
		conn, err := participant.Dial(dialCtx, network, address)
		if errors.Is(err, syscall.EPERM) {
			var fenced *local.FencedCallerError
			var peer *local.PeerIdentityError
			if errors.As(err, &fenced) || errors.As(err, &peer) {
				return conn, err
			}
			var localFailure *local.UnavailableError
			if errors.As(err, &localFailure) {
				return conn, &local.FencedCallerError{Cause: err}
			}
			return conn, &networkSandboxError{address: address, cause: err}
		}
		return conn, err
	}}
	return &apiClient{name: name, flag: flagName, address: address, client: &http.Client{Transport: transport}}
}

// addressHint names the flag and the variable that choose this client's
// address, so an unreachable service reads as something to fix.
func (c *apiClient) addressHint() string {
	return addressHint(c.flag)
}

func addressHint(flagName string) string {
	env := l1AddressEnv
	if flagName == "l3" {
		env = l3AddressEnv
	}
	return "is it running? pass --" + flagName + " or set " + env
}

func (c *apiClients) close() {
	if c.l1.client != nil {
		c.l1.client.CloseIdleConnections()
	}
	if c.l3.client != nil {
		c.l3.client.CloseIdleConnections()
	}
}

// listNodes preserves the complete-fleet read used by readiness and routing
// probes. The operator list command separately exposes one page by default.
func (c *apiClients) listNodes(ctx context.Context) (l1.NodeList, error) {
	result := l1.NodeList{Nodes: []l1.Node{}}
	cursor := ""
	for {
		query := url.Values{"limit": []string{strconv.Itoa(l1.DefaultJobPageLimit)}, "cursor": []string{cursor}}
		var page l1.NodeList
		if err := c.l1.do(ctx, http.MethodGet, "/v1/nodes?"+query.Encode(), nil, nil, &page, http.StatusOK); err != nil {
			return l1.NodeList{}, err
		}
		result.Nodes = append(result.Nodes, page.Nodes...)
		if page.NextCursor == "" {
			return result, nil
		}
		cursor = page.NextCursor
	}
}

func (c *apiClients) bootstrapAdmin(ctx context.Context, nonce string) (l1.AdminPolicy, error) {
	var policy l1.AdminPolicy
	err := c.l1.do(ctx, http.MethodPost, "/v1/admin-bootstrap", l1.BootstrapAdminRequest{Nonce: nonce},
		nil, &policy, http.StatusCreated)
	return policy, err
}

func (c *apiClients) whoAmI(ctx context.Context) (l1.AuthenticatedPerson, error) {
	var person l1.AuthenticatedPerson
	err := c.l1.do(ctx, http.MethodGet, "/v1/whoami", nil, nil, &person, http.StatusOK)
	return person, err
}

func (c *apiClients) getAdminPolicy(ctx context.Context) (l1.AdminPolicy, error) {
	var policy l1.AdminPolicy
	err := c.l1.do(ctx, http.MethodGet, "/v1/admin-policy", nil, nil, &policy, http.StatusOK)
	return policy, err
}

func (c *apiClients) mutateAdmin(ctx context.Context, userID string, revision int64, remove bool, deviceIDs ...string) (l1.AdminPolicy, error) {
	method := http.MethodPut
	if remove {
		method = http.MethodDelete
	}
	var policy l1.AdminPolicy
	path := "/v1/admin-policy/admins/" + url.PathEscape(userID)
	request := l1.AdminPolicyMutationRequest{PolicyRevision: revision}
	if !remove && len(deviceIDs) > 0 {
		request.DeviceID = deviceIDs[0]
	}
	err := c.l1.do(ctx, method, path, request, nil, &policy, http.StatusOK)
	return policy, err
}

func (c *apiClients) listComputerGrants(ctx context.Context, computerID string) (l1.ComputerGrantList, error) {
	var grants l1.ComputerGrantList
	path := "/v1/computers/" + url.PathEscape(computerID) + "/grants"
	err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &grants, http.StatusOK)
	return grants, err
}

func (c *apiClients) resolvePersonComputerHandle(ctx context.Context, handle string, administratorRequired bool) (l1.ComputerHandleResolution, error) {
	var resolution l1.ComputerHandleResolution
	path := "/v1/computer-handle-resolutions/" + url.PathEscape(handle)
	if administratorRequired {
		path += "?administrator_required=true"
	}
	err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &resolution, http.StatusOK)
	return resolution, err
}

func (c *apiClients) mutateComputerGrant(
	ctx context.Context,
	computerID, userID string,
	request l1.ComputerGrantMutationRequest,
) (l1.ComputerGrantMutationResult, error) {
	var result l1.ComputerGrantMutationResult
	path := "/v1/computers/" + url.PathEscape(computerID) + "/grants/" + url.PathEscape(userID)
	// The same key replays before any grant writes (l1/computer_policy.go:338-356).
	responseHeaders, err := c.l1.resendOnBareSnapshotExpiry(ctx, http.MethodPut, path, request, nil, &result, http.StatusOK)
	if err == nil && responseHeaders.Get("Idempotent-Replay") == "true" {
		result.Replayed = true
		result.MutationApplied = false
	}
	return result, err
}

func (c *apiClients) getComputerPolicyRevocation(
	ctx context.Context,
	computerID, fabricID, userID string,
	policyRevision int64,
) (l1.ComputerPolicyRevocation, error) {
	query := url.Values{"fabric_id": []string{fabricID}, "user_id": []string{userID}}
	path := "/v1/computers/" + url.PathEscape(computerID) + "/revocations/" +
		strconv.FormatInt(policyRevision, 10) + "?" + query.Encode()
	var revocation l1.ComputerPolicyRevocation
	err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &revocation, http.StatusOK)
	return revocation, err
}

func (c *apiClients) listComputerTakeoverSessions(ctx context.Context, computerID string) (l1.ComputerTakeoverSessionList, error) {
	var sessions l1.ComputerTakeoverSessionList
	path := "/v1/computers/" + url.PathEscape(computerID) + "/takeover/sessions"
	err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &sessions, http.StatusOK)
	return sessions, err
}

func (c *apiClients) getComputerTakeoverAvailability(ctx context.Context, computerID string) (l1.ComputerTakeoverAvailability, error) {
	var access l1.ComputerTakeoverAvailability
	path := "/v1/computers/" + url.PathEscape(computerID) + "/takeover"
	err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &access, http.StatusOK)
	return access, err
}

type takeoverActionError = takeover.ActionError

func (c *apiClients) performComputerTakeoverAction(ctx context.Context, endpoint, token, action string) (contract.ComputerControlReceipt, error) {
	receipt, err := takeover.Perform(ctx, c.fabric, endpoint, token, action)
	return receipt, classifyTakeoverTransportError(ctx, err)
}

func (c *apiClients) listComputerTakeoverAudit(
	ctx context.Context,
	computerID, cursor string,
	limit int,
	tail bool,
) (l1.ComputerTakeoverAuditList, error) {
	query := url.Values{"limit": []string{strconv.Itoa(limit)}}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	if tail {
		query.Set("tail", "true")
	}
	var page l1.ComputerTakeoverAuditList
	path := "/v1/computers/" + url.PathEscape(computerID) + "/takeover/audit?" + query.Encode()
	err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &page, http.StatusOK)
	return page, err
}

func (c *apiClients) setNodeClaims(ctx context.Context, nodeID string, request l1.NodeIntentRequest) (l1.Node, error) {
	var node l1.Node
	path := "/v1/nodes/" + url.PathEscape(nodeID) + "/claims"
	err := c.l1.do(ctx, http.MethodPost, path, request, nil, &node, http.StatusOK)
	return node, err
}

// interruptRestartableAttempt requests an exact-Attempt stop through L1's
// durable client protocol. Upgrade drain integration is owned separately.
func (c *apiClients) interruptRestartableAttempt(ctx context.Context, nodeID, attemptID string, request l1.InterruptRestartableAttemptRequest) (l1.Job, error) {
	var job l1.Job
	path := "/v1/nodes/" + url.PathEscape(nodeID) + "/restartable-attempts/" + url.PathEscape(attemptID) + "/interrupt"
	err := c.l1.do(ctx, http.MethodPost, path, request, nil, &job, http.StatusOK)
	return job, err
}

func (c *apiClients) createService(ctx context.Context, spec contract.JobSpec) (l1.Job, error) {
	var job l1.Job
	_, err := c.l1.mutate(ctx, resendWithKey, http.MethodPost, "/v1/jobs", spec, &job, http.StatusCreated, http.StatusOK)
	return job, err
}

type mutationReceipt struct {
	Applied bool
	Replay  bool
}

func (c *apiClients) createComputer(ctx context.Context, request l1.CreateComputerRequest) (l1.Computer, mutationReceipt, error) {
	var computer l1.Computer
	headers, err := c.l1.mutate(ctx, resendKeepingReceipt, http.MethodPost, "/v1/computers", request, &computer,
		http.StatusCreated, http.StatusOK)
	return computer, mutationReceiptFromHeaders(headers), err
}

func (c *apiClients) listComputers(ctx context.Context, cursor string, limit int) (l1.ComputerList, error) {
	query := url.Values{"limit": []string{strconv.Itoa(limit)}}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	var result l1.ComputerList
	err := c.l1.do(ctx, http.MethodGet, "/v1/computers?"+query.Encode(), nil, nil, &result, http.StatusOK)
	return result, err
}

func (c *apiClients) getComputer(ctx context.Context, computerID string) (l1.Computer, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(computerID)
	err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &computer, http.StatusOK)
	return computer, err
}

func (c *apiClients) setComputerDesiredState(ctx context.Context, computerID string,
	request l1.ComputerDesiredStateRequest,
) (l1.Computer, mutationReceipt, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(computerID) + "/desired-state"
	headers, err := c.l1.mutate(ctx, readBackComputer(computerID), http.MethodPut, path, request, &computer, http.StatusAccepted)
	return computer, readBackReceipt(headers, computer, request.ComputerMutationPrecondition), err
}

func (c *apiClients) restartComputer(ctx context.Context, computerID string,
	request l1.ComputerRestartRequest,
) (l1.Computer, mutationReceipt, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(computerID) + "/restart"
	headers, err := c.l1.mutate(ctx, resendKeepingReceipt, http.MethodPost, path, request, &computer,
		http.StatusAccepted, http.StatusOK)
	return computer, mutationReceiptFromHeaders(headers), err
}

func (c *apiClients) removeComputer(ctx context.Context, computerID string,
	request l1.ComputerRemoveRequest,
) (l1.Computer, mutationReceipt, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(computerID) + "/remove"
	headers, err := c.l1.mutate(ctx, readBackComputer(computerID), http.MethodPost, path, request, &computer, http.StatusAccepted)
	return computer, readBackReceipt(headers, computer, request.ComputerMutationPrecondition), err
}

func (c *apiClients) reimageComputer(ctx context.Context, computerID string,
	request l1.ComputerReimageRequest,
) (l1.Computer, mutationReceipt, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(computerID) + "/reimage"
	headers, err := c.l1.mutate(ctx, resendKeepingReceipt, http.MethodPost, path, request, &computer,
		http.StatusAccepted, http.StatusOK)
	return computer, mutationReceiptFromHeaders(headers), err
}

func (c *apiClients) resetComputer(ctx context.Context, computerID string,
	request l1.ComputerStorageResetRequest,
) (l1.Computer, mutationReceipt, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(computerID) + "/storage-reset"
	headers, err := c.l1.mutate(ctx, resendKeepingReceipt, http.MethodPost, path, request, &computer,
		http.StatusAccepted, http.StatusOK)
	return computer, mutationReceiptFromHeaders(headers), err
}

func (c *apiClients) growComputer(ctx context.Context, computerID string,
	request l1.ComputerGrowRequest,
) (l1.Computer, mutationReceipt, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(computerID) + "/grow"
	headers, err := c.l1.mutate(ctx, resendKeepingReceipt, http.MethodPost, path, request, &computer,
		http.StatusAccepted, http.StatusOK)
	return computer, mutationReceiptFromHeaders(headers), err
}

func (c *apiClients) abortComputer(ctx context.Context, computerID string,
	request l1.ComputerReconfigurationAbortRequest,
) (l1.Computer, mutationReceipt, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(computerID) + "/reconfiguration-abort"
	headers, err := c.l1.mutate(ctx, resendKeepingReceipt, http.MethodPost, path, request, &computer,
		http.StatusAccepted, http.StatusOK)
	return computer, mutationReceiptFromHeaders(headers), err
}

// readBackComputer is the plan for an unkeyed Computer mutation.
func readBackComputer(computerID string) postChangeRecovery {
	return readBackWith("/v1/computers/"+url.PathEscape(computerID), "wefty services status "+computerID)
}

// readBackReceipt keeps L1's receipt. A read-back after a committed change
// can lack the receipt headers, so it applies L1's own rule: the change
// applied when it advanced the observed intent revision.
func readBackReceipt(headers http.Header, computer l1.Computer, request l1.ComputerMutationPrecondition) mutationReceipt {
	receipt := mutationReceiptFromHeaders(headers)
	if headers != nil && headers.Get("Mutation-Applied") == "" {
		receipt.Applied = computer.IntentRevision > request.IntentRevision
	}
	return receipt
}

func mutationReceiptFromHeaders(headers http.Header) mutationReceipt {
	return mutationReceipt{
		Applied: strings.EqualFold(headers.Get("Mutation-Applied"), "true"),
		Replay:  strings.EqualFold(headers.Get("Idempotent-Replay"), "true"),
	}
}

func (c *apiClients) listServices(ctx context.Context, cursor string, limit int) (l1.JobList, error) {
	query := url.Values{
		"class": []string{contract.JobClassService},
		"limit": []string{strconv.Itoa(limit)},
	}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	var result l1.JobList
	err := c.l1.do(ctx, http.MethodGet, "/v1/jobs?"+query.Encode(), nil, nil, &result, http.StatusOK)
	return result, err
}

func (c *apiClients) getService(ctx context.Context, jobID string) (l1.Job, error) {
	var job l1.Job
	path := "/v1/jobs/" + url.PathEscape(jobID) + "?class=" + contract.JobClassService
	err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &job, http.StatusOK)
	return job, err
}

func (c *apiClients) setServiceDesiredState(
	ctx context.Context,
	jobID string,
	desired contract.ServiceDesiredState,
) (l1.Job, error) {
	var job l1.Job
	path := "/v1/jobs/" + url.PathEscape(jobID) + "/desired-state?class=" + contract.JobClassService
	_, err := c.l1.mutate(ctx, readBackService(jobID), http.MethodPut, path, l1.ServiceDesiredStateRequest{DesiredState: desired}, &job, http.StatusAccepted)
	return job, err
}

func (c *apiClients) restartService(ctx context.Context, jobID, idempotencyKey string) (l1.Job, error) {
	return c.restartServiceRequest(ctx, jobID, l1.ServiceRestartRequest{IdempotencyKey: idempotencyKey})
}

func (c *apiClients) restartServiceRequest(ctx context.Context, jobID string, request l1.ServiceRestartRequest) (l1.Job, error) {
	var job l1.Job
	path := "/v1/jobs/" + url.PathEscape(jobID) + "/restart?class=" + contract.JobClassService
	recovery := resendWithKey
	if request.Upgrade != nil {
		// An upgrade restart can answer a no-op without recording its key
		// while the predecessor still runs, so a resend could restart for real.
		recovery = readBackService(jobID)
	}
	_, err := c.l1.mutate(ctx, recovery, http.MethodPost, path, request,
		&job, http.StatusAccepted, http.StatusOK)
	return job, err
}

func (c *apiClients) removeService(ctx context.Context, jobID string) (l1.Job, error) {
	var job l1.Job
	path := "/v1/jobs/" + url.PathEscape(jobID) + "/remove?class=" + contract.JobClassService
	_, err := c.l1.mutate(ctx, readBackService(jobID), http.MethodPost, path, nil, &job, http.StatusAccepted)
	return job, err
}

func (c *apiClients) forceForgetService(ctx context.Context, jobID string) (l1.Job, error) {
	var job l1.Job
	path := "/v1/jobs/" + url.PathEscape(jobID) + "/forget?class=" + contract.JobClassService
	_, err := c.l1.mutate(ctx, readBackService(jobID), http.MethodPost, path, l1.ForceForgetRequest{Force: true}, &job, http.StatusOK)
	return job, err
}

// readBackService is the plan for an unkeyed service mutation.
func readBackService(jobID string) postChangeRecovery {
	return readBackWith("/v1/jobs/"+url.PathEscape(jobID)+"?class="+contract.JobClassService, "wefty services status "+jobID)
}

func (c *apiClients) getServiceLogs(ctx context.Context, jobID, cursor string, limit int) (l1.LogPage, error) {
	query := url.Values{
		"class": []string{contract.JobClassService},
		"limit": []string{strconv.Itoa(limit)},
	}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	var page l1.LogPage
	path := "/v1/jobs/" + url.PathEscape(jobID) + "/logs?" + query.Encode()
	err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &page, http.StatusOK)
	return page, err
}

func (c *apiClients) getNode(ctx context.Context, nodeID string) (l1.Node, error) {
	var node l1.Node
	err := c.l1.do(ctx, http.MethodGet, "/v1/nodes/"+url.PathEscape(nodeID), nil, nil, &node, http.StatusOK)
	return node, err
}

func (c *apiClients) drainNode(ctx context.Context, nodeID string, observedRevision *int64, reason string) (l1.Node, error) {
	var revision int64
	if observedRevision == nil {
		current, err := c.getNode(ctx, nodeID)
		if err != nil {
			return l1.Node{}, err
		}
		revision = current.IntentRevision
	} else {
		revision = *observedRevision
	}
	var node l1.Node
	err := c.l1.do(ctx, http.MethodPost, "/v1/nodes/"+url.PathEscape(nodeID)+"/drain", l1.NodeIntentRequest{
		ClaimsEnabled: false, IntentRevision: revision, Reason: reason,
	}, nil, &node, http.StatusOK)
	return node, err
}

func (c *apiClients) submitRun(ctx context.Context, request l3.CreateRunRequest, idempotencyKey string, seatCredential ...string) (acceptedOutput, error) {
	var accepted acceptedOutput
	headers := http.Header{"Idempotency-Key": []string{idempotencyKey}}
	if request.SeatRun != nil && len(seatCredential) > 0 {
		headers.Set(contract.SeatCredentialHeader, seatCredential[0])
	}
	response, err := c.l3.doWithResponse(ctx, http.MethodPost, "/v1/runs", request, headers, &accepted.RunAccepted, http.StatusCreated, http.StatusOK)
	accepted.IdempotentReplay = response.Get("Idempotent-Replay") == "true"
	return accepted, err
}

func (c *apiClients) rerun(ctx context.Context, runID, idempotencyKey string) (acceptedOutput, error) {
	var accepted acceptedOutput
	headers := http.Header{"Idempotency-Key": []string{idempotencyKey}}
	path := "/v1/runs/" + url.PathEscape(runID) + "/rerun"
	response, err := c.l3.doWithResponse(ctx, http.MethodPost, path, nil, headers, &accepted.RunAccepted, http.StatusCreated, http.StatusOK)
	accepted.IdempotentReplay = response.Get("Idempotent-Replay") == "true"
	return accepted, err
}

func (c *apiClients) getRun(ctx context.Context, runID string) (contract.RunRecord, error) {
	var run contract.RunRecord
	path := "/v1/runs/" + url.PathEscape(runID)
	err := c.l3.do(ctx, http.MethodGet, path, nil, nil, &run, http.StatusOK)
	return run, err
}

func (c *apiClients) getRunExecution(ctx context.Context, runID string) (l3.RunExecution, error) {
	var execution l3.RunExecution
	path := "/v1/runs/" + url.PathEscape(runID) + "/execution"
	err := c.l3.do(ctx, http.MethodGet, path, nil, nil, &execution, http.StatusOK)
	return execution, err
}

func (c *apiClients) getRunLineage(ctx context.Context, runID string) (l3.RunLineage, error) {
	var lineage l3.RunLineage
	path := "/v1/runs/" + url.PathEscape(runID) + "/lineage"
	err := c.l3.do(ctx, http.MethodGet, path, nil, nil, &lineage, http.StatusOK)
	return lineage, err
}

func (c *apiClients) getRunLogs(ctx context.Context, runID, cursor string, limit int) (l1.LogPage, error) {
	query := url.Values{"limit": []string{strconv.Itoa(limit)}}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	var page l1.LogPage
	path := "/v1/runs/" + url.PathEscape(runID) + "/logs?" + query.Encode()
	err := c.l3.do(ctx, http.MethodGet, path, nil, nil, &page, http.StatusOK)
	return page, err
}

func (c *apiClients) getRunResult(ctx context.Context, runID string) (l3.RunResult, error) {
	var result l3.RunResult
	path := "/v1/runs/" + url.PathEscape(runID) + "/result"
	err := c.l3.do(ctx, http.MethodGet, path, nil, nil, &result, http.StatusOK)
	return result, err
}

func (c *apiClients) getComputerSubmission(ctx context.Context, computerID string) (l1.ComputerSubmissionState, error) {
	var state l1.ComputerSubmissionState
	path := "/v1/computers/" + url.PathEscape(computerID) + "/submission"
	err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &state, http.StatusOK)
	return state, err
}

func (c *apiClients) getComputerStorageAuthority(ctx context.Context, computerID string) (l1.Computer, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(computerID)
	err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &computer, http.StatusOK)
	return computer, err
}

func (c *apiClients) setComputerBackupCap(ctx context.Context, computerID string, request l1.ComputerBackupCapRequest) (l1.Computer, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(computerID) + "/backup-cap"
	_, err := c.l1.mutate(ctx, readBackComputer(computerID), http.MethodPut, path, request, &computer, http.StatusOK)
	return computer, err
}

// createComputerBackup also returns the Backup ID L1 names as the operation
// this key started, on a fresh call and on any replay.
func (c *apiClients) createComputerBackup(ctx context.Context, computerID string, request l1.ComputerBackupCreateRequest) (l1.Computer, string, bool, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(computerID) + "/backups"
	headers, err := c.l1.mutate(ctx, resendKeepingReceipt, http.MethodPost, path, request, &computer, http.StatusAccepted, http.StatusOK)
	return computer, headers.Get("Backup-Id"), responseWasIdempotentReplay(headers), err
}

func (c *apiClients) listComputerBackups(ctx context.Context, computerID string) (l1.BackupList, error) {
	return c.listComputerBackupsFor(ctx, computerID, "")
}

// listComputerBackupsFor additionally reads one Backup operation's own state
// when backupID is set.
func (c *apiClients) listComputerBackupsFor(ctx context.Context, computerID, backupID string) (l1.BackupList, error) {
	result := l1.BackupList{Backups: []l1.Backup{}}
	cursor := ""
	for {
		query := url.Values{}
		query.Set("cursor", cursor)
		if backupID != "" {
			query.Set("backup_id", backupID)
		}
		path := "/v1/computers/" + url.PathEscape(computerID) + "/backups?" + query.Encode()
		var page l1.BackupList
		if err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &page, http.StatusOK); err != nil {
			return l1.BackupList{}, err
		}
		result.Backups = append(result.Backups, page.Backups...)
		result.LastOperation = page.LastOperation
		result.Operation = page.Operation
		if page.NextCursor == "" {
			return result, nil
		}
		cursor = page.NextCursor
	}
}

func (c *apiClients) listComputerStorageProvenance(ctx context.Context, computerID string) (l1.ComputerStorageProvenance, error) {
	// Non-nil, so an empty walk prints [] rather than null.
	result := l1.ComputerStorageProvenance{Provenance: []l1.StorageProvenance{}}
	cursor := ""
	for {
		path := "/v1/computers/" + url.PathEscape(computerID) + "/storage-provenance?" + url.Values{"cursor": {cursor}}.Encode()
		var page l1.ComputerStorageProvenance
		if err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &page, http.StatusOK); err != nil {
			return l1.ComputerStorageProvenance{}, err
		}
		provenance := append(result.Provenance, page.Provenance...)
		result = page
		result.Provenance = provenance
		if page.NextCursor == "" {
			return result, nil
		}
		cursor = page.NextCursor
	}
}

func (c *apiClients) pruneComputerBackup(ctx context.Context, computerID, backupID string, request l1.ComputerBackupPruneRequest) (l1.Backup, bool, error) {
	var backup l1.Backup
	path := "/v1/computers/" + url.PathEscape(computerID) + "/backups/" + url.PathEscape(backupID) + "/prune"
	headers, err := c.l1.doWithResponse(ctx, http.MethodPost, path, request, nil, &backup, http.StatusAccepted, http.StatusOK)
	return backup, responseWasIdempotentReplay(headers), err
}

// restoreComputerBackup also returns the operation revision L1 names as the
// restore this key started, on a fresh call and on any replay; zero when L1
// named none.
func (c *apiClients) restoreComputerBackup(ctx context.Context, computerID, backupID string, request l1.ComputerRestoreRequest) (l1.Computer, int64, bool, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(computerID) + "/backups/" + url.PathEscape(backupID) + "/restore"
	headers, err := c.l1.mutate(ctx, resendKeepingReceipt, http.MethodPost, path, request, &computer, http.StatusAccepted, http.StatusOK)
	var operationRevision int64
	if parsed, parseErr := strconv.ParseInt(headers.Get("Restore-Operation-Revision"), 10, 64); parseErr == nil && parsed > 0 {
		operationRevision = parsed
	}
	return computer, operationRevision, responseWasIdempotentReplay(headers), err
}

// getComputerRestoreOperation reads the Computer together with one restore's
// own state.
func (c *apiClients) getComputerRestoreOperation(ctx context.Context, computerID string, operationRevision int64) (l1.Computer, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(computerID) + "?restore_operation_revision=" + strconv.FormatInt(operationRevision, 10)
	err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &computer, http.StatusOK)
	return computer, err
}

// cloneComputerOperation names the clone an idempotency key started: the
// destination Computer it created and that operation's revision.
type cloneComputerOperation struct {
	computerID        string
	operationRevision int64
}

// cloneComputerBackup also returns the clone L1 names as the operation this
// key started, on a fresh call and on any replay; zero when L1 named none.
func (c *apiClients) cloneComputerBackup(ctx context.Context, sourceComputerID, backupID string, request l1.ComputerCloneRequest) (l1.Computer, cloneComputerOperation, bool, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(sourceComputerID) + "/backups/" + url.PathEscape(backupID) + "/clone"
	headers, err := c.l1.mutate(ctx, resendKeepingReceipt, http.MethodPost, path, request, &computer, http.StatusAccepted, http.StatusOK)
	var operation cloneComputerOperation
	if parsed, parseErr := strconv.ParseInt(headers.Get("Clone-Operation-Revision"), 10, 64); parseErr == nil && parsed > 0 {
		if computerID := strings.TrimSpace(headers.Get("Clone-Computer-Id")); computerID != "" {
			operation = cloneComputerOperation{computerID: computerID, operationRevision: parsed}
		}
	}
	return computer, operation, responseWasIdempotentReplay(headers), err
}

// getComputerCloneOperation reads the destination Computer together with one
// clone's own state.
func (c *apiClients) getComputerCloneOperation(ctx context.Context, computerID string, operationRevision int64) (l1.Computer, error) {
	var computer l1.Computer
	path := "/v1/computers/" + url.PathEscape(computerID) + "?clone_operation_revision=" + strconv.FormatInt(operationRevision, 10)
	err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &computer, http.StatusOK)
	return computer, err
}

func (c *apiClients) exportComputerBackup(ctx context.Context, computerID, backupID string, request l1.ComputerCustodyExportRequest) (l1.ComputerCustodyExport, bool, error) {
	var export l1.ComputerCustodyExport
	path := "/v1/computers/" + url.PathEscape(computerID) + "/backups/" + url.PathEscape(backupID) + "/export"
	headers, err := c.l1.doWithResponse(ctx, http.MethodPost, path, request, nil, &export, http.StatusAccepted, http.StatusOK)
	return export, responseWasIdempotentReplay(headers), err
}

// Accept the prior bare-array response for one release so observing an applied
// export remains safe while operators upgrade the CLI and L1 independently.
type custodyExportPage struct{ l1.ComputerCustodyExportList }

func (p *custodyExportPage) UnmarshalJSON(data []byte) error {
	data = bytes.TrimSpace(data)
	if len(data) > 0 && data[0] == '[' {
		p.ComputerCustodyExportList = l1.ComputerCustodyExportList{}
		return json.Unmarshal(data, &p.Exports)
	}
	return json.Unmarshal(data, &p.ComputerCustodyExportList)
}

func (c *apiClients) listComputerCustodyExports(ctx context.Context, computerID string) ([]l1.ComputerCustodyExport, error) {
	exports := []l1.ComputerCustodyExport{}
	cursor := ""
	for {
		var page custodyExportPage
		path := "/v1/computers/" + url.PathEscape(computerID) + "/custody-exports?limit=" + strconv.Itoa(l1.MaxComputerListingPageLimit) + "&cursor=" + url.QueryEscape(cursor)
		if err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &page, http.StatusOK); err != nil {
			return nil, err
		}
		exports = append(exports, page.Exports...)
		if page.NextCursor == "" {
			return exports, nil
		}
		cursor = page.NextCursor
	}
}

func (c *apiClients) attestComputerCustodyDeleted(ctx context.Context, exportID string, request l1.ComputerCustodyAttestationRequest) (l1.ComputerCustodyExport, bool, error) {
	var export l1.ComputerCustodyExport
	path := "/v1/custody-exports/" + url.PathEscape(exportID) + "/attest-deleted"
	headers, err := c.l1.mutate(ctx, resendKeepingReceipt, http.MethodPost, path, request, &export, http.StatusOK)
	return export, responseWasIdempotentReplay(headers), err
}

func (c *apiClients) importComputerCustody(ctx context.Context, exportID string, request l1.ComputerCustodyImportRequest) (l1.ComputerCustodyImport, bool, error) {
	var imported l1.ComputerCustodyImport
	path := "/v1/custody-exports/" + url.PathEscape(exportID) + "/import"
	headers, err := c.l1.doWithResponse(ctx, http.MethodPost, path, request, nil, &imported, http.StatusAccepted, http.StatusOK)
	return imported, responseWasIdempotentReplay(headers), err
}

func (c *apiClients) getComputerCustodyImport(ctx context.Context, importID string) (l1.ComputerCustodyImportObservation, error) {
	var observation l1.ComputerCustodyImportObservation
	path := "/v1/custody-imports/" + url.PathEscape(importID)
	err := c.l1.do(ctx, http.MethodGet, path, nil, nil, &observation, http.StatusOK)
	return observation, err
}

func responseWasIdempotentReplay(headers http.Header) bool {
	return strings.EqualFold(headers.Get("Idempotent-Replay"), "true")
}

func (c *apiClients) mutateComputerSubmission(ctx context.Context, computerID string, request l1.ComputerSubmissionRequest) (l1.ComputerSubmissionMutationResult, bool, error) {
	var result l1.ComputerSubmissionMutationResult
	path := "/v1/computers/" + url.PathEscape(computerID) + "/submission"
	headers, err := c.l1.doWithResponse(ctx, http.MethodPut, path, request, nil, &result, http.StatusOK)
	return result, err == nil && headers.Get("Idempotent-Replay") == "true", err
}

func (c *apiClients) listRuns(ctx context.Context, status string, limit int) (l3.RunListPage, error) {
	return c.listRunsPage(ctx, status, limit, "", false)
}

func (c *apiClients) listRunsPage(ctx context.Context, status string, limit int, cursor string, mine bool) (l3.RunListPage, error) {
	query := url.Values{"limit": []string{strconv.Itoa(limit)}}
	if status != "" {
		query.Set("status", status)
	}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	if mine {
		query.Set("submitter", "me")
	}
	var page l3.RunListPage
	err := c.l3.do(ctx, http.MethodGet, "/v1/runs?"+query.Encode(), nil, nil, &page, http.StatusOK)
	return page, err
}

func (c *apiClients) listRunsByOrigin(ctx context.Context, origin, cursor string, limit int, includeDescendants bool) (l3.ComputerRunPage, error) {
	query := url.Values{
		"origin":              []string{origin},
		"include_descendants": []string{strconv.FormatBool(includeDescendants)},
		"limit":               []string{strconv.Itoa(limit)},
	}
	if cursor != "" {
		query.Set("cursor", cursor)
	}
	var page l3.ComputerRunPage
	err := c.l3.do(ctx, http.MethodGet, "/v1/runs?"+query.Encode(), nil, nil, &page, http.StatusOK)
	return page, err
}

// clientRetryKey marks a context whose GET requests are watched by a wait or
// follow loop that already retries retryable answers at its own interval
// (#763). Stacking the one-shot quiet retry's backoff (#773) on top of that
// loop would double its cadence, so the caller marks the loop's reads out.
type clientRetryKey struct{}

// withoutClientRetry marks a caller-watched context this way.
func withoutClientRetry(ctx context.Context) context.Context {
	return context.WithValue(ctx, clientRetryKey{}, true)
}

func clientRetrySuppressed(ctx context.Context) bool {
	value, _ := ctx.Value(clientRetryKey{}).(bool)
	return value
}

// readRetryAttempts is how many quiet retries a one-shot GET read may make
// after a retryable answer (#773). Bounded and short: transient overload —
// such as a read snapshot that expired while its node was busy — is not a
// verdict a one-shot reader should act on, but a read must stay a read,
// inside about a second all in.
const readRetryAttempts = 3

// readRetryBase gaps the first quiet retry; each later one doubles it, so the
// schedule is 100, 200 and then 400 ms before jitter.
const readRetryBase = 100 * time.Millisecond

// readRetryBackoff spaces the quiet retries, short and jittered so a fleet
// of simultaneous readers does not re-align on the same gap.
func readRetryBackoff(attempt int) time.Duration {
	gap := readRetryBase << attempt
	return gap + time.Duration(rand.Int64N(int64(gap/4)))
}

// readRetryWait spaces one quiet retry, honouring the reader's context during
// the gap. A package variable so the round-zero checks can decide the gap's
// end deterministically instead of racing a real sleep.
var readRetryWait = waitForContext

func (c *apiClient) do(ctx context.Context, method, path string, body any, headers http.Header, target any, success ...int) error {
	_, err := c.doWithResponse(ctx, method, path, body, headers, target, success...)
	// A one-shot GET read quietly retries a retryable `unavailable` answer
	// (#773), so transient overload is invisible to a command that has no
	// other reading to do. The last answer, refused or not, is reported
	// exactly as a single try would be. A caller's cancellation ends even
	// the backoff, mutations keep their exact-once semantics, and a wait or
	// follow loop that already retries such answers (#763) suppresses this
	// one entirely. Transport failures are never retried: they are
	// reachability advice, not load.
	for attempt := 0; method == http.MethodGet && !clientRetrySuppressed(ctx) &&
		attempt < readRetryAttempts && isRetryableL1Answer(err) && ctx.Err() == nil; attempt++ {
		if wait := readRetryWait(ctx, readRetryBackoff(attempt)); wait != nil {
			// A cancellation is the reader leaving: report it at once. A
			// deadline passing during the gap is the congestion the read was
			// already answering (#773): the last answer is the one a single
			// try would have reported, not a bare deadline error.
			if errors.Is(wait, context.Canceled) {
				return wait
			}
			return err
		}
		if _, err = c.doWithResponse(ctx, method, path, body, headers, target, success...); !isRetryableL1Answer(err) {
			return err
		}
	}
	return err
}

// resendOnBareSnapshotExpiry is an opt-in for server-replayed mutations. A
// bare expiry can precede or follow a commit; these callers can resend the
// identical request once and accept L1's current replay. Transport failures
// and post-change envelopes are not handled here.
func (c *apiClient) resendOnBareSnapshotExpiry(ctx context.Context, method, path string, body any, headers http.Header, target any, success ...int) (http.Header, error) {
	responseHeaders, err := c.doWithResponse(ctx, method, path, body, headers, target, success...)
	var response *apiResponseError
	if c.name != "L1" || method == http.MethodGet || !isRetryableL1Answer(err) ||
		!errors.As(err, &response) || ctx.Err() != nil {
		return responseHeaders, err
	}
	reason, _ := response.APIError.Details["reason"].(string)
	if reason != "read_snapshot_expired" && reason != "read_snapshot_admission_expired" {
		return responseHeaders, err
	}
	if wait := readRetryWait(ctx, readRetryBackoff(0)); wait != nil {
		if errors.Is(wait, context.Canceled) {
			return responseHeaders, wait
		}
		return responseHeaders, err
	}
	return c.doWithResponse(ctx, method, path, body, headers, target, success...)
}

// postChangeRecovery is one L1 mutation's explicit plan for an answer that
// says the change committed but its post-change read expired (#1511): 503
// `unavailable`, retryable, details.reason=read_snapshot_post_change_failed
// and mutation_applied=true. Each mutation in this file names its plan.
type postChangeRecovery struct {
	// resend repeats the identical request once. Only a request whose body
	// carries its idempotency or dispatch key may: L1 resolves that replay
	// before any precondition and answers with the committed object. A run
	// cancel carries no key but is idempotent by state: L3 and L1 answer a
	// repeat with the first committed outcome.
	resend bool
	// keepReceipt marks a resend whose command reports L1's receipt. L1 wrote
	// that receipt before the read expired, so the first answer says what this
	// command did; the resend only replays it. Without that receipt the plan
	// falls back to the plain "applied" answer.
	keepReceipt bool
	// readBack is the GET path that observes the committed resource. A
	// request without a key is never repeated; it is read back instead.
	readBack string
	// hint tells the person how to read the result again when neither works.
	hint string
}

const sameKeyHint = "run the same command again with the same idempotency key to read it"

// resendWithKey is the plan for a keyed mutation whose command reports no receipt.
var resendWithKey = postChangeRecovery{resend: true, hint: sameKeyHint}

// resendKeepingReceipt is the plan for a keyed Computer mutation whose
// command reports L1's receipt.
var resendKeepingReceipt = postChangeRecovery{resend: true, keepReceipt: true, hint: sameKeyHint}

// resendRunCancel is the plan for every run cancel (#1558, #1560).
func resendRunCancel(runID string) postChangeRecovery {
	return postChangeRecovery{resend: true, hint: "run `wefty cancel " + runID + "` again to read it"}
}

// readBackWith is the plan for an unkeyed mutation with a matching GET.
func readBackWith(path, command string) postChangeRecovery {
	return postChangeRecovery{readBack: path, hint: "run `" + command + "` to read it again"}
}

// committedReadUnavailable returns L1's answer when it reports a committed
// change whose post-change read was unavailable, and nil otherwise.
func committedReadUnavailable(err error) *apiResponseError {
	var response *apiResponseError
	if !errors.As(err, &response) || !isRetryableL1Answer(err) {
		return nil
	}
	if applied, _ := response.APIError.Details["mutation_applied"].(bool); !applied ||
		response.APIError.Details["reason"] != "read_snapshot_post_change_failed" {
		return nil
	}
	return response
}

// mutate sends one L1 mutation exactly once. If L1 committed it but could not
// read it back, mutate takes the mutation's one bounded recovery step, which
// fills target as a plain success would. When that step fails too, the
// answer stays exit 13 and says plainly that the change was applied. A
// caller's cancellation ends everything, and a transport failure is never
// retried.
func (c *apiClient) mutate(ctx context.Context, recovery postChangeRecovery, method, path string, body any, target any, success ...int) (http.Header, error) {
	headers, err := c.doWithResponse(ctx, method, path, body, nil, target, success...)
	committed := committedReadUnavailable(err)
	if committed == nil {
		return headers, err
	}
	var recoveryErr error
	switch {
	case recovery.resend && (!recovery.keepReceipt || headers.Get("Mutation-Applied") != ""):
		if recoveryErr = readRetryWait(ctx, readRetryBackoff(0)); recoveryErr == nil {
			var resent http.Header
			if resent, recoveryErr = c.doWithResponse(ctx, method, path, body, nil, target, success...); recoveryErr == nil {
				if recovery.keepReceipt {
					return keepFirstReceipt(headers, resent), nil
				}
				return resent, nil
			}
		}
	case recovery.readBack != "":
		// The mutation's own headers keep its receipt; the GET has the quiet
		// one-shot read retry (#773).
		if recoveryErr = c.do(ctx, http.MethodGet, recovery.readBack, nil, nil, target, http.StatusOK); recoveryErr == nil {
			return headers, nil
		}
	}
	if errors.Is(recoveryErr, context.Canceled) {
		return headers, recoveryErr
	}
	applied := *committed
	applied.APIError.Message += "; the change was applied, but reading it back was unavailable; " + recovery.hint
	return headers, &applied
}

// keepFirstReceipt returns the resend's headers, which name the replayed
// operation, with the first answer's receipt: that receipt is what this
// command did. The resend is only a replay of it.
func keepFirstReceipt(first, resent http.Header) http.Header {
	merged := resent.Clone()
	if merged == nil {
		merged = http.Header{}
	}
	merged.Set("Mutation-Applied", first.Get("Mutation-Applied"))
	merged.Del("Idempotent-Replay")
	if replay := first.Get("Idempotent-Replay"); replay != "" {
		merged.Set("Idempotent-Replay", replay)
	}
	return merged
}

func (c *apiClient) doWithResponse(ctx context.Context, method, path string, body any, headers http.Header, target any, success ...int) (http.Header, error) {
	if c.client == nil {
		return nil, usageError(fmt.Sprintf("this command requires --%s, which is not configured", c.flag))
	}
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("encode %s request: %w", c.name, err)
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, "http://wefty.invalid"+path, reader)
	if err != nil {
		return nil, fmt.Errorf("create %s request: %w", c.name, err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	for name, values := range headers {
		request.Header[name] = append([]string(nil), values...)
	}
	response, err := c.client.Do(request)
	if err != nil {
		var sandbox *networkSandboxError
		if errors.As(err, &sandbox) {
			return nil, classifyFailedExchange(ctx, httpexchange.Request, sandbox)
		}
		return nil, classifyFailedExchange(ctx, httpexchange.Request,
			markTransientTransport(ctx, fmt.Errorf("call %s at %s: %w (%s)", c.name, c.address, err, c.addressHint())))
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(io.LimitReader(response.Body, 16<<20))
	if err != nil {
		return nil, classifyFailedExchange(ctx, httpexchange.Body, markTransientTransport(ctx, fmt.Errorf("read %s response: %w", c.name, err)))
	}
	for _, status := range success {
		if response.StatusCode == status {
			if target == nil || len(responseBody) == 0 {
				return response.Header.Clone(), nil
			}
			if err := json.Unmarshal(responseBody, target); err != nil {
				return nil, classifyFailedExchange(ctx, httpexchange.Decode, fmt.Errorf("decode %s response: %w", c.name, err))
			}
			return response.Header.Clone(), nil
		}
	}
	var responseError contract.ErrorResponse
	if err := json.Unmarshal(responseBody, &responseError); err == nil && responseError.Error.Code != "" {
		return response.Header.Clone(), &apiResponseError{Service: c.name, StatusCode: response.StatusCode, APIError: responseError.Error}
	}
	failure := fmt.Errorf("%s returned HTTP %d", c.name, response.StatusCode)
	if response.StatusCode >= 500 && response.StatusCode < 600 {
		var failure error = &bareStatusError{status: response.StatusCode, message: httpexchange.ResponseMessage(c.name, response.StatusCode, responseBody)}
		if response.StatusCode == http.StatusBadGateway || response.StatusCode == http.StatusServiceUnavailable {
			failure = &transientExchangeError{cause: failure}
		}
		return response.Header.Clone(), classifyFailedExchange(ctx, httpexchange.BareStatus, failure)
	}
	return response.Header.Clone(), failure
}
