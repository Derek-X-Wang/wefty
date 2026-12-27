package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"path"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/Derek-X-Wang/wefty/agent/managedroot"
	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1"
	"github.com/Derek-X-Wang/wefty/l3"
)

// writeRunSteps prints the run's step intervals and how long each took. A step
// still running shows its name and no duration, because the time so far is not
// the time it took and printing one as the other would be a different claim.
func writeRunSteps(writer io.Writer, steps l3.RunSteps) error {
	if len(steps.Steps) == 0 {
		return nil
	}
	if _, err := fmt.Fprintf(writer, "\nsteps: %s\n", currentStepLine(steps)); err != nil {
		return err
	}
	table := tabwriter.NewWriter(writer, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "STEP\tSTARTED\tDURATION"); err != nil {
		return err
	}
	for _, step := range steps.Steps {
		// An open interval on a terminal run is a step whose end never
		// arrived. Its duration is unknown, and calling it "running" would
		// claim something about a run that has stopped.
		duration := "incomplete"
		switch {
		case step.Seconds != nil:
			duration = fmt.Sprintf("%.1fs", *step.Seconds)
		case step.Open && steps.Current != "":
			duration = "running"
		}
		if _, err := fmt.Fprintf(table, "%s\t%s\t%s\n",
			step.Name, step.StartedAt.Format(time.RFC3339), duration); err != nil {
			return err
		}
	}
	return table.Flush()
}

func currentStepLine(steps l3.RunSteps) string {
	if steps.Current == "" {
		return "no step is open"
	}
	return "currently in " + steps.Current
}

func writeJSON(writer io.Writer, value any) error {
	encoder := json.NewEncoder(writer)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

func writeJSONLine(writer io.Writer, value any) error {
	return json.NewEncoder(writer).Encode(value)
}

// acceptedOutput is the submit/rerun --json shape: the ledger's acceptance,
// its replay signal, and any routing warnings.
type acceptedOutput struct {
	l3.RunAccepted
	IdempotentReplay bool     `json:"idempotent_replay"`
	Warnings         []string `json:"warnings,omitempty"`
}

func writeAccepted(writer io.Writer, accepted acceptedOutput, warnings []string, jsonOutput bool) error {
	accepted.Warnings = warnings
	if jsonOutput {
		return writeJSON(writer, accepted)
	}
	table := tabwriter.NewWriter(writer, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "RUN ID\tSTATUS URL\tLOGS URL\tRESULT"); err != nil {
		return err
	}
	result := "created"
	if accepted.IdempotentReplay {
		result = "replayed"
	}
	if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\n", accepted.RunID, accepted.StatusURL, accepted.LogsURL, result); err != nil {
		return err
	}
	return table.Flush()
}

func writeNodesTable(writer io.Writer, nodes []l1.Node) error {
	table := tabwriter.NewWriter(writer, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "NODE ID\tREACHABILITY\tWITHDRAWN CAPABILITIES\tWITHDRAWAL REASON\tCLAIMS ENABLED (ELIGIBILITY)\tONE-SHOT SLOTS\tSERVICE SLOTS\tOVERCOMMITTED\tINTENT REVISION\tINTENT REASON\tINTENT ACTOR\tOS/ARCH\tAGENT VERSION\tTAGS\tLAST HEARTBEAT\tACTIVE ATTEMPTS\tLAST CONDITION\tALLOWED ACTIONS"); err != nil {
		return err
	}
	for _, node := range nodes {
		if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%t\t%d/%d\t%d/%d\t%t\t%d\t%s\t%s\t%s/%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			node.NodeID, node.State, withdrawnCapabilities(node), withdrawalReason(node), node.ClaimsEnabled,
			node.OneshotOccupancy, node.MaxOneshotSlots, node.ServiceOccupancy, node.MaxServiceSlots,
			node.Overcommitted, node.IntentRevision, node.IntentReason, node.IntentActor,
			node.OS, node.Architecture, node.AgentVersion,
			strings.Join(node.AuthoritativeTags, ","), node.LastHeartbeatAt.Format("2006-01-02T15:04:05Z07:00"), nodeAttemptFacts(node), nodeConditionFact(node), nodeActionFacts(node)); err != nil {
			return err
		}
	}
	return table.Flush()
}

func nodeAttemptFacts(node l1.Node) string {
	attempts := make([]string, 0, len(node.ActiveAttempts))
	for _, attempt := range node.ActiveAttempts {
		attempts = append(attempts, attempt.JobID+"/"+attempt.AttemptID+":"+string(attempt.State))
	}
	if len(attempts) == 0 {
		return "none"
	}
	return strings.Join(attempts, ",")
}

func nodeConditionFact(node l1.Node) string {
	if node.LastCondition == nil {
		return "none"
	}
	data, _ := json.Marshal(node.LastCondition)
	return string(data)
}

func nodeActionFacts(node l1.Node) string {
	if len(node.AllowedActions) == 0 {
		return "none"
	}
	data, _ := json.Marshal(node.AllowedActions)
	return string(data)
}

// withdrawnCapabilities and withdrawalReason put a node's own account of what
// it can no longer run next to the reachability it still advertises. Without
// them the fleet view showed a node as alive with claims enabled and a booked
// service slot while it had quietly dropped kind:oci and could run nothing
// (wefty #548). Both facts were already in the projection; only the table
// hid them.
func withdrawnCapabilities(node l1.Node) string {
	if len(node.MissingCapabilities) == 0 {
		return "none"
	}
	return strings.Join(node.MissingCapabilities, ",")
}

func withdrawalReason(node l1.Node) string {
	if node.CapabilityReasonCode == "" {
		return "none"
	}
	return string(node.CapabilityReasonCode)
}

func writeLogEvents(stdout, stderr io.Writer, events []contract.LogEvent) error {
	for _, event := range events {
		writer := stdout
		if event.Stream == contract.LogStderr {
			writer = stderr
		}
		if _, err := writer.Write(event.Bytes); err != nil {
			return err
		}
	}
	return nil
}

// writeLogTruncationNotice tells a human reader that L1 log retention deleted
// earlier history, so a trimmed job never reads as a quiet one. It goes to
// stderr, keeping stdout exactly the job's own output.
func writeLogTruncationNotice(w io.Writer, truncation *l1.LogTruncation) error {
	if truncation == nil {
		return nil
	}
	bound := string(truncation.BoundKind)
	switch truncation.BoundKind {
	case l1.LogRetentionBytes:
		bound = "per-job size cap"
	case l1.LogRetentionAge:
		bound = "age limit"
	case l1.LogRetentionTotal:
		bound = "cluster-wide log ceiling"
	}
	retained := "no events retained"
	if truncation.EarliestRetainedAt != nil {
		retained = "earliest retained event " + truncation.EarliestRetainedAt.UTC().Format(time.RFC3339Nano)
	}
	_, err := fmt.Fprintf(w, "wefty: logs trimmed by L1 retention: %d earlier events (%d bytes) deleted, last by the %s; %s\n",
		truncation.EvictedEventCount, truncation.EvictedByteCount, bound, retained)
	return err
}

// truncationAnnouncer prints the retention notice once, and again whenever
// L1 reports more history trimmed, for a reader that stays on the logs.
type truncationAnnouncer struct {
	announced bool
	events    int64
}

func (announcer *truncationAnnouncer) announce(w io.Writer, truncation *l1.LogTruncation) error {
	if truncation == nil || (announcer.announced && truncation.EvictedEventCount <= announcer.events) {
		return nil
	}
	announcer.announced = true
	announcer.events = truncation.EvictedEventCount
	return writeLogTruncationNotice(w, truncation)
}

type serviceOutput struct {
	l1.Job
	Status                 string                       `json:"status"`
	DesiredState           contract.ServiceDesiredState `json:"desired_state"`
	BoundNodeID            string                       `json:"bound_node_id,omitempty"`
	Ready                  *bool                        `json:"ready"`
	ManagedDataPath        *string                      `json:"managed_data_path"`
	WorkingDirectory       *string                      `json:"working_directory"`
	WorkingDirectoryPolicy string                       `json:"working_directory_policy"`
	NetworkURL             string                       `json:"network_url,omitempty"`
}

type serviceListOutput struct {
	Jobs       []serviceOutput `json:"jobs"`
	NextCursor string          `json:"next_cursor,omitempty"`
}

func newServiceOutput(job l1.Job) serviceOutput {
	if job.ServiceJob == nil {
		job.ServiceJob = &l1.ServiceJob{}
	}
	desired := job.DesiredState
	boundNodeID := job.BoundNodeID
	if job.Removal != nil {
		desired = job.Removal.RemovalDesiredState
		boundNodeID = job.Removal.RemovalBoundNodeID
	}
	var managedDataPath *string
	if boundNodeID != "" {
		value := path.Join(
			"<managed-root>", "agent", "nodes", managedroot.EncodeID(boundNodeID),
			"services", managedroot.EncodeID(job.JobID), "data",
		)
		managedDataPath = &value
	}
	var workingDirectory *string
	workingDirectoryPolicy := "external; never deleted"
	if job.Spec.Execution.WorkingDirectory != "" {
		value := job.Spec.Execution.WorkingDirectory
		workingDirectory = &value
	} else if job.Spec.Execution.OCI != nil {
		workingDirectory = job.Spec.Execution.OCI.WorkingDirectory
		workingDirectoryPolicy = "container path; image default when absent"
	}
	return serviceOutput{
		Job: job, Status: serviceDisplayStatus(job), DesiredState: desired,
		BoundNodeID: boundNodeID, Ready: job.Ready,
		ManagedDataPath: managedDataPath, WorkingDirectory: workingDirectory,
		WorkingDirectoryPolicy: workingDirectoryPolicy,
	}
}

func serviceDisplayStatus(job l1.Job) string {
	switch job.State {
	case contract.JobRemovedVerified:
		return "removed (agent-confirmed)"
	case contract.JobForgottenCleanupUnverified:
		return "forgotten (cleanup unverified)"
	default:
		if job.Status != "" {
			return job.Status
		}
		return string(job.State)
	}
}

func writeServiceResult(writer io.Writer, job l1.Job, jsonOutput bool) error {
	service := newServiceOutput(job)
	return writeServiceOutput(writer, service, jsonOutput)
}

func writeServiceResultWithWorkingDirectory(
	writer io.Writer,
	job l1.Job,
	workingDirectory string,
	jsonOutput bool,
) error {
	service := newServiceOutput(job)
	if workingDirectory != "" {
		service.WorkingDirectory = &workingDirectory
	}
	return writeServiceOutput(writer, service, jsonOutput)
}

func writeServiceOutput(writer io.Writer, service serviceOutput, jsonOutput bool) error {
	if jsonOutput {
		return writeJSON(writer, service)
	}
	return writeServicesTable(writer, []serviceOutput{service})
}

func writeServiceList(writer io.Writer, page l1.JobList, jsonOutput bool) error {
	services := make([]serviceOutput, 0, len(page.Jobs))
	for _, job := range page.Jobs {
		services = append(services, newServiceOutput(job))
	}
	if jsonOutput {
		return writeJSON(writer, serviceListOutput{Jobs: services, NextCursor: page.NextCursor})
	}
	if err := writeServicesTable(writer, services); err != nil {
		return err
	}
	if page.NextCursor != "" {
		_, err := fmt.Fprintf(writer, "NEXT CURSOR\t%s\n", page.NextCursor)
		return err
	}
	return nil
}

func writeServicesTable(writer io.Writer, services []serviceOutput) error {
	table := tabwriter.NewWriter(writer, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "KIND\tCOMPUTER ID\tJOB ID\tSTATE\tSTATUS\tDESIRED\tBOUND NODE\tNODE STATE\tATTEMPT\tHOLDS SLOT\tREADY\tPORT\tRESTART STREAK\tNEXT RESTART\tRESTART SUPPRESSED\tPOLICY STOP\tLAST FAILURE\tCREATED\tUPDATED\tMANAGED DATA\tWORKING DIRECTORY\tLAST CONDITION\tALLOWED ACTIONS"); err != nil {
		return err
	}
	for _, service := range services {
		kind := "service"
		if service.ComputerID != "" {
			kind = "Computer"
		}
		if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%t\t%s\t%s\t%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			kind,
			valueOrNA(service.ComputerID),
			service.JobID,
			service.State,
			service.Status,
			service.DesiredState,
			valueOrNA(service.BoundNodeID),
			valueOrNA(string(service.NodeState)),
			valueOrNA(service.CurrentAttemptID),
			service.SlotHeld,
			boolOrNA(service.Ready),
			intOrNA(service.PublishedPort),
			service.RestartStreak,
			timeOrNA(service.NextRestartAt),
			valueOrNA(service.RestartSuppressed),
			jsonValueOrNA(service.PolicyStop),
			jsonOrNA(service.LastFailure),
			service.CreatedAt.Format(time.RFC3339),
			service.UpdatedAt.Format(time.RFC3339),
			pointerOrNA(service.ManagedDataPath, " (deleted by remove)"),
			pointerOrNA(service.WorkingDirectory, " (external; never deleted)"),
			serviceConditionText(service.Job),
			serviceActionsText(service.Job),
		); err != nil {
			return err
		}
	}
	return table.Flush()
}

func writeServiceLogEvents(stdout, stderr io.Writer, events []contract.LogEvent, lastAttemptID *string) error {
	for _, event := range events {
		if event.AttemptID != *lastAttemptID {
			if _, err := fmt.Fprintf(stdout, "--- attempt %s ---\n", event.AttemptID); err != nil {
				return err
			}
			*lastAttemptID = event.AttemptID
		}
		writer := stdout
		if event.Stream == contract.LogStderr {
			writer = stderr
		}
		if _, err := writer.Write(event.Bytes); err != nil {
			return err
		}
	}
	return nil
}

func valueOrNA(value string) string {
	if value == "" {
		return "N/A"
	}
	return value
}

func boolOrNA(value *bool) string {
	if value == nil {
		return "N/A"
	}
	return fmt.Sprint(*value)
}

func intOrNA(value *int) string {
	if value == nil {
		return "N/A"
	}
	return fmt.Sprint(*value)
}

func timeOrNA(value *time.Time) string {
	if value == nil {
		return "N/A"
	}
	return value.Format(time.RFC3339)
}

func jsonOrNA(value json.RawMessage) string {
	if len(value) == 0 {
		return "N/A"
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, value); err != nil {
		return string(value)
	}
	return compact.String()
}

func pointerOrNA(value *string, suffix string) string {
	if value == nil || *value == "" {
		return "N/A"
	}
	return *value + suffix
}

// humanRunStatus keeps cancellation visible without changing the ledger state.
// Pending, refused and legacy delivery records do not prove settlement. A
// live Run names its recorded cancellation (#1678): the plain state alone
// read as if the cancel had done nothing.
func humanRunStatus(status contract.RunState, cancelStatus string) string {
	live := status != contract.RunFailed && status != contract.RunSucceeded
	switch {
	case status == contract.RunFailed && cancelStatus == "settled":
		return "failed (cancelled)"
	case live && cancelStatus == "refused":
		return string(status) + " (cancel refused)"
	case live && cancelStatus != "":
		return string(status) + " (cancelling)"
	}
	return string(status)
}

func writeRunInspection(writer io.Writer, inspection runInspection) error {
	if facts := inspection.Restart; facts != nil {
		pending := "no"
		if facts.Pending {
			pending = "yes"
		}
		if _, err := fmt.Fprintf(writer, "restartable: yes; restarts: %d/%d; restart pending: %s", facts.Count, facts.Limit, pending); err != nil {
			return err
		}
		if facts.LastReason != nil {
			if _, err := fmt.Fprintf(writer, "; last reason: %s", *facts.LastReason); err != nil {
				return err
			}
		}
		if _, err := fmt.Fprintln(writer); err != nil {
			return err
		}
	}

	table := tabwriter.NewWriter(writer, 0, 4, 2, ' ', 0)
	// Dispatch authority is shown because it is the one column that says
	// whether the workload held a credential, and "-" keeps the ordinary run
	// quiet while the declaring run stands out.
	if _, err := fmt.Fprintln(table, "RUN ID\tPARENT\tSTATUS\tDISPATCH AUTHORITY\tENVELOPES\tGATES"); err != nil {
		return err
	}
	for _, run := range inspection.Runs {
		authority := "-"
		if run.DispatchAuthority {
			authority = "yes"
		}
		if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%d\t%d\n", run.RunID, run.ParentRunID, humanRunStatus(run.Status, run.CancelStatus), authority, len(run.Envelopes), len(run.Gates)); err != nil {
			return err
		}
	}
	if err := table.Flush(); err != nil {
		return err
	}
	for _, run := range inspection.Runs {
		if hold := run.DispatchHold; hold != nil {
			if _, err := fmt.Fprintf(writer, "dispatch hold: %s: %s since %s; next probe %s\n", run.RunID, hold.Reason, hold.Since.Format(time.RFC3339), hold.NextProbeAt.Format(time.RFC3339)); err != nil {
				return err
			}
		}
	}
	// Why a run failed is the first thing a reader of a failed run wants, so
	// it follows the table rather than hiding under --execution.
	for index, run := range inspection.Runs {
		if run.Status != contract.RunFailed {
			continue
		}
		reason := run.FailureReason
		if index == 0 && inspection.FailureReason != "" {
			reason = inspection.FailureReason
		}
		if reason == "" {
			reason = "no reason was recorded; see --execution"
		}
		if _, err := fmt.Fprintf(writer, "failed: %s: %s\n", run.RunID, reason); err != nil {
			return err
		}
	}
	if err := writeRunSteps(writer, inspection.Steps); err != nil {
		return err
	}
	if results := inspection.Results; results != nil {
		state := "retained until " + results.RetainedUntil.Format(time.RFC3339)
		if results.Expired {
			state = "expired " + results.RetainedUntil.Format(time.RFC3339)
		}
		where := results.Location
		if results.NodeID != "" {
			where = "node " + results.NodeID + ", " + where
		}
		// The uploaded document is what a person can actually read, so it
		// leads. A result that exists on the node but did not travel says so
		// and names the reason, because "no result" would be wrong.
		document := "no result document reached the ledger; the node that ran it records whether the run wrote one"
		switch {
		case results.Uploaded:
			document = "result document uploaded; read it with `wefty results`"
		case results.UploadSkipReason == contract.ResultUploadSkipAbsent:
			document = "the run wrote no result document"
		case results.UploadSkipReason != "":
			document = "result document not uploaded (" + string(results.UploadSkipReason) + "); it is on the node"
		}
		if _, err := fmt.Fprintf(writer, "\nresults: %s\nfiles: %s (%s; %s)\n",
			document, state, where, results.Note); err != nil {
			return err
		}
	}
	detail := tabwriter.NewWriter(writer, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(detail, "KIND\tRUN\tSTEP\tSTATUS/OUTCOME\tSUMMARY/NAME"); err != nil {
		return err
	}
	for _, run := range inspection.Runs {
		for _, envelope := range run.Envelopes {
			if _, err := fmt.Fprintf(detail, "envelope\t%s\t%s\t%s\t%s\n", run.RunID, envelope.StepID, envelope.Status, envelope.Summary); err != nil {
				return err
			}
		}
		for _, gate := range run.Gates {
			if _, err := fmt.Fprintf(detail, "gate\t%s\t%s\t%s\t%s\n", run.RunID, gate.StepID, gate.Outcome, gate.Name); err != nil {
				return err
			}
		}
	}
	if err := detail.Flush(); err != nil {
		return err
	}
	if inspection.Execution == nil {
		return nil
	}
	return writeRunExecution(writer, inspection.Run, *inspection.Execution)
}

func writeRunExecution(writer io.Writer, run contract.RunRecord, execution l3.RunExecution) error {
	if _, err := fmt.Fprintln(writer, "\nEXECUTION"); err != nil {
		return err
	}
	table := tabwriter.NewWriter(writer, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "L1 JOB ID\tDISPATCH ATTEMPTS\tDISPATCH ERROR"); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(table, "%s\t%d\t%s\n", execution.L1JobID, execution.DispatchAttempts, formatAPIError(execution.DispatchError)); err != nil {
		return err
	}
	if execution.Job == nil {
		if err := table.Flush(); err != nil {
			return err
		}
		if run.Status == contract.RunQueued && run.DispatchHold == nil && execution.DispatchHold == nil {
			_, err := fmt.Fprintln(writer, "queued; reason not available")
			return err
		}
		return nil
	}
	if _, err := fmt.Fprintln(table, "JOB STATE\tNODE\tCURRENT ATTEMPT"); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(table, "%s\t%s\t%s\n", execution.Job.State, execution.Job.NodeID, execution.Job.CurrentAttemptID); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(table, "ATTEMPT ID\tNODE\tSTATE\tINTERRUPTION REASON\tEVIDENCE"); err != nil {
		return err
	}
	for _, attempt := range execution.Job.Attempts {
		if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\n", attempt.AttemptID, attempt.NodeID, attempt.State, attempt.InterruptionReason, formatAttemptEvidence(attempt)); err != nil {
			return err
		}
	}
	if err := table.Flush(); err != nil {
		return err
	}
	if reason := verifiedQueuedUnschedulableReason(run, execution); reason != "" {
		_, err := fmt.Fprintf(writer, "queued: no eligible node: %s\n", reason)
		return err
	}
	if run.Status == contract.RunQueued && run.DispatchHold == nil && execution.DispatchHold == nil {
		_, err := fmt.Fprintln(writer, "queued; reason not available")
		return err
	}
	return nil
}

func formatAPIError(apiError *contract.APIError) string {
	if apiError == nil {
		return ""
	}
	parts := []string{fmt.Sprintf("%s: %s", apiError.Code, apiError.Message), fmt.Sprintf("retryable=%t", apiError.Retryable)}
	if apiError.RequestID != "" {
		parts = append(parts, "request_id="+apiError.RequestID)
	}
	if len(apiError.Details) > 0 {
		if details, err := json.Marshal(apiError.Details); err == nil {
			parts = append(parts, "details="+string(details))
		}
	}
	return strings.Join(parts, "; ")
}

func formatAttemptEvidence(attempt l1.Attempt) string {
	if attempt.LateResult != nil {
		return string(attempt.State) + " — late evidence: " + formatLateResult(*attempt.LateResult)
	}
	if attempt.Result != nil {
		return string(attempt.State) + " — " + formatProcessResult(*attempt.Result)
	}
	return string(attempt.State)
}

func formatLateResult(evidence l1.LateResultEvidence) string {
	if evidence.Result != nil {
		return formatProcessResult(*evidence.Result)
	}
	if evidence.Gap != nil {
		return "unavailable (" + string(evidence.Gap.Reason) + ")"
	}
	return "unavailable"
}

func formatProcessResult(result l1.ProcessResult) string {
	var summary string
	switch {
	case result.ExitCode != nil:
		summary = fmt.Sprintf("exit %d", *result.ExitCode)
	case result.SpawnError != nil:
		summary = fmt.Sprintf("spawn %s: %s", result.SpawnError.Code, result.SpawnError.Message)
	case result.RuntimeFailure != nil:
		summary = fmt.Sprintf("runtime %s: %s", result.RuntimeFailure.Code, result.RuntimeFailure.Message)
	case result.OutputError != "":
		summary = "output error: " + result.OutputError
	case result.Signal != "":
		summary = fmt.Sprintf("signal %s (%s)", result.Signal, result.TerminationCause)
	default:
		summary = "unknown result"
	}
	if result.OOM {
		summary += " [oom]"
	}
	return summary
}

func jsonValueOrNA(value *l1.ProcessResult) string {
	if value == nil {
		return "N/A"
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return "N/A"
	}
	return string(payload)
}

func serviceConditionText(job l1.Job) string {
	if job.ServiceOperatorFacts == nil {
		return "none"
	}
	data, _ := json.Marshal(job.LastCondition)
	return string(data)
}

func serviceActionsText(job l1.Job) string {
	if job.ServiceOperatorFacts == nil {
		return "none"
	}
	data, _ := json.Marshal(job.AllowedActions)
	return string(data)
}
