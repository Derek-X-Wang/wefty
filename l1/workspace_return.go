package l1

import "github.com/Derek-X-Wang/wefty/contract"

// workspaceReturnAuthority is the caller's already-checked completion path.
// A replay requires the existing accepted-completion replay checks, including
// a canonical body that binds the Workspace, starting revision and returned tree.
// A first completion requires live Attempt authority and the owner's Workspace
// write authorization. Both paths must already have passed removal checks.
// This decision establishes neither kind of authority.
type workspaceReturnAuthority uint8

const (
	workspaceReturnUnauthorized workspaceReturnAuthority = iota
	workspaceReturnFirstCompletion
	workspaceReturnAcceptedReplay
)

// workspaceReturnUpload is the classified return outcome. Ready requires the
// complete tree to be durable and protected from pruning through publication.
type workspaceReturnUpload uint8

const (
	workspaceReturnUploadUnknown workspaceReturnUpload = iota
	workspaceReturnUploadReady
	workspaceReturnUploadFailed
)

// workspaceReturnReceipt holds the minimal internal result of a committed return.
// It has no persistence or wire format. The decision treats it as opaque.
type workspaceReturnReceipt struct {
	versionID     string
	headMoved     bool
	failureReason string
}

type workspaceReturnInput struct {
	requested         bool
	authority         workspaceReturnAuthority
	finalJobState     contract.JobState
	finalAttemptState contract.AttemptState
	// Failed is also used for preparation and runtime failures. The caller
	// must establish that this is a classified command end (including timeout
	// or cancellation). The state pair alone cannot establish that fact.
	commandEnded bool
	// The start is fixed at Job acceptance; current is read for the same
	// Workspace in the transaction that would accept the completion.
	startRevision       int64
	currentRevision     int64
	priorReceipt        *workspaceReturnReceipt
	upload              workspaceReturnUpload
	uploadFailureReason string
}

// The zero action makes no Workspace change.
type workspaceReturnAction string

const (
	workspaceReturnReplay      workspaceReturnAction = "replay"
	workspaceReturnAdvanceHead workspaceReturnAction = "advance_head"
	workspaceReturnBranch      workspaceReturnAction = "branch"
	workspaceReturnFailed      workspaceReturnAction = "return_failed"
)

type workspaceReturnDecision struct {
	action        workspaceReturnAction
	priorReceipt  *workspaceReturnReceipt
	failureReason string
}

// decideWorkspaceReturn applies W1's opt-in exec completion rules after L1's
// completion classification. The caller would commit the version, ref and
// completion together. The command verdict remains owned by L1's existing
// completion path, including when the file return fails.
func decideWorkspaceReturn(input workspaceReturnInput) workspaceReturnDecision {
	if !input.requested {
		return workspaceReturnDecision{}
	}
	if input.authority == workspaceReturnAcceptedReplay && input.priorReceipt != nil {
		return workspaceReturnDecision{action: workspaceReturnReplay, priorReceipt: input.priorReceipt}
	}
	if input.authority != workspaceReturnFirstCompletion || input.priorReceipt != nil || !input.commandEnded {
		return workspaceReturnDecision{}
	}
	if input.finalAttemptState != contract.AttemptSucceeded && input.finalAttemptState != contract.AttemptFailed {
		return workspaceReturnDecision{}
	}
	if input.finalJobState != contract.JobSucceeded && input.finalJobState != contract.JobFailed {
		return workspaceReturnDecision{}
	}
	if input.finalJobState == contract.JobSucceeded && input.finalAttemptState != contract.AttemptSucceeded {
		return workspaceReturnDecision{}
	}
	// Revisions start at one and increase on every move, even if the head
	// returns to its original version. A missing or regressed revision cannot
	// establish the comparison.
	if input.startRevision < 1 || input.currentRevision < input.startRevision {
		return workspaceReturnDecision{}
	}
	switch input.upload {
	case workspaceReturnUploadFailed:
		return workspaceReturnDecision{action: workspaceReturnFailed, failureReason: input.uploadFailureReason}
	case workspaceReturnUploadReady:
		if input.finalJobState == contract.JobSucceeded && input.startRevision == input.currentRevision {
			return workspaceReturnDecision{action: workspaceReturnAdvanceHead}
		}
		return workspaceReturnDecision{action: workspaceReturnBranch}
	default:
		return workspaceReturnDecision{}
	}
}
