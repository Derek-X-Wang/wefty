// Package workspaceattachment contains W8's attachment and successful-return
// decisions. Its inputs are facts supplied by L1, and it has no storage or
// runtime entry point. See #1762 and the Workspace W1 design, section 4.
package workspaceattachment

import "errors"

type Mode string

const (
	Attach Mode = "attach"
	Resume Mode = "resume"
)

var (
	ErrEvidence    = errors.New("inconsistent Workspace attachment evidence")
	ErrAuthority   = errors.New("missing matching Workspace authority")
	ErrUnavailable = errors.New("Workspace base version is unavailable")
)

// Head is an authoritative observation of a Workspace head. Its revision
// increases on every move, including moves back to a previous version.
type Head struct {
	WorkspaceID string
	VersionID   string
	Revision    int64
}

type Request struct {
	WorkspaceID string
	JobID       string
	Mode        Mode
	PauseID     string
}

// Pause is the verified durable record of a particular pause. VersionID is
// the exact saved version, which may be on a branch. Head records the head at
// that pause; the head observed when resuming cannot replace it.
type Pause struct {
	WorkspaceID string
	ID          string
	VersionID   string
	AttemptID   string
	Head        Head
}

// VersionEvidence is supplied by the caller after verifying that the exact
// version's complete content is available to attach. A retained history row
// alone is insufficient.
type VersionEvidence struct {
	WorkspaceID string
	VersionID   string
	Available   bool
}

// AdmissionAuthority is a positive finding from L1's authority check for this
// request, base and observed head revision. It is an internal fact, never a
// request field or a grant in its own right.
type AdmissionAuthority struct {
	Verified     bool
	Request      Request
	VersionID    string
	HeadRevision int64
}

// Binding is fixed at acceptance and is the record to persist with the Job.
// Every Attempt uses BaseVersionID, including Restartable successors. A
// resumed attachment also keeps its pause's head and prior Attempt identity.
type Binding struct {
	Request           Request
	BaseVersionID     string
	ExpectedHead      Head
	AdmissionHead     Head
	PreviousAttemptID string
}

// Bind selects an immutable base for an explicitly requested mode. The caller
// must supply the current head, verified pause (for Resume), availability and
// authority under the Workspace lock in the acceptance transaction, and
// persist the returned binding there. A Resume has no fallback when its pause
// or base is unavailable. A Restartable successor reuses the persisted binding.
func Bind(request Request, head Head, pause *Pause, version VersionEvidence, authority AdmissionAuthority) (Binding, error) {
	if request.WorkspaceID == "" || request.JobID == "" || !validHead(head, request.WorkspaceID) {
		return Binding{}, ErrEvidence
	}
	binding := Binding{
		Request:       request,
		BaseVersionID: head.VersionID,
		ExpectedHead:  head,
		AdmissionHead: head,
	}
	switch request.Mode {
	case Attach:
		if request.PauseID != "" || pause != nil {
			return Binding{}, ErrEvidence
		}
	case Resume:
		if request.PauseID == "" || pause == nil || pause.ID != request.PauseID ||
			pause.WorkspaceID != request.WorkspaceID || pause.VersionID == "" || pause.AttemptID == "" {
			return Binding{}, ErrEvidence
		}
		binding.BaseVersionID = pause.VersionID
		binding.ExpectedHead = pause.Head
		binding.PreviousAttemptID = pause.AttemptID
	default:
		return Binding{}, ErrEvidence
	}
	if !validBinding(binding) {
		return Binding{}, ErrEvidence
	}
	if !authority.Verified || authority.Request != request ||
		authority.VersionID != binding.BaseVersionID || authority.HeadRevision != head.Revision {
		return Binding{}, ErrAuthority
	}
	if !version.Available || version.WorkspaceID != request.WorkspaceID || version.VersionID != binding.BaseVersionID {
		return Binding{}, ErrUnavailable
	}
	return binding, nil
}

// Attempt identifies a particular return and the attachment it used.
type Attempt struct {
	WorkspaceID   string
	JobID         string
	AttemptID     string
	BaseVersionID string
}

// LiveAuthority is the transaction's positive finding from the current
// Attempt, fence, boot session, authority generation and lease checks. The
// return's identity must match this finding; an old Attempt cannot reuse it.
type LiveAuthority struct {
	Verified bool
	Attempt  Attempt
}

type Target string

const (
	HeadTarget   Target = "head"
	BranchTarget Target = "branch"
)

// Decision describes where the successful return belongs. A branch keeps its
// exact base as parent. ObservedHead is the head against which this decision
// was made, for the caller's atomic ref update or conflict receipt.
type Decision struct {
	Target          Target
	ParentVersionID string
	ObservedHead    Head
}

// DecideSuccessfulReturn covers only a first-time successful return with
// verified durable content. Completion verdicts, replay, content checking and
// authority verification are prerequisites owned by the caller. The decision
// must be used in the same transaction as the completion and ref update. A
// branch is left for explicit caller resolution; there is no merge, promotion
// or retry on a different base here.
func DecideSuccessfulReturn(binding Binding, head Head, attempt Attempt, authority LiveAuthority) (Decision, error) {
	if !validBinding(binding) || !headFollows(binding.AdmissionHead, head) {
		return Decision{}, ErrEvidence
	}
	if attempt.WorkspaceID != binding.Request.WorkspaceID || attempt.JobID != binding.Request.JobID ||
		attempt.BaseVersionID != binding.BaseVersionID || attempt.AttemptID == "" {
		return Decision{}, ErrEvidence
	}
	if !authority.Verified || authority.Attempt != attempt || attempt.AttemptID == binding.PreviousAttemptID {
		return Decision{}, ErrAuthority
	}
	decision := Decision{
		Target:          BranchTarget,
		ParentVersionID: binding.BaseVersionID,
		ObservedHead:    head,
	}
	// Even if the head now names the base again, a changed revision is a race.
	// A base that was already beside the head at pause stays on a branch.
	if binding.BaseVersionID == binding.ExpectedHead.VersionID && binding.ExpectedHead == head {
		decision.Target = HeadTarget
	}
	return decision, nil
}

func validHead(head Head, workspaceID string) bool {
	return workspaceID != "" && head.WorkspaceID == workspaceID && head.VersionID != "" && head.Revision > 0
}

func headFollows(earlier, later Head) bool {
	return validHead(earlier, earlier.WorkspaceID) && validHead(later, earlier.WorkspaceID) &&
		(later.Revision > earlier.Revision || later == earlier)
}

func validBinding(binding Binding) bool {
	request := binding.Request
	if request.JobID == "" || binding.BaseVersionID == "" ||
		binding.ExpectedHead.WorkspaceID != request.WorkspaceID || !headFollows(binding.ExpectedHead, binding.AdmissionHead) {
		return false
	}
	switch request.Mode {
	case Attach:
		return request.PauseID == "" && binding.PreviousAttemptID == "" &&
			binding.BaseVersionID == binding.ExpectedHead.VersionID && binding.ExpectedHead == binding.AdmissionHead
	case Resume:
		return request.PauseID != "" && binding.PreviousAttemptID != ""
	default:
		return false
	}
}
