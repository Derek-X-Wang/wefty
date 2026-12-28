package workspaceattachment

import (
	"errors"
	"testing"
)

func TestAttachmentDecisions(t *testing.T) {
	initial := Head{"workspace", "v1", 1}
	moved := Head{"workspace", "v2", 2}
	back := Head{"workspace", "v1", 3}
	branchPromoted := Head{"workspace", "branch-version", 4}
	paused := &Pause{"workspace", "pause", "v1", "old-attempt", initial}
	pausedBranch := &Pause{"workspace", "pause", "branch-version", "old-attempt", initial}

	for _, tc := range []struct {
		name         string
		mode         Mode
		pause        *Pause
		admission    Head
		completion   Head
		base         string
		expectedHead Head
		target       Target
	}{
		{"attach fresh after conflict", Attach, nil, moved, moved, "v2", moved, HeadTarget},
		{"attach then race", Attach, nil, initial, moved, "v1", initial, BranchTarget},
		{"attach then head comes back", Attach, nil, initial, back, "v1", initial, BranchTarget},
		{"resume unchanged", Resume, paused, initial, initial, "v1", initial, HeadTarget},
		{"resume after head moved", Resume, paused, moved, moved, "v1", initial, BranchTarget},
		{"resume then head moves", Resume, paused, initial, moved, "v1", initial, BranchTarget},
		{"resume after head comes back", Resume, paused, back, back, "v1", initial, BranchTarget},
		{"resume then head comes back", Resume, paused, initial, back, "v1", initial, BranchTarget},
		{"resume from branch", Resume, pausedBranch, initial, initial, "branch-version", initial, BranchTarget},
		{"resume branch later promoted", Resume, pausedBranch, initial, branchPromoted, "branch-version", initial, BranchTarget},
		{"resume branch already promoted", Resume, pausedBranch, branchPromoted, branchPromoted, "branch-version", initial, BranchTarget},
		{"attach after branch promoted", Attach, nil, branchPromoted, branchPromoted, "branch-version", branchPromoted, HeadTarget},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := Request{WorkspaceID: "workspace", JobID: "job", Mode: tc.mode}
			previousAttempt := ""
			if tc.pause != nil {
				request.PauseID = tc.pause.ID
				previousAttempt = tc.pause.AttemptID
			}
			version := VersionEvidence{"workspace", tc.base, true}
			authority := AdmissionAuthority{true, request, tc.base, tc.admission.Revision}
			binding, err := Bind(request, tc.admission, tc.pause, version, authority)
			wantBinding := Binding{request, tc.base, tc.expectedHead, tc.admission, previousAttempt}
			if err != nil || binding != wantBinding {
				t.Fatalf("Bind = %+v, %v; want %+v", binding, err, wantBinding)
			}

			// These are independent first-time return scenarios. A successor
			// uses the stored binding instead of binding to a newer head.
			for _, id := range []string{"new-attempt", "restartable-successor"} {
				attempt := Attempt{"workspace", "job", id, tc.base}
				decision, err := DecideSuccessfulReturn(binding, tc.completion, attempt, LiveAuthority{true, attempt})
				wantDecision := Decision{tc.target, tc.base, tc.completion}
				if err != nil || decision != wantDecision {
					t.Fatalf("DecideSuccessfulReturn = %+v, %v; want %+v", decision, err, wantDecision)
				}
			}
		})
	}
}

func TestBindRefusesUnverifiedOrInconsistentEvidence(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Request, *Head, **Pause, *VersionEvidence, *AdmissionAuthority)
		want   error
	}{
		{"no explicit mode", func(r *Request, _ *Head, _ **Pause, _ *VersionEvidence, _ *AdmissionAuthority) {
			r.Mode = ""
		}, ErrEvidence},
		{"attach with pause", func(r *Request, _ *Head, _ **Pause, _ *VersionEvidence, _ *AdmissionAuthority) {
			r.Mode = Attach
		}, ErrEvidence},
		{"no pause record", func(_ *Request, _ *Head, p **Pause, _ *VersionEvidence, _ *AdmissionAuthority) {
			*p = nil
		}, ErrEvidence},
		{"other pause", func(_ *Request, _ *Head, p **Pause, _ *VersionEvidence, _ *AdmissionAuthority) {
			(*p).ID = "other-pause"
		}, ErrEvidence},
		{"other Workspace pause", func(_ *Request, _ *Head, p **Pause, _ *VersionEvidence, _ *AdmissionAuthority) {
			(*p).WorkspaceID = "other"
		}, ErrEvidence},
		{"head revision rolled back", func(_ *Request, h *Head, _ **Pause, _ *VersionEvidence, _ *AdmissionAuthority) {
			h.Revision = 0
		}, ErrEvidence},
		{"same revision different head", func(_ *Request, h *Head, _ **Pause, _ *VersionEvidence, _ *AdmissionAuthority) {
			h.Revision = 1
		}, ErrEvidence},
		{"missing past Attempt", func(_ *Request, _ *Head, p **Pause, _ *VersionEvidence, _ *AdmissionAuthority) {
			(*p).AttemptID = ""
		}, ErrEvidence},
		{"no authority", func(_ *Request, _ *Head, _ **Pause, _ *VersionEvidence, a *AdmissionAuthority) {
			a.Verified = false
		}, ErrAuthority},
		{"other Job authority", func(_ *Request, _ *Head, _ **Pause, _ *VersionEvidence, a *AdmissionAuthority) {
			a.Request.JobID = "other"
		}, ErrAuthority},
		{"authority for fresh head", func(_ *Request, _ *Head, _ **Pause, _ *VersionEvidence, a *AdmissionAuthority) {
			a.VersionID = "v2"
		}, ErrAuthority},
		{"stale admission authority", func(_ *Request, _ *Head, _ **Pause, _ *VersionEvidence, a *AdmissionAuthority) {
			a.HeadRevision = 1
		}, ErrAuthority},
		{"only version history remains", func(_ *Request, _ *Head, _ **Pause, v *VersionEvidence, _ *AdmissionAuthority) {
			v.Available = false
		}, ErrUnavailable},
		{"only fresh head available", func(_ *Request, _ *Head, _ **Pause, v *VersionEvidence, _ *AdmissionAuthority) {
			v.VersionID = "v2"
		}, ErrUnavailable},
		{"other Workspace version", func(_ *Request, _ *Head, _ **Pause, v *VersionEvidence, _ *AdmissionAuthority) {
			v.WorkspaceID = "other"
		}, ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := Request{"workspace", "job", Resume, "pause"}
			head := Head{"workspace", "v2", 2}
			pause := &Pause{"workspace", "pause", "v1", "old-attempt", Head{"workspace", "v1", 1}}
			version := VersionEvidence{"workspace", "v1", true}
			authority := AdmissionAuthority{true, request, "v1", 2}
			tc.change(&request, &head, &pause, &version, &authority)
			got, err := Bind(request, head, pause, version, authority)
			if !errors.Is(err, tc.want) || got != (Binding{}) {
				t.Fatalf("Bind = %+v, %v; want empty binding and %v", got, err, tc.want)
			}
		})
	}
}

func TestSuccessfulReturnRequiresMatchingLiveAuthority(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*Binding, *Head, *Attempt, *LiveAuthority)
		want   error
	}{
		{"missing authority", func(_ *Binding, _ *Head, _ *Attempt, a *LiveAuthority) {
			a.Verified = false
		}, ErrAuthority},
		{"wrong current Attempt", func(_ *Binding, _ *Head, _ *Attempt, a *LiveAuthority) {
			a.Attempt.AttemptID = "successor"
		}, ErrAuthority},
		{"paused Attempt reused", func(_ *Binding, _ *Head, r *Attempt, a *LiveAuthority) {
			r.AttemptID = "old-attempt"
			a.Attempt = *r
		}, ErrAuthority},
		{"wrong Workspace", func(_ *Binding, _ *Head, r *Attempt, a *LiveAuthority) {
			r.WorkspaceID = "other"
			a.Attempt = *r
		}, ErrEvidence},
		{"wrong Job", func(_ *Binding, _ *Head, r *Attempt, a *LiveAuthority) {
			r.JobID = "other"
			a.Attempt = *r
		}, ErrEvidence},
		{"rebased return", func(_ *Binding, _ *Head, r *Attempt, a *LiveAuthority) {
			r.BaseVersionID = "v2"
			a.Attempt = *r
		}, ErrEvidence},
		{"mode missing from stored binding", func(b *Binding, _ *Head, _ *Attempt, _ *LiveAuthority) {
			b.Request.Mode = ""
		}, ErrEvidence},
		{"head observation rolled back", func(_ *Binding, h *Head, _ *Attempt, _ *LiveAuthority) {
			*h = Head{"workspace", "v1", 1}
		}, ErrEvidence},
		{"head revision reused", func(_ *Binding, h *Head, _ *Attempt, _ *LiveAuthority) {
			h.VersionID = "v1"
		}, ErrEvidence},
		{"head from other Workspace", func(_ *Binding, h *Head, _ *Attempt, _ *LiveAuthority) {
			h.WorkspaceID = "other"
		}, ErrEvidence},
	} {
		t.Run(tc.name, func(t *testing.T) {
			head := Head{"workspace", "v2", 2}
			binding := Binding{
				Request:           Request{"workspace", "job", Resume, "pause"},
				BaseVersionID:     "v1",
				ExpectedHead:      Head{"workspace", "v1", 1},
				AdmissionHead:     head,
				PreviousAttemptID: "old-attempt",
			}
			attempt := Attempt{"workspace", "job", "new-attempt", "v1"}
			authority := LiveAuthority{true, attempt}
			tc.change(&binding, &head, &attempt, &authority)
			got, err := DecideSuccessfulReturn(binding, head, attempt, authority)
			if !errors.Is(err, tc.want) || got != (Decision{}) {
				t.Fatalf("DecideSuccessfulReturn = %+v, %v; want empty decision and %v", got, err, tc.want)
			}
		})
	}
}
