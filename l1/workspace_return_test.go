package l1

import (
	"testing"

	"github.com/Derek-X-Wang/wefty/contract"
)

func TestWorkspaceReturnDecision(t *testing.T) {
	// All facts are synthetic and already classified. In particular, the
	// authority values do not stand in for tests of L1's authority checks.
	base := workspaceReturnInput{
		requested: true, authority: workspaceReturnFirstCompletion,
		finalJobState: contract.JobSucceeded, finalAttemptState: contract.AttemptSucceeded,
		commandEnded: true, startRevision: 7, currentRevision: 7,
		upload: workspaceReturnUploadReady,
	}
	prior := &workspaceReturnReceipt{versionID: "returned-version", headMoved: true}
	failedPrior := &workspaceReturnReceipt{failureReason: "store full"}
	for _, tt := range []struct {
		name   string
		change func(*workspaceReturnInput)
		want   workspaceReturnDecision
	}{
		{"success at the starting revision", func(*workspaceReturnInput) {}, workspaceReturnDecision{action: workspaceReturnAdvanceHead}},
		{"head moved", func(in *workspaceReturnInput) { in.currentRevision++ }, workspaceReturnDecision{action: workspaceReturnBranch}},
		// The head may denote the original version again; its revision still
		// advances twice. The version ID is irrelevant to this decision.
		{"head moved away and back", func(in *workspaceReturnInput) { in.currentRevision += 2 }, workspaceReturnDecision{action: workspaceReturnBranch}},
		{"accepted unsuccessful command", func(in *workspaceReturnInput) {
			in.finalJobState, in.finalAttemptState = contract.JobFailed, contract.AttemptFailed
		}, workspaceReturnDecision{action: workspaceReturnBranch}},
		{"accepted cancellation with zero exit", func(in *workspaceReturnInput) {
			in.finalJobState = contract.JobFailed
		}, workspaceReturnDecision{action: workspaceReturnBranch}},
		{"no opt-in", func(in *workspaceReturnInput) { in.requested = false }, workspaceReturnDecision{}},
		{"lost authority", func(in *workspaceReturnInput) { in.authority = workspaceReturnUnauthorized }, workspaceReturnDecision{}},
		{"lost Attempt", func(in *workspaceReturnInput) {
			in.finalJobState, in.finalAttemptState = contract.JobFailed, contract.AttemptLost
		}, workspaceReturnDecision{}},
		{"infrastructure interruption requeued", func(in *workspaceReturnInput) {
			in.finalJobState, in.finalAttemptState = contract.JobQueued, contract.AttemptInterrupted
		}, workspaceReturnDecision{}},
		{"infrastructure interruption exhausted restarts", func(in *workspaceReturnInput) {
			in.finalJobState, in.finalAttemptState = contract.JobFailed, contract.AttemptInterrupted
		}, workspaceReturnDecision{}},
		{"preparation failure without command end", func(in *workspaceReturnInput) {
			in.finalJobState, in.finalAttemptState = contract.JobFailed, contract.AttemptFailed
			in.commandEnded = false
		}, workspaceReturnDecision{}},
		{"not terminal", func(in *workspaceReturnInput) {
			in.finalJobState, in.finalAttemptState = contract.JobRunning, contract.AttemptRunning
		}, workspaceReturnDecision{}},
		{"nonterminal Job after Attempt settles", func(in *workspaceReturnInput) {
			in.finalJobState, in.finalAttemptState = contract.JobQueued, contract.AttemptFailed
		}, workspaceReturnDecision{}},
		{"inconsistent success classification", func(in *workspaceReturnInput) {
			in.finalAttemptState = contract.AttemptFailed
		}, workspaceReturnDecision{}},
		{"missing start revision", func(in *workspaceReturnInput) { in.startRevision = 0 }, workspaceReturnDecision{}},
		{"regressed current revision", func(in *workspaceReturnInput) { in.currentRevision-- }, workspaceReturnDecision{}},
		{"unclassified upload", func(in *workspaceReturnInput) { in.upload = workspaceReturnUploadUnknown }, workspaceReturnDecision{}},
		{"failed upload after successful command", func(in *workspaceReturnInput) {
			in.upload, in.uploadFailureReason = workspaceReturnUploadFailed, "store full"
		}, workspaceReturnDecision{action: workspaceReturnFailed, failureReason: "store full"}},
		{"failed upload after unsuccessful command", func(in *workspaceReturnInput) {
			in.finalJobState, in.finalAttemptState = contract.JobFailed, contract.AttemptFailed
			in.upload, in.uploadFailureReason = workspaceReturnUploadFailed, "upload failed"
		}, workspaceReturnDecision{action: workspaceReturnFailed, failureReason: "upload failed"}},
		{"canonical replay after head move", func(in *workspaceReturnInput) {
			in.authority, in.priorReceipt = workspaceReturnAcceptedReplay, prior
			in.currentRevision += 2
			in.upload, in.uploadFailureReason = workspaceReturnUploadFailed, "new failure"
		}, workspaceReturnDecision{action: workspaceReturnReplay, priorReceipt: prior}},
		{"canonical replay of return failure", func(in *workspaceReturnInput) {
			in.authority, in.priorReceipt = workspaceReturnAcceptedReplay, failedPrior
			in.commandEnded = false
		}, workspaceReturnDecision{action: workspaceReturnReplay, priorReceipt: failedPrior}},
		{"receipt without replay authorization", func(in *workspaceReturnInput) {
			in.authority, in.priorReceipt = workspaceReturnUnauthorized, prior
		}, workspaceReturnDecision{}},
		{"existing receipt cannot be decided again", func(in *workspaceReturnInput) {
			in.priorReceipt = prior
		}, workspaceReturnDecision{}},
		{"replay missing receipt", func(in *workspaceReturnInput) {
			in.authority = workspaceReturnAcceptedReplay
		}, workspaceReturnDecision{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			input := base
			tt.change(&input)
			var before workspaceReturnReceipt
			if input.priorReceipt != nil {
				before = *input.priorReceipt
			}
			if got := decideWorkspaceReturn(input); got != tt.want {
				t.Fatalf("decision = %+v, want %+v", got, tt.want)
			}
			if input.priorReceipt != nil && *input.priorReceipt != before {
				t.Fatal("decision changed the prior receipt")
			}
		})
	}
}
