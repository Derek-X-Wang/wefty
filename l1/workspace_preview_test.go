package l1

import (
	"testing"

	"github.com/Derek-X-Wang/wefty/fabric"
)

func workspacePreviewFixture() (workspacePreviewSelection, fabric.Identity, workspacePreviewAuthority) {
	selection := workspacePreviewSelection{source: workspacePreviewSource, workspaceID: "workspace-a", versionID: "selected-version"}
	reader := fabric.Identity{FabricID: "issuer", UserID: "person-a", DeviceID: "reader-device"}
	creator := reader
	creator.DeviceID = "creation-device"
	return selection, reader, workspacePreviewAuthority{
		selection: selection, newWorkspace: true,
		creator: creator, creatorTrust: fabric.PersonIdentityAuthenticated,
		reader: reader, readerTrust: fabric.PersonIdentityAuthenticated, readNow: true,
	}
}

func TestWorkspacePreviewCurrentAuthority(t *testing.T) {
	selection, reader, facts := workspacePreviewFixture()
	authorityCalls, coverageCalls := 0, 0
	authority := func(selected workspacePreviewSelection, person fabric.Identity) workspacePreviewAuthority {
		authorityCalls++
		if selected != selection || person.DeviceID != reader.DeviceID {
			t.Fatal("authority check did not receive the selected version and reader")
		}
		return facts
	}
	coverage := func(selected workspacePreviewSelection) *workspacePreviewSummary {
		coverageCalls++
		if selected != selection {
			t.Fatal("coverage requested a different version")
		}
		return &workspacePreviewSummary{selection: selected, coverageComplete: true}
	}
	want := workspacePreviewSummary{selection: selection, coverageComplete: true}
	if got := openWorkspacePreview(true, selection, reader, authority, coverage); got == nil || *got != want {
		t.Fatalf("preview = %+v, want %+v", got, want)
	}
	// A second open after revocation must recheck authority before coverage.
	facts.readNow = false
	if got := openWorkspacePreview(true, selection, reader, authority, coverage); got != nil {
		t.Fatalf("revoked open disclosed %+v", got)
	}
	if authorityCalls != 2 || coverageCalls != 1 {
		t.Fatalf("authority calls = %d, coverage calls = %d; want 2, 1", authorityCalls, coverageCalls)
	}
}

func TestWorkspacePreviewRefusesUnprovenEvidence(t *testing.T) {
	selection, reader, base := workspacePreviewFixture()
	for _, tt := range []struct {
		name   string
		change func(*workspacePreviewAuthority)
	}{
		{"unavailable authority", func(f *workspacePreviewAuthority) { *f = workspacePreviewAuthority{} }},
		{"legacy or unproven Workspace", func(f *workspacePreviewAuthority) { f.newWorkspace = false }},
		{"no current read", func(f *workspacePreviewAuthority) { f.readNow = false }},
		{"unproven creator", func(f *workspacePreviewAuthority) { f.creatorTrust = "" }},
		{"machine creator", func(f *workspacePreviewAuthority) { f.creator.Kind = fabric.IdentityKindMachine }},
		{"unproven reader", func(f *workspacePreviewAuthority) { f.readerTrust = fabric.PersonIdentitySelfAsserted }},
		{"machine reader evidence", func(f *workspacePreviewAuthority) { f.reader.Kind = fabric.IdentityKindMachine }},
		{"other owner", func(f *workspacePreviewAuthority) { f.creator.UserID = "person-b" }},
		{"other issuing Fabric", func(f *workspacePreviewAuthority) { f.creator.FabricID = "other-issuer" }},
		{"other reader device", func(f *workspacePreviewAuthority) { f.reader.DeviceID = "other-device" }},
		{"other source", func(f *workspacePreviewAuthority) { f.selection.source = "capture" }},
		{"other Workspace", func(f *workspacePreviewAuthority) { f.selection.workspaceID = "workspace-b" }},
		{"other version even if head", func(f *workspacePreviewAuthority) { f.selection.versionID = "head-version" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			facts := base
			tt.change(&facts)
			authority := func(workspacePreviewSelection, fabric.Identity) workspacePreviewAuthority { return facts }
			coverage := func(workspacePreviewSelection) *workspacePreviewSummary {
				t.Fatal("coverage requested without authority")
				return nil
			}
			if got := openWorkspacePreview(true, selection, reader, authority, coverage); got != nil {
				t.Fatalf("denied open disclosed %+v", got)
			}
		})
	}
}

func TestWorkspacePreviewDefaultOffAndCurrentCreation(t *testing.T) {
	selection, reader, _ := workspacePreviewFixture()
	// This is the shape createEmpty currently returns. Its Owner is a string,
	// and there is no authenticated creation or current Workspace read provider.
	creation := workspaceCreation{WorkspaceID: selection.workspaceID, VersionID: selection.versionID, Owner: reader.UserID}
	selected := workspacePreviewSelection{source: workspacePreviewSource, workspaceID: creation.WorkspaceID, versionID: creation.VersionID}
	authority := func(workspacePreviewSelection, fabric.Identity) workspacePreviewAuthority {
		t.Fatal("authority requested for an ineligible open")
		return workspacePreviewAuthority{}
	}
	coverage := func(workspacePreviewSelection) *workspacePreviewSummary {
		t.Fatal("coverage requested for an ineligible open")
		return nil
	}
	if got := openWorkspacePreview(false, selected, reader, authority, coverage); got != nil {
		t.Fatalf("disabled open disclosed %+v", got)
	}
	if got := openWorkspacePreview(true, selected, reader, nil, coverage); got != nil {
		t.Fatalf("owner string without an authority provider disclosed %+v", got)
	}
	selected.source = "capture"
	if got := openWorkspacePreview(true, selected, reader, authority, coverage); got != nil {
		t.Fatalf("other source disclosed %+v", got)
	}
	selected = selection
	selected.versionID = ""
	if got := openWorkspacePreview(true, selected, reader, authority, coverage); got != nil {
		t.Fatalf("open without an exact version disclosed %+v", got)
	}
	reader.Kind = fabric.IdentityKindMachine
	if got := openWorkspacePreview(true, selection, reader, authority, coverage); got != nil {
		t.Fatalf("machine open disclosed %+v", got)
	}
}

func TestWorkspacePreviewCoverageAfterAuthority(t *testing.T) {
	selection, reader, facts := workspacePreviewFixture()
	authority := func(workspacePreviewSelection, fabric.Identity) workspacePreviewAuthority { return facts }
	want := workspacePreviewSummary{selection: selection}
	if got := openWorkspacePreview(true, selection, reader, authority, nil); got == nil || *got != want {
		t.Fatalf("authorized open without coverage = %+v, want %+v", got, want)
	}
	coverage := func(selected workspacePreviewSelection) *workspacePreviewSummary {
		selected.versionID = "head-version"
		return &workspacePreviewSummary{selection: selected, coverageComplete: true}
	}
	if got := openWorkspacePreview(true, selection, reader, authority, coverage); got != nil {
		t.Fatalf("mismatched coverage disclosed %+v", got)
	}
}
