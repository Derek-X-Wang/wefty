package l1

import "github.com/Derek-X-Wang/wefty/fabric"

const workspacePreviewSource = "workspace"

type workspacePreviewSelection struct {
	source      string
	workspaceID string
	versionID   string
}

// workspacePreviewAuthority contains trusted facts for one open. newWorkspace
// requires proof that the selected Workspace was created under the new preview
// ownership rule, with its authenticated creator as initial owner.
// readNow requires a fresh, positive check of current owner and read authority
// for this reader and exact selection, including revocation. An existing owner
// string or creation receipt cannot establish either fact. Only fixtures
// supply these findings today; L1 has no Workspace authority provider.
type workspacePreviewAuthority struct {
	selection    workspacePreviewSelection
	newWorkspace bool
	creator      fabric.Identity
	creatorTrust fabric.PersonIdentityTrust
	reader       fabric.Identity
	readerTrust  fabric.PersonIdentityTrust
	readNow      bool
}

// A summary is read-only and scoped to this open. Incomplete or unavailable
// coverage is unknown (coverageComplete is false), even after permission has
// been established. A denied open has no summary, including no version ID.
type workspacePreviewSummary struct {
	selection        workspacePreviewSelection
	coverageComplete bool
}

// openWorkspacePreview is an unregistered, fixture-only decision. Each open
// asks for fresh authority before asking for coverage. Both suppliers must
// provide independently trusted facts that remain valid through this open;
// this function does not verify or acquire them. It neither reads storage nor
// issues a reusable permission. There is no implicit selection of the head.
func openWorkspacePreview(enabled bool, selection workspacePreviewSelection, reader fabric.Identity,
	authority func(workspacePreviewSelection, fabric.Identity) workspacePreviewAuthority,
	coverage func(workspacePreviewSelection) *workspacePreviewSummary) *workspacePreviewSummary {
	if !enabled || selection.source != workspacePreviewSource || selection.workspaceID == "" || selection.versionID == "" ||
		authority == nil || reader.Kind != "" || validatePersonIdentity(reader) != nil {
		return nil
	}
	facts := authority(selection, reader)
	if facts.selection != selection || !facts.newWorkspace || !facts.readNow ||
		facts.creatorTrust != fabric.PersonIdentityAuthenticated || facts.readerTrust != fabric.PersonIdentityAuthenticated ||
		facts.creator.Kind != "" || validatePersonIdentity(facts.creator) != nil ||
		facts.creator.FabricID != reader.FabricID || facts.creator.UserID != reader.UserID ||
		facts.reader.Kind != reader.Kind || facts.reader.FabricID != reader.FabricID ||
		facts.reader.UserID != reader.UserID || facts.reader.DeviceID != reader.DeviceID {
		return nil
	}
	summary := workspacePreviewSummary{selection: selection}
	if coverage != nil {
		if observed := coverage(selection); observed != nil {
			if observed.selection != selection {
				return nil
			}
			summary.coverageComplete = observed.coverageComplete
		}
	}
	return &summary
}
