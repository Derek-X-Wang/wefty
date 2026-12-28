package workspaceblob

import (
	"crypto/sha256"
	"encoding/hex"
	"reflect"
	"slices"
	"testing"
)

func TestCompareVersionFiles(t *testing.T) {
	const format = SHA1
	plain := reference(format, "plain")
	oldContent := reference(format, "before")
	newContent := reference(format, "after")
	oldLink := reference(format, "../outside")
	newLink := reference(format, "/outside")
	before := trustedVersionManifest{
		owner: "fixture-owner", workspaceID: workspaceA, format: format, complete: true,
		versionID: "workspace_version_00000000000000000000000000000001",
		files: []versionFile{
			{path: "raw\xff", mode: File, ref: plain},
			{path: "node", mode: Symlink, ref: oldLink},
			{path: "mode", mode: File, ref: plain},
			{path: "a", mode: File, ref: plain},
			{path: "link", mode: Symlink, ref: oldLink},
			{path: "content", mode: File, ref: oldContent},
			{path: "unchanged", mode: File, ref: plain},
		},
	}
	after := trustedVersionManifest{
		owner: before.owner, workspaceID: before.workspaceID, format: format, complete: true,
		versionID: "workspace_version_00000000000000000000000000000002",
		files: []versionFile{
			{path: "raw\xfe", mode: File, ref: plain},
			{path: "node/child", mode: File, ref: plain},
			{path: "mode", mode: Executable, ref: plain},
			{path: "A", mode: File, ref: plain},
			{path: "link", mode: Symlink, ref: newLink},
			{path: "content", mode: File, ref: newContent},
			{path: "unchanged", mode: File, ref: plain},
		},
	}
	// Construct the actual canonical tree references for the synthetic leaves,
	// without reading or writing objects or following the links.
	var oldEntries, newEntries []TreeEntry
	for _, file := range before.files {
		oldEntries = append(oldEntries, TreeEntry{Name: file.path, Mode: file.mode, OID: file.ref.OID})
	}
	child := versionDiffFixtureTree(t, format, []TreeEntry{{Name: "child", Mode: File, OID: plain.OID}})
	for _, file := range after.files {
		if file.path == "node/child" {
			newEntries = append(newEntries, TreeEntry{Name: "node", Mode: Directory, OID: child.OID})
		} else {
			newEntries = append(newEntries, TreeEntry{Name: file.path, Mode: file.mode, OID: file.ref.OID})
		}
	}
	before.root = versionDiffFixtureTree(t, format, oldEntries)
	after.root = versionDiffFixtureTree(t, format, newEntries)

	want := versionFileDiff{
		added:   []versionFile{after.files[3], after.files[1], after.files[0]},
		removed: []versionFile{before.files[3], before.files[1], before.files[0]},
		changed: []versionFileChange{
			{before: before.files[5], after: after.files[5]},
			{before: before.files[4], after: after.files[4]},
			{before: before.files[2], after: after.files[2]},
		},
	}
	oldInput, newInput := slices.Clone(before.files), slices.Clone(after.files)
	if got, err := compareVersionFiles(before, after); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("comparison = %+v, %v; want %+v", got, err, want)
	}
	if !slices.Equal(before.files, oldInput) || !slices.Equal(after.files, newInput) {
		t.Fatal("comparison mutated its inputs")
	}
	slices.Reverse(newInput)
	reordered := after
	reordered.files = newInput
	if got, err := compareVersionFiles(before, reordered); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("reordered comparison = %+v, %v; want %+v", got, err, want)
	}
	if got, err := compareVersionFiles(after, reordered); err != nil || !reflect.DeepEqual(got, versionFileDiff{}) {
		t.Fatalf("identical version comparison = %+v, %v", got, err)
	}
	empty := before
	empty.versionID = "workspace_version_00000000000000000000000000000003"
	empty.root = versionDiffFixtureTree(t, format, nil)
	empty.files = []versionFile{}
	if got, err := compareVersionFiles(empty, empty); err != nil || !reflect.DeepEqual(got, versionFileDiff{}) {
		t.Fatalf("empty version comparison = %+v, %v", got, err)
	}

	for _, tc := range []struct {
		name   string
		mutate func(*trustedVersionManifest)
	}{
		{"owner mismatch", func(m *trustedVersionManifest) { m.owner = "other" }},
		{"Workspace mismatch", func(m *trustedVersionManifest) { m.workspaceID = workspaceB }},
		{"format mismatch", func(m *trustedVersionManifest) { m.format = SHA256 }},
		{"same version different root", func(m *trustedVersionManifest) { m.versionID = before.versionID }},
		{"same root different files", func(m *trustedVersionManifest) { m.root = before.root }},
		{"incomplete", func(m *trustedVersionManifest) { m.complete = false }},
		{"missing file list", func(m *trustedVersionManifest) { m.files = nil }},
		{"duplicate path", func(m *trustedVersionManifest) { m.files = append(m.files, m.files[0]) }},
		{"leaf ancestor", func(m *trustedVersionManifest) { m.files = append(m.files, before.files[1]) }},
		{"unsupported mode", func(m *trustedVersionManifest) { m.files[0].mode = Directory }},
		{"invalid path", func(m *trustedVersionManifest) { m.files[0].path = "../raw" }},
		{"invalid reference", func(m *trustedVersionManifest) { m.files[0].ref.Size = -1 }},
		{"conflicting reference", func(m *trustedVersionManifest) { m.files[0].ref.SHA256 = oldContent.SHA256 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invalid := after
			invalid.files = slices.Clone(after.files)
			tc.mutate(&invalid)
			if got, err := compareVersionFiles(before, invalid); err == nil || !reflect.DeepEqual(got, versionFileDiff{}) {
				t.Fatalf("invalid comparison = %+v, %v; want no result and an error", got, err)
			}
		})
	}
}

func versionDiffFixtureTree(t *testing.T, format ObjectFormat, entries []TreeEntry) Tree {
	t.Helper()
	body, err := encodeTree(format, entries)
	if err != nil {
		t.Fatal(err)
	}
	ref := ObjectRef{Size: int64(len(body))}
	oid := format.objectHash()
	oid.Write(ref.header("tree"))
	oid.Write(body)
	ref.OID = hex.EncodeToString(oid.Sum(nil))
	digest := sha256.Sum256(body)
	ref.SHA256 = hex.EncodeToString(digest[:])
	return Tree(ref)
}
