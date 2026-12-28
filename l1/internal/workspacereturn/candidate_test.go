package workspacereturn

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/Derek-X-Wang/wefty/internal/durable"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

func TestBuildCandidate(t *testing.T) {
	data, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { data.Close() })
	if err := durable.Mkdir(data, "workspaces", 0700); err != nil {
		t.Fatal(err)
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		t.Fatal(err)
	}
	store, err := workspaceblob.Create(data, "workspace_"+hex.EncodeToString(id[:]), workspaceblob.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })

	refs := make(map[string]workspaceblob.ObjectRef)
	putBlob := func(content string) workspaceblob.Blob {
		t.Helper()
		ref := blobReference(content)
		if err := store.Put(ref, strings.NewReader(content)); err != nil {
			t.Fatal(err)
		}
		refs[ref.OID] = ref
		return ref
	}
	putTree := func(entries []workspaceblob.TreeEntry) workspaceblob.Tree {
		t.Helper()
		ref, err := store.PutTree(entries, refs)
		if err != nil {
			t.Fatal(err)
		}
		refs[ref.OID] = workspaceblob.ObjectRef(ref)
		return ref
	}
	old := putBlob("old")
	keep := putBlob("keep")
	nested := putBlob("nested")
	sub := putTree([]workspaceblob.TreeEntry{
		{Name: "keep", Mode: workspaceblob.File, OID: keep.OID},
		{Name: "nested", Mode: workspaceblob.Executable, OID: nested.OID},
	})
	baseEntries := []workspaceblob.TreeEntry{
		{Name: "edit", Mode: workspaceblob.File, OID: old.OID},
		{Name: "keep", Mode: workspaceblob.File, OID: keep.OID},
		{Name: "sub", Mode: workspaceblob.Directory, OID: sub.OID},
	}
	base := putTree(baseEntries)
	originalRefs := maps.Clone(refs)
	var baseBytes int64
	for _, ref := range refs {
		baseBytes += ref.Size
	}
	limits := workspaceblob.ConfirmationLimits{
		Depth: 3, Objects: len(refs), Entries: 5, RawBytes: baseBytes, StoredBytes: 1 << 20,
	}
	content := "new file contents"
	replacement := blobReference(content)

	// The base fits this budget, but the modified tree does not. Confirmation
	// must refuse even after the new immutable blob and root have been written.
	failed, err := buildCandidate(store, base, refs, "edit", replacement, []byte(content), limits)
	if !errors.Is(err, workspaceblob.ErrInvalid) || !strings.Contains(err.Error(), "confirm candidate tree") ||
		failed.root != (workspaceblob.Tree{}) || failed.refs != nil {
		t.Fatalf("candidate over budget = %+v, %v", failed, err)
	}
	limits.RawBytes += replacement.Size
	missing := maps.Clone(refs)
	delete(missing, nested.OID)
	failed, err = buildCandidate(store, base, missing, "edit", replacement, []byte(content), limits)
	if !errors.Is(err, workspaceblob.ErrInvalid) || failed.root != (workspaceblob.Tree{}) || failed.refs != nil {
		t.Fatalf("missing descendant reference = %+v, %v", failed, err)
	}
	failed, err = buildCandidate(store, base, refs, "sub", replacement, []byte(content), limits)
	if !errors.Is(err, workspaceblob.ErrInvalid) || failed.root != (workspaceblob.Tree{}) || failed.refs != nil {
		t.Fatalf("directory replacement = %+v, %v", failed, err)
	}
	failed, err = buildCandidate(store, base, refs, "edit", replacement, []byte(strings.Repeat("x", len(content))), limits)
	if !errors.Is(err, workspaceblob.ErrIntegrity) || failed.root != (workspaceblob.Tree{}) || failed.refs != nil {
		t.Fatalf("mismatched replacement contents = %+v, %v", failed, err)
	}

	result, err := buildCandidate(store, base, refs, "edit", replacement, []byte(content), limits)
	if err != nil {
		t.Fatal(err)
	}
	if result.root == base || !maps.Equal(refs, originalRefs) {
		t.Fatal("candidate must change the root and preserve the supplied references")
	}
	wantRefs := map[string]workspaceblob.ObjectRef{
		result.root.OID: workspaceblob.ObjectRef(result.root),
		replacement.OID: replacement,
		keep.OID:        keep,
		nested.OID:      nested,
		sub.OID:         workspaceblob.ObjectRef(sub),
	}
	if !maps.Equal(result.refs, wantRefs) {
		t.Fatalf("candidate references = %v, want %v", result.refs, wantRefs)
	}
	// Replacing a root entry that shares a blob with a subtree must leave the
	// old reference reachable through that subtree.
	sharedLimits := limits
	sharedLimits.Objects++
	shared, err := buildCandidate(store, base, refs, "keep", replacement, []byte(content), sharedLimits)
	if err != nil || shared.refs[keep.OID] != keep || shared.refs[sub.OID] != workspaceblob.ObjectRef(sub) {
		t.Fatalf("shared reference after replacement = %+v, %v", shared, err)
	}
	if err := store.ConfirmTree(result.root, result.refs, limits); err != nil {
		t.Fatal(err)
	}
	wantEntries := slices.Clone(baseEntries)
	wantEntries[0].OID = replacement.OID
	if entries, err := store.GetTree(result.root); err != nil || !slices.Equal(entries, wantEntries) {
		t.Fatalf("candidate entries = %v, %v; want %v", entries, err, wantEntries)
	}
	if entries, err := store.GetTree(base); err != nil || !slices.Equal(entries, baseEntries) {
		t.Fatalf("base entries = %v, %v; want %v", entries, err, baseEntries)
	}
	for _, check := range []struct {
		ref  workspaceblob.Blob
		want string
	}{{old, "old"}, {replacement, content}, {keep, "keep"}, {nested, "nested"}} {
		var got bytes.Buffer
		if err := store.Get(check.ref, &got); err != nil || got.String() != check.want {
			t.Fatalf("blob contents = %q, %v; want %q", got.String(), err, check.want)
		}
	}
}

func blobReference(content string) workspaceblob.Blob {
	body := sha256.Sum256([]byte(content))
	object := sha256.Sum256([]byte(fmt.Sprintf("blob %d\x00%s", len(content), content)))
	return workspaceblob.Blob{
		OID: hex.EncodeToString(object[:]), SHA256: hex.EncodeToString(body[:]), Size: int64(len(content)),
	}
}
