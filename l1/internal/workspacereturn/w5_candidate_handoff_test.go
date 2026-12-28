package workspacereturn

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"os"
	"strings"
	"testing"

	"github.com/Derek-X-Wang/wefty/internal/durable"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

// The candidate builder and L1's completion decision are private to separate
// packages. Until a product caller connects them, exercise the real storage
// handoff: a reader can recover the returned file using only the candidate's
// references after the creating store has closed. The Workspace stays private.
func TestW5CandidateHandoff(t *testing.T) {
	dataDir := t.TempDir()
	data, err := os.OpenRoot(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	defer data.Close()
	if err := durable.Mkdir(data, "workspaces", 0700); err != nil {
		t.Fatal(err)
	}
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		t.Fatal(err)
	}
	workspaceID := "workspace_" + hex.EncodeToString(id[:])
	const returned = "command output"
	result := func() candidate {
		store, err := workspaceblob.Create(data, workspaceID, workspaceblob.SHA256)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		}()
		original := blobReference("input")
		if err := store.Put(original, strings.NewReader("input")); err != nil {
			t.Fatal(err)
		}
		refs := map[string]workspaceblob.ObjectRef{original.OID: original}
		base, err := store.PutTree([]workspaceblob.TreeEntry{
			{Name: "result", Mode: workspaceblob.File, OID: original.OID},
		}, refs)
		if err != nil {
			t.Fatal(err)
		}
		refs[base.OID] = workspaceblob.ObjectRef(base)
		limits := workspaceblob.ConfirmationLimits{
			Depth: 2, Objects: 2, Entries: 1, RawBytes: 1024, StoredBytes: 4096,
		}
		result, err := buildCandidate(store, base, refs, "result", blobReference(returned), []byte(returned), limits)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}()

	// A fresh handle has no access to the builder's base reference map.
	reader, err := workspaceblob.Open(dataDir, workspaceID, workspaceblob.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	root, ok := result.refs[result.root.OID]
	if !ok || root != workspaceblob.ObjectRef(result.root) {
		t.Fatal("handoff is missing the returned root reference")
	}
	entries, err := reader.GetTree(workspaceblob.Tree(root))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name != "result" || entries[0].Mode != workspaceblob.File {
		t.Fatalf("unexpected returned entries: %v", entries)
	}
	ref, ok := result.refs[entries[0].OID]
	if !ok {
		t.Fatal("handoff is missing the returned file reference")
	}
	var contents bytes.Buffer
	if err := reader.Get(ref, &contents); err != nil {
		t.Fatal(err)
	}
	if contents.String() != returned {
		t.Fatalf("returned file = %q, want %q", contents.String(), returned)
	}
}
