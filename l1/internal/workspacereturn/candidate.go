// Package workspacereturn prepares Workspace candidate trees for opt-in exec
// return. This local slice has no product caller.
package workspacereturn

import (
	"bytes"
	"fmt"
	"slices"

	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

const maxReplacementBytes = 1 << 20

type candidate struct {
	root workspaceblob.Tree
	refs map[string]workspaceblob.ObjectRef
}

// buildCandidate replaces the contents of one existing 100644 file in the
// root directory. The sole caller must own a freshly created, unpublished
// Workspace exclusively, under all the conditions of Store.ConfirmTree, and
// supply trusted complete references in that Workspace's object format.
// Inputs must remain stable for the call. Store does not express that ownership
// in its type, so this entry stays private to the synthetic slice until L1 has
// a proven way to hold the Workspace lock through publication.
//
// A successful result contains exactly the reachable objects, including the
// root, after whole-tree verification and sync. Failure returns a zero result;
// unused immutable objects may remain for future cleanup.
func buildCandidate(store *workspaceblob.Store, base workspaceblob.Tree, refs map[string]workspaceblob.ObjectRef,
	name string, replacement workspaceblob.Blob, content []byte, limits workspaceblob.ConfirmationLimits) (candidate, error) {
	if store == nil || len(content) > maxReplacementBytes || replacement.Size != int64(len(content)) ||
		replacement.Size > limits.RawBytes {
		return candidate{}, fmt.Errorf("%w: invalid bounded replacement", workspaceblob.ErrInvalid)
	}
	// Confirm the base before using any of its references for a write. This also
	// bounds the reads below, including the traversal of unchanged subtrees.
	if err := store.ConfirmTree(base, refs, limits); err != nil {
		return candidate{}, fmt.Errorf("confirm base tree: %w", err)
	}
	entries, err := store.GetTree(base)
	if err != nil {
		return candidate{}, err
	}
	index := slices.IndexFunc(entries, func(entry workspaceblob.TreeEntry) bool { return entry.Name == name })
	if index < 0 || entries[index].Mode != workspaceblob.File || entries[index].OID == replacement.OID {
		return candidate{}, fmt.Errorf("%w: expected a changed root-level regular file", workspaceblob.ErrInvalid)
	}
	if previous, ok := refs[replacement.OID]; ok && previous != replacement {
		return candidate{}, fmt.Errorf("%w: conflicting replacement reference", workspaceblob.ErrInvalid)
	}
	entries[index].OID = replacement.OID
	// Keep only reachable references. A shared blob or subtree may still need a
	// reference that was removed from one root entry.
	reachable, err := collectReferences(store, entries, refs, replacement)
	if err != nil {
		return candidate{}, err
	}
	if err := store.Put(replacement, bytes.NewReader(content)); err != nil {
		return candidate{}, fmt.Errorf("put replacement: %w", err)
	}
	root, err := store.PutTree(entries, reachable)
	if err != nil {
		return candidate{}, fmt.Errorf("put candidate tree: %w", err)
	}
	if _, ok := reachable[root.OID]; ok {
		return candidate{}, fmt.Errorf("%w: candidate root is also a child", workspaceblob.ErrIntegrity)
	}
	reachable[root.OID] = workspaceblob.ObjectRef(root)
	if err := store.ConfirmTree(root, reachable, limits); err != nil {
		return candidate{}, fmt.Errorf("confirm candidate tree: %w", err)
	}
	return candidate{root: root, refs: reachable}, nil
}

// collectReferences walks the already-confirmed base subtrees, once per OID.
// The only new reference is the replacement blob. ConfirmTree will check the
// resulting candidate's complete closure, types and limits after PutTree.
func collectReferences(store *workspaceblob.Store, entries []workspaceblob.TreeEntry, base map[string]workspaceblob.ObjectRef,
	replacement workspaceblob.Blob) (map[string]workspaceblob.ObjectRef, error) {
	reachable := map[string]workspaceblob.ObjectRef{replacement.OID: replacement}
	pending := slices.Clone(entries)
	for len(pending) > 0 {
		entry := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if _, ok := reachable[entry.OID]; ok {
			continue
		}
		ref, ok := base[entry.OID]
		if !ok || ref.OID != entry.OID {
			return nil, fmt.Errorf("%w: missing or mismatched child reference", workspaceblob.ErrInvalid)
		}
		reachable[ref.OID] = ref
		if entry.Mode == workspaceblob.Directory {
			children, err := store.GetTree(workspaceblob.Tree(ref))
			if err != nil {
				return nil, err
			}
			pending = append(pending, children...)
		}
	}
	return reachable, nil
}
