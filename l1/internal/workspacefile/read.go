// Package workspacefile provides a fixture-only point read within a Workspace
// version. It has no production caller.
package workspacefile

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

const (
	maxPathComponents = 16
	maxComponentBytes = 255
	maxTreeBytes      = 128 << 10
	maxReadBytes      = 1 << 20
)

// ReadFile returns exact bytes of one regular or executable file, resolving
// literal Git path components relative to root. The caller supplies a Store
// for the exact Workspace, its independently trusted version root, and full
// independently trusted references keyed by OID for every selected child.
// These inputs must remain stable during the read.
//
// Only the trees along the requested path and the final blob are verified.
// Sibling objects are neither read nor confirmed. Path depth, individual tree
// body size and cumulative uncompressed bytes (including the file) are capped.
// The underlying Store assumes private immutable loose-object storage and its
// read methods do not expose a compressed-byte budget.
//
// An error always returns nil bytes, including after a failed blob verification.
// Only an absent entry in a verified tree matches fs.ErrNotExist. A missing
// backing object for a trusted reference matches workspaceblob.ErrIntegrity.
func ReadFile(store *workspaceblob.Store, root workspaceblob.Tree, references map[string]workspaceblob.ObjectRef, components []string) ([]byte, error) {
	if store == nil || len(components) == 0 || len(components) > maxPathComponents {
		return nil, workspaceblob.ErrInvalid
	}
	for _, name := range components {
		if len(name) == 0 || len(name) > maxComponentBytes || name == "." || name == ".." || strings.ContainsAny(name, "/\x00") {
			return nil, fmt.Errorf("%w: invalid path component", workspaceblob.ErrInvalid)
		}
	}
	ref := workspaceblob.ObjectRef(root)
	if other, ok := references[root.OID]; ok && other != ref {
		return nil, fmt.Errorf("%w: conflicting root reference", workspaceblob.ErrInvalid)
	}
	remaining := int64(maxReadBytes)
	for i, name := range components {
		if ref.Size < 0 || ref.Size > maxTreeBytes || ref.Size > remaining {
			return nil, fmt.Errorf("%w: tree byte limit exceeded", workspaceblob.ErrInvalid)
		}
		remaining -= ref.Size
		entries, err := store.GetTree(workspaceblob.Tree(ref))
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil, fmt.Errorf("%w: missing path tree: %v", workspaceblob.ErrIntegrity, err)
			}
			return nil, fmt.Errorf("verify path tree: %w", err)
		}
		var child workspaceblob.TreeEntry
		for _, entry := range entries {
			if entry.Name == name {
				child = entry
				break
			}
		}
		if child.Name == "" {
			return nil, fmt.Errorf("path component %q: %w", name, fs.ErrNotExist)
		}
		last := i == len(components)-1
		if (!last && child.Mode != workspaceblob.Directory) ||
			(last && child.Mode != workspaceblob.File && child.Mode != workspaceblob.Executable) {
			return nil, fmt.Errorf("%w: unsupported path component mode", workspaceblob.ErrInvalid)
		}
		var ok bool
		ref, ok = references[child.OID]
		if !ok || ref.OID != child.OID {
			return nil, fmt.Errorf("%w: missing or mismatched child reference", workspaceblob.ErrInvalid)
		}
	}
	if ref.Size < 0 || ref.Size > remaining {
		return nil, fmt.Errorf("%w: file byte limit exceeded", workspaceblob.ErrInvalid)
	}
	var body bytes.Buffer
	if err := store.Get(ref, &body); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, fmt.Errorf("%w: missing file object: %v", workspaceblob.ErrIntegrity, err)
		}
		return nil, fmt.Errorf("verify file: %w", err)
	}
	return body.Bytes(), nil
}
