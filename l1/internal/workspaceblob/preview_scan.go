package workspaceblob

import (
	"bytes"
	"fmt"
	"io"
	"slices"
	"strings"
)

// scanLimits counts expanded placements, including the root (depth one).
// RawBytes counts the uncompressed object body at every placement, including
// tree bodies. All limits must be positive. A shared tree is visited again for
// each path that names it, just as its children would appear at a destination.
type scanLimits struct {
	Paths    int
	Depth    int
	RawBytes int64
}

// Keep the amount of link data retained by the preview small. Other file
// contents are verified by streaming them to io.Discard.
const maxPreviewLinkBytes = 4096

type scannedPath struct {
	path       string // slash-separated original bytes; empty for the root
	mode       TreeMode
	ref        ObjectRef
	empty      bool
	linkTarget string
}

type scannedTree struct {
	paths    []scannedPath
	rawBytes int64
}

// scanTree is an internal, read-only walk for synthetic previews. The caller
// supplies independently trusted references for every reachable object,
// including the root, from the bound Workspace alone. The store and map must
// remain stable for the walk. Unrelated references are ignored. A successful
// result means every placed object passed Get or GetTree in full.
func (s *Store) scanTree(rootOID string, references map[string]ObjectRef, limits scanLimits) (*scannedTree, error) {
	if limits.Paths <= 0 || limits.Depth <= 0 || limits.RawBytes <= 0 {
		return nil, fmt.Errorf("%w: scan requires positive limits", ErrInvalid)
	}
	result := &scannedTree{}
	active := make(map[string]bool)
	read := func(path, oid string, mode TreeMode, depth int) ([]TreeEntry, error) {
		if len(result.paths) == limits.Paths || depth > limits.Depth {
			return nil, fmt.Errorf("%w: expanded path or depth limit exceeded", ErrInvalid)
		}
		ref, ok := references[oid]
		if !ok || ref.OID != oid {
			return nil, fmt.Errorf("%w: missing or mismatched reference for %q", ErrInvalid, path)
		}
		if err := s.validate(ref); err != nil {
			return nil, err
		}
		if ref.Size > limits.RawBytes-result.rawBytes {
			return nil, fmt.Errorf("%w: expanded raw byte limit exceeded", ErrInvalid)
		}
		entry := scannedPath{path: path, mode: mode, ref: ref}
		var children []TreeEntry
		var err error
		switch mode {
		case Directory:
			if active[oid] {
				return nil, fmt.Errorf("%w: cycle in reachable tree", ErrIntegrity)
			}
			children, err = s.GetTree(Tree(ref))
			entry.empty = len(children) == 0
		case Symlink:
			if ref.Size > maxPreviewLinkBytes {
				return nil, fmt.Errorf("%w: oversized link target at %q", ErrInvalid, path)
			}
			var target bytes.Buffer
			err = s.Get(ref, &target)
			entry.linkTarget = target.String()
		case File, Executable:
			err = s.Get(ref, io.Discard)
		default:
			return nil, fmt.Errorf("%w: unsupported mode", ErrInvalid)
		}
		if err != nil {
			return nil, fmt.Errorf("read %q: %w", path, err)
		}
		result.paths = append(result.paths, entry)
		result.rawBytes += ref.Size
		return children, nil
	}

	// Keep only active directory frames. Completing a directory removes it
	// from the ancestry, so a later acyclic placement can expand it normally.
	type frame struct {
		path     string
		oid      string
		children []TreeEntry
	}
	children, err := read("", rootOID, Directory, 1)
	if err != nil {
		return nil, err
	}
	active[rootOID] = true
	stack := []frame{{oid: rootOID, children: children}}
	for len(stack) != 0 {
		parent := &stack[len(stack)-1]
		if len(parent.children) == 0 {
			delete(active, parent.oid)
			stack = stack[:len(stack)-1]
			continue
		}
		child := parent.children[0]
		parent.children = parent.children[1:]
		path := child.Name
		if parent.path != "" {
			path = parent.path + "/" + path
		}
		children, err := read(path, child.OID, child.Mode, len(stack)+1)
		if err != nil {
			return nil, err
		}
		if child.Mode == Directory {
			active[child.OID] = true
			stack = append(stack, frame{path: path, oid: child.OID, children: children})
		}
	}
	slices.SortFunc(result.paths, func(a, b scannedPath) int {
		return strings.Compare(a.path, b.path)
	})
	return result, nil
}
