package workspaceblob

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/Derek-X-Wang/wefty/internal/durable"
)

// ConfirmationLimits bounds one walk. Every limit must be positive. Depth
// counts objects on the longest root-to-leaf path (the root has depth one).
// Objects and bytes count each distinct reachable OID once; Entries counts
// every entry in each distinct reachable tree, including repeated child OIDs.
// RawBytes counts uncompressed bodies and StoredBytes counts loose file sizes.
type ConfirmationLimits struct {
	Depth       int
	Objects     int
	Entries     int
	RawBytes    int64
	StoredBytes int64
}

// Test seams limited to confirmation, leaving Put and Get independent.
var (
	syncConfirmedFile = (*os.File).Sync
	syncConfirmedDir  = durable.SyncDir
)

// ConfirmTree verifies and syncs the entire tree reachable from root, using
// complete references from this Workspace alone. references must contain every
// reachable child; unrelated entries are ignored. The caller must keep the
// references stable throughout the walk.
//
// L1 must already have durably provisioned the Workspace directory and its
// ancestors. It must hold the future Workspace lock against pruning, removal
// and mutation through confirmation and the version transaction. Only exclusive
// ownership of an unpublished Workspace is equivalent to that lock. It requires
// all of the following, from Create until the outcome of the transaction that
// publishes the Workspace is known:
//   - Create made the directory for a fresh random ID, so no earlier owner exists;
//   - only the creating call uses this Store, and it gives the ID to nobody;
//   - no committed row names the ID;
//   - pruning, removal and startup cleanup leave a directory with no committed
//     Workspace row alone, because a live creator may own it. A cleaner that
//     wants such directories must first exclude every creator.
//
// A published Workspace always needs the lock.
//
// This method relies on the private, immutable loose-object layout; it does
// not implement those lifecycle operations. A nil error means all reachable objects passed
// verification and the file and directory syncs below the provisioned root
// succeeded. As with durable.SyncDir, storage must honor the platform's sync
// guarantees (Go on Darwin can fall back to fsync if F_FULLFSYNC is unsupported).
// Failure confers no confirmation of the tree, even if some syncs succeeded.
func (s *Store) ConfirmTree(root Tree, references map[string]ObjectRef, limits ConfirmationLimits) error {
	_, err := s.ConfirmTreeReferences(root, references, limits)
	return err
}

// ConfirmTreeReferences has the same requirements as ConfirmTree. On success
// it returns exactly the reachable child references, excluding the root and
// ignoring unrelated input. No reference set escapes a failed confirmation.
func (s *Store) ConfirmTreeReferences(root Tree, references map[string]ObjectRef, limits ConfirmationLimits) (reachable map[string]ObjectRef, err error) {
	if err := s.validateReferenceWalk(root, references, limits); err != nil {
		return nil, err
	}
	objects, err := openDirectory(s.root, "objects", false)
	if err != nil {
		return nil, err
	}
	defer func() {
		err = errors.Join(err, objects.Close())
		if err != nil {
			reachable = nil
		}
	}()
	reachable, err = s.walkReferences(root, references, limits, func(kind string, ref ObjectRef, storedBytes *int64) ([]TreeEntry, error) {
		return s.readReferencedObject(objects, kind, ref, storedBytes, true, false)
	})
	if err != nil {
		return nil, err
	}
	// Each fanout directory has already been synced after its verified file.
	// Persist their names in objects, then objects' name in the Workspace root.
	if err := syncConfirmedDir(objects); err != nil {
		return nil, err
	}
	if err := syncConfirmedDir(s.root); err != nil {
		return nil, err
	}
	return reachable, nil
}

// CheckTreeReferences verifies the exact reference set's shape and tree
// bodies without syncing or opening blobs. It is for metadata already
// independently trusted at publication. A point reader must still verify
// the selected blob against its recorded reference. The tree reads retain
// GetTree's existing compressed-byte behavior, while the walk bounds raw
// bytes, depth, entries and objects.
func (s *Store) CheckTreeReferences(root Tree, references map[string]ObjectRef, limits ConfirmationLimits) error {
	if err := s.validateReferenceWalk(root, references, limits); err != nil {
		return err
	}
	reachable, err := s.walkReferences(root, references, limits, func(kind string, ref ObjectRef, _ *int64) ([]TreeEntry, error) {
		if kind == "tree" {
			return s.GetTree(Tree(ref))
		}
		return nil, nil
	})
	if err != nil {
		return err
	}
	if len(reachable) != len(references) {
		return fmt.Errorf("%w: extraneous recorded references", ErrInvalid)
	}
	return nil
}

// CheckCompleteTreeReferences checks the exact recorded child set and every
// reachable tree and blob against its trusted reference, using the same bounds
// as confirmation. The caller must hold the Workspace lifecycle protection
// and keep the reference map stable. Each distinct object is read once; blob
// bodies are discarded. This read-only check grants neither authority nor
// durability confirmation and returns no content.
func (s *Store) CheckCompleteTreeReferences(root Tree, references map[string]ObjectRef, limits ConfirmationLimits) error {
	return s.checkCompleteTreeReferences(root, references, limits, false)
}

func (s *Store) checkCompleteTreeReferences(root Tree, references map[string]ObjectRef, limits ConfirmationLimits, screen bool) (err error) {
	if err := s.validateReferenceWalk(root, references, limits); err != nil {
		return err
	}
	objects, err := openDirectory(s.root, "objects", false)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, objects.Close()) }()
	reachable, err := s.walkReferences(root, references, limits, func(kind string, ref ObjectRef, storedBytes *int64) ([]TreeEntry, error) {
		return s.readReferencedObject(objects, kind, ref, storedBytes, false, screen)
	})
	if err != nil {
		return err
	}
	if len(reachable) != len(references) {
		return fmt.Errorf("%w: extraneous recorded references", ErrInvalid)
	}
	return nil
}

func (s *Store) validateReferenceWalk(root Tree, references map[string]ObjectRef, limits ConfirmationLimits) error {
	if limits.Depth <= 0 || limits.Objects <= 0 || limits.Entries <= 0 ||
		limits.RawBytes <= 0 || limits.StoredBytes <= 0 {
		return fmt.Errorf("%w: confirmation requires positive limits", ErrInvalid)
	}
	if err := s.validate(ObjectRef(root)); err != nil {
		return err
	}
	if ref, ok := references[root.OID]; ok && ref != ObjectRef(root) {
		return fmt.Errorf("%w: conflicting root reference", ErrInvalid)
	}
	return nil
}

func (s *Store) walkReferences(root Tree, references map[string]ObjectRef, limits ConfirmationLimits,
	visitObject func(string, ObjectRef, *int64) ([]TreeEntry, error)) (map[string]ObjectRef, error) {
	// Depth-first traversal with a postorder height for each completed object.
	// Height zero in seen means the object is on the active path. A completed
	// shared subtree still contributes its entire height on subsequent paths.
	type visit struct {
		ref    ObjectRef
		kind   string
		height int
	}
	type frame struct {
		visit
		children []TreeEntry
	}
	seen := make(map[string]visit)
	stack := []frame{{visit: visit{ref: ObjectRef(root), kind: "tree"}}}
	for len(stack) != 0 {
		current := &stack[len(stack)-1]
		if current.height == 0 {
			if len(stack) > limits.Depth {
				return nil, fmt.Errorf("%w: confirmation depth limit exceeded", ErrInvalid)
			}
			if err := s.validate(current.ref); err != nil {
				return nil, err
			}
			if previous, ok := seen[current.ref.OID]; ok {
				if previous.ref != current.ref || previous.kind != current.kind {
					return nil, fmt.Errorf("%w: conflicting reachable object reference or type", ErrIntegrity)
				}
				if previous.height == 0 {
					return nil, fmt.Errorf("%w: cycle in reachable tree", ErrIntegrity)
				}
				if previous.height > limits.Depth-len(stack)+1 {
					return nil, fmt.Errorf("%w: confirmation depth limit exceeded", ErrInvalid)
				}
				current.height = previous.height
			} else {
				if len(seen) == limits.Objects || current.ref.Size > limits.RawBytes {
					return nil, fmt.Errorf("%w: confirmation object or raw byte limit exceeded", ErrInvalid)
				}
				limits.RawBytes -= current.ref.Size
				entries, err := visitObject(current.kind, current.ref, &limits.StoredBytes)
				if err != nil {
					return nil, fmt.Errorf("confirm %s %s: %w", current.kind, current.ref.OID, err)
				}
				if len(entries) > limits.Entries {
					return nil, fmt.Errorf("%w: confirmation entry limit exceeded", ErrInvalid)
				}
				limits.Entries -= len(entries)
				seen[current.ref.OID] = current.visit
				current.children = entries
				current.height = 1
			}
		}
		if len(current.children) != 0 {
			child := current.children[0]
			current.children = current.children[1:]
			ref, ok := references[child.OID]
			if !ok || ref.OID != child.OID {
				return nil, fmt.Errorf("%w: missing or mismatched child reference", ErrInvalid)
			}
			kind := "blob"
			if child.Mode == Directory {
				kind = "tree"
			}
			stack = append(stack, frame{visit: visit{ref: ref, kind: kind}})
			continue
		}
		seen[current.ref.OID] = current.visit
		height := current.height
		stack = stack[:len(stack)-1]
		if len(stack) != 0 {
			parent := &stack[len(stack)-1]
			parent.height = max(parent.height, height+1)
		}
	}
	reachable := make(map[string]ObjectRef, len(seen)-1)
	for oid, object := range seen {
		if oid != root.OID {
			reachable[oid] = object.ref
		}
	}
	return reachable, nil
}

func (s *Store) readReferencedObject(objects *os.Root, kind string, ref ObjectRef, storedBytes *int64, confirm, screen bool) (entries []TreeEntry, err error) {
	if kind == "tree" && ref.Size > maxTreeBytes {
		return nil, ErrInvalid
	}
	if screen && kind == "blob" && ref.Size > maxScreenedTextBytes {
		return nil, ErrScreeningIncomplete
	}
	dir, err := openDirectory(objects, ref.OID[:2], false)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	var body bytes.Buffer
	dst := io.Writer(io.Discard)
	if kind == "tree" || screen {
		dst = &body
	}
	if err := s.read(dir, kind, ref, dst, storedBytes, confirm); err != nil {
		return nil, err
	}
	if kind == "tree" {
		entries, err = decodeTree(s.format, body.Bytes())
		if err != nil {
			return nil, fmt.Errorf("%w: malformed stored tree: %w", ErrIntegrity, err)
		}
	}
	if screen {
		if kind == "tree" {
			// Every immediate name is examined, even when its child OID was
			// already visited. Component-only rules also cover shared trees.
			for _, entry := range entries {
				if err := screenEntry(entry); err != nil {
					return nil, err
				}
			}
		} else if err := screenText(body.Bytes()); err != nil {
			return nil, err
		}
	}
	if confirm {
		if err := syncConfirmedDir(dir); err != nil {
			return nil, err
		}
	}
	return entries, nil
}
