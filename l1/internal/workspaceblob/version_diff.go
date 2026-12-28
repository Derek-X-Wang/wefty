package workspaceblob

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"
)

type versionFile struct {
	path string // slash-separated raw Git name bytes
	mode TreeMode
	ref  ObjectRef
}

// trustedVersionManifest is an internal comparison input, currently supplied
// only by fixtures. A future caller must independently establish the owner,
// Workspace, immutable version and root, and verify the complete set of leaf
// paths and references against that root before constructing this value.
// complete is the caller's assertion of that walk; comparison itself proves
// neither completeness against storage nor authority or freshness of a copy.
// The caller must keep the manifest stable during comparison. Empty directories
// are outside this file comparison; a symlink is a leaf with a blob reference.
type trustedVersionManifest struct {
	owner, workspaceID, versionID string
	format                        ObjectFormat
	root                          Tree
	complete                      bool
	files                         []versionFile
}

type versionFileChange struct {
	before, after versionFile
}

type versionFileDiff struct {
	added, removed []versionFile
	changed        []versionFileChange
}

// compareVersionFiles reports changes at exact paths within one Workspace.
// Each list is ordered by raw path bytes, as in Git's expanded tree order.
// A path whose mode or object reference changes is changed, even if its bytes
// are unchanged. Moves appear as a removal and an addition.
func compareVersionFiles(before, after trustedVersionManifest) (versionFileDiff, error) {
	if before.owner != after.owner || before.workspaceID != after.workspaceID || before.format != after.format {
		return versionFileDiff{}, fmt.Errorf("%w: Workspace manifest scopes differ", ErrInvalid)
	}
	if before.versionID == after.versionID && before.root != after.root {
		return versionFileDiff{}, fmt.Errorf("%w: immutable version roots differ", ErrIntegrity)
	}
	objects := make(map[string]versionManifestObject)
	oldFiles, err := validateVersionFiles(before, objects)
	if err != nil {
		return versionFileDiff{}, err
	}
	newFiles, err := validateVersionFiles(after, objects)
	if err != nil {
		return versionFileDiff{}, err
	}
	if before.root == after.root && !slices.Equal(oldFiles, newFiles) {
		return versionFileDiff{}, fmt.Errorf("%w: one root has different file manifests", ErrIntegrity)
	}

	var result versionFileDiff
	for len(oldFiles) != 0 && len(newFiles) != 0 {
		oldFile, newFile := oldFiles[0], newFiles[0]
		switch strings.Compare(oldFile.path, newFile.path) {
		case -1:
			result.removed = append(result.removed, oldFile)
			oldFiles = oldFiles[1:]
		case 1:
			result.added = append(result.added, newFile)
			newFiles = newFiles[1:]
		default:
			if oldFile != newFile {
				result.changed = append(result.changed, versionFileChange{before: oldFile, after: newFile})
			}
			oldFiles, newFiles = oldFiles[1:], newFiles[1:]
		}
	}
	result.removed = append(result.removed, oldFiles...)
	result.added = append(result.added, newFiles...)
	return result, nil
}

type versionManifestObject struct {
	ref  ObjectRef
	tree bool
}

func validateVersionFiles(manifest trustedVersionManifest, objects map[string]versionManifestObject) ([]versionFile, error) {
	version, hasPrefix := strings.CutPrefix(manifest.versionID, "workspace_version_")
	if !manifest.complete || manifest.files == nil || manifest.owner == "" || len(manifest.owner) > 255 ||
		manifest.owner != strings.TrimSpace(manifest.owner) || !utf8.ValidString(manifest.owner) ||
		!workspaceIDPattern.MatchString(manifest.workspaceID) || !hasPrefix ||
		len(version) != 32 || !lowerHexPattern.MatchString(version) || manifest.format.oidSize() == 0 {
		return nil, fmt.Errorf("%w: incomplete or invalid Workspace version manifest", ErrInvalid)
	}
	// The existing reference check only needs the fixed object format.
	validator := Store{format: manifest.format}
	checkObject := func(ref ObjectRef, tree bool) error {
		if err := validator.validate(ref); err != nil || strings.Trim(ref.OID, "0") == "" {
			return ErrInvalid
		}
		object := versionManifestObject{ref: ref, tree: tree}
		if previous, ok := objects[ref.OID]; ok && previous != object {
			return fmt.Errorf("%w: conflicting manifest object reference or type", ErrIntegrity)
		}
		objects[ref.OID] = object
		return nil
	}
	if manifest.root.Size > maxTreeBytes || (manifest.root.Size == 0 && len(manifest.files) != 0) {
		return nil, ErrInvalid
	}
	if err := checkObject(ObjectRef(manifest.root), true); err != nil {
		return nil, err
	}

	paths := make(map[string]bool, len(manifest.files))
	for _, file := range manifest.files {
		switch file.mode {
		case File, Executable, Symlink:
		default:
			return nil, fmt.Errorf("%w: unsupported file mode", ErrInvalid)
		}
		if err := checkObject(file.ref, false); err != nil {
			return nil, err
		}
		components := strings.Split(file.path, "/")
		for i, name := range components {
			mode := Directory
			if i == len(components)-1 {
				mode = file.mode
			}
			if _, err := validateTree(manifest.format, []TreeEntry{{Name: name, Mode: mode, OID: file.ref.OID}}); err != nil {
				return nil, err
			}
		}
		if paths[file.path] {
			return nil, fmt.Errorf("%w: duplicate manifest path", ErrInvalid)
		}
		paths[file.path] = true
	}
	for path := range paths {
		// Every ancestor must be a directory in this manifest, including when
		// another leaf is a symlink. No filesystem resolution is involved.
		for end := strings.LastIndexByte(path, '/'); end >= 0; end = strings.LastIndexByte(path, '/') {
			path = path[:end]
			if paths[path] {
				return nil, fmt.Errorf("%w: manifest path has a leaf ancestor", ErrInvalid)
			}
		}
	}
	ordered := slices.Clone(manifest.files)
	slices.SortFunc(ordered, func(a, b versionFile) int { return strings.Compare(a.path, b.path) })
	return ordered, nil
}
