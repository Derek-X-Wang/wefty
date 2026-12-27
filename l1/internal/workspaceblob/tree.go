package workspaceblob

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"slices"
	"strings"
)

// Bound one directory independently of the Workspace's eventual quota. The
// codec holds only one directory in memory; file contents remain streamed.
const (
	maxTreeBytes   = 8 << 20
	maxTreeEntries = 65536
	maxTreeName    = 255
)

// Tree is the reference to a Git tree's canonical body.
type Tree ObjectRef

// TreeMode is the exact on-disk Git mode (without leading zeroes).
type TreeMode string

const (
	File       TreeMode = "100644"
	Executable TreeMode = "100755"
	Symlink    TreeMode = "120000"
	Directory  TreeMode = "40000"
)

// TreeEntry names one immediate child. Names are raw Git path component bytes.
// The tree body stores only the Git OID; the caller must retain each object's
// independent digest and size in metadata, including for tree children.
type TreeEntry struct {
	Name string
	Mode TreeMode
	OID  string
}

// PutTree verifies each distinct immediate child's type, length and both
// digests in this Workspace, then durably publishes the canonical tree itself.
// references supplies the full reference for each OID, from the caller's
// Workspace metadata or successful uploads. Extra index entries are ignored.
// Git fsck also checks metadata object types and contents (for example,
// .gitmodules and .gitattributes). Full fsck compatibility requires a separate
// pre-ingestion check of the complete tree and its reachable objects.
// Before committing a version, the caller must establish durable publication
// of every reachable object (for example, with ConfirmTree). Reading a child
// is not proof of durable publication. Future pruning and publication must
// share the Workspace lock.
func (s *Store) PutTree(entries []TreeEntry, references map[string]ObjectRef) (Tree, error) {
	body, err := encodeTree(s.format, entries)
	if err != nil {
		return Tree{}, err
	}
	checked := make(map[string]bool)
	for _, entry := range entries {
		if checked[entry.OID] {
			continue
		}
		ref, ok := references[entry.OID]
		if !ok || ref.OID != entry.OID {
			return Tree{}, fmt.Errorf("%w: missing or mismatched child reference", ErrInvalid)
		}
		if entry.Mode == Directory {
			_, err = s.GetTree(Tree(ref))
		} else {
			err = s.Get(ref, io.Discard)
		}
		if err != nil {
			return Tree{}, fmt.Errorf("verify tree child %q: %w", entry.Name, err)
		}
		checked[entry.OID] = true
	}
	ref := ObjectRef{Size: int64(len(body))}
	object := s.format.objectHash()
	object.Write(ref.header("tree"))
	object.Write(body)
	ref.OID = hex.EncodeToString(object.Sum(nil))
	content := sha256.Sum256(body)
	ref.SHA256 = hex.EncodeToString(content[:])
	if err := s.putObject("tree", ref, bytes.NewReader(body)); err != nil {
		return Tree{}, err
	}
	return Tree(ref), nil
}

// GetTree returns entries only after the whole tree object has passed the
// loose-object integrity and canonical encoding checks. It does not traverse
// or verify children. As with Get, successful reading proves content integrity.
func (s *Store) GetTree(tree Tree) ([]TreeEntry, error) {
	if tree.Size < 0 || tree.Size > maxTreeBytes {
		return nil, ErrInvalid
	}
	var body bytes.Buffer
	if err := s.getObject("tree", ObjectRef(tree), &body); err != nil {
		return nil, err
	}
	entries, err := decodeTree(s.format, body.Bytes())
	if err != nil {
		return nil, fmt.Errorf("%w: malformed stored tree: %w", ErrIntegrity, err)
	}
	return entries, nil
}

func encodeTree(format ObjectFormat, entries []TreeEntry) ([]byte, error) {
	size, err := validateTree(format, entries)
	if err != nil {
		return nil, err
	}
	ordered := slices.Clone(entries)
	slices.SortFunc(ordered, compareTreeEntries)
	body := make([]byte, 0, size)
	for _, entry := range ordered {
		body = append(body, string(entry.Mode)...)
		body = append(body, ' ')
		body = append(body, entry.Name...)
		body = append(body, 0)
		body, err = hex.AppendDecode(body, []byte(entry.OID))
		if err != nil {
			return nil, ErrInvalid
		}
	}
	return body, nil
}

func decodeTree(format ObjectFormat, body []byte) ([]TreeEntry, error) {
	oidSize := format.oidSize()
	if oidSize == 0 || len(body) > maxTreeBytes {
		return nil, ErrInvalid
	}
	var entries []TreeEntry
	for len(body) > 0 {
		if len(entries) == maxTreeEntries {
			return nil, ErrInvalid
		}
		prefix, rest, ok := bytes.Cut(body, []byte{0})
		if !ok || len(rest) < oidSize || len(prefix) > 7+maxTreeName {
			return nil, ErrInvalid
		}
		mode, name, ok := bytes.Cut(prefix, []byte{' '})
		if !ok {
			return nil, ErrInvalid
		}
		entries = append(entries, TreeEntry{
			Name: string(name),
			Mode: TreeMode(mode),
			OID:  hex.EncodeToString(rest[:oidSize]),
		})
		body = rest[oidSize:]
	}
	if _, err := validateTree(format, entries); err != nil {
		return nil, err
	}
	if !slices.IsSortedFunc(entries, compareTreeEntries) {
		return nil, fmt.Errorf("%w: unordered tree name", ErrInvalid)
	}
	return entries, nil
}

func validateTree(format ObjectFormat, entries []TreeEntry) (int, error) {
	oidSize := format.oidSize()
	if oidSize == 0 || len(entries) > maxTreeEntries {
		return 0, ErrInvalid
	}
	names := make(map[string]bool, len(entries))
	kinds := make(map[string]bool, len(entries))
	size := 0
	for _, entry := range entries {
		switch entry.Mode {
		case File, Executable, Symlink, Directory:
		default:
			return 0, fmt.Errorf("%w: unsupported tree mode", ErrInvalid)
		}
		name := entry.Name
		if len(name) == 0 || len(name) > maxTreeName || strings.ContainsAny(name, "/\x00") ||
			name == "." || name == ".." || reservedTreeName(name, entry.Mode) {
			return 0, fmt.Errorf("%w: invalid tree name", ErrInvalid)
		}
		if len(entry.OID) != oidSize*2 || !lowerHexPattern.MatchString(entry.OID) ||
			strings.Trim(entry.OID, "0") == "" {
			return 0, fmt.Errorf("%w: invalid tree child OID", ErrInvalid)
		}
		if names[name] {
			return 0, fmt.Errorf("%w: duplicate tree name", ErrInvalid)
		}
		names[name] = true
		isDirectory := entry.Mode == Directory
		if previous, ok := kinds[entry.OID]; ok && previous != isDirectory {
			return 0, fmt.Errorf("%w: conflicting tree child types", ErrInvalid)
		}
		kinds[entry.OID] = isDirectory
		size += len(entry.Mode) + 1 + len(name) + 1 + oidSize
		if size > maxTreeBytes {
			return 0, fmt.Errorf("%w: oversized tree", ErrInvalid)
		}
	}
	return size, nil
}

// Git fsck checks filesystem aliases of .git on every platform, plus
// symlinks to special metadata names. Compare these aliases only for refusal;
// accepted names retain their exact bytes. See Git v2.52 fsck.c, path.c and
// utf8.c. General filesystem collisions belong to materialization.
func reservedTreeName(name string, mode TreeMode) bool {
	// Git's HFS+ comparison stops at malformed UTF-8, including U+FFFE and
	// U+FFFF, which Go's UTF-8 decoder accepts. Preserve the original name.
	hfsName := strings.ToValidUTF8(name, "\x00")
	if end := strings.IndexAny(hfsName, "\x00\ufffe\uffff"); end >= 0 {
		hfsName = hfsName[:end]
	}
	// HFS+ ignores these code points in the reserved names.
	hfs := strings.Map(func(r rune) rune {
		if r >= '\u200c' && r <= '\u200f' || r >= '\u202a' && r <= '\u202e' ||
			r >= '\u206a' && r <= '\u206f' || r == '\ufeff' {
			return -1
		}
		return lowerASCII(r)
	}, hfsName)
	if hfs == ".git" || mode == Symlink && gitMetadataName(hfs) {
		return true
	}
	// NTFS also treats backslashes as separators, trims trailing dots and
	// spaces, and supports alternate streams and short filename aliases.
	for _, part := range strings.Split(name, `\`) {
		base, _, _ := strings.Cut(part, ":")
		base = strings.Map(lowerASCII, strings.TrimRight(base, " ."))
		if base == ".git" || base == "git~1" || mode == Symlink &&
			(gitMetadataName(base) || gitMetadataShortName(base)) {
			return true
		}
	}
	return false
}

// Git's reserved names are ASCII and its comparisons fold only ASCII letters.
func lowerASCII(r rune) rune {
	if 'A' <= r && r <= 'Z' {
		return r + ('a' - 'A')
	}
	return r
}

func gitMetadataName(name string) bool {
	switch name {
	case ".gitmodules", ".gitignore", ".gitattributes", ".mailmap":
		return true
	}
	return false
}

func gitMetadataShortName(name string) bool {
	prefix, digits, ok := strings.Cut(name, "~")
	if !ok || len(name) != 8 || len(prefix) > 6 || len(digits) == 0 ||
		digits[0] == '0' || strings.Trim(digits, "0123456789") != "" {
		return false
	}
	if len(prefix) == 6 && len(digits) == 1 && digits[0] <= '4' {
		switch prefix {
		case "gitmod", "gitign", "gitatt", "mailma":
			return true
		}
	}
	for _, hashed := range []string{"gi7eba", "gi250a", "gi7d29", "maba30"} {
		if strings.HasPrefix(hashed, prefix) {
			return true
		}
	}
	return false
}

// Git orders a directory as though its name ended in '/', and other entries
// as though they ended in NUL. Exact duplicate names are checked separately.
func compareTreeEntries(a, b TreeEntry) int {
	left, right := a.Name, b.Name
	if a.Mode == Directory {
		left += "/"
	}
	if b.Mode == Directory {
		right += "/"
	}
	return strings.Compare(left, right)
}
