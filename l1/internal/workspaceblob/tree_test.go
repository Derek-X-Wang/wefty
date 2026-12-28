package workspaceblob

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func treeReference(format ObjectFormat, body []byte) Tree {
	raw := sha256.Sum256(body)
	object := fmt.Appendf(nil, "tree %d\x00", len(body))
	object = append(object, body...)
	oid := sha256.Sum256(object)
	ref := Tree{OID: hex.EncodeToString(oid[:]), SHA256: hex.EncodeToString(raw[:]), Size: int64(len(body))}
	if format == SHA1 {
		short := sha1.Sum(object)
		ref.OID = hex.EncodeToString(short[:])
	}
	return ref
}

func rawTreeEntry(mode, name, oid string) []byte {
	id, err := hex.DecodeString(oid)
	if err != nil {
		panic(err)
	}
	return append([]byte(mode+" "+name+"\x00"), id...)
}

func TestTreeRoundTrip(t *testing.T) {
	for _, format := range []ObjectFormat{SHA1, SHA256} {
		t.Run(string(format), func(t *testing.T) {
			s, path := openTestStore(t, t.TempDir(), workspaceA, format)
			gitStore, gitPath := openTestStore(t, t.TempDir(), workspaceA, format)
			for _, dir := range []string{path, gitPath} {
				testGit(t, dir, nil, "init", "--bare", "--template=", "--object-format="+string(format))
			}
			// Git creates its own loose objects in a separate store, so reads of
			// that store cannot accidentally exercise objects written by Put.
			checkTree := func(tree Tree, want []TreeEntry) {
				t.Helper()
				var body []byte
				var input bytes.Buffer
				for _, entry := range want {
					body = append(body, rawTreeEntry(string(entry.Mode), entry.Name, entry.OID)...)
					mode, kind := string(entry.Mode), "blob"
					if entry.Mode == Directory {
						mode, kind = "040000", "tree"
					}
					fmt.Fprintf(&input, "%s %s %s\t%s\x00", mode, kind, entry.OID, entry.Name)
				}
				if tree != treeReference(format, body) {
					t.Fatalf("tree reference = %+v; want %+v", tree, treeReference(format, body))
				}
				if oid := testGit(t, gitPath, input.Bytes(), "mktree", "-z"); string(oid) != tree.OID+"\n" {
					t.Fatalf("Git tree OID = %q; want %s", oid, tree.OID)
				}
				for _, dir := range []string{path, gitPath} {
					if raw := testGit(t, dir, nil, "cat-file", "tree", tree.OID); !bytes.Equal(raw, body) {
						t.Fatalf("tree bytes in %s = %x; want %x", dir, raw, body)
					}
				}
				if got, err := gitStore.GetTree(tree); err != nil || !slices.Equal(got, want) {
					t.Fatalf("GetTree of Git object = %v, %v; want %v", got, err, want)
				}
			}
			file := reference(format, "content\r\n\x00\xff")
			link := reference(format, "a.c")
			metadata := reference(format, "# Git metadata\n")
			attributes := reference(format, "a.c text eol=crlf\n")
			blobs := map[Blob]string{
				file:       "content\r\n\x00\xff",
				link:       "a.c",
				metadata:   "# Git metadata\n",
				attributes: "a.c text eol=crlf\n",
			}
			refs := make(map[string]ObjectRef)
			for ref, payload := range blobs {
				if err := s.Put(ref, strings.NewReader(payload)); err != nil {
					t.Fatal(err)
				}
				if raw := testGit(t, path, nil, "cat-file", "blob", ref.OID); string(raw) != payload {
					t.Fatalf("Git blob bytes = %q; want %q", raw, payload)
				}
				if oid := testGit(t, gitPath, []byte(payload), "hash-object", "-w", "--stdin", "--no-filters"); string(oid) != ref.OID+"\n" {
					t.Fatalf("Git blob OID = %q; want %s", oid, ref.OID)
				}
				checkGet(t, gitStore, ref, payload)
				refs[ref.OID] = ref
			}
			empty, err := s.PutTree(nil, nil)
			if err != nil || empty != treeReference(format, nil) {
				t.Fatalf("empty tree = %+v, %v", empty, err)
			}
			if entries, err := s.GetTree(empty); err != nil || len(entries) != 0 {
				t.Fatalf("empty tree read = %v, %v", entries, err)
			}
			checkTree(empty, nil)
			refs[empty.OID] = ObjectRef(empty)
			childEntries := []TreeEntry{
				{Name: "empty", Mode: Directory, OID: empty.OID},
				{Name: "nested", Mode: File, OID: file.OID},
			}
			child, err := s.PutTree(childEntries, refs)
			if err != nil {
				t.Fatal(err)
			}
			checkTree(child, childEntries)
			refs[child.OID] = ObjectRef(child)
			// A directory named a sorts after a.c and before a0. Raw non-UTF-8
			// names, spaces and case/normalization distinctions are object bytes;
			// no filesystem checkout is needed to represent them.
			want := []TreeEntry{
				{Name: ".gitattributes", Mode: File, OID: attributes.OID},
				{Name: ".gitmodules", Mode: File, OID: metadata.OID},
				{Name: ".g\u0130t", Mode: File, OID: file.OID},
				{Name: ".g\u0130tmodules", Mode: Symlink, OID: link.OID},
				{Name: "Case", Mode: File, OID: file.OID},
				{Name: "a.c", Mode: File, OID: file.OID},
				{Name: "a", Mode: Directory, OID: child.OID},
				{Name: "a0", Mode: Executable, OID: file.OID},
				{Name: "case", Mode: File, OID: file.OID},
				{Name: "e\u0301", Mode: File, OID: file.OID},
				{Name: "link", Mode: Symlink, OID: link.OID},
				{Name: "raw \xff", Mode: File, OID: file.OID},
				{Name: "shared", Mode: Directory, OID: child.OID},
				{Name: "\u00e9", Mode: File, OID: file.OID},
			}
			input := slices.Clone(want)
			slices.Reverse(input)
			original := slices.Clone(input)
			root, err := s.PutTree(input, refs)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(input, original) {
				t.Fatal("PutTree mutated caller entries")
			}
			checkTree(root, want)
			got, err := s.GetTree(root)
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("GetTree = %v, %v; want %v", got, err, want)
			}
			if again, err := s.PutTree(got, refs); err != nil || again != root {
				t.Fatalf("round-trip = %+v, %v", again, err)
			}
			got[0].Name = "changed"
			if again, err := s.GetTree(root); err != nil || !slices.Equal(again, want) {
				t.Fatalf("immutable tree changed: %v, %v", again, err)
			}
			// Check the entire graph rooted at the same tree in both stores.
			for _, dir := range []string{path, gitPath} {
				testGit(t, dir, nil, "fsck", "--full", "--strict", root.OID)
			}
		})
	}
}

func TestTreeRejectsInvalidEntries(t *testing.T) {
	oid := reference(SHA1, "x").OID
	valid := TreeEntry{Name: "a", Mode: File, OID: oid}
	for _, name := range []string{"", ".", "..", "/absolute", "a/b", "a\x00b", ".git", ".GiT", strings.Repeat("x", maxTreeName+1)} {
		bad := valid
		bad.Name = name
		if _, err := encodeTree(SHA1, []TreeEntry{bad}); !errors.Is(err, ErrInvalid) {
			t.Errorf("invalid name %q: %v", name, err)
		}
	}
	for _, mode := range []TreeMode{"", "040000", "160000", "100600", "100664"} {
		bad := valid
		bad.Mode = mode
		if _, err := encodeTree(SHA1, []TreeEntry{bad}); !errors.Is(err, ErrInvalid) {
			t.Errorf("invalid mode %q: %v", mode, err)
		}
	}
	for _, id := range []string{"", strings.ToUpper(oid), reference(SHA256, "x").OID, strings.Repeat("0", 40), strings.Repeat("z", 40)} {
		bad := valid
		bad.OID = id
		if _, err := encodeTree(SHA1, []TreeEntry{bad}); !errors.Is(err, ErrInvalid) {
			t.Errorf("invalid ID %q: %v", id, err)
		}
	}
	for _, entries := range [][]TreeEntry{
		{valid, valid},
		{valid, {Name: "a.c", Mode: File, OID: oid}, {Name: "a", Mode: Directory, OID: reference(SHA1, "other").OID}},
		{valid, {Name: "b", Mode: Directory, OID: oid}},
	} {
		if _, err := encodeTree(SHA1, entries); !errors.Is(err, ErrInvalid) {
			t.Errorf("invalid tree %v: %v", entries, err)
		}
	}
	if _, err := encodeTree("unknown", nil); !errors.Is(err, ErrInvalid) {
		t.Errorf("unknown format: %v", err)
	}
}

func TestTreeRejectsGitReservedAliases(t *testing.T) {
	oid := reference(SHA1, "x").OID
	for _, entry := range []TreeEntry{
		{Name: ".git.", Mode: File, OID: oid},
		{Name: ".GIT ", Mode: Directory, OID: oid},
		{Name: ".g\u200cit", Mode: File, OID: oid},
		{Name: ".git\xff", Mode: File, OID: oid},
		{Name: "git~1", Mode: File, OID: oid},
		{Name: `a\.git`, Mode: File, OID: oid},
		{Name: ".git:stream", Mode: File, OID: oid},
		{Name: ".gitmodules", Mode: Symlink, OID: oid},
		{Name: ".gitmodules\xff", Mode: Symlink, OID: oid},
		{Name: ".GitIgnore.", Mode: Symlink, OID: oid},
		{Name: ".gitattributes\ufeff", Mode: Symlink, OID: oid},
		{Name: ".mailmap", Mode: Symlink, OID: oid},
		{Name: "GITMOD~2", Mode: Symlink, OID: oid},
		{Name: "gi7eba~1", Mode: Symlink, OID: oid},
	} {
		if _, err := encodeTree(SHA1, []TreeEntry{entry}); !errors.Is(err, ErrInvalid) {
			t.Errorf("reserved entry %+v encoded: %v", entry, err)
		}
		if _, err := decodeTree(SHA1, rawTreeEntry(string(entry.Mode), entry.Name, oid)); !errors.Is(err, ErrInvalid) {
			t.Errorf("reserved entry %+v decoded: %v", entry, err)
		}
	}
	// The codec preserves ordinary metadata files and raw names. Git fsck's
	// separate metadata type/content checks can reject a .gitmodules directory.
	for _, entry := range []TreeEntry{
		{Name: ".gitignore", Mode: File, OID: oid},
		{Name: ".gitmodules", Mode: File, OID: oid},
		{Name: ".gitmodules", Mode: Directory, OID: treeReference(SHA1, nil).OID},
		{Name: `.git-notes`, Mode: File, OID: oid},
		{Name: `raw\name`, Mode: File, OID: oid},
		{Name: strings.Repeat("x", maxTreeName), Mode: File, OID: oid},
	} {
		body, err := encodeTree(SHA1, []TreeEntry{entry})
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeTree(SHA1, body)
		if err != nil || !slices.Equal(got, []TreeEntry{entry}) {
			t.Fatalf("valid entry round-trip %+v: %v, %v", entry, got, err)
		}
	}
}

func TestTreeReservedNamesUseASCIICaseFolding(t *testing.T) {
	for _, format := range []ObjectFormat{SHA1, SHA256} {
		t.Run(string(format), func(t *testing.T) {
			oid := reference(format, "x").OID
			for _, entry := range []TreeEntry{
				{Name: ".g\u0130t", Mode: File, OID: oid},
				{Name: ".g\u0130tmodules", Mode: Symlink, OID: oid},
				{Name: "raw\\.g\u0130t", Mode: File, OID: oid},
			} {
				want := rawTreeEntry(string(entry.Mode), entry.Name, oid)
				body, err := encodeTree(format, []TreeEntry{entry})
				if err != nil || !slices.Equal(body, want) {
					t.Fatalf("valid name %q encoded as %x: %v", entry.Name, body, err)
				}
				got, err := decodeTree(format, want)
				if err != nil || !slices.Equal(got, []TreeEntry{entry}) {
					t.Fatalf("valid name %q decoded as %v: %v", entry.Name, got, err)
				}
			}
		})
	}
}

func TestTreeReservedNamesStopAtGitInvalidUTF8(t *testing.T) {
	for _, format := range []ObjectFormat{SHA1, SHA256} {
		t.Run(string(format), func(t *testing.T) {
			oid := reference(format, "x").OID
			for _, suffix := range []string{"\ufffe", "\uffff"} {
				for _, entry := range []TreeEntry{
					{Name: ".git" + suffix, Mode: File, OID: oid},
					{Name: ".gitmodules" + suffix, Mode: Symlink, OID: oid},
				} {
					if _, err := encodeTree(format, []TreeEntry{entry}); !errors.Is(err, ErrInvalid) {
						t.Errorf("reserved name %q encoded: %v", entry.Name, err)
					}
					if _, err := decodeTree(format, rawTreeEntry(string(entry.Mode), entry.Name, oid)); !errors.Is(err, ErrInvalid) {
						t.Errorf("reserved name %q decoded: %v", entry.Name, err)
					}
				}
			}
			// A genuine U+FFFD and noncharacters outside a reserved match remain
			// valid raw names, including a malformed prefix of a reserved name.
			for _, name := range []string{".git\ufffd", "ordinary\ufffe", "ordinary\uffff", ".gi\ufffet"} {
				entry := TreeEntry{Name: name, Mode: File, OID: oid}
				want := rawTreeEntry(string(entry.Mode), name, oid)
				body, err := encodeTree(format, []TreeEntry{entry})
				if err != nil || !slices.Equal(body, want) {
					t.Fatalf("valid name %q encoded as %x: %v", name, body, err)
				}
				got, err := decodeTree(format, want)
				if err != nil || !slices.Equal(got, []TreeEntry{entry}) {
					t.Fatalf("valid name %q decoded as %v: %v", name, got, err)
				}
			}
		})
	}
}

func TestTreeRejectsMalformedBodies(t *testing.T) {
	oid := reference(SHA1, "x").OID
	valid := rawTreeEntry(string(File), "a", oid)
	for _, body := range [][]byte{
		[]byte("100644 a"), valid[:len(valid)-1], append(bytes.Clone(valid), 0),
		rawTreeEntry("040000", "a", oid), rawTreeEntry("160000", "a", oid),
		rawTreeEntry(string(File), "a/b", oid), rawTreeEntry(string(File), ".GIT", oid),
		rawTreeEntry(string(File), "", oid), rawTreeEntry(string(File), "a", strings.Repeat("0", 40)),
		append(bytes.Clone(valid), valid...),
		append(rawTreeEntry(string(File), "z", oid), valid...),
		append(rawTreeEntry(string(Directory), "a", reference(SHA1, "other").OID), rawTreeEntry(string(File), "a.c", oid)...),
		append(bytes.Clone(valid), rawTreeEntry(string(Directory), "b", oid)...),
	} {
		if entries, err := decodeTree(SHA1, body); entries != nil || !errors.Is(err, ErrInvalid) {
			t.Errorf("malformed tree %x = %v, %v", body, entries, err)
		}
	}
}

func TestTreeBounds(t *testing.T) {
	oid := reference(SHA1, "x").OID
	entries := make([]TreeEntry, maxTreeEntries+1)
	var body []byte
	for i := range entries {
		entries[i] = TreeEntry{Name: fmt.Sprintf("%06d", i), Mode: File, OID: oid}
		body = append(body, rawTreeEntry(string(File), entries[i].Name, oid)...)
	}
	if _, err := encodeTree(SHA1, entries); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized entry count: %v", err)
	}
	if _, err := decodeTree(SHA1, body); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized decoded entry count: %v", err)
	}
	entries = entries[:maxTreeEntries/2]
	for i := range entries {
		entries[i].Name += strings.Repeat("x", maxTreeName-6)
	}
	if _, err := encodeTree(SHA1, entries); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized encoded body: %v", err)
	}
	if _, err := decodeTree(SHA1, make([]byte, maxTreeBytes+1)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized decoded body: %v", err)
	}
	s, _ := openTestStore(t, t.TempDir(), workspaceA, SHA1)
	if _, err := s.GetTree(Tree{Size: maxTreeBytes + 1}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized stored reference: %v", err)
	}
}

func TestTreeScopedChildIntegrity(t *testing.T) {
	data := t.TempDir()
	a, path := openTestStore(t, data, workspaceA, SHA1)
	b, _ := openTestStore(t, data, workspaceB, SHA1)
	file := reference(SHA1, "content")
	if err := a.Put(file, strings.NewReader("content")); err != nil {
		t.Fatal(err)
	}
	refs := map[string]ObjectRef{file.OID: file}
	entries := []TreeEntry{{Name: "file", Mode: File, OID: file.OID}}
	want := treeReference(SHA1, rawTreeEntry(string(File), "file", file.OID))
	if _, err := b.PutTree(entries, refs); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("cross-Workspace child: %v", err)
	}
	if _, err := a.PutTree(entries, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("missing reference: %v", err)
	}
	wrong := file
	wrong.SHA256 = reference(SHA1, "different").SHA256
	if _, err := a.PutTree(entries, map[string]ObjectRef{file.OID: wrong}); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("wrong independent digest: %v", err)
	}
	wrong = file
	wrong.OID = reference(SHA1, "different").OID
	if _, err := a.PutTree(entries, map[string]ObjectRef{file.OID: wrong}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("mismatched reference ID: %v", err)
	}
	if _, err := a.PutTree([]TreeEntry{{Name: "folder", Mode: Directory, OID: file.OID}}, refs); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("blob as tree: %v", err)
	}
	if _, err := a.GetTree(want); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("failed publication left a tree: %v", err)
	}
	if _, err := a.PutTree(entries, refs); err != nil {
		t.Fatal(err)
	}
	if _, err := b.GetTree(want); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("cross-Workspace tree read: %v", err)
	}
	if _, err := b.PutTree([]TreeEntry{{Name: "folder", Mode: Directory, OID: want.OID}}, map[string]ObjectRef{want.OID: ObjectRef(want)}); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("cross-Workspace subtree: %v", err)
	}
	if _, err := a.PutTree([]TreeEntry{{Name: "file", Mode: File, OID: want.OID}}, map[string]ObjectRef{want.OID: ObjectRef(want)}); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("tree as blob: %v", err)
	}
	if err := os.WriteFile(objectPath(path, file), compressedObject(t, "blob 7\x00damaged"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := a.PutTree(entries, refs); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("corrupt child on duplicate publication: %v", err)
	}
}

func TestTreeStoredIntegrity(t *testing.T) {
	s, path := openTestStore(t, t.TempDir(), workspaceA, SHA256)
	empty, err := s.PutTree(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	object := objectPath(path, ObjectRef(empty))
	good, err := os.ReadFile(object)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{good[:len(good)-1], append(bytes.Clone(good), 0), compressedObject(t, "tree 00\x00")} {
		if err := os.WriteFile(object, bad, 0600); err != nil {
			t.Fatal(err)
		}
		if entries, err := s.GetTree(empty); entries != nil || !errors.Is(err, ErrIntegrity) {
			t.Fatalf("corrupt tree read = %v, %v", entries, err)
		}
		if _, err := s.PutTree(nil, nil); !errors.Is(err, ErrIntegrity) {
			t.Fatalf("corrupt duplicate tree: %v", err)
		}
		if data, err := os.ReadFile(object); err != nil || !bytes.Equal(data, bad) {
			t.Fatalf("corrupt tree was replaced: %v", err)
		}
	}
	// Even a tree with correct digests and zlib framing must be canonical.
	body := rawTreeEntry("160000", "submodule", reference(SHA256, "x").OID)
	bad := treeReference(SHA256, body)
	badPath := objectPath(path, ObjectRef(bad))
	if err := os.MkdirAll(filepath.Dir(badPath), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(badPath, compressedObject(t, fmt.Sprintf("tree %d\x00%s", len(body), body)), 0600); err != nil {
		t.Fatal(err)
	}
	if entries, err := s.GetTree(bad); entries != nil || !errors.Is(err, ErrIntegrity) {
		t.Fatalf("digest-valid malformed tree = %v, %v", entries, err)
	}
}
