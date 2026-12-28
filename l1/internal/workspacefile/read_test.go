package workspacefile

import (
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

func TestReadFile(t *testing.T) {
	for _, format := range []workspaceblob.ObjectFormat{workspaceblob.SHA1, workspaceblob.SHA256} {
		t.Run(string(format), func(t *testing.T) {
			const workspaceID = "workspace_00000000000000000000000000000001"
			const payload = "line\r\n\x00\xff"
			data := t.TempDir()
			workspace := filepath.Join(data, "workspaces", workspaceID)
			if err := os.MkdirAll(workspace, 0700); err != nil {
				t.Fatal(err)
			}
			store, err := workspaceblob.Open(data, workspaceID, format)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { store.Close() })
			refs := make(map[string]workspaceblob.ObjectRef)
			putBlob := func(content string) workspaceblob.Blob {
				t.Helper()
				raw := sha256.Sum256([]byte(content))
				object := fmt.Sprintf("blob %d\x00%s", len(content), content)
				oid := sha256.Sum256([]byte(object))
				ref := workspaceblob.Blob{OID: hex.EncodeToString(oid[:]), SHA256: hex.EncodeToString(raw[:]), Size: int64(len(content))}
				if format == workspaceblob.SHA1 {
					short := sha1.Sum([]byte(object))
					ref.OID = hex.EncodeToString(short[:])
				}
				if err := store.Put(ref, strings.NewReader(content)); err != nil {
					t.Fatal(err)
				}
				refs[ref.OID] = ref
				return ref
			}
			putTree := func(entries ...workspaceblob.TreeEntry) workspaceblob.Tree {
				t.Helper()
				tree, err := store.PutTree(entries, refs)
				if err != nil {
					t.Fatal(err)
				}
				refs[tree.OID] = workspaceblob.ObjectRef(tree)
				return tree
			}
			objectPath := func(oid string) string {
				return filepath.Join(workspace, "objects", oid[:2], oid[2:])
			}
			file := putBlob(payload)
			empty := putBlob("")
			link := putBlob("dir")
			unrelated := putBlob("unrelated synthetic content")
			dir := putTree(
				workspaceblob.TreeEntry{Name: "empty", Mode: workspaceblob.File, OID: empty.OID},
				workspaceblob.TreeEntry{Name: "raw \xff", Mode: workspaceblob.File, OID: file.OID},
			)
			root := putTree(
				workspaceblob.TreeEntry{Name: "dir", Mode: workspaceblob.Directory, OID: dir.OID},
				workspaceblob.TreeEntry{Name: "link", Mode: workspaceblob.Symlink, OID: link.OID},
				workspaceblob.TreeEntry{Name: "run", Mode: workspaceblob.Executable, OID: file.OID},
				workspaceblob.TreeEntry{Name: "unrelated", Mode: workspaceblob.File, OID: unrelated.OID},
			)
			// A point read needs only the trusted root and refs on its path.
			// Both the unrelated object's reference and its bytes are absent.
			delete(refs, root.OID)
			delete(refs, unrelated.OID)
			if err := os.Remove(objectPath(unrelated.OID)); err != nil {
				t.Fatal(err)
			}
			for _, tc := range []struct {
				path []string
				want string
			}{
				{[]string{"dir", "raw \xff"}, payload},
				{[]string{"dir", "empty"}, ""},
				{[]string{"run"}, payload},
			} {
				got, err := ReadFile(store, root, refs, tc.path)
				if err != nil || string(got) != tc.want {
					t.Fatalf("ReadFile(%q) = %q, %v; want %q", tc.path, got, err, tc.want)
				}
			}
			assertFailure := func(root workspaceblob.Tree, refs map[string]workspaceblob.ObjectRef, path []string, want error) {
				t.Helper()
				if got, err := ReadFile(store, root, refs, path); got != nil || !errors.Is(err, want) {
					t.Errorf("ReadFile(%q) = %q, %v; want nil, %v", path, got, err, want)
				} else if want != fs.ErrNotExist && errors.Is(err, fs.ErrNotExist) {
					t.Errorf("ReadFile(%q) unexpectedly reports path absence: %v", path, err)
				}
			}
			deep := make([]string, maxPathComponents+1)
			for i := range deep {
				deep[i] = "dir"
			}
			for _, path := range [][]string{
				nil, {""}, {"."}, {".."}, {"/dir"}, {"dir/raw \xff"}, {"dir\x00"},
				{strings.Repeat("a", maxComponentBytes+1)}, deep,
				{"link"}, {"link", "raw \xff"}, {"dir"}, {"run", "child"},
			} {
				assertFailure(root, refs, path, workspaceblob.ErrInvalid)
			}
			for _, path := range [][]string{{"Dir", "raw \xff"}, {"dir", "missing"}} {
				assertFailure(root, refs, path, fs.ErrNotExist)
			}
			path := []string{"dir", "raw \xff"}
			for _, oid := range []string{dir.OID, file.OID} {
				missing := maps.Clone(refs)
				delete(missing, oid)
				assertFailure(root, missing, path, workspaceblob.ErrInvalid)
				wrong := maps.Clone(refs)
				wrong[oid] = link
				assertFailure(root, wrong, path, workspaceblob.ErrInvalid)
				badDigest := maps.Clone(refs)
				ref := badDigest[oid]
				ref.SHA256 = strings.Repeat("0", 64)
				badDigest[oid] = ref
				assertFailure(root, badDigest, path, workspaceblob.ErrIntegrity)
				badSize := maps.Clone(refs)
				ref = badSize[oid]
				ref.Size++
				badSize[oid] = ref
				assertFailure(root, badSize, path, workspaceblob.ErrIntegrity)
			}
			conflict := maps.Clone(refs)
			conflict[root.OID] = file
			assertFailure(root, conflict, path, workspaceblob.ErrInvalid)
			badRoot := root
			badRoot.SHA256 = strings.Repeat("0", 64)
			assertFailure(badRoot, refs, path, workspaceblob.ErrIntegrity)
			assertFailure(workspaceblob.Tree(file), refs, path, workspaceblob.ErrIntegrity)
			badRoot = root
			badRoot.Size = maxTreeBytes + 1
			assertFailure(badRoot, refs, path, workspaceblob.ErrInvalid)
			tooLarge := maps.Clone(refs)
			large := file
			large.Size = maxReadBytes // Ancestor trees have used part of the budget.
			tooLarge[file.OID] = large
			assertFailure(root, tooLarge, path, workspaceblob.ErrInvalid)
			// Even valid decompressed bytes cannot escape before the final framing
			// check. Append junk to the synthetic loose object, then remove it.
			loose, err := os.ReadFile(objectPath(file.OID))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(objectPath(file.OID), append(loose, 0), 0600); err != nil {
				t.Fatal(err)
			}
			assertFailure(root, refs, path, workspaceblob.ErrIntegrity)
			if err := os.Remove(objectPath(file.OID)); err != nil {
				t.Fatal(err)
			}
			assertFailure(root, refs, path, workspaceblob.ErrIntegrity)
			if err := os.Remove(objectPath(dir.OID)); err != nil {
				t.Fatal(err)
			}
			assertFailure(root, refs, path, workspaceblob.ErrIntegrity)
			if err := os.Remove(objectPath(root.OID)); err != nil {
				t.Fatal(err)
			}
			assertFailure(root, refs, path, workspaceblob.ErrIntegrity)
		})
	}
}
