package workspaceblob

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Write loose files directly so confirmation cannot depend on a prior Put.
func writeConfirmationObject(t *testing.T, path, kind string, ref ObjectRef, body string) int64 {
	t.Helper()
	name := objectPath(path, ref)
	if err := os.MkdirAll(filepath.Dir(name), 0700); err != nil {
		t.Fatal(err)
	}
	compressed := compressedObject(t, string(ref.header(kind))+body)
	if err := os.WriteFile(name, compressed, 0600); err != nil {
		t.Fatal(err)
	}
	return int64(len(compressed))
}

func confirmationFixture(t *testing.T, format ObjectFormat) (*Store, string, Tree, Blob, map[string]ObjectRef, ConfirmationLimits) {
	t.Helper()
	s, path := openTestStore(t, t.TempDir(), workspaceA, format)
	limits := ConfirmationLimits{Depth: 4}
	refs := make(map[string]ObjectRef)
	write := func(kind string, ref ObjectRef, body string) {
		refs[ref.OID] = ref
		limits.Objects++
		limits.RawBytes += ref.Size
		limits.StoredBytes += writeConfirmationObject(t, path, kind, ref, body)
	}
	blob := reference(format, "payload")
	write("blob", blob, "payload")
	tree := func(entries ...TreeEntry) Tree {
		body, err := encodeTree(format, entries)
		if err != nil {
			t.Fatal(err)
		}
		ref := treeReference(format, body)
		limits.Entries += len(entries)
		write("tree", ObjectRef(ref), string(body))
		return ref
	}
	empty := tree()
	shared := tree(
		TreeEntry{Name: "empty", Mode: Directory, OID: empty.OID},
		TreeEntry{Name: "file", Mode: File, OID: blob.OID},
		TreeEntry{Name: "link", Mode: Symlink, OID: blob.OID},
	)
	nested := tree(TreeEntry{Name: "sub", Mode: Directory, OID: shared.OID})
	root := tree(
		TreeEntry{Name: "a", Mode: Directory, OID: shared.OID},
		TreeEntry{Name: "direct", Mode: Executable, OID: blob.OID},
		TreeEntry{Name: "z", Mode: Directory, OID: nested.OID},
	)
	delete(refs, root.OID)
	return s, path, root, blob, refs, limits
}

func TestConfirmTreeSharedAndBounded(t *testing.T) {
	for _, format := range []ObjectFormat{SHA1, SHA256} {
		t.Run(string(format), func(t *testing.T) {
			s, path, root, blob, refs, limits := confirmationFixture(t, format)
			fileSync, dirSync := syncConfirmedFile, syncConfirmedDir
			t.Cleanup(func() { syncConfirmedFile, syncConfirmedDir = fileSync, dirSync })
			synced := make(map[string]int)
			var pending string
			var directories []string
			syncConfirmedFile = func(file *os.File) error {
				// The checked descriptor has consumed the complete loose stream.
				info, err := file.Stat()
				if err != nil {
					t.Fatal(err)
				}
				offset, err := file.Seek(0, io.SeekCurrent)
				if err != nil || offset != info.Size() {
					t.Fatalf("sync before complete read: offset %d, size %d, error %v", offset, info.Size(), err)
				}
				if pending != "" {
					t.Fatalf("file %s has no directory sync", pending)
				}
				name := file.Name()
				synced[name]++
				pending = filepath.Dir(name)
				return fileSync(file)
			}
			syncConfirmedDir = func(dir *os.Root) error {
				if pending != "" {
					if dir.Name() != pending {
						t.Fatalf("directory sync %s, want %s", dir.Name(), pending)
					}
					pending = ""
				}
				directories = append(directories, dir.Name())
				return dirSync(dir)
			}
			// Extra references are ignored, even if they are invalid.
			refs["unrelated"] = ObjectRef{}
			if err := s.ConfirmTree(root, refs, limits); err != nil {
				t.Fatal(err)
			}
			if len(synced) != limits.Objects || synced[objectPath(path, blob)] != 1 ||
				synced[objectPath(path, ObjectRef(root))] != 1 {
				t.Fatalf("file syncs = %v", synced)
			}
			for name, count := range synced {
				if count != 1 {
					t.Fatalf("object %s synced %d times", name, count)
				}
			}
			if n := len(directories); n != limits.Objects+2 || pending != "" ||
				directories[n-2] != filepath.Join(path, "objects") || directories[n-1] != path {
				t.Fatalf("directory syncs = %v", directories)
			}
			// The read-only walk uses the exact same distinct-object budgets,
			// but it must neither sync nor accept unrelated recorded references.
			syncConfirmedFile = func(*os.File) error { return errors.New("unexpected file sync") }
			syncConfirmedDir = func(*os.Root) error { return errors.New("unexpected directory sync") }
			if err := s.CheckCompleteTreeReferences(root, refs, limits); !errors.Is(err, ErrInvalid) {
				t.Fatalf("complete check with extraneous reference: %v", err)
			}
			delete(refs, "unrelated")
			if err := s.CheckCompleteTreeReferences(root, refs, limits); err != nil {
				t.Fatalf("complete read-only check at exact limits: %v", err)
			}
			syncConfirmedFile, syncConfirmedDir = fileSync, dirSync
			for _, limit := range []struct {
				name   string
				reduce func(*ConfirmationLimits)
			}{
				{"depth", func(l *ConfirmationLimits) { l.Depth-- }},
				{"objects", func(l *ConfirmationLimits) { l.Objects-- }},
				{"entries", func(l *ConfirmationLimits) { l.Entries-- }},
				{"raw bytes", func(l *ConfirmationLimits) { l.RawBytes-- }},
				{"stored bytes", func(l *ConfirmationLimits) { l.StoredBytes-- }},
				{"zero depth", func(l *ConfirmationLimits) { l.Depth = 0 }},
				{"zero objects", func(l *ConfirmationLimits) { l.Objects = 0 }},
				{"zero entries", func(l *ConfirmationLimits) { l.Entries = 0 }},
				{"zero raw bytes", func(l *ConfirmationLimits) { l.RawBytes = 0 }},
				{"zero stored bytes", func(l *ConfirmationLimits) { l.StoredBytes = 0 }},
			} {
				short := limits
				limit.reduce(&short)
				if err := s.ConfirmTree(root, refs, short); !errors.Is(err, ErrInvalid) {
					t.Errorf("%s limit: %v", limit.name, err)
				}
				if err := s.CheckCompleteTreeReferences(root, refs, short); !errors.Is(err, ErrInvalid) {
					t.Errorf("complete check %s limit: %v", limit.name, err)
				}
			}
		})
	}
}

func TestConfirmTreeInvalidReachableObjects(t *testing.T) {
	s, path, root, blob, refs, limits := confirmationFixture(t, SHA256)
	check := func(want error) {
		t.Helper()
		if err := s.ConfirmTree(root, refs, limits); !errors.Is(err, want) {
			t.Fatalf("ConfirmTree = %v, want %v", err, want)
		}
		if err := s.CheckCompleteTreeReferences(root, refs, limits); !errors.Is(err, want) {
			t.Fatalf("CheckCompleteTreeReferences = %v, want %v", err, want)
		}
	}
	delete(refs, blob.OID)
	check(ErrInvalid)
	wrong := blob
	wrong.OID = strings.ToUpper(blob.OID)
	refs[blob.OID] = wrong
	check(ErrInvalid)
	wrong = blob
	wrong.SHA256 = reference(SHA256, "other").SHA256
	refs[blob.OID] = wrong
	check(ErrIntegrity)
	wrong = blob
	wrong.Size--
	refs[blob.OID] = wrong
	check(ErrIntegrity)
	refs[blob.OID] = blob
	refs[root.OID] = blob
	check(ErrInvalid)
	delete(refs, root.OID)

	name := objectPath(path, blob)
	good, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	check(fs.ErrNotExist)
	// The ordinary tree read remains nonrecursive.
	if _, err := s.GetTree(root); err != nil {
		t.Fatalf("GetTree with a missing descendant: %v", err)
	}
	for _, damaged := range [][]byte{
		good[:len(good)-1],
		append(append([]byte(nil), good...), 0),
		compressedObject(t, "tree 7\x00payload"),
		compressedObject(t, "blob 7\x00foreign"),
	} {
		if err := os.WriteFile(name, damaged, 0600); err != nil {
			t.Fatal(err)
		}
		// Allow for different compressed lengths so integrity is what fails.
		extra := limits.StoredBytes
		limits.StoredBytes += 1024
		check(ErrIntegrity)
		limits.StoredBytes = extra
	}
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	other, otherPath := openTestStore(t, filepath.Dir(filepath.Dir(path)), workspaceB, SHA256)
	if err := other.ConfirmTree(root, refs, limits); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("foreign root: %v", err)
	}
	otherObjects := filepath.Join(otherPath, "objects")
	if err := os.Symlink(filepath.Join(path, "objects"), otherObjects); err != nil {
		t.Fatal(err)
	}
	if err := other.ConfirmTree(root, refs, limits); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("foreign objects directory: %v", err)
	}
	if err := os.Remove(otherObjects); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(otherObjects, 0700); err != nil {
		t.Fatal(err)
	}
	otherFanout := filepath.Join(otherObjects, root.OID[:2])
	if err := os.Symlink(filepath.Dir(objectPath(path, ObjectRef(root))), otherFanout); err != nil {
		t.Fatal(err)
	}
	if err := other.ConfirmTree(root, refs, limits); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("foreign fanout directory: %v", err)
	}
	if err := os.Remove(otherFanout); err != nil {
		t.Fatal(err)
	}
	writeConfirmationObject(t, otherPath, "blob", blob, "payload")
	check(fs.ErrNotExist)
	if err := os.Symlink(objectPath(otherPath, blob), name); err != nil {
		t.Fatal(err)
	}
	check(ErrIntegrity)
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, good, 0600); err != nil {
		t.Fatal(err)
	}
	if err := s.ConfirmTree(root, refs, limits); err != nil {
		t.Fatal(err)
	}
	// A digest-valid tree that requests a blob OID as a directory must fail.
	// Place the conflicting use in another tree so the local codec accepts
	// each directory independently.
	body := rawTreeEntry(string(Directory), "sub", blob.OID)
	conflict := treeReference(SHA256, body)
	writeConfirmationObject(t, path, "tree", ObjectRef(conflict), string(body))
	refs[conflict.OID] = ObjectRef(conflict)
	body = append(rawTreeEntry(string(File), "a", blob.OID), rawTreeEntry(string(Directory), "z", conflict.OID)...)
	conflictingRoot := treeReference(SHA256, body)
	writeConfirmationObject(t, path, "tree", ObjectRef(conflictingRoot), string(body))
	limits.RawBytes += 1024
	limits.StoredBytes += 1024
	if err := s.ConfirmTree(conflictingRoot, refs, limits); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("conflicting reachable types: %v", err)
	}
	body = rawTreeEntry(string(File), ".git", blob.OID)
	bad := treeReference(SHA256, body)
	writeConfirmationObject(t, path, "tree", ObjectRef(bad), string(body))
	if err := s.ConfirmTree(bad, refs, limits); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("noncanonical stored tree: %v", err)
	}
}

func TestConfirmTreeSyncFailure(t *testing.T) {
	s, _, root, _, refs, limits := confirmationFixture(t, SHA1)
	fileSync, dirSync := syncConfirmedFile, syncConfirmedDir
	t.Cleanup(func() { syncConfirmedFile, syncConfirmedDir = fileSync, dirSync })
	injected := errors.New("confirmation sync failed")
	for _, phase := range []string{"file", "close", "fanout", "objects", "root"} {
		t.Run(phase, func(t *testing.T) {
			failed := false
			syncConfirmedFile = func(file *os.File) error {
				if failed {
					t.Fatal("file sync after failure")
				}
				if phase == "file" {
					failed = true
					return injected
				}
				if phase == "close" {
					failed = true
					// Simulate a failure from the subsequent owned Close.
					return file.Close()
				}
				return fileSync(file)
			}
			syncConfirmedDir = func(dir *os.Root) error {
				if failed {
					t.Fatal("directory sync after failure")
				}
				switch {
				case phase == "root" && dir.Name() == s.root.Name(),
					phase == "objects" && filepath.Base(dir.Name()) == "objects",
					phase == "fanout" && len(filepath.Base(dir.Name())) == 2:
					failed = true
					return injected
				default:
					return dirSync(dir)
				}
			}
			want := injected
			if phase == "close" {
				want = fs.ErrClosed
			}
			if err := s.ConfirmTree(root, refs, limits); !failed || !errors.Is(err, want) {
				t.Fatalf("ConfirmTree with %s failure = %v", phase, err)
			}
			// Get and duplicate Put retain their existing behavior even if
			// confirmation-specific syncs are unavailable.
			if _, err := s.GetTree(root); err != nil {
				t.Fatal(err)
			}
			blob := reference(SHA1, "payload")
			if err := s.Get(blob, io.Discard); err != nil {
				t.Fatal(err)
			}
			if err := s.Put(blob, strings.NewReader("payload")); err != nil {
				t.Fatalf("duplicate Put: %v", err)
			}
		})
	}
}
