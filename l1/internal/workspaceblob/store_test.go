package workspaceblob

import (
	"bytes"
	"compress/zlib"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const (
	workspaceA = "workspace_00000000000000000000000000000001"
	workspaceB = "workspace_00000000000000000000000000000002"
)

func openTestStore(t *testing.T, data, id string, format ObjectFormat) (*Store, string) {
	t.Helper()
	path := filepath.Join(data, "workspaces", id)
	if err := os.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
	store, err := Open(data, id, format)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	return store, path
}

func reference(format ObjectFormat, payload string) Blob {
	object := fmt.Sprintf("blob %d\x00%s", len(payload), payload)
	sha := sha256.Sum256([]byte(payload))
	oid := sha256.Sum256([]byte(object))
	b := Blob{OID: hex.EncodeToString(oid[:]), SHA256: hex.EncodeToString(sha[:]), Size: int64(len(payload))}
	if format == SHA1 {
		id := sha1.Sum([]byte(object))
		b.OID = hex.EncodeToString(id[:])
	}
	return b
}

func objectPath(workspace string, b Blob) string {
	return filepath.Join(workspace, "objects", b.OID[:2], b.OID[2:])
}

func checkGet(t *testing.T, s *Store, b Blob, want string) {
	t.Helper()
	var out bytes.Buffer
	if err := s.Get(b, &out); err != nil || out.String() != want {
		t.Fatalf("Get = %q, %v; want %q", out.String(), err, want)
	}
}

func testGit(t *testing.T, path string, input []byte, args ...string) []byte {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", args...)
	cmd.Dir = path
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + path, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null"}
	cmd.Stdin = bytes.NewReader(input)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	output, err := cmd.Output()
	if err != nil {
		t.Fatalf("git %v: %v: %s", args, err, stderr.String())
	}
	return output
}

func checkFanout(t *testing.T, path string, names ...string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(names) {
		t.Fatalf("fanout entries = %v, want %v", entries, names)
	}
	for i, entry := range entries {
		if entry.Name() != names[i] {
			t.Fatalf("unexpected fanout entry %q", entry.Name())
		}
	}
}

func compressedObject(t *testing.T, contents string) []byte {
	t.Helper()
	var out bytes.Buffer
	zw := zlib.NewWriter(&out)
	if _, err := zw.Write([]byte(contents)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestCreateIsExclusive(t *testing.T) {
	path := t.TempDir()
	data, err := os.OpenRoot(path)
	if err != nil {
		t.Fatal(err)
	}
	defer data.Close()
	if _, err := Create(data, workspaceA, SHA256); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Create without a workspaces directory = %v", err)
	}
	if err := os.Mkdir(filepath.Join(path, "workspaces"), 0700); err != nil {
		t.Fatal(err)
	}
	store, err := Create(data, workspaceA, SHA256)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	const payload = "kept"
	ref := reference(SHA256, payload)
	if err := store.Put(ref, strings.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	if _, err := Create(data, workspaceA, SHA256); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("second Create = %v, want fs.ErrExist", err)
	}
	checkGet(t, store, ref, payload)
	for _, id := range []string{"", "../escape", "workspace_1"} {
		if _, err := Create(data, id, SHA256); !errors.Is(err, ErrInvalid) {
			t.Fatalf("Create(%q) = %v", id, err)
		}
	}
	if _, err := Create(data, workspaceB, "md5"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Create with an unknown format = %v", err)
	}
}

func TestWorkspaceIsolation(t *testing.T) {
	data := t.TempDir()
	a, pathA := openTestStore(t, data, workspaceA, SHA256)
	b, pathB := openTestStore(t, data, workspaceB, SHA256)
	const payload = "same content"
	ref := reference(SHA256, payload)
	if err := a.Put(ref, strings.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	if err := b.Get(ref, io.Discard); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("read from empty Workspace = %v", err)
	}
	if err := b.Put(ref, strings.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	checkGet(t, a, ref, payload)
	checkGet(t, b, ref, payload)
	infoA, err := os.Stat(objectPath(pathA, ref))
	if err != nil {
		t.Fatal(err)
	}
	infoB, err := os.Stat(objectPath(pathB, ref))
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(infoA, infoB) {
		t.Fatal("Workspaces share a physical object")
	}
}

func TestInvalidScopeAndReference(t *testing.T) {
	data := t.TempDir()
	s, path := openTestStore(t, data, workspaceA, SHA256)
	for _, id := range []string{"", "../" + workspaceA, strings.ToUpper(workspaceA), workspaceA + "/objects", "workspace_1"} {
		if _, err := Open(data, id, SHA256); !errors.Is(err, ErrInvalid) {
			t.Fatalf("Open(%q) = %v", id, err)
		}
	}
	if _, err := Open(data, workspaceA, ""); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Open with unknown format = %v", err)
	}
	if _, err := Open(data, workspaceB, SHA256); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Open missing Workspace = %v", err)
	}
	ref := reference(SHA256, "x")
	for _, bad := range []Blob{
		{OID: "../" + ref.OID, SHA256: ref.SHA256, Size: 1},
		{OID: strings.ToUpper(ref.OID), SHA256: ref.SHA256, Size: 1},
		{OID: ref.OID, SHA256: "abc", Size: 1},
		{OID: ref.OID, SHA256: ref.SHA256, Size: -1},
		reference(SHA1, "x"),
	} {
		if err := s.Put(bad, strings.NewReader("x")); !errors.Is(err, ErrInvalid) {
			t.Fatalf("Put(%+v) = %v", bad, err)
		}
		if err := s.Get(bad, io.Discard); !errors.Is(err, ErrInvalid) {
			t.Fatalf("Get(%+v) = %v", bad, err)
		}
	}
	if _, err := os.Stat(filepath.Join(path, "objects")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("invalid references changed the object directory: %v", err)
	}
}

func TestLooseObjectCompatibility(t *testing.T) {
	for _, format := range []ObjectFormat{SHA1, SHA256} {
		t.Run(string(format), func(t *testing.T) {
			s, path := openTestStore(t, t.TempDir(), workspaceA, format)
			testGit(t, path, nil, "init", "--bare", "--template=", "--object-format="+string(format))
			for _, payload := range []string{"", "\x00hello\n\xff"} {
				ref := reference(format, payload)
				if err := s.Put(ref, strings.NewReader(payload)); err != nil {
					t.Fatal(err)
				}
				checkGet(t, s, ref, payload)
			}
			testGit(t, path, nil, "fsck", "--full", "--strict")
		})
	}
}

func TestMismatchAndCorruption(t *testing.T) {
	s, workspace := openTestStore(t, t.TempDir(), workspaceA, SHA1)
	ref := reference(SHA1, "good")
	path := objectPath(workspace, ref)
	for _, bad := range []string{"", "goo", "good!", "evil"} {
		if err := s.Put(ref, strings.NewReader(bad)); !errors.Is(err, ErrIntegrity) {
			t.Fatalf("Put(%q) = %v", bad, err)
		}
		if err := s.Get(ref, io.Discard); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("failed Put became visible: %v", err)
		}
		checkFanout(t, path)
	}
	if err := s.Put(ref, strings.NewReader("good")); err != nil {
		t.Fatal(err)
	}
	wrongSHA := ref
	wrongSHA.SHA256 = reference(SHA1, "evil").SHA256
	if err := s.Put(wrongSHA, strings.NewReader("good")); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("Put with wrong raw digest = %v", err)
	}
	if err := s.Get(wrongSHA, io.Discard); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("Get with wrong raw digest = %v", err)
	}
	wrongLength := ref
	wrongLength.Size++
	if err := s.Get(wrongLength, io.Discard); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("Get with wrong size = %v", err)
	}
	if err := s.Put(ref, strings.NewReader("evil")); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("invalid duplicate = %v", err)
	}
	checkGet(t, s, ref, "good")
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, corrupt := range [][]byte{
		[]byte("not zlib"), good[:len(good)-1], append(bytes.Clone(good), 0),
		compressedObject(t, "blob 4\x00evil"), compressedObject(t, "blob 04\x00good"),
	} {
		if err := os.WriteFile(path, corrupt, 0600); err != nil {
			t.Fatal(err)
		}
		if err := s.Get(ref, io.Discard); !errors.Is(err, ErrIntegrity) {
			t.Fatalf("corrupt Get = %v", err)
		}
		if err := s.Put(ref, strings.NewReader("good")); !errors.Is(err, ErrIntegrity) {
			t.Fatalf("Put over corrupt object = %v", err)
		}
		after, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(after, corrupt) {
			t.Fatalf("duplicate replaced corrupt object: %v", err)
		}
		checkFanout(t, path, ref.OID[2:])
	}
}

func TestConcurrentDuplicate(t *testing.T) {
	data := t.TempDir()
	s, path := openTestStore(t, data, workspaceA, SHA256)
	other, _ := openTestStore(t, data, workspaceA, SHA256)
	const payload = "concurrent content"
	ref := reference(SHA256, payload)
	start := make(chan struct{})
	results := make(chan error, 8)
	for i := range 8 {
		writer := s
		if i%2 == 0 {
			writer = other
		}
		go func() {
			<-start
			results <- writer.Put(ref, strings.NewReader(payload))
		}()
	}
	close(start)
	for range 8 {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	checkGet(t, s, ref, payload)
	checkFanout(t, objectPath(path, ref), ref.OID[2:])
}

type interruptedReader struct {
	started chan struct{}
	resume  chan struct{}
	err     error
}

func (r *interruptedReader) Read(p []byte) (int, error) {
	if r.started != nil {
		close(r.started)
		r.started = nil
		return copy(p, "par"), nil
	}
	<-r.resume
	return 0, r.err
}

func TestInterruptedPut(t *testing.T) {
	s, path := openTestStore(t, t.TempDir(), workspaceA, SHA256)
	ref := reference(SHA256, "partial")
	started := make(chan struct{})
	interrupted := errors.New("upload interrupted")
	src := &interruptedReader{started: started, resume: make(chan struct{}), err: interrupted}
	result := make(chan error, 1)
	go func() { result <- s.Put(ref, src) }()
	select {
	case err := <-result:
		t.Fatalf("Put failed before reading: %v", err)
	case <-started:
	}
	getErr := s.Get(ref, io.Discard)
	close(src.resume)
	if err := <-result; !errors.Is(err, interrupted) {
		t.Fatalf("interrupted Put = %v", err)
	}
	if !errors.Is(getErr, fs.ErrNotExist) {
		t.Fatalf("partial object visible: %v", getErr)
	}
	checkFanout(t, objectPath(path, ref))
	if err := s.Put(ref, strings.NewReader("partial")); err != nil {
		t.Fatal(err)
	}
	checkGet(t, s, ref, "partial")
}

func TestRejectLinkedScope(t *testing.T) {
	data := t.TempDir()
	a, pathA := openTestStore(t, data, workspaceA, SHA256)
	ref := reference(SHA256, "private")
	if err := a.Put(ref, strings.NewReader("private")); err != nil {
		t.Fatal(err)
	}
	pathB := filepath.Join(data, "workspaces", workspaceB)
	if err := os.Symlink(pathA, pathB); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(data, workspaceB, SHA256); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("linked Workspace Open = %v", err)
	}
	if err := os.Remove(pathB); err != nil {
		t.Fatal(err)
	}
	b, pathB := openTestStore(t, data, workspaceB, SHA256)
	if err := os.Symlink(filepath.Join(pathA, "objects"), filepath.Join(pathB, "objects")); err != nil {
		t.Fatal(err)
	}
	if err := b.Get(ref, io.Discard); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("linked directory Get = %v", err)
	}
	if err := b.Put(ref, strings.NewReader("private")); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("linked directory Put = %v", err)
	}
	if err := os.Remove(filepath.Join(pathB, "objects")); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(objectPath(pathB, ref)), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(objectPath(pathA, ref), objectPath(pathB, ref)); err != nil {
		t.Fatal(err)
	}
	if err := b.Get(ref, io.Discard); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("linked object Get = %v", err)
	}
	if err := b.Put(ref, strings.NewReader("private")); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("linked object Put = %v", err)
	}
	checkGet(t, a, ref, "private")
}

func TestOpenAtRequiresMatchingDirectoryIdentity(t *testing.T) {
	dataDir := t.TempDir()
	a, pathA := openTestStore(t, dataDir, workspaceA, SHA256)
	_, pathB := openTestStore(t, dataDir, workspaceB, SHA256)
	ref := reference(SHA256, "bound")
	if err := a.Put(ref, strings.NewReader("bound")); err != nil {
		t.Fatal(err)
	}
	infoA, err := os.Lstat(pathA)
	if err != nil {
		t.Fatal(err)
	}
	infoB, err := os.Lstat(pathB)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.OpenRoot(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	defer data.Close()

	bound, err := OpenAt(data, workspaceA, SHA256, infoA)
	if err != nil {
		t.Fatalf("OpenAt matching identity: %v", err)
	}
	defer bound.Close()
	checkGet(t, bound, ref, "bound")

	if _, err := OpenAt(data, workspaceA, SHA256, infoB); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("OpenAt mismatched identity = %v, want %v", err, ErrIntegrity)
	}
	if _, err := OpenAt(nil, workspaceA, SHA256, infoA); !errors.Is(err, ErrInvalid) {
		t.Fatalf("OpenAt nil root = %v, want %v", err, ErrInvalid)
	}
	if _, err := OpenAt(data, "bad", SHA256, infoA); !errors.Is(err, ErrInvalid) {
		t.Fatalf("OpenAt invalid workspace = %v, want %v", err, ErrInvalid)
	}
	if _, err := OpenAt(data, workspaceA, "", infoA); !errors.Is(err, ErrInvalid) {
		t.Fatalf("OpenAt invalid format = %v, want %v", err, ErrInvalid)
	}
}
