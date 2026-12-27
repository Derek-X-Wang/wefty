// Package workspaceblob implements the L1 Workspace's Git loose blobs. An L1
// caller must first authorize the exact Workspace and obtain its fixed object
// format from authoritative metadata. This package neither provisions Workspaces
// nor grants read or write authority.
//
// The Workspace design (docs/research/2026-12-26-workspace-design.md) keeps
// whole file trees in L1, with a separate store per Workspace and manual v1
// import/export. Later W3 components must keep older versions for at least 30
// days and always keep the last 20 versions, retain failed-command files on a
// side branch, refuse likely credential files by name under the design's rules,
// and admit writes only from the owner or an authorized dispatched Attempt.
// This blob boundary sees raw bytes only; it cannot make those policy decisions.
package workspaceblob

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"os"
	"regexp"
	"strconv"

	"github.com/Derek-X-Wang/wefty/internal/durable"
)

type ObjectFormat string

const (
	SHA1   ObjectFormat = "sha1"
	SHA256 ObjectFormat = "sha256"
)

var (
	ErrInvalid   = errors.New("invalid Workspace blob reference or scope")
	ErrIntegrity = errors.New("Workspace blob integrity check failed")

	workspaceIDPattern = regexp.MustCompile(`^workspace_[0-9a-f]{32}$`)
	lowerHexPattern    = regexp.MustCompile(`^[0-9a-f]+$`)
)

// Blob identifies the raw content and its Git object name. The SHA-256 of the
// raw bytes is required even for SHA-256 object names, which include a header.
// Later Workspace metadata must retain all three fields and supply them on read.
type Blob struct {
	OID    string
	SHA256 string
	Size   int64
}

// Store is bound to one existing, private L1 Workspace directory. Its methods
// may run concurrently; callers must serialize Close with them and coordinate
// future pruning and version publication under the Workspace's lock.
type Store struct {
	root   *os.Root
	format ObjectFormat
}

// Open binds the store to <dataDir>/workspaces/<workspaceID>. dataDir is the
// trusted L1 data directory; the Workspace directory must already have been
// provisioned by L1. No scope or format is inferred from an object ID.
func Open(dataDir, workspaceID string, format ObjectFormat) (*Store, error) {
	if !workspaceIDPattern.MatchString(workspaceID) || (format != SHA1 && format != SHA256) {
		return nil, ErrInvalid
	}
	data, err := os.OpenRoot(dataDir)
	if err != nil {
		return nil, err
	}
	defer data.Close()
	workspaces, err := openDirectory(data, "workspaces", false)
	if err != nil {
		return nil, err
	}
	defer workspaces.Close()
	root, err := openDirectory(workspaces, workspaceID, false)
	if err != nil {
		return nil, err
	}
	return &Store{root: root, format: format}, nil
}

func (s *Store) Close() error { return s.root.Close() }

func (s *Store) validate(blob Blob) error {
	oidLength := sha256.Size * 2
	if s.format == SHA1 {
		oidLength = sha1.Size * 2
	}
	if blob.Size < 0 || len(blob.OID) != oidLength || !lowerHexPattern.MatchString(blob.OID) ||
		len(blob.SHA256) != sha256.Size*2 || !lowerHexPattern.MatchString(blob.SHA256) {
		return ErrInvalid
	}
	return nil
}

// Put consumes the declared number of bytes and checks EOF and both digests
// before publishing. Even a duplicate must supply valid bytes. A published
// name is never replaced, including when its existing contents are corrupt.
// The caller admits the upload against Workspace limits before calling Put.
func (s *Store) Put(blob Blob, src io.Reader) (err error) {
	if src == nil {
		return ErrInvalid
	}
	if err := s.validate(blob); err != nil {
		return err
	}
	dir, err := s.objectDirectory(blob, true)
	if err != nil {
		return err
	}
	defer dir.Close()
	name := blob.OID[2:]
	// A unique, non-object name in the same directory allows atomic, exclusive
	// publication. A process crash can leave this name for a future startup
	// cleanup, but Get can never resolve it as an object.
	stage := ".tmp-" + rand.Text()
	file, err := dir.OpenFile(stage, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, dir.Remove(stage))
		if err == nil {
			err = durable.SyncDir(dir)
		}
	}()
	if err := s.writeStage(file, blob, src); err != nil {
		return err
	}
	// As in durable.CreateFile, linking a synced staging file cannot overwrite
	// another writer's object. The link is entirely within this Workspace.
	if err := dir.Link(stage, name); errors.Is(err, fs.ErrExist) {
		return s.read(dir, blob, io.Discard)
	} else if err != nil {
		return err
	}
	return nil
}

func (s *Store) writeStage(file *os.File, blob Blob, src io.Reader) error {
	compressed := zlib.NewWriter(file)
	_, err := compressed.Write(blob.header())
	if err == nil {
		err = s.copyVerified(compressed, src, blob)
	}
	err = errors.Join(err, compressed.Close())
	if err == nil {
		err = file.Sync()
	}
	return errors.Join(err, file.Close())
}

// Get streams raw bytes into dst and verifies the entire loose object, including
// its canonical header, length, digests and zlib framing. The output is tentative
// until Get returns nil; callers must discard it on error and publish only after
// success. A missing object returns an error matching fs.ErrNotExist.
func (s *Store) Get(blob Blob, dst io.Writer) error {
	if dst == nil {
		return ErrInvalid
	}
	if err := s.validate(blob); err != nil {
		return err
	}
	dir, err := s.objectDirectory(blob, false)
	if err != nil {
		return err
	}
	defer dir.Close()
	return s.read(dir, blob, dst)
}

func (s *Store) read(dir *os.Root, blob Blob, dst io.Writer) error {
	name := blob.OID[2:]
	info, err := dir.Lstat(name)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%w: object is not a regular file", ErrIntegrity)
	}
	file, err := dir.Open(name)
	if err != nil {
		return err
	}
	defer file.Close()
	held, err := file.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(info, held) {
		return fmt.Errorf("%w: object changed during open", ErrIntegrity)
	}
	// A ByteReader prevents zlib from consuming bytes after the stream.
	buffered := bufio.NewReader(file)
	compressed, err := zlib.NewReader(buffered)
	if err != nil {
		return fmt.Errorf("%w: zlib header: %w", ErrIntegrity, err)
	}
	defer compressed.Close()
	want := blob.header()
	header := make([]byte, len(want))
	if _, err := io.ReadFull(compressed, header); err != nil || !bytes.Equal(header, want) {
		return fmt.Errorf("%w: invalid blob header", ErrIntegrity)
	}
	if err := s.copyVerified(dst, storedContent{compressed}, blob); err != nil {
		return err
	}
	if _, err := buffered.ReadByte(); err != io.EOF {
		return fmt.Errorf("%w: expected end of loose object", ErrIntegrity)
	}
	return nil
}

// Keep decoding errors distinguishable from errors returned by the destination.
type storedContent struct{ io.Reader }

func (r storedContent) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err != nil && err != io.EOF {
		err = fmt.Errorf("%w: read compressed object: %w", ErrIntegrity, err)
	}
	return n, err
}

func (blob Blob) header() []byte {
	return []byte("blob " + strconv.FormatInt(blob.Size, 10) + "\x00")
}

func (s *Store) copyVerified(dst io.Writer, src io.Reader, blob Blob) error {
	var object hash.Hash = sha256.New()
	if s.format == SHA1 {
		// Git compatibility only. The independent raw SHA-256 is mandatory.
		object = sha1.New()
	}
	object.Write(blob.header())
	content := sha256.New()
	n, err := io.Copy(io.MultiWriter(dst, object, content), io.LimitReader(src, blob.Size))
	if err != nil {
		return err
	}
	if n != blob.Size {
		return fmt.Errorf("%w: blob length mismatch", ErrIntegrity)
	}
	var extra [1]byte
	if _, err := io.ReadFull(src, extra[:]); err != io.EOF {
		if err != nil {
			return err
		}
		return fmt.Errorf("%w: blob exceeds declared length", ErrIntegrity)
	}
	if hex.EncodeToString(object.Sum(nil)) != blob.OID || hex.EncodeToString(content.Sum(nil)) != blob.SHA256 {
		return fmt.Errorf("%w: blob digest mismatch", ErrIntegrity)
	}
	return nil
}

func (s *Store) objectDirectory(blob Blob, create bool) (*os.Root, error) {
	objects, err := openDirectory(s.root, "objects", create)
	if err != nil {
		return nil, err
	}
	defer objects.Close()
	return openDirectory(objects, blob.OID[:2], create)
}

// Each component is checked before it becomes a new root. In particular, a
// symlink to another Workspace is never a legitimate directory. These paths
// belong to L1 alone; no workload can manipulate the backing directory.
func openDirectory(parent *os.Root, name string, create bool) (*os.Root, error) {
	if create {
		if err := durable.Mkdir(parent, name, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
			return nil, err
		}
	}
	info, err := parent.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%w: expected a directory", ErrIntegrity)
	}
	dir, err := parent.OpenRoot(name)
	if err != nil {
		return nil, err
	}
	held, err := dir.Stat(".")
	if err != nil || !os.SameFile(info, held) {
		dir.Close()
		return nil, fmt.Errorf("%w: directory changed during open", ErrIntegrity)
	}
	return dir, nil
}
