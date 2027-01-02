// Package workspaceblob implements the L1 Workspace's Git loose blobs and
// trees. An L1 caller must first authorize the exact Workspace and obtain its fixed object
// format from authoritative metadata. This package makes only the private
// directory of a new Workspace (Create); it neither publishes Workspaces nor
// grants read or write authority.
//
// The Workspace design (docs/research/2026-12-26-workspace-design.md) keeps
// whole file trees in L1, with a separate store per Workspace and manual v1
// import/export. Later W3 components must keep older versions for at least 30
// days and always keep the last 20 versions, retain failed-command files on a
// side branch, refuse likely credential files by name under the design's rules,
// and admit writes only from the owner or an authorized dispatched Attempt.
// The private screening prerequisite can refuse recognized indicators during
// a verified tree read. This blob boundary cannot make policy or authority
// decisions.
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
	ErrInvalid   = errors.New("invalid Workspace object reference or scope")
	ErrIntegrity = errors.New("Workspace object integrity check failed")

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

// ObjectRef shares the blob reference representation for all loose objects.
type ObjectRef = Blob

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

// OpenAt binds the store to workspaceID inside data, an already-opened L1
// Workspace root. It never creates or adopts directories, and when
// expectedIdentity is non-nil it verifies that the opened Workspace directory
// matches that exact inode so callers holding a directory flock stay bound to
// the locked identity.
func OpenAt(data *os.Root, workspaceID string, format ObjectFormat, expectedIdentity os.FileInfo) (*Store, error) {
	if data == nil || !workspaceIDPattern.MatchString(workspaceID) || (format != SHA1 && format != SHA256) {
		return nil, ErrInvalid
	}
	workspaces, err := openDirectory(data, "workspaces", false)
	if err != nil {
		return nil, err
	}
	defer workspaces.Close()
	root, err := openDirectory(workspaces, workspaceID, false)
	if err != nil {
		return nil, err
	}
	if expectedIdentity != nil {
		held, err := root.Stat(".")
		if err != nil || !os.SameFile(expectedIdentity, held) {
			_ = root.Close()
			return nil, fmt.Errorf("%w: Workspace directory identity changed", ErrIntegrity)
		}
	}
	return &Store{root: root, format: format}, nil
}

// Create makes the directory of a new, unpublished Workspace in data, the open
// private root that L1 has proved it owns, and binds a store to it. The
// workspaces directory must already be durable. An existing Workspace directory
// is an fs.ErrExist error and is never adopted, so on success the caller is the
// only owner of workspaceID until it publishes that ID. Create syncs the new
// directory's entry; nothing here removes the directory if publication fails.
func Create(data *os.Root, workspaceID string, format ObjectFormat) (*Store, error) {
	if !workspaceIDPattern.MatchString(workspaceID) || (format != SHA1 && format != SHA256) {
		return nil, ErrInvalid
	}
	workspaces, err := openDirectory(data, "workspaces", false)
	if err != nil {
		return nil, err
	}
	defer workspaces.Close()
	if err := durable.Mkdir(workspaces, workspaceID, 0700); err != nil {
		return nil, err
	}
	root, err := openDirectory(workspaces, workspaceID, false)
	if err != nil {
		return nil, err
	}
	return &Store{root: root, format: format}, nil
}

func (s *Store) Close() error { return s.root.Close() }

func (format ObjectFormat) oidSize() int {
	switch format {
	case SHA1:
		return sha1.Size
	case SHA256:
		return sha256.Size
	default:
		return 0
	}
}

func (s *Store) validate(ref ObjectRef) error {
	return s.format.ValidateReference(ref)
}

// ValidateReference checks the representation of a full reference, without
// making any claim about the object's presence or contents.
func (format ObjectFormat) ValidateReference(ref ObjectRef) error {
	if ref.Size < 0 || len(ref.OID) != format.oidSize()*2 || !lowerHexPattern.MatchString(ref.OID) ||
		len(ref.SHA256) != sha256.Size*2 || !lowerHexPattern.MatchString(ref.SHA256) {
		return ErrInvalid
	}
	return nil
}

// Put consumes the declared number of bytes and checks EOF and both digests
// before publishing. Even a duplicate must supply valid bytes. A published
// name is never replaced, including when its existing contents are corrupt.
// The caller admits the upload against Workspace limits before calling Put.
func (s *Store) Put(blob Blob, src io.Reader) error {
	return s.putObject("blob", blob, src)
}

func (s *Store) putObject(kind string, ref ObjectRef, src io.Reader) (err error) {
	if src == nil {
		return ErrInvalid
	}
	if err := s.validate(ref); err != nil {
		return err
	}
	dir, err := s.objectDirectory(ref, true)
	if err != nil {
		return err
	}
	defer dir.Close()
	name := ref.OID[2:]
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
	if err := s.writeStage(file, kind, ref, src); err != nil {
		return err
	}
	// As in durable.CreateFile, linking a synced staging file cannot overwrite
	// another writer's object. The link is entirely within this Workspace.
	if err := dir.Link(stage, name); errors.Is(err, fs.ErrExist) {
		return s.read(dir, kind, ref, io.Discard, nil, false)
	} else if err != nil {
		return err
	}
	return nil
}

func (s *Store) writeStage(file *os.File, kind string, ref ObjectRef, src io.Reader) error {
	compressed := zlib.NewWriter(file)
	_, err := compressed.Write(ref.header(kind))
	if err == nil {
		err = s.copyVerified(compressed, src, kind, ref)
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
	return s.getObject("blob", blob, dst)
}

func (s *Store) getObject(kind string, ref ObjectRef, dst io.Writer) error {
	if dst == nil {
		return ErrInvalid
	}
	if err := s.validate(ref); err != nil {
		return err
	}
	dir, err := s.objectDirectory(ref, false)
	if err != nil {
		return err
	}
	defer dir.Close()
	return s.read(dir, kind, ref, dst, nil, false)
}

// A non-nil storedBytes bounds compressed file bytes and checks close errors.
// Ordinary reads retain their existing error behavior. Durability confirmation
// additionally syncs the verified file descriptor before closing it.
func (s *Store) read(dir *os.Root, kind string, ref ObjectRef, dst io.Writer, storedBytes *int64, confirm bool) (err error) {
	name := ref.OID[2:]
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
	defer func() {
		if confirm && err == nil {
			err = syncConfirmedFile(file)
		}
		closeErr := file.Close()
		if storedBytes != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	held, err := file.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(info, held) {
		return fmt.Errorf("%w: object changed during open", ErrIntegrity)
	}
	if storedBytes != nil {
		if held.Size() > *storedBytes {
			return fmt.Errorf("%w: confirmation stored byte limit exceeded", ErrInvalid)
		}
		*storedBytes -= held.Size()
	}
	// A ByteReader prevents zlib from consuming bytes after the stream.
	buffered := bufio.NewReader(file)
	compressed, err := zlib.NewReader(buffered)
	if err != nil {
		return fmt.Errorf("%w: zlib header: %w", ErrIntegrity, err)
	}
	defer func() {
		closeErr := compressed.Close()
		if storedBytes != nil {
			err = errors.Join(err, closeErr)
		}
	}()
	want := ref.header(kind)
	header := make([]byte, len(want))
	if _, err := io.ReadFull(compressed, header); err != nil || !bytes.Equal(header, want) {
		return fmt.Errorf("%w: invalid object header", ErrIntegrity)
	}
	if err := s.copyVerified(dst, storedContent{compressed}, kind, ref); err != nil {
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

func (ref ObjectRef) header(kind string) []byte {
	return []byte(kind + " " + strconv.FormatInt(ref.Size, 10) + "\x00")
}

func (format ObjectFormat) objectHash() hash.Hash {
	if format == SHA1 {
		// Git compatibility only. The independent raw SHA-256 is mandatory.
		return sha1.New()
	}
	return sha256.New()
}

func (s *Store) copyVerified(dst io.Writer, src io.Reader, kind string, ref ObjectRef) error {
	object := s.format.objectHash()
	object.Write(ref.header(kind))
	content := sha256.New()
	n, err := io.Copy(io.MultiWriter(dst, object, content), io.LimitReader(src, ref.Size))
	if err != nil {
		return err
	}
	if n != ref.Size {
		return fmt.Errorf("%w: object length mismatch", ErrIntegrity)
	}
	var extra [1]byte
	if _, err := io.ReadFull(src, extra[:]); err != io.EOF {
		if err != nil {
			return err
		}
		return fmt.Errorf("%w: object exceeds declared length", ErrIntegrity)
	}
	if hex.EncodeToString(object.Sum(nil)) != ref.OID || hex.EncodeToString(content.Sum(nil)) != ref.SHA256 {
		return fmt.Errorf("%w: object digest mismatch", ErrIntegrity)
	}
	return nil
}

func (s *Store) objectDirectory(ref ObjectRef, create bool) (*os.Root, error) {
	objects, err := openDirectory(s.root, "objects", create)
	if err != nil {
		return nil, err
	}
	defer objects.Close()
	return openDirectory(objects, ref.OID[:2], create)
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
