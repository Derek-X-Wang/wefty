package releaseverify

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"
)

const (
	// MaxManifestBytes caps a release manifest JSON file or SHA256SUMS file (256 KiB).
	MaxManifestBytes int64 = 256 << 10
	// MaxSignatureBytes caps a detached SSHSIG signature or public/private key file (16 KiB).
	MaxSignatureBytes int64 = 16 << 10
	// MaxCompressedArchiveBytes caps compressed .tar.gz archive size (512 MiB).
	MaxCompressedArchiveBytes int64 = 512 << 20
	// MaxExtractedFileBytes caps a single archive member (256 MiB).
	MaxExtractedFileBytes int64 = 256 << 20
	// MaxTotalDecompressedBytes caps the entire decompressed tar stream (512 MiB),
	// including tar headers, PAX metadata, file payloads, padding, and EOF blocks.
	MaxTotalDecompressedBytes int64 = 512 << 20
	// maxArchiveEntries bounds total tar header count (a Wefty archive contains
	// 7 files plus at most 3 optional directories).
	maxArchiveEntries = 64
	// execHeaderPrefixBytes is the bounded header prefix read to validate Mach-O/ELF headers
	// without buffering whole binaries in memory.
	execHeaderPrefixBytes = 4096
)

// Typed sentinel error categories for release packaging and offline verification.
var (
	ErrCompressedLimitExceeded   = errors.New("compressed archive limit exceeded")
	ErrDecompressedLimitExceeded = errors.New("decompressed archive limit exceeded")
	ErrEntryLimitExceeded        = errors.New("archive entry limit exceeded")
	ErrEntryCountExceeded        = errors.New("archive entry count exceeded")
	ErrNotRegularFile            = errors.New("not a regular file")
	ErrUnsafeArchivePath         = errors.New("unsafe archive path")
	ErrDuplicateArchiveEntry     = errors.New("duplicate archive entry")
	ErrUnsafeArchiveEntryType    = errors.New("unsafe archive entry type")
	ErrUnexpectedArchiveEntry    = errors.New("unexpected archive entry")
	ErrMissingArchiveEntry       = errors.New("missing required archive entry")
	ErrArchiveTrailerInvalid     = errors.New("invalid archive trailer")
	ErrInvalidExecutableHeader   = errors.New("invalid executable header")
	ErrSignatureInvalid          = errors.New("invalid release signature")
	ErrManifestInvalid           = errors.New("invalid release manifest")
	ErrDigestMismatch            = errors.New("digest mismatch")
	ErrUnsupportedPlatform       = errors.New("unsupported platform")
	ErrURLNotAllowed             = errors.New("release URL not allowed")
	ErrRedirectBlocked           = errors.New("release redirect blocked")
	ErrDownloadFailed            = errors.New("release download failed")
	ErrDowngradeRefused          = errors.New("release downgrade refused")
	ErrVersionOutOfRange         = errors.New("release version component out of supported range")
	ErrStageExists               = errors.New("release staging destination already exists")
	ErrCodesignInvalid           = errors.New("macOS codesign verification failed")
)

var allowedArchiveFiles = map[string]bool{
	"bin/wefty":             true,
	"bin/wefty-l1":          true,
	"bin/wefty-l3":          true,
	"bin/wefty-agent":       true,
	"skills/wefty/SKILL.md": true,
	"LICENSE":               true,
	"README.md":             true,
}

var allowedArchiveDirs = map[string]bool{
	"bin":          true,
	"skills":       true,
	"skills/wefty": true,
}

// AllowedArchiveFile reports whether canonical relative path p is permitted in
// a Wefty release archive.
func AllowedArchiveFile(p string) bool {
	return allowedArchiveFiles[p]
}

// AllowedArchiveDir reports whether canonical relative directory path p is
// permitted in a Wefty release archive.
func AllowedArchiveDir(p string) bool {
	return allowedArchiveDirs[p]
}

// ValidateArchiveEntryPath validates and normalizes a tar header path, refusing
// absolute paths, traversals, backslashes, NUL bytes, and non-canonical forms.
func ValidateArchiveEntryPath(raw string, isDir bool) (string, error) {
	if raw == "" || strings.Contains(raw, "\\") || strings.ContainsRune(raw, 0) {
		return "", fmt.Errorf("%w: %q", ErrUnsafeArchivePath, raw)
	}
	if strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("%w: absolute path %q", ErrUnsafeArchivePath, raw)
	}
	trimmed := raw
	if isDir {
		trimmed = strings.TrimSuffix(trimmed, "/")
	}
	if trimmed == "" || trimmed == "." || strings.HasPrefix(trimmed, "./") {
		return "", fmt.Errorf("%w: %q", ErrUnsafeArchivePath, raw)
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("%w: traversal in %q", ErrUnsafeArchivePath, raw)
		}
	}
	cleaned := path.Clean(trimmed)
	if cleaned != trimmed {
		return "", fmt.Errorf("%w: non-canonical path %q", ErrUnsafeArchivePath, raw)
	}
	return cleaned, nil
}

// ArchiveLimits configures compressed, decompressed-stream, and per-entry byte
// caps for release .tar.gz archives. Zero fields fall back to production defaults.
type ArchiveLimits struct {
	MaxCompressedBytes   int64
	MaxDecompressedBytes int64
	MaxEntryBytes        int64
}

// DefaultArchiveLimits returns production byte caps for release archives.
func DefaultArchiveLimits() ArchiveLimits {
	return ArchiveLimits{
		MaxCompressedBytes:   MaxCompressedArchiveBytes,
		MaxDecompressedBytes: MaxTotalDecompressedBytes,
		MaxEntryBytes:        MaxExtractedFileBytes,
	}
}

// WithDefaults fills any non-positive fields with production defaults.
func (l ArchiveLimits) WithDefaults() ArchiveLimits {
	d := DefaultArchiveLimits()
	if l.MaxCompressedBytes <= 0 {
		l.MaxCompressedBytes = d.MaxCompressedBytes
	}
	if l.MaxDecompressedBytes <= 0 {
		l.MaxDecompressedBytes = d.MaxDecompressedBytes
	}
	if l.MaxEntryBytes <= 0 {
		l.MaxEntryBytes = d.MaxEntryBytes
	}
	return l
}

// strictLimitReader wraps an io.Reader and enforces an exact <= limit byte cap.
// Reaching exactly limit bytes followed by io.EOF succeeds; reading even 1 byte
// past limit returns a wrapped sentinel error instead of silently truncating.
type strictLimitReader struct {
	r         io.Reader
	remaining int64
	limit     int64
	bytesRead int64
	sawEOF    bool
	exceeded  bool
	kind      string
	sentinel  error
}

func newStrictLimitReader(r io.Reader, limit int64, kind string, sentinel error) *strictLimitReader {
	return &strictLimitReader{
		r:         r,
		remaining: limit,
		limit:     limit,
		kind:      kind,
		sentinel:  sentinel,
	}
}

func (s *strictLimitReader) limitError() error {
	if s.sentinel != nil {
		return fmt.Errorf("%w: %s stream exceeded limit (%d bytes)", s.sentinel, s.kind, s.limit)
	}
	return fmt.Errorf("%s stream exceeded limit (%d bytes)", s.kind, s.limit)
}

func (s *strictLimitReader) Read(p []byte) (int, error) {
	if s.exceeded {
		return 0, s.limitError()
	}
	if s.sawEOF {
		return 0, io.EOF
	}
	if len(p) == 0 {
		return 0, nil
	}
	if s.remaining == 0 {
		var probe [1]byte
		n, err := s.r.Read(probe[:])
		if n > 0 {
			s.exceeded = true
			return 0, s.limitError()
		}
		if errors.Is(err, io.EOF) {
			s.sawEOF = true
			return 0, io.EOF
		}
		return 0, err
	}
	if int64(len(p)) > s.remaining {
		p = p[:s.remaining]
	}
	n, err := s.r.Read(p)
	s.remaining -= int64(n)
	s.bytesRead += int64(n)
	if errors.Is(err, io.EOF) {
		s.sawEOF = true
	}
	return n, err
}

// StrictLimitWriter wraps an io.Writer and enforces an exact <= limit byte cap
// while writing (including tar headers, padding, and gzip/tar close trailers).
// Writing up to exactly limit bytes succeeds; attempting to write even 1 byte
// past limit returns a wrapped sentinel error immediately without forwarding
// the excess bytes to the underlying writer.
type StrictLimitWriter struct {
	w        io.Writer
	written  int64
	limit    int64
	exceeded bool
	kind     string
	sentinel error
}

// NewStrictLimitWriter constructs a StrictLimitWriter with byte cap limit.
func NewStrictLimitWriter(w io.Writer, limit int64, kind string, sentinel error) *StrictLimitWriter {
	return &StrictLimitWriter{
		w:        w,
		limit:    limit,
		kind:     kind,
		sentinel: sentinel,
	}
}

func (s *StrictLimitWriter) limitError() error {
	if s.sentinel != nil {
		return fmt.Errorf("%w: %s stream exceeded limit (%d bytes)", s.sentinel, s.kind, s.limit)
	}
	return fmt.Errorf("%s stream exceeded limit (%d bytes)", s.kind, s.limit)
}

func (s *StrictLimitWriter) Write(p []byte) (int, error) {
	if s.exceeded {
		return 0, s.limitError()
	}
	if len(p) == 0 {
		return 0, nil
	}
	remaining := s.limit - s.written
	if int64(len(p)) > remaining {
		s.exceeded = true
		return 0, s.limitError()
	}
	n, err := s.w.Write(p)
	s.written += int64(n)
	return n, err
}

// BytesWritten returns the exact number of bytes written through this limiter.
func (s *StrictLimitWriter) BytesWritten() int64 {
	return s.written
}

// BoundedTarGz enforces compressed and decompressed byte caps before tar can
// parse metadata, plus strict single-member gzip and tar end-of-stream trailer
// validation.
type BoundedTarGz struct {
	br        *bufio.Reader
	gz        *gzip.Reader
	compLim   *strictLimitReader
	decompLim *strictLimitReader
	Tar       *tar.Reader
	Limits    ArchiveLimits
}

// OpenBoundedTarGz opens a gzip-compressed tar stream with strict compressed
// and decompressed byte caps applied underneath tar.NewReader.
func OpenBoundedTarGz(r io.Reader, limits ArchiveLimits) (*BoundedTarGz, error) {
	limits = limits.WithDefaults()
	compLim := newStrictLimitReader(r, limits.MaxCompressedBytes, "compressed archive", ErrCompressedLimitExceeded)
	br := bufio.NewReader(compLim)
	gz, err := gzip.NewReader(br)
	if err != nil {
		if errors.Is(err, ErrCompressedLimitExceeded) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: open gzip archive: %v", ErrArchiveTrailerInvalid, err)
	}
	// Refuse concatenated multi-member gzip streams.
	gz.Multistream(false)
	decompLim := newStrictLimitReader(gz, limits.MaxDecompressedBytes, "decompressed archive", ErrDecompressedLimitExceeded)
	return &BoundedTarGz{
		br:        br,
		gz:        gz,
		compLim:   compLim,
		decompLim: decompLim,
		Tar:       tar.NewReader(decompLim),
		Limits:    limits,
	}, nil
}

// VerifyEndOfStream must be called immediately after Tar.Next() returns io.EOF.
// It drains any remaining decompressed bytes through the same decompressed cap
// (forcing gzip CRC32/ISIZE trailer verification), rejects non-zero trailing
// data after tar EOF, closes gzip, and rejects any trailing compressed data or
// concatenated gzip members after the gzip trailer.
func (b *BoundedTarGz) VerifyEndOfStream() error {
	var buf [32 * 1024]byte
	for {
		n, err := b.decompLim.Read(buf[:])
		if n > 0 {
			for _, v := range buf[:n] {
				if v != 0 {
					return fmt.Errorf("%w: non-zero trailing data after tar EOF", ErrArchiveTrailerInvalid)
				}
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if errors.Is(err, ErrDecompressedLimitExceeded) || errors.Is(err, ErrCompressedLimitExceeded) {
				return err
			}
			return fmt.Errorf("%w: verify archive end-of-stream: %v", ErrArchiveTrailerInvalid, err)
		}
	}
	if err := b.gz.Close(); err != nil {
		return fmt.Errorf("%w: close gzip archive: %v", ErrArchiveTrailerInvalid, err)
	}
	if _, err := b.br.ReadByte(); err == nil {
		return fmt.Errorf("%w: trailing compressed data or concatenated gzip stream", ErrArchiveTrailerInvalid)
	} else if !errors.Is(err, io.EOF) {
		if errors.Is(err, ErrCompressedLimitExceeded) {
			return err
		}
		return fmt.Errorf("%w: verify compressed archive trailer: %v", ErrArchiveTrailerInvalid, err)
	}
	return nil
}

// CompressedBytesRead returns total compressed bytes consumed from the input stream.
func (b *BoundedTarGz) CompressedBytesRead() int64 {
	return b.compLim.bytesRead
}

// DecompressedBytesRead returns total decompressed bytes consumed from the gzip stream.
func (b *BoundedTarGz) DecompressedBytesRead() int64 {
	return b.decompLim.bytesRead
}

// Close closes the underlying gzip reader.
func (b *BoundedTarGz) Close() error {
	if b.gz != nil {
		return b.gz.Close()
	}
	return nil
}

// OpenBoundedRegularFile opens path, verifies it is a regular file whose size
// does not exceed maxBytes before any allocation, and returns both the open file
// and a strict streaming reader that also enforces maxBytes during read/stream.
// Callers must close the returned *os.File.
func OpenBoundedRegularFile(path string, maxBytes int64, kind string, limitSentinel error) (*os.File, io.Reader, int64, error) {
	if maxBytes <= 0 {
		return nil, nil, 0, fmt.Errorf("invalid %s size limit (%d bytes)", kind, maxBytes)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, 0, err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, nil, 0, err
	}
	if !fi.Mode().IsRegular() {
		_ = f.Close()
		return nil, nil, 0, fmt.Errorf("%w: %s %s is not a regular file", ErrNotRegularFile, kind, path)
	}
	if fi.Size() > maxBytes {
		_ = f.Close()
		if limitSentinel != nil {
			return nil, nil, 0, fmt.Errorf("%w: %s size %d exceeds limit (%d bytes)", limitSentinel, kind, fi.Size(), maxBytes)
		}
		return nil, nil, 0, fmt.Errorf("%s size %d exceeds limit (%d bytes)", kind, fi.Size(), maxBytes)
	}
	return f, newStrictLimitReader(f, maxBytes, kind, limitSentinel), fi.Size(), nil
}

// ReadBoundedRegularFile reads a small regular file with maxBytes enforced both
// before allocation and while streaming.
func ReadBoundedRegularFile(path string, maxBytes int64, kind string, limitSentinel error) ([]byte, error) {
	f, limited, _, err := OpenBoundedRegularFile(path, maxBytes, kind, limitSentinel)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(limited)
}

// VerifyExecutablePlatformFile inspects the first <= 4 KiB of binPath for the
// expected Mach-O (darwin) or ELF (linux) executable header matching goos/goarch.
func VerifyExecutablePlatformFile(binPath, goos, goarch string) error {
	f, _, _, err := OpenBoundedRegularFile(binPath, MaxExtractedFileBytes, "executable", ErrEntryLimitExceeded)
	if err != nil {
		return err
	}
	defer f.Close()
	var buf [execHeaderPrefixBytes]byte
	n, err := io.ReadFull(f, buf[:])
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: read header of %s: %v", ErrInvalidExecutableHeader, binPath, err)
	}
	return VerifyExecutablePlatformHeader(buf[:n], goos, goarch)
}

// VerifyExecutablePlatformHeader validates an executable's leading header bytes
// (up to 4 KiB, streaming-friendly without buffering the full binary) against
// the expected Mach-O (darwin) or ELF64 (linux) architecture and executable type.
func VerifyExecutablePlatformHeader(prefix []byte, goos, goarch string) error {
	switch goos {
	case "darwin":
		var wantCPU uint32
		switch goarch {
		case "arm64":
			wantCPU = 0x0100000c // CPU_TYPE_ARM64
		case "amd64":
			wantCPU = 0x01000007 // CPU_TYPE_X86_64
		default:
			return fmt.Errorf("%w: unsupported darwin arch %q", ErrUnsupportedPlatform, goarch)
		}
		if len(prefix) < 32 {
			return fmt.Errorf("%w: truncated Mach-O header (%d bytes) for %s/%s", ErrInvalidExecutableHeader, len(prefix), goos, goarch)
		}
		magicLE := binary.LittleEndian.Uint32(prefix[0:4])
		if magicLE == 0xfeedfacf { // MH_MAGIC_64 (little-endian)
			cpu := binary.LittleEndian.Uint32(prefix[4:8])
			fileType := binary.LittleEndian.Uint32(prefix[12:16])
			if fileType != 2 { // MH_EXECUTE
				return fmt.Errorf("%w: Mach-O filetype %d is not executable (want 2) for %s/%s", ErrInvalidExecutableHeader, fileType, goos, goarch)
			}
			if cpu != wantCPU {
				return fmt.Errorf("%w: Mach-O CPU 0x%x does not match %s/%s (want 0x%x)", ErrInvalidExecutableHeader, cpu, goos, goarch, wantCPU)
			}
			return nil
		}
		magicBE := binary.BigEndian.Uint32(prefix[0:4])
		if magicBE == 0xcafebabe || magicBE == 0xcafebabf { // FAT_MAGIC / FAT_MAGIC_64
			narch := binary.BigEndian.Uint32(prefix[4:8])
			entrySize := 20
			if magicBE == 0xcafebabf {
				entrySize = 32
			}
			if narch == 0 || narch > 16 || len(prefix) < 8+int(narch)*entrySize {
				return fmt.Errorf("%w: invalid Mach-O fat header (nfat_arch=%d) for %s/%s", ErrInvalidExecutableHeader, narch, goos, goarch)
			}
			for i := 0; i < int(narch); i++ {
				off := 8 + i*entrySize
				cpu := binary.BigEndian.Uint32(prefix[off : off+4])
				if cpu == wantCPU {
					return nil
				}
			}
			return fmt.Errorf("%w: Mach-O fat binary does not contain arch for %s/%s", ErrInvalidExecutableHeader, goos, goarch)
		}
		return fmt.Errorf("%w: file is not a valid 64-bit Mach-O executable for %s/%s", ErrInvalidExecutableHeader, goos, goarch)

	case "linux":
		var wantMachine uint16
		switch goarch {
		case "arm64":
			wantMachine = 183 // EM_AARCH64
		case "amd64":
			wantMachine = 62 // EM_X86_64
		default:
			return fmt.Errorf("%w: unsupported linux arch %q", ErrUnsupportedPlatform, goarch)
		}
		if len(prefix) < 64 {
			return fmt.Errorf("%w: truncated ELF64 header (%d bytes) for %s/%s", ErrInvalidExecutableHeader, len(prefix), goos, goarch)
		}
		if prefix[0] != 0x7f || prefix[1] != 'E' || prefix[2] != 'L' || prefix[3] != 'F' {
			return fmt.Errorf("%w: missing ELF magic for %s/%s", ErrInvalidExecutableHeader, goos, goarch)
		}
		if prefix[4] != 2 || prefix[5] != 1 || prefix[6] != 1 { // ELFCLASS64, ELFDATA2LSB, EV_CURRENT
			return fmt.Errorf("%w: ELF ident (%d/%d/%d) is not 64-bit little-endian v1 for %s/%s", ErrInvalidExecutableHeader, prefix[4], prefix[5], prefix[6], goos, goarch)
		}
		eType := binary.LittleEndian.Uint16(prefix[16:18])
		if eType != 2 && eType != 3 { // ET_EXEC or ET_DYN (PIE)
			return fmt.Errorf("%w: ELF e_type %d is not executable/PIE for %s/%s", ErrInvalidExecutableHeader, eType, goos, goarch)
		}
		eMachine := binary.LittleEndian.Uint16(prefix[18:20])
		if eMachine != wantMachine {
			return fmt.Errorf("%w: ELF machine %d does not match %s/%s (want %d)", ErrInvalidExecutableHeader, eMachine, goos, goarch, wantMachine)
		}
		if binary.LittleEndian.Uint32(prefix[20:24]) != 1 {
			return fmt.Errorf("%w: invalid ELF e_version for %s/%s", ErrInvalidExecutableHeader, goos, goarch)
		}
		return nil

	default:
		return fmt.Errorf("%w: %s/%s", ErrUnsupportedPlatform, goos, goarch)
	}
}

// ArchiveInspection summarizes a single streaming pass over a release .tar.gz archive.
type ArchiveInspection struct {
	ArchiveDigest     FileDigest
	Binaries          map[string]FileDigest
	Skill             FileDigest
	RolesVerified     []string
	EntryCount        int
	DecompressedBytes int64
}

// InspectArchiveFile is the single shared bounded streaming archive walker used
// by both release assembly and offline package verification.
//
// It never buffers the archive or any inner binary in memory: it enforces
// regular-file and compressed limits before reading, streams compressed bytes
// into SHA-256 (and optional copyDst) while feeding OpenBoundedTarGz, checks
// entry allowlists, duplicates, per-entry and total decompressed bounds,
// streaming Mach-O/ELF headers, end-of-stream/trailer policy, and offline role
// completeness for both control-plane and join roles.
func InspectArchiveFile(archivePath, goos, goarch string, limits ArchiveLimits, copyDst io.Writer) (ArchiveInspection, error) {
	if !IsSupportedPlatform(goos, goarch) {
		return ArchiveInspection{}, fmt.Errorf("%w: %s/%s", ErrUnsupportedPlatform, goos, goarch)
	}
	limits = limits.WithDefaults()

	f, _, _, err := OpenBoundedRegularFile(archivePath, limits.MaxCompressedBytes, "compressed archive", ErrCompressedLimitExceeded)
	if err != nil {
		return ArchiveInspection{}, err
	}
	defer f.Close()

	return InspectOpenArchiveFile(f, goos, goarch, limits, copyDst)
}

// InspectOpenArchiveFile runs the shared bounded streaming archive walker over
// an already-opened bounded regular file descriptor (eliminating TOCTOU between
// opening an input file and creating any staged copy).
func InspectOpenArchiveFile(f *os.File, goos, goarch string, limits ArchiveLimits, copyDst io.Writer) (ArchiveInspection, error) {
	if !IsSupportedPlatform(goos, goarch) {
		return ArchiveInspection{}, fmt.Errorf("%w: %s/%s", ErrUnsupportedPlatform, goos, goarch)
	}
	limits = limits.WithDefaults()

	archiveHasher := sha256.New()
	var teeDst io.Writer = archiveHasher
	if copyDst != nil {
		teeDst = io.MultiWriter(archiveHasher, copyDst)
	}
	stream := io.TeeReader(f, teeDst)

	btg, err := OpenBoundedTarGz(stream, limits)
	if err != nil {
		return ArchiveInspection{}, err
	}
	defer btg.Close()

	insp, err := walkBoundedTarGz(btg, goos, goarch, nil)
	if err != nil {
		return ArchiveInspection{}, err
	}
	insp.ArchiveDigest = FileDigest{
		SHA256: hex.EncodeToString(archiveHasher.Sum(nil)),
		Size:   btg.CompressedBytesRead(),
	}
	return insp, nil
}

// InspectArchiveReader runs the shared bounded streaming archive walker over an
// arbitrary io.Reader (used by unit tests for stream-level boundary checks).
func InspectArchiveReader(r io.Reader, goos, goarch string, limits ArchiveLimits) (ArchiveInspection, error) {
	if !IsSupportedPlatform(goos, goarch) {
		return ArchiveInspection{}, fmt.Errorf("%w: %s/%s", ErrUnsupportedPlatform, goos, goarch)
	}
	limits = limits.WithDefaults()

	archiveHasher := sha256.New()
	btg, err := OpenBoundedTarGz(io.TeeReader(r, archiveHasher), limits)
	if err != nil {
		return ArchiveInspection{}, err
	}
	defer btg.Close()

	insp, err := walkBoundedTarGz(btg, goos, goarch, nil)
	if err != nil {
		return ArchiveInspection{}, err
	}
	insp.ArchiveDigest = FileDigest{
		SHA256: hex.EncodeToString(archiveHasher.Sum(nil)),
		Size:   btg.CompressedBytesRead(),
	}
	return insp, nil
}

type confinedExtractSink struct {
	binRoot      *os.Root
	skillRoot    *os.Root
	requiredBins []string
}

func (s *confinedExtractSink) openForEntry(cleanName string) (*os.File, error) {
	if s == nil {
		return nil, nil
	}
	if strings.HasPrefix(cleanName, "bin/") {
		binName := strings.TrimPrefix(cleanName, "bin/")
		if !slices.Contains(s.requiredBins, binName) {
			return nil, nil
		}
		return s.binRoot.OpenFile(binName, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o755)
	}
	if cleanName == SkillArchivePath {
		relSkill := strings.TrimPrefix(cleanName, "skills/")
		if err := s.skillRoot.MkdirAll(filepath.Dir(filepath.FromSlash(relSkill)), 0o700); err != nil {
			return nil, err
		}
		return s.skillRoot.OpenFile(filepath.FromSlash(relSkill), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	}
	return nil, nil
}

func walkBoundedTarGz(btg *BoundedTarGz, goos, goarch string, sink *confinedExtractSink) (ArchiveInspection, error) {
	tr := btg.Tar
	limits := btg.Limits
	bins := map[string]FileDigest{}
	seen := map[string]bool{}
	var skill FileDigest
	hasSkill := false
	var totalEntryBytes int64
	entryCount := 0
	var copyBuf [32 * 1024]byte

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if errors.Is(err, ErrDecompressedLimitExceeded) || errors.Is(err, ErrCompressedLimitExceeded) {
				return ArchiveInspection{}, err
			}
			return ArchiveInspection{}, fmt.Errorf("%w: read tar entry: %v", ErrArchiveTrailerInvalid, err)
		}
		entryCount++
		if entryCount > maxArchiveEntries {
			return ArchiveInspection{}, fmt.Errorf("%w: archive exceeds maximum entry count (%d)", ErrEntryCountExceeded, maxArchiveEntries)
		}
		if hdr.Typeflag == tar.TypeXGlobalHeader || hdr.Typeflag == tar.TypeXHeader {
			continue
		}
		cleanName, err := ValidateArchiveEntryPath(hdr.Name, hdr.Typeflag == tar.TypeDir)
		if err != nil {
			return ArchiveInspection{}, err
		}
		if seen[cleanName] {
			return ArchiveInspection{}, fmt.Errorf("%w: %q", ErrDuplicateArchiveEntry, cleanName)
		}
		seen[cleanName] = true

		switch hdr.Typeflag {
		case tar.TypeDir:
			if !AllowedArchiveDir(cleanName) {
				return ArchiveInspection{}, fmt.Errorf("%w: unexpected directory %q", ErrUnexpectedArchiveEntry, cleanName)
			}
			continue
		case tar.TypeReg:
			if !AllowedArchiveFile(cleanName) {
				return ArchiveInspection{}, fmt.Errorf("%w: unexpected file %q", ErrUnexpectedArchiveEntry, cleanName)
			}
		default:
			return ArchiveInspection{}, fmt.Errorf("%w: non-regular entry %q (type %q)", ErrUnsafeArchiveEntryType, cleanName, string(hdr.Typeflag))
		}

		if hdr.Size < 0 || hdr.Size > limits.MaxEntryBytes {
			return ArchiveInspection{}, fmt.Errorf("%w: entry %q size %d exceeds limit (%d bytes)", ErrEntryLimitExceeded, cleanName, hdr.Size, limits.MaxEntryBytes)
		}
		totalEntryBytes += hdr.Size
		if totalEntryBytes > limits.MaxDecompressedBytes {
			return ArchiveInspection{}, fmt.Errorf("%w: declared entry sizes exceed limit (%d bytes)", ErrDecompressedLimitExceeded, limits.MaxDecompressedBytes)
		}

		entryLim := newStrictLimitReader(tr, limits.MaxEntryBytes, "entry "+cleanName, ErrEntryLimitExceeded)
		entryHasher := sha256.New()
		needExecHeader := strings.HasPrefix(cleanName, "bin/")
		var headerPrefix []byte
		if needExecHeader {
			headerPrefix = make([]byte, 0, execHeaderPrefixBytes)
		}
		outFile, err := sink.openForEntry(cleanName)
		if err != nil {
			return ArchiveInspection{}, err
		}
		var entryRead int64
		for {
			n, rerr := entryLim.Read(copyBuf[:])
			if n > 0 {
				if outFile != nil {
					if _, werr := outFile.Write(copyBuf[:n]); werr != nil {
						_ = outFile.Close()
						return ArchiveInspection{}, werr
					}
				}
				entryRead += int64(n)
				_, _ = entryHasher.Write(copyBuf[:n])
				if needExecHeader && len(headerPrefix) < execHeaderPrefixBytes {
					take := min(n, execHeaderPrefixBytes-len(headerPrefix))
					headerPrefix = append(headerPrefix, copyBuf[:take]...)
				}
			}
			if errors.Is(rerr, io.EOF) {
				break
			}
			if rerr != nil {
				if outFile != nil {
					_ = outFile.Close()
				}
				return ArchiveInspection{}, rerr
			}
		}
		if outFile != nil {
			if err := outFile.Sync(); err != nil {
				_ = outFile.Close()
				return ArchiveInspection{}, err
			}
			if err := outFile.Close(); err != nil {
				return ArchiveInspection{}, err
			}
		}
		if entryRead != hdr.Size {
			return ArchiveInspection{}, fmt.Errorf("%w: entry %q read %d bytes, header declared %d", ErrArchiveTrailerInvalid, cleanName, entryRead, hdr.Size)
		}
		fd := FileDigest{
			SHA256: hex.EncodeToString(entryHasher.Sum(nil)),
			Size:   entryRead,
		}

		switch {
		case strings.HasPrefix(cleanName, "bin/"):
			name := strings.TrimPrefix(cleanName, "bin/")
			if !slices.Contains(AllReleaseBinaries, name) {
				return ArchiveInspection{}, fmt.Errorf("%w: unexpected binary %q", ErrUnexpectedArchiveEntry, cleanName)
			}
			if fd.Size == 0 {
				return ArchiveInspection{}, fmt.Errorf("%w: empty binary %s", ErrInvalidExecutableHeader, name)
			}
			if err := VerifyExecutablePlatformHeader(headerPrefix, goos, goarch); err != nil {
				return ArchiveInspection{}, fmt.Errorf("mislabeled binary %s for %s/%s: %w", name, goos, goarch, err)
			}
			bins[name] = fd
		case cleanName == SkillArchivePath:
			skill = fd
			hasSkill = true
		case cleanName == "LICENSE" || cleanName == "README.md":
		default:
			return ArchiveInspection{}, fmt.Errorf("%w: %q", ErrUnexpectedArchiveEntry, cleanName)
		}
	}

	if err := btg.VerifyEndOfStream(); err != nil {
		return ArchiveInspection{}, err
	}

	if !hasSkill || skill.Size == 0 {
		return ArchiveInspection{}, fmt.Errorf("%w: %s", ErrMissingArchiveEntry, SkillArchivePath)
	}
	for _, bin := range AllReleaseBinaries {
		if _, ok := bins[bin]; !ok {
			return ArchiveInspection{}, fmt.Errorf("%w: bin/%s", ErrMissingArchiveEntry, bin)
		}
	}

	// Offline role contents check (without extracting or installing):
	// prove both control-plane and join roles have all required binaries + skill.
	roles := make([]string, 0, len(RoleBinaries))
	for role := range RoleBinaries {
		roles = append(roles, role)
	}
	sort.Strings(roles)
	for _, role := range roles {
		for _, reqBin := range RoleBinaries[role] {
			if _, ok := bins[reqBin]; !ok {
				return ArchiveInspection{}, fmt.Errorf("%w: role %s missing bin/%s", ErrMissingArchiveEntry, role, reqBin)
			}
		}
	}

	return ArchiveInspection{
		Binaries:          bins,
		Skill:             skill,
		RolesVerified:     roles,
		EntryCount:        entryCount,
		DecompressedBytes: btg.DecompressedBytesRead(),
	}, nil
}

// OfflineVerifyOptions configures offline verification of an assembled release directory.
type OfflineVerifyOptions struct {
	Dir                   string
	ExpectedRepo          string
	ExpectedTag           string
	DownloadBaseURL       string
	TrustedKeys           []TrustedKey
	ExpectedKeyID         string
	AllowTestOnly         bool
	RequireFullMatrix     bool
	VerifySHA256Sums      bool
	RequireExactInventory bool
	Now                   time.Time
	ArchiveLimits         ArchiveLimits
}

// OfflineVerifyResult summarizes a verified offline release directory.
type OfflineVerifyResult struct {
	Manifest      Manifest
	Signature     VerifySignatureResult
	Targets       map[string]ArchiveInspection
	RolesVerified []string
	SumsVerified  bool
}

// VerifyOfflineReleaseDir performs complete offline verification of a local
// release directory using the shared bounded streaming archive walker (no HTTP,
// no extraction, no installation).
func VerifyOfflineReleaseDir(opts OfflineVerifyOptions) (OfflineVerifyResult, error) {
	if opts.Dir == "" {
		return OfflineVerifyResult{}, fmt.Errorf("%w: release directory is required", ErrManifestInvalid)
	}
	limits := opts.ArchiveLimits.WithDefaults()
	now := opts.Now
	if now.IsZero() {
		now = time.Now()
	}

	rawManifest, err := ReadBoundedRegularFile(filepath.Join(opts.Dir, ManifestFilename), MaxManifestBytes, "release manifest", ErrManifestInvalid)
	if err != nil {
		return OfflineVerifyResult{}, err
	}
	rawSig, err := ReadBoundedRegularFile(filepath.Join(opts.Dir, ManifestSignatureFilename), MaxSignatureBytes, "release manifest signature", ErrSignatureInvalid)
	if err != nil {
		return OfflineVerifyResult{}, err
	}
	manifest, err := ParseManifestStrictly(rawManifest)
	if err != nil {
		return OfflineVerifyResult{}, err
	}
	keyID := opts.ExpectedKeyID
	if keyID == "" {
		keyID = manifest.KeyID
	}
	if keyID != manifest.KeyID {
		return OfflineVerifyResult{}, fmt.Errorf("%w: manifest key_id %q does not match expected %q", ErrSignatureInvalid, manifest.KeyID, keyID)
	}
	sigRes, err := VerifySSHSig(rawManifest, rawSig, opts.TrustedKeys, keyID, now)
	if err != nil {
		return OfflineVerifyResult{}, err
	}
	if err := ValidateAllManifestTargets(manifest, ManifestValidationOptions{
		ExpectedRepo:    opts.ExpectedRepo,
		ExpectedTag:     opts.ExpectedTag,
		DownloadBaseURL: opts.DownloadBaseURL,
		AllowTestOnly:   opts.AllowTestOnly,
	}); err != nil {
		return OfflineVerifyResult{}, err
	}
	if opts.RequireFullMatrix {
		for _, platform := range SupportedPlatforms {
			if _, ok := manifest.Targets[platform]; !ok {
				return OfflineVerifyResult{}, fmt.Errorf("%w: full matrix missing required target %s", ErrManifestInvalid, platform)
			}
		}
	}

	platforms := make([]string, 0, len(manifest.Targets))
	for platform := range manifest.Targets {
		platforms = append(platforms, platform)
	}
	sort.Strings(platforms)

	expectedSums := map[string]string{}
	manifestHash := sha256.Sum256(rawManifest)
	expectedSums[ManifestFilename] = hex.EncodeToString(manifestHash[:])

	inspections := make(map[string]ArchiveInspection, len(platforms))
	var rolesVerified []string
	for _, platform := range platforms {
		goos, goarch, _ := strings.Cut(platform, "/")
		target := manifest.Targets[platform]
		targetLimits := limits
		if target.Size > 0 && target.Size < targetLimits.MaxCompressedBytes {
			targetLimits.MaxCompressedBytes = target.Size
		}
		archivePath := filepath.Join(opts.Dir, target.Archive)
		insp, err := InspectArchiveFile(archivePath, goos, goarch, targetLimits, nil)
		if err != nil {
			return OfflineVerifyResult{}, fmt.Errorf("verify archive %s: %w", target.Archive, err)
		}
		if err := VerifyArchiveAgainstTarget(insp, manifest, target); err != nil {
			return OfflineVerifyResult{}, err
		}
		inspections[platform] = insp
		expectedSums[target.Archive] = target.SHA256
		rolesVerified = insp.RolesVerified
	}

	sumsVerified := false
	sumsPath := filepath.Join(opts.Dir, SHA256SumsFilename)
	if opts.VerifySHA256Sums {
		if err := verifySHA256SumsFile(sumsPath, expectedSums); err != nil {
			return OfflineVerifyResult{}, err
		}
		sumsVerified = true
	} else if _, statErr := os.Stat(sumsPath); statErr == nil {
		if err := verifySHA256SumsFile(sumsPath, expectedSums); err != nil {
			return OfflineVerifyResult{}, err
		}
		sumsVerified = true
	}

	if opts.RequireExactInventory {
		if err := VerifyExactReleaseDirInventory(opts.Dir, manifest); err != nil {
			return OfflineVerifyResult{}, err
		}
	}

	return OfflineVerifyResult{
		Manifest:      manifest,
		Signature:     sigRes,
		Targets:       inspections,
		RolesVerified: rolesVerified,
		SumsVerified:  sumsVerified,
	}, nil
}

// VerifyArchiveAgainstTarget compares a streaming ArchiveInspection against the
// signed manifest's expected archive, skill, and per-binary digests and sizes.
func VerifyArchiveAgainstTarget(insp ArchiveInspection, manifest Manifest, target TargetAsset) error {
	if insp.ArchiveDigest.Size != target.Size {
		return fmt.Errorf("%w: archive %s size %d does not match manifest %d", ErrDigestMismatch, target.Archive, insp.ArchiveDigest.Size, target.Size)
	}
	if insp.ArchiveDigest.SHA256 != target.SHA256 {
		return fmt.Errorf("%w: archive %s sha256 %s does not match manifest %s", ErrDigestMismatch, target.Archive, insp.ArchiveDigest.SHA256, target.SHA256)
	}
	expectedSkill := manifest.Skills[SkillArchivePath]
	if insp.Skill != expectedSkill {
		return fmt.Errorf("%w: archive %s skill digest (%s/%d) does not match manifest (%s/%d)", ErrDigestMismatch, target.Archive, insp.Skill.SHA256, insp.Skill.Size, expectedSkill.SHA256, expectedSkill.Size)
	}
	for _, bin := range AllReleaseBinaries {
		want := target.Binaries[bin]
		got := insp.Binaries[bin]
		if got != want {
			return fmt.Errorf("%w: archive %s binary %s digest (%s/%d) does not match manifest (%s/%d)", ErrDigestMismatch, target.Archive, bin, got.SHA256, got.Size, want.SHA256, want.Size)
		}
	}
	return nil
}

// VerifyExactReleaseDirInventory enforces the single output-directory invariant:
// dir must contain ONLY the archives listed in manifest.Targets plus the fixed
// signed-manifest and checksum sidecars (wefty-release-manifest.json,
// wefty-release-manifest.json.sig, SHA256SUMS), with zero extra or missing entries.
func VerifyExactReleaseDirInventory(dir string, manifest Manifest) error {
	expected := map[string]bool{
		ManifestFilename:          true,
		ManifestSignatureFilename: true,
		SHA256SumsFilename:        true,
	}
	for _, target := range manifest.Targets {
		expected[target.Archive] = true
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("read release directory inventory: %w", err)
	}
	found := map[string]bool{}
	for _, entry := range entries {
		name := entry.Name()
		if !expected[name] {
			return fmt.Errorf("%w: unexpected file %q in release directory", ErrUnexpectedArchiveEntry, name)
		}
		if entry.IsDir() {
			return fmt.Errorf("%w: unexpected subdirectory %q in release directory", ErrNotRegularFile, name)
		}
		found[name] = true
	}
	for name := range expected {
		if !found[name] {
			return fmt.Errorf("%w: release directory missing %q", ErrMissingArchiveEntry, name)
		}
	}
	return nil
}

func verifySHA256SumsFile(path string, expected map[string]string) error {
	raw, err := ReadBoundedRegularFile(path, MaxManifestBytes, SHA256SumsFilename, ErrDigestMismatch)
	if err != nil {
		return err
	}
	found := map[string]string{}
	for _, line := range strings.Split(strings.TrimRight(string(raw), "\n"), "\n") {
		if line == "" {
			continue
		}
		digest, name, ok := strings.Cut(line, "  ")
		if !ok || !hex64Pattern.MatchString(digest) || name == "" {
			return fmt.Errorf("%w: malformed SHA256SUMS line %q", ErrDigestMismatch, line)
		}
		if _, dup := found[name]; dup {
			return fmt.Errorf("%w: duplicate SHA256SUMS entry %q", ErrDigestMismatch, name)
		}
		found[name] = digest
	}
	if len(found) != len(expected) {
		return fmt.Errorf("%w: SHA256SUMS entry count %d does not match expected %d", ErrDigestMismatch, len(found), len(expected))
	}
	for name, wantDigest := range expected {
		if got, ok := found[name]; !ok || got != wantDigest {
			return fmt.Errorf("%w: SHA256SUMS mismatch for %s", ErrDigestMismatch, name)
		}
	}
	return nil
}
