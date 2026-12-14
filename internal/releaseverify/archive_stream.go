package releaseverify

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
)

const (
	// MaxManifestBytes caps a release manifest JSON file (256 KiB).
	MaxManifestBytes int64 = 256 << 10
	// MaxSignatureBytes caps a detached SSHSIG signature or public key file (16 KiB).
	MaxSignatureBytes int64 = 16 << 10
	// MaxCompressedArchiveBytes caps compressed .tar.gz archive size (512 MiB).
	MaxCompressedArchiveBytes int64 = 512 << 20
	// MaxExtractedFileBytes caps a single extracted archive entry (256 MiB).
	MaxExtractedFileBytes int64 = 256 << 20
	// MaxTotalDecompressedBytes caps the entire decompressed tar stream (512 MiB),
	// including tar headers, PAX metadata, file payloads, padding, and EOF blocks.
	MaxTotalDecompressedBytes int64 = 512 << 20
	// maxArchiveEntries bounds total tar header count (a Wefty archive contains
	// 7 files plus at most 3 optional directories).
	maxArchiveEntries = 64
)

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

func (l ArchiveLimits) withDefaults() ArchiveLimits {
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
// past limit returns a limit-exceeded error instead of silently truncating.
type strictLimitReader struct {
	r         io.Reader
	remaining int64
	limit     int64
	bytesRead int64
	sawEOF    bool
	exceeded  bool
	kind      string
}

func newStrictLimitReader(r io.Reader, limit int64, kind string) *strictLimitReader {
	return &strictLimitReader{
		r:         r,
		remaining: limit,
		limit:     limit,
		kind:      kind,
	}
}

func (s *strictLimitReader) Read(p []byte) (int, error) {
	if s.exceeded {
		return 0, fmt.Errorf("%s stream exceeded limit (%d bytes)", s.kind, s.limit)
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
			return 0, fmt.Errorf("%s stream exceeded limit (%d bytes)", s.kind, s.limit)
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
	limits = limits.withDefaults()
	compLim := newStrictLimitReader(r, limits.MaxCompressedBytes, "compressed archive")
	br := bufio.NewReader(compLim)
	gz, err := gzip.NewReader(br)
	if err != nil {
		return nil, fmt.Errorf("open gzip archive: %w", err)
	}
	// Refuse concatenated multi-member gzip streams.
	gz.Multistream(false)
	decompLim := newStrictLimitReader(gz, limits.MaxDecompressedBytes, "decompressed archive")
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
					return errors.New("unsafe archive contains non-zero trailing data after tar EOF")
				}
			}
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("verify archive end-of-stream: %w", err)
		}
	}
	if err := b.gz.Close(); err != nil {
		return fmt.Errorf("close gzip archive: %w", err)
	}
	if _, err := b.br.ReadByte(); err == nil {
		return errors.New("unsafe archive contains trailing compressed data or concatenated gzip stream")
	} else if !errors.Is(err, io.EOF) {
		return fmt.Errorf("verify compressed archive trailer: %w", err)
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
func OpenBoundedRegularFile(path string, maxBytes int64, kind string) (*os.File, io.Reader, int64, error) {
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
		return nil, nil, 0, fmt.Errorf("%s %s is not a regular file", kind, path)
	}
	if fi.Size() > maxBytes {
		_ = f.Close()
		return nil, nil, 0, fmt.Errorf("%s size %d exceeds limit (%d bytes)", kind, fi.Size(), maxBytes)
	}
	return f, newStrictLimitReader(f, maxBytes, kind), fi.Size(), nil
}

// ReadBoundedRegularFile reads a small regular file with maxBytes enforced both
// before allocation and while streaming.
func ReadBoundedRegularFile(path string, maxBytes int64, kind string) ([]byte, error) {
	f, limited, _, err := OpenBoundedRegularFile(path, maxBytes, kind)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(limited)
}

// CopyBoundedRegularFile copies a regular file from srcPath to dstPath without
// loading the whole file into memory, enforcing maxBytes before allocation and
// throughout the stream copy.
func CopyBoundedRegularFile(srcPath, dstPath string, maxBytes int64, mode os.FileMode, kind string) (int64, error) {
	f, limited, _, err := OpenBoundedRegularFile(srcPath, maxBytes, kind)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return 0, err
	}
	n, copyErr := io.Copy(out, limited)
	closeErr := out.Close()
	if copyErr != nil {
		_ = os.Remove(dstPath)
		return 0, copyErr
	}
	if closeErr != nil {
		_ = os.Remove(dstPath)
		return 0, closeErr
	}
	return n, nil
}
