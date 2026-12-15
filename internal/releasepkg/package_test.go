package releasepkg

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"golang.org/x/crypto/ssh"
)

func fakeExec(goos, goarch string) []byte {
	if goos == "darwin" {
		var buf bytes.Buffer
		_ = binary.Write(&buf, binary.LittleEndian, uint32(0xfeedfacf))
		cpu := uint32(0x01000007)
		if goarch == "arm64" {
			cpu = 0x0100000c
		}
		_ = binary.Write(&buf, binary.LittleEndian, cpu)
		_ = binary.Write(&buf, binary.LittleEndian, uint32(0))
		_ = binary.Write(&buf, binary.LittleEndian, uint32(2))
		_ = binary.Write(&buf, binary.LittleEndian, uint32(0))
		_ = binary.Write(&buf, binary.LittleEndian, uint32(0))
		_ = binary.Write(&buf, binary.LittleEndian, uint32(0))
		_ = binary.Write(&buf, binary.LittleEndian, uint32(0))
		return buf.Bytes()
	}
	hdr := make([]byte, 64)
	copy(hdr[0:4], []byte{0x7f, 'E', 'L', 'F'})
	hdr[4], hdr[5], hdr[6] = 2, 1, 1
	binary.LittleEndian.PutUint16(hdr[16:18], 2)
	if goarch == "arm64" {
		binary.LittleEndian.PutUint16(hdr[18:20], 183)
	} else {
		binary.LittleEndian.PutUint16(hdr[18:20], 62)
	}
	binary.LittleEndian.PutUint32(hdr[20:24], 1)
	binary.LittleEndian.PutUint16(hdr[52:54], 64)
	return hdr
}

func makeFakeRepo(t *testing.T) string {
	t.Helper()
	repo := t.TempDir()
	if err := os.MkdirAll(filepath.Join(repo, "skills", "wefty"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "skills", "wefty", "SKILL.md"), []byte("# skill\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "LICENSE"), []byte("MIT\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("# wefty\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return repo
}

func TestPackageDeterminismAndFullFourTargetMatrix(t *testing.T) {
	repo := makeFakeRepo(t)
	commit := strings.Repeat("b", 40)
	archivesDir := t.TempDir()
	archivesDir2 := t.TempDir()

	for _, platform := range releaseverify.SupportedPlatforms {
		goos, goarch, _ := strings.Cut(platform, "/")
		binDir := t.TempDir()
		payload := fakeExec(goos, goarch)
		for _, bin := range releaseverify.AllReleaseBinaries {
			if err := os.WriteFile(filepath.Join(binDir, bin), payload, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		meta1, err := BuildAndPackageTarget(t.Context(), TargetBuildOptions{
			RepoRoot:            repo,
			Tag:                 "v0.2.0",
			Commit:              commit,
			GOOS:                goos,
			GOARCH:              goarch,
			OutputDir:           archivesDir,
			PrebuiltBinariesDir: binDir,
		})
		if err != nil {
			t.Fatalf("package %s: %v", platform, err)
		}
		meta2, err := BuildAndPackageTarget(t.Context(), TargetBuildOptions{
			RepoRoot:            repo,
			Tag:                 "v0.2.0",
			Commit:              commit,
			GOOS:                goos,
			GOARCH:              goarch,
			OutputDir:           archivesDir2,
			PrebuiltBinariesDir: binDir,
		})
		if err != nil {
			t.Fatalf("package %s second run: %v", platform, err)
		}
		b1, _ := os.ReadFile(meta1.ArchivePath)
		b2, _ := os.ReadFile(meta2.ArchivePath)
		if !bytes.Equal(b1, b2) || meta1.SHA256 != meta2.SHA256 {
			t.Fatalf("archive for %s is not byte-deterministic", platform)
		}
	}

	// Windows target must be refused with ErrUnsupportedPlatform.
	if _, err := BuildAndPackageTarget(t.Context(), TargetBuildOptions{
		RepoRoot:            repo,
		Tag:                 "v0.2.0",
		Commit:              commit,
		GOOS:                "windows",
		GOARCH:              "amd64",
		OutputDir:           t.TempDir(),
		PrebuiltBinariesDir: t.TempDir(),
	}); !errors.Is(err, releaseverify.ErrUnsupportedPlatform) {
		t.Fatalf("expected ErrUnsupportedPlatform for Windows, got %v", err)
	}

	// Assemble full 4-target matrix with ephemeral key and verify offline.
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	key := releaseverify.TrustedKey{
		ID:        "wefty-test-2026",
		PublicKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub))),
		Status:    releaseverify.KeyActive,
		Role:      releaseverify.KeyRoleRelease,
	}

	outDir := filepath.Join(t.TempDir(), "assembled")
	res, err := AssembleRelease(AssembleOptions{
		Tag:               "v0.2.0",
		Commit:            commit,
		GoVersion:         "1.27.4",
		PublishedAt:       time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC),
		KeyID:             key.ID,
		PrivateKey:        priv,
		TrustedKeys:       []releaseverify.TrustedKey{key},
		RequireFullMatrix: true,
		ArchivesDir:       archivesDir,
		OutputDir:         outDir,
	})
	if err != nil {
		t.Fatalf("AssembleRelease failed: %v", err)
	}
	if len(res.Manifest.Targets) != 4 {
		t.Fatalf("manifest has %d targets, want 4", len(res.Manifest.Targets))
	}
	if _, err := releaseverify.VerifyOfflineReleaseDir(releaseverify.OfflineVerifyOptions{
		Dir:               outDir,
		ExpectedTag:       "v0.2.0",
		TrustedKeys:       []releaseverify.TrustedKey{key},
		ExpectedKeyID:     key.ID,
		RequireFullMatrix: true,
		VerifySHA256Sums:  true,
	}); err != nil {
		t.Fatalf("VerifyOfflineReleaseDir failed: %v", err)
	}
}

func writeCustomArchive(t *testing.T, path string, entries []struct {
	name     string
	body     []byte
	typeflag byte
	linkname string
}) {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, e := range entries {
		tf := e.typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		hdr := &tar.Header{Name: e.name, Typeflag: tf, Linkname: e.linkname, Mode: 0o755, Size: int64(len(e.body))}
		if tf != tar.TypeReg {
			hdr.Size = 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if tf == tar.TypeReg {
			if _, err := tw.Write(e.body); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestAssembleRejectsDuplicateMislabeledAndUnsafeInputsBeforeSigning(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	key := releaseverify.TrustedKey{
		ID:        "wefty-test-2026",
		PublicKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub))),
		Status:    releaseverify.KeyActive,
		Role:      releaseverify.KeyRoleRelease,
	}
	commit := strings.Repeat("b", 40)
	linuxAMD64 := fakeExec("linux", "amd64")
	darwinARM64 := fakeExec("darwin", "arm64")

	baseAssemble := func(archivesDir, outDir string) error {
		_, err := AssembleRelease(AssembleOptions{
			Tag:         "v0.2.0",
			Commit:      commit,
			GoVersion:   "1.27.4",
			PublishedAt: time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC),
			KeyID:       key.ID,
			PrivateKey:  priv,
			TrustedKeys: []releaseverify.TrustedKey{key},
			ArchivesDir: archivesDir,
			OutputDir:   outDir,
		})
		return err
	}

	t.Run("duplicate_entry", func(t *testing.T) {
		dir, parent := t.TempDir(), t.TempDir()
		out := filepath.Join(parent, "assembled")
		writeCustomArchive(t, filepath.Join(dir, "wefty_v0.2.0_linux_amd64.tar.gz"), []struct {
			name     string
			body     []byte
			typeflag byte
			linkname string
		}{
			{name: "bin/wefty", body: linuxAMD64},
			{name: "bin/wefty", body: linuxAMD64},
			{name: "bin/wefty-l1", body: linuxAMD64},
			{name: "bin/wefty-l3", body: linuxAMD64},
			{name: "bin/wefty-agent", body: linuxAMD64},
			{name: releaseverify.SkillArchivePath, body: []byte("# skill\n")},
		})
		if err := baseAssemble(dir, out); !errors.Is(err, releaseverify.ErrDuplicateArchiveEntry) {
			t.Fatalf("want ErrDuplicateArchiveEntry, got %v", err)
		}
		if entries, _ := os.ReadDir(parent); len(entries) != 0 {
			t.Fatalf("assembler must leave parent dir clean on failure, found %d entries", len(entries))
		}
	})

	t.Run("mislabeled_platform_binary", func(t *testing.T) {
		dir, out := t.TempDir(), filepath.Join(t.TempDir(), "assembled")
		writeCustomArchive(t, filepath.Join(dir, "wefty_v0.2.0_linux_amd64.tar.gz"), []struct {
			name     string
			body     []byte
			typeflag byte
			linkname string
		}{
			{name: "bin/wefty", body: darwinARM64},
			{name: "bin/wefty-l1", body: linuxAMD64},
			{name: "bin/wefty-l3", body: linuxAMD64},
			{name: "bin/wefty-agent", body: linuxAMD64},
			{name: releaseverify.SkillArchivePath, body: []byte("# skill\n")},
		})
		if err := baseAssemble(dir, out); !errors.Is(err, releaseverify.ErrInvalidExecutableHeader) {
			t.Fatalf("want ErrInvalidExecutableHeader, got %v", err)
		}
	})

	t.Run("unexpected_archive_file_in_dir", func(t *testing.T) {
		dir, out := t.TempDir(), filepath.Join(t.TempDir(), "assembled")
		writeCustomArchive(t, filepath.Join(dir, "wefty_v0.2.0_linux_amd64.tar.gz"), []struct {
			name     string
			body     []byte
			typeflag byte
			linkname string
		}{
			{name: "bin/wefty", body: linuxAMD64},
			{name: "bin/wefty-l1", body: linuxAMD64},
			{name: "bin/wefty-l3", body: linuxAMD64},
			{name: "bin/wefty-agent", body: linuxAMD64},
			{name: releaseverify.SkillArchivePath, body: []byte("# skill\n")},
		})
		if err := os.WriteFile(filepath.Join(dir, "wefty_v0.2.0_windows_amd64.tar.gz"), []byte("bad"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := baseAssemble(dir, out); !errors.Is(err, releaseverify.ErrUnexpectedArchiveEntry) {
			t.Fatalf("want ErrUnexpectedArchiveEntry, got %v", err)
		}
	})

	t.Run("unsafe_symlink_entry", func(t *testing.T) {
		dir, out := t.TempDir(), filepath.Join(t.TempDir(), "assembled")
		writeCustomArchive(t, filepath.Join(dir, "wefty_v0.2.0_linux_amd64.tar.gz"), []struct {
			name     string
			body     []byte
			typeflag byte
			linkname string
		}{
			{name: "bin/wefty", body: linuxAMD64},
			{name: "bin/wefty-l1", body: linuxAMD64},
			{name: "bin/wefty-l3", body: linuxAMD64},
			{name: "bin/wefty-agent", body: linuxAMD64},
			{name: releaseverify.SkillArchivePath, body: []byte("# skill\n")},
			{name: "bin/evil", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"},
		})
		if err := baseAssemble(dir, out); !errors.Is(err, releaseverify.ErrUnsafeArchiveEntryType) {
			t.Fatalf("want ErrUnsafeArchiveEntryType, got %v", err)
		}
	})
}

func TestAssembleEnforcesCompressedAndDecompressedArchiveBounds(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	key := releaseverify.TrustedKey{
		ID:        "wefty-test-2026",
		PublicKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub))),
		Status:    releaseverify.KeyActive,
		Role:      releaseverify.KeyRoleRelease,
	}
	commit := strings.Repeat("b", 40)
	linuxAMD64 := fakeExec("linux", "amd64")

	var rawTar bytes.Buffer
	tw := tar.NewWriter(&rawTar)
	for _, e := range []struct {
		name string
		body []byte
	}{
		{"bin/wefty", linuxAMD64},
		{"bin/wefty-l1", linuxAMD64},
		{"bin/wefty-l3", linuxAMD64},
		{"bin/wefty-agent", linuxAMD64},
		{releaseverify.SkillArchivePath, []byte("# skill\n")},
	} {
		hdr := &tar.Header{Name: e.name, Typeflag: tar.TypeReg, Mode: 0o755, Size: int64(len(e.body))}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(e.body); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	var gzBuf bytes.Buffer
	gz := gzip.NewWriter(&gzBuf)
	if _, err := gz.Write(rawTar.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}

	exactDecomp := int64(rawTar.Len())
	exactComp := int64(gzBuf.Len())
	archiveName := "wefty_v0.2.0_linux_amd64.tar.gz"

	runWithLimits := func(t *testing.T, archiveBytes []byte, limits releaseverify.ArchiveLimits) (string, string, error) {
		t.Helper()
		dir, parent := t.TempDir(), t.TempDir()
		out := filepath.Join(parent, "assembled")
		if err := os.WriteFile(filepath.Join(dir, archiveName), archiveBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		_, err := AssembleRelease(AssembleOptions{
			Tag:           "v0.2.0",
			Commit:        commit,
			GoVersion:     "1.27.4",
			PublishedAt:   time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC),
			KeyID:         key.ID,
			PrivateKey:    priv,
			TrustedKeys:   []releaseverify.TrustedKey{key},
			ArchivesDir:   dir,
			OutputDir:     out,
			ArchiveLimits: limits,
		})
		return parent, out, err
	}

	t.Run("exact_compressed_and_decompressed_cap_passes", func(t *testing.T) {
		_, out, err := runWithLimits(t, gzBuf.Bytes(), releaseverify.ArchiveLimits{
			MaxCompressedBytes:   exactComp,
			MaxDecompressedBytes: exactDecomp,
			MaxEntryBytes:        exactDecomp,
		})
		if err != nil {
			t.Fatalf("expected exact cap-at-limit to pass, got %v", err)
		}
		if _, err := os.Stat(filepath.Join(out, archiveName)); err != nil {
			t.Fatalf("expected copied archive in output dir: %v", err)
		}
	})

	t.Run("compressed_over_limit_by_one_byte_fails", func(t *testing.T) {
		parent, _, err := runWithLimits(t, gzBuf.Bytes(), releaseverify.ArchiveLimits{
			MaxCompressedBytes:   exactComp - 1,
			MaxDecompressedBytes: exactDecomp + 1024,
			MaxEntryBytes:        exactDecomp,
		})
		if !errors.Is(err, releaseverify.ErrCompressedLimitExceeded) {
			t.Fatalf("want ErrCompressedLimitExceeded, got %v", err)
		}
		if entries, _ := os.ReadDir(parent); len(entries) != 0 {
			t.Fatalf("expected zero outputs/staging dirs on failure, found %d", len(entries))
		}
	})

	t.Run("decompressed_over_limit_by_one_byte_fails", func(t *testing.T) {
		parent, _, err := runWithLimits(t, gzBuf.Bytes(), releaseverify.ArchiveLimits{
			MaxCompressedBytes:   exactComp + 1024,
			MaxDecompressedBytes: exactDecomp - 1,
			MaxEntryBytes:        exactDecomp,
		})
		if !errors.Is(err, releaseverify.ErrDecompressedLimitExceeded) {
			t.Fatalf("want ErrDecompressedLimitExceeded, got %v", err)
		}
		if entries, _ := os.ReadDir(parent); len(entries) != 0 {
			t.Fatalf("expected zero outputs/staging dirs on failure, found %d", len(entries))
		}
	})

	t.Run("concatenated_gzip_stream_rejected", func(t *testing.T) {
		multi := append(append([]byte(nil), gzBuf.Bytes()...), gzBuf.Bytes()...)
		parent, _, err := runWithLimits(t, multi, releaseverify.ArchiveLimits{
			MaxCompressedBytes:   int64(len(multi)) + 1024,
			MaxDecompressedBytes: exactDecomp * 4,
			MaxEntryBytes:        exactDecomp,
		})
		if !errors.Is(err, releaseverify.ErrArchiveTrailerInvalid) {
			t.Fatalf("want ErrArchiveTrailerInvalid, got %v", err)
		}
		if entries, _ := os.ReadDir(parent); len(entries) != 0 {
			t.Fatalf("expected zero outputs/staging dirs on failure, found %d", len(entries))
		}
	})

	t.Run("nonzero_trailing_bytes_after_tar_eof_rejected", func(t *testing.T) {
		badTar := append(append([]byte(nil), rawTar.Bytes()...), []byte("EXTRA")...)
		var badGz bytes.Buffer
		w := gzip.NewWriter(&badGz)
		_, _ = w.Write(badTar)
		_ = w.Close()
		parent, _, err := runWithLimits(t, badGz.Bytes(), releaseverify.ArchiveLimits{
			MaxCompressedBytes:   int64(badGz.Len()) + 1024,
			MaxDecompressedBytes: int64(len(badTar)) + 1024,
			MaxEntryBytes:        exactDecomp,
		})
		if !errors.Is(err, releaseverify.ErrArchiveTrailerInvalid) {
			t.Fatalf("want ErrArchiveTrailerInvalid, got %v", err)
		}
		if entries, _ := os.ReadDir(parent); len(entries) != 0 {
			t.Fatalf("expected zero outputs/staging dirs on failure, found %d", len(entries))
		}
	})
}

func TestPackageTargetArchiveEnforcesProducerByteBudgetsIncludingClose(t *testing.T) {
	repo := makeFakeRepo(t)
	commit := strings.Repeat("b", 40)
	linuxAMD64 := fakeExec("linux", "amd64")

	goodBins := t.TempDir()
	for _, bin := range releaseverify.AllReleaseBinaries {
		if err := os.WriteFile(filepath.Join(goodBins, bin), linuxAMD64, 0o755); err != nil {
			t.Fatal(err)
		}
	}

	// Build baseline archive and measure exact compressed and decompressed tar stream sizes.
	pkgOut := t.TempDir()
	meta, err := PackageTargetArchive(TargetBuildOptions{
		RepoRoot: repo, Tag: "v0.2.0", Commit: commit, GOOS: "linux", GOARCH: "amd64", OutputDir: pkgOut,
	}, goodBins)
	if err != nil {
		t.Fatalf("baseline package failed: %v", err)
	}
	origArchive, err := os.ReadFile(meta.ArchivePath)
	if err != nil {
		t.Fatal(err)
	}
	insp, err := releaseverify.InspectArchiveFile(meta.ArchivePath, "linux", "amd64", releaseverify.DefaultArchiveLimits(), nil)
	if err != nil {
		t.Fatalf("inspect baseline failed: %v", err)
	}
	exactComp := meta.Size
	exactDecomp := insp.DecompressedBytes
	exactEntry := int64(len(linuxAMD64))

	// Exact limits on both sides of gzip (including tar headers, padding, tw.Close() EOF blocks,
	// and gz.Close() CRC32/ISIZE trailer) succeed and pass reader verification at the same limits.
	exactOut := t.TempDir()
	exactLimits := releaseverify.ArchiveLimits{
		MaxCompressedBytes:   exactComp,
		MaxDecompressedBytes: exactDecomp,
		MaxEntryBytes:        exactEntry,
	}
	exactMeta, err := PackageTargetArchive(TargetBuildOptions{
		RepoRoot: repo, Tag: "v0.2.0", Commit: commit, GOOS: "linux", GOARCH: "amd64",
		OutputDir: exactOut, ArchiveLimits: exactLimits,
	}, goodBins)
	if err != nil {
		t.Fatalf("expected exact producer caps (comp=%d, decomp=%d, entry=%d) to pass, got %v", exactComp, exactDecomp, exactEntry, err)
	}
	if _, err := releaseverify.InspectArchiveFile(exactMeta.ArchivePath, "linux", "amd64", exactLimits, nil); err != nil {
		t.Fatalf("reader rejected archive written at exact producer caps: %v", err)
	}

	// Over-limit by 1 byte on decompressed tar stream (overflows during tw.Close() EOF blocks)
	// fails with ErrDecompressedLimitExceeded and leaves previous archive untouched.
	_, err = PackageTargetArchive(TargetBuildOptions{
		RepoRoot: repo, Tag: "v0.2.0", Commit: commit, GOOS: "linux", GOARCH: "amd64", OutputDir: pkgOut,
		ArchiveLimits: releaseverify.ArchiveLimits{
			MaxCompressedBytes:   exactComp + 1024,
			MaxDecompressedBytes: exactDecomp - 1,
			MaxEntryBytes:        exactEntry,
		},
	}, goodBins)
	if !errors.Is(err, releaseverify.ErrDecompressedLimitExceeded) {
		t.Fatalf("want ErrDecompressedLimitExceeded (tw.Close overflow), got %v", err)
	}

	// Over-limit on decompressed stream mid-write (smaller than headers+payloads before Close).
	_, err = PackageTargetArchive(TargetBuildOptions{
		RepoRoot: repo, Tag: "v0.2.0", Commit: commit, GOOS: "linux", GOARCH: "amd64", OutputDir: pkgOut,
		ArchiveLimits: releaseverify.ArchiveLimits{
			MaxCompressedBytes:   exactComp + 1024,
			MaxDecompressedBytes: 1024,
			MaxEntryBytes:        exactEntry,
		},
	}, goodBins)
	if !errors.Is(err, releaseverify.ErrDecompressedLimitExceeded) {
		t.Fatalf("want ErrDecompressedLimitExceeded (mid-write overflow), got %v", err)
	}

	// Over-limit by 1 byte on compressed stream (overflows during gz.Close() trailer)
	// fails with ErrCompressedLimitExceeded and leaves previous archive untouched.
	_, err = PackageTargetArchive(TargetBuildOptions{
		RepoRoot: repo, Tag: "v0.2.0", Commit: commit, GOOS: "linux", GOARCH: "amd64", OutputDir: pkgOut,
		ArchiveLimits: releaseverify.ArchiveLimits{
			MaxCompressedBytes:   exactComp - 1,
			MaxDecompressedBytes: exactDecomp + 1024,
			MaxEntryBytes:        exactEntry,
		},
	}, goodBins)
	if !errors.Is(err, releaseverify.ErrCompressedLimitExceeded) {
		t.Fatalf("want ErrCompressedLimitExceeded (gz.Close overflow), got %v", err)
	}

	// Over-limit by 1 byte on entry size fails with ErrEntryLimitExceeded.
	_, err = PackageTargetArchive(TargetBuildOptions{
		RepoRoot: repo, Tag: "v0.2.0", Commit: commit, GOOS: "linux", GOARCH: "amd64", OutputDir: pkgOut,
		ArchiveLimits: releaseverify.ArchiveLimits{
			MaxCompressedBytes:   exactComp + 1024,
			MaxDecompressedBytes: exactDecomp + 1024,
			MaxEntryBytes:        exactEntry - 1,
		},
	}, goodBins)
	if !errors.Is(err, releaseverify.ErrEntryLimitExceeded) {
		t.Fatalf("want ErrEntryLimitExceeded, got %v", err)
	}

	// Prior archive in pkgOut must remain byte-for-byte untouched with zero leftover temp files.
	afterArchive, err := os.ReadFile(meta.ArchivePath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(origArchive, afterArchive) {
		t.Fatal("failing PackageTargetArchive mutated previous archive output")
	}
	if entries, _ := os.ReadDir(pkgOut); len(entries) != 1 {
		t.Fatalf("failing PackageTargetArchive left temp/partial files: %d entries", len(entries))
	}
}

func TestAssembleAtomicDirectoryRenameOccupiedAndConcurrent(t *testing.T) {
	repo := makeFakeRepo(t)
	commit := strings.Repeat("b", 40)
	linuxAMD64 := fakeExec("linux", "amd64")
	darwinARM64 := fakeExec("darwin", "arm64")

	pkgOut := t.TempDir()
	goodBins := t.TempDir()
	for _, bin := range releaseverify.AllReleaseBinaries {
		if err := os.WriteFile(filepath.Join(goodBins, bin), linuxAMD64, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	meta, err := PackageTargetArchive(TargetBuildOptions{
		RepoRoot: repo, Tag: "v0.2.0", Commit: commit, GOOS: "linux", GOARCH: "amd64", OutputDir: pkgOut,
	}, goodBins)
	if err != nil {
		t.Fatal(err)
	}
	origArchive, err := os.ReadFile(meta.ArchivePath)
	if err != nil {
		t.Fatal(err)
	}

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	key := releaseverify.TrustedKey{
		ID:        "wefty-atomic-test",
		PublicKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub))),
		Status:    releaseverify.KeyActive,
		Role:      releaseverify.KeyRoleRelease,
	}

	// 1. Fresh destination succeeds atomically with exact inventory (manifest + sig + SHA256SUMS + archives only).
	parent := t.TempDir()
	outDir := filepath.Join(parent, "release-out")
	res1, err := AssembleRelease(AssembleOptions{
		Tag: "v0.2.0", Commit: commit, GoVersion: "1.27.4",
		PublishedAt: time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC),
		KeyID:       key.ID, PrivateKey: priv, TrustedKeys: []releaseverify.TrustedKey{key},
		TestOnly: true, ArchivesDir: pkgOut, OutputDir: outDir,
	})
	if err != nil {
		t.Fatalf("initial assemble failed: %v", err)
	}
	if err := releaseverify.VerifyExactReleaseDirInventory(outDir, res1.Manifest); err != nil {
		t.Fatalf("promoted dir failed exact inventory check: %v", err)
	}
	origManifest, _ := os.ReadFile(res1.ManifestPath)
	origSig, _ := os.ReadFile(res1.SignaturePath)
	origSums, _ := os.ReadFile(res1.SHA256SumsPath)
	origCopiedArch, _ := os.ReadFile(filepath.Join(outDir, meta.Archive))

	// 2. Occupied destination is refused immediately with ErrOutputExists and zero writes;
	// previous successful outputs remain byte-for-byte intact and no staging dirs are created.
	_, err = AssembleRelease(AssembleOptions{
		Tag: "v0.2.0", Commit: commit, GoVersion: "1.27.4",
		PublishedAt: time.Date(2026, 12, 14, 13, 0, 0, 0, time.UTC),
		KeyID:       key.ID, PrivateKey: priv, TrustedKeys: []releaseverify.TrustedKey{key},
		TestOnly: true, ArchivesDir: pkgOut, OutputDir: outDir,
	})
	if !errors.Is(err, ErrOutputExists) {
		t.Fatalf("want ErrOutputExists on occupied destination, got %v", err)
	}
	gotManifest, _ := os.ReadFile(res1.ManifestPath)
	gotSig, _ := os.ReadFile(res1.SignaturePath)
	gotSums, _ := os.ReadFile(res1.SHA256SumsPath)
	gotCopiedArch, _ := os.ReadFile(filepath.Join(outDir, meta.Archive))
	if !bytes.Equal(origManifest, gotManifest) || !bytes.Equal(origSig, gotSig) || !bytes.Equal(origSums, gotSums) || !bytes.Equal(origCopiedArch, gotCopiedArch) {
		t.Fatal("occupied-destination rejection mutated previous outputs")
	}
	if entries, _ := os.ReadDir(parent); len(entries) != 1 {
		t.Fatalf("occupied-destination check left extra entries in parent: %d", len(entries))
	}

	// 3. Existing empty directory is also refused with ErrOutputExists.
	emptyExisting := t.TempDir()
	_, err = AssembleRelease(AssembleOptions{
		Tag: "v0.2.0", Commit: commit, GoVersion: "1.27.4",
		KeyID: key.ID, PrivateKey: priv, TrustedKeys: []releaseverify.TrustedKey{key},
		ArchivesDir: pkgOut, OutputDir: emptyExisting,
	})
	if !errors.Is(err, ErrOutputExists) {
		t.Fatalf("want ErrOutputExists on pre-existing empty dir, got %v", err)
	}

	// 4. Failing assembly into a fresh destination leaves destination non-existent and parent clean.
	badInputs := t.TempDir()
	if err := os.WriteFile(filepath.Join(badInputs, meta.Archive), origArchive, 0o644); err != nil {
		t.Fatal(err)
	}
	writeCustomArchive(t, filepath.Join(badInputs, "wefty_v0.2.0_darwin_arm64.tar.gz"), []struct {
		name     string
		body     []byte
		typeflag byte
		linkname string
	}{
		{name: "bin/wefty", body: linuxAMD64}, // wrong OS for darwin/arm64
		{name: "bin/wefty-l1", body: darwinARM64},
		{name: "bin/wefty-l3", body: darwinARM64},
		{name: "bin/wefty-agent", body: darwinARM64},
		{name: releaseverify.SkillArchivePath, body: []byte("# skill\n")},
	})
	failParent := t.TempDir()
	failOut := filepath.Join(failParent, "never-created")
	_, err = AssembleRelease(AssembleOptions{
		Tag: "v0.2.0", Commit: commit, GoVersion: "1.27.4",
		KeyID: key.ID, PrivateKey: priv, TrustedKeys: []releaseverify.TrustedKey{key},
		ArchivesDir: badInputs, OutputDir: failOut,
	})
	if !errors.Is(err, releaseverify.ErrInvalidExecutableHeader) {
		t.Fatalf("want ErrInvalidExecutableHeader on failing assemble, got %v", err)
	}
	if _, statErr := os.Lstat(failOut); !os.IsNotExist(statErr) {
		t.Fatalf("failed assembly must not create destination dir: %v", statErr)
	}
	if entries, _ := os.ReadDir(failParent); len(entries) != 0 {
		t.Fatalf("failed assembly left staging dirs in parent: %d entries", len(entries))
	}

	// 5. Concurrent assemblies racing to the exact same fresh destination:
	// exactly one publishes the complete verified set; the other fails with
	// ErrOutputExists, leaving zero mixed files and zero leftover staging dirs.
	raceParent := t.TempDir()
	raceOut := filepath.Join(raceParent, "raced-out")
	start := make(chan struct{})
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			_, errs[idx] = AssembleRelease(AssembleOptions{
				Tag: "v0.2.0", Commit: commit, GoVersion: "1.27.4",
				PublishedAt: time.Date(2026, 12, 14, 12, idx, 0, 0, time.UTC),
				KeyID:       key.ID, PrivateKey: priv, TrustedKeys: []releaseverify.TrustedKey{key},
				TestOnly: true, ArchivesDir: pkgOut, OutputDir: raceOut,
			})
		}(i)
	}
	close(start)
	wg.Wait()

	successes := 0
	outputExistsErrs := 0
	for _, e := range errs {
		if e == nil {
			successes++
		} else if errors.Is(e, ErrOutputExists) {
			outputExistsErrs++
		} else {
			t.Fatalf("unexpected concurrent assembly error: %v", e)
		}
	}
	if successes != 1 || outputExistsErrs != 1 {
		t.Fatalf("concurrent race results: successes=%d, ErrOutputExists=%d (want 1 and 1)", successes, outputExistsErrs)
	}
	if _, err := releaseverify.VerifyOfflineReleaseDir(releaseverify.OfflineVerifyOptions{
		Dir:                   raceOut,
		ExpectedTag:           "v0.2.0",
		TrustedKeys:           []releaseverify.TrustedKey{key},
		ExpectedKeyID:         key.ID,
		AllowTestOnly:         true,
		VerifySHA256Sums:      true,
		RequireExactInventory: true,
	}); err != nil {
		t.Fatalf("winner of concurrent assembly failed offline verification: %v", err)
	}
	if entries, _ := os.ReadDir(raceParent); len(entries) != 1 {
		t.Fatalf("concurrent assembly left leftover staging dirs in parent: %d entries", len(entries))
	}
}

func TestAssembleAbortsOnVanishedSelectedInputAndInvalidKeyID(t *testing.T) {
	repo := makeFakeRepo(t)
	commit := strings.Repeat("b", 40)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	pubLine := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub)))

	archivesDir := t.TempDir()
	for _, platform := range []string{"linux/amd64", "darwin/arm64"} {
		goos, goarch, _ := strings.Cut(platform, "/")
		binDir := t.TempDir()
		payload := fakeExec(goos, goarch)
		for _, bin := range releaseverify.AllReleaseBinaries {
			if err := os.WriteFile(filepath.Join(binDir, bin), payload, 0o755); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := PackageTargetArchive(TargetBuildOptions{
			RepoRoot: repo, Tag: "v0.2.0", Commit: commit, GOOS: goos, GOARCH: goarch, OutputDir: archivesDir,
		}, binDir); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Invalid key_id principal rejected before any staging or signing.
	badKeyParent := t.TempDir()
	badKeyOut := filepath.Join(badKeyParent, "out")
	_, err = AssembleRelease(AssembleOptions{
		Tag: "v0.2.0", Commit: commit, GoVersion: "1.27.4",
		KeyID: "bad key\n*", PrivateKey: priv,
		TrustedKeys: []releaseverify.TrustedKey{{
			ID: "bad key\n*", PublicKey: pubLine, Status: releaseverify.KeyActive, Role: releaseverify.KeyRoleRelease,
		}},
		ArchivesDir: archivesDir, OutputDir: badKeyOut,
	})
	if !errors.Is(err, releaseverify.ErrManifestInvalid) {
		t.Fatalf("want ErrManifestInvalid for malformed key_id, got %v", err)
	}
	if entries, _ := os.ReadDir(badKeyParent); len(entries) != 0 {
		t.Fatalf("malformed key_id left entries in parent: %d", len(entries))
	}

	// 2. Selected input vanishes between discovery and open in partial-matrix mode:
	// MUST abort assembly (never skip or promote an empty unsigned archive).
	vanishParent := t.TempDir()
	vanishOut := filepath.Join(vanishParent, "out")
	vanishTarget := filepath.Join(archivesDir, releaseverify.ArchiveName("v0.2.0", "darwin", "arm64"))
	key := releaseverify.TrustedKey{
		ID: "wefty-vanish-test", PublicKey: pubLine, Status: releaseverify.KeyActive, Role: releaseverify.KeyRoleRelease,
	}
	_, err = AssembleRelease(AssembleOptions{
		Tag: "v0.2.0", Commit: commit, GoVersion: "1.27.4",
		KeyID: key.ID, PrivateKey: priv, TrustedKeys: []releaseverify.TrustedKey{key},
		RequireFullMatrix: false,
		ArchivesDir:       archivesDir, OutputDir: vanishOut,
		beforeOpenSelected: func(archivePath string) {
			if archivePath == vanishTarget {
				_ = os.Remove(archivePath)
			}
		},
	})
	if !errors.Is(err, releaseverify.ErrMissingArchiveEntry) || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("want ErrMissingArchiveEntry + os.ErrNotExist on vanished selected archive, got %v", err)
	}
	if _, statErr := os.Lstat(vanishOut); !os.IsNotExist(statErr) {
		t.Fatalf("vanished-input failure must not create destination dir: %v", statErr)
	}
	if entries, _ := os.ReadDir(vanishParent); len(entries) != 0 {
		t.Fatalf("vanished-input failure left staging dirs in parent: %d", len(entries))
	}
}
