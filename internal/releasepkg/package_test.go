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

	outDir := t.TempDir()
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
		dir, out := t.TempDir(), t.TempDir()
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
		if entries, _ := os.ReadDir(out); len(entries) != 0 {
			t.Fatalf("assembler must leave output dir clean on failure, found %d entries", len(entries))
		}
	})

	t.Run("mislabeled_platform_binary", func(t *testing.T) {
		dir, out := t.TempDir(), t.TempDir()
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
		dir, out := t.TempDir(), t.TempDir()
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
		dir, out := t.TempDir(), t.TempDir()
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

	runWithLimits := func(t *testing.T, archiveBytes []byte, limits releaseverify.ArchiveLimits) (string, error) {
		t.Helper()
		dir, out := t.TempDir(), t.TempDir()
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
		return out, err
	}

	t.Run("exact_compressed_and_decompressed_cap_passes", func(t *testing.T) {
		out, err := runWithLimits(t, gzBuf.Bytes(), releaseverify.ArchiveLimits{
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
		out, err := runWithLimits(t, gzBuf.Bytes(), releaseverify.ArchiveLimits{
			MaxCompressedBytes:   exactComp - 1,
			MaxDecompressedBytes: exactDecomp + 1024,
			MaxEntryBytes:        exactDecomp,
		})
		if !errors.Is(err, releaseverify.ErrCompressedLimitExceeded) {
			t.Fatalf("want ErrCompressedLimitExceeded, got %v", err)
		}
		if entries, _ := os.ReadDir(out); len(entries) != 0 {
			t.Fatalf("expected zero outputs written on failure, found %d", len(entries))
		}
	})

	t.Run("decompressed_over_limit_by_one_byte_fails", func(t *testing.T) {
		out, err := runWithLimits(t, gzBuf.Bytes(), releaseverify.ArchiveLimits{
			MaxCompressedBytes:   exactComp + 1024,
			MaxDecompressedBytes: exactDecomp - 1,
			MaxEntryBytes:        exactDecomp,
		})
		if !errors.Is(err, releaseverify.ErrDecompressedLimitExceeded) {
			t.Fatalf("want ErrDecompressedLimitExceeded, got %v", err)
		}
		if entries, _ := os.ReadDir(out); len(entries) != 0 {
			t.Fatalf("expected zero outputs written on failure, found %d", len(entries))
		}
	})

	t.Run("concatenated_gzip_stream_rejected", func(t *testing.T) {
		multi := append(append([]byte(nil), gzBuf.Bytes()...), gzBuf.Bytes()...)
		out, err := runWithLimits(t, multi, releaseverify.ArchiveLimits{
			MaxCompressedBytes:   int64(len(multi)) + 1024,
			MaxDecompressedBytes: exactDecomp * 4,
			MaxEntryBytes:        exactDecomp,
		})
		if !errors.Is(err, releaseverify.ErrArchiveTrailerInvalid) {
			t.Fatalf("want ErrArchiveTrailerInvalid, got %v", err)
		}
		if entries, _ := os.ReadDir(out); len(entries) != 0 {
			t.Fatalf("expected zero outputs written on failure, found %d", len(entries))
		}
	})

	t.Run("nonzero_trailing_bytes_after_tar_eof_rejected", func(t *testing.T) {
		badTar := append(append([]byte(nil), rawTar.Bytes()...), []byte("EXTRA")...)
		var badGz bytes.Buffer
		w := gzip.NewWriter(&badGz)
		_, _ = w.Write(badTar)
		_ = w.Close()
		out, err := runWithLimits(t, badGz.Bytes(), releaseverify.ArchiveLimits{
			MaxCompressedBytes:   int64(badGz.Len()) + 1024,
			MaxDecompressedBytes: int64(len(badTar)) + 1024,
			MaxEntryBytes:        exactDecomp,
		})
		if !errors.Is(err, releaseverify.ErrArchiveTrailerInvalid) {
			t.Fatalf("want ErrArchiveTrailerInvalid, got %v", err)
		}
		if entries, _ := os.ReadDir(out); len(entries) != 0 {
			t.Fatalf("expected zero outputs written on failure, found %d", len(entries))
		}
	})
}

func TestPackageAndAssembleAtomicStagingPreservesPriorOutputsOnFailure(t *testing.T) {
	repo := makeFakeRepo(t)
	commit := strings.Repeat("b", 40)
	linuxAMD64 := fakeExec("linux", "amd64")
	darwinARM64 := fakeExec("darwin", "arm64")

	// 1. PackageTargetArchive: establish prior valid archive, then trigger failure
	// (mislabeled/oversized binary) targeting the same OutputDir and verify prior
	// archive bytes remain intact and no temp files are left behind.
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
		t.Fatalf("initial package failed: %v", err)
	}
	origArchive, err := os.ReadFile(meta.ArchivePath)
	if err != nil {
		t.Fatal(err)
	}

	// Failing second run (tiny compressed cap forces failure mid-stream).
	_, err = PackageTargetArchive(TargetBuildOptions{
		RepoRoot: repo, Tag: "v0.2.0", Commit: commit, GOOS: "linux", GOARCH: "amd64", OutputDir: pkgOut,
		ArchiveLimits: releaseverify.ArchiveLimits{MaxCompressedBytes: 10},
	}, goodBins)
	if !errors.Is(err, releaseverify.ErrCompressedLimitExceeded) {
		t.Fatalf("expected ErrCompressedLimitExceeded on second package run, got %v", err)
	}
	afterArchive, err := os.ReadFile(meta.ArchivePath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(origArchive, afterArchive) {
		t.Fatal("failed PackageTargetArchive mutated previous archive output")
	}
	if entries, _ := os.ReadDir(pkgOut); len(entries) != 1 {
		t.Fatalf("failed PackageTargetArchive left temp/partial files: %d entries", len(entries))
	}

	// 2. AssembleRelease: establish prior valid assembled output, then trigger
	// failure (valid target #1 + bad target #2) targeting the same OutputDir and
	// verify prior manifest, signature, SHA256SUMS, and archive remain untouched.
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

	assembleOut := t.TempDir()
	res1, err := AssembleRelease(AssembleOptions{
		Tag: "v0.2.0", Commit: commit, GoVersion: "1.27.4",
		PublishedAt: time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC),
		KeyID:       key.ID, PrivateKey: priv, TrustedKeys: []releaseverify.TrustedKey{key},
		ArchivesDir: pkgOut, OutputDir: assembleOut,
	})
	if err != nil {
		t.Fatalf("initial assemble failed: %v", err)
	}
	origManifest, _ := os.ReadFile(res1.ManifestPath)
	origSig, _ := os.ReadFile(res1.SignaturePath)
	origSums, _ := os.ReadFile(res1.SHA256SumsPath)
	origCopiedArch, _ := os.ReadFile(filepath.Join(assembleOut, meta.Archive))

	// Prepare failing input set: valid linux/amd64 + mislabeled darwin/arm64 (contains linux ELF).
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

	_, err = AssembleRelease(AssembleOptions{
		Tag: "v0.2.0", Commit: commit, GoVersion: "1.27.4",
		PublishedAt: time.Date(2026, 12, 14, 13, 0, 0, 0, time.UTC),
		KeyID:       key.ID, PrivateKey: priv, TrustedKeys: []releaseverify.TrustedKey{key},
		ArchivesDir: badInputs, OutputDir: assembleOut,
	})
	if !errors.Is(err, releaseverify.ErrInvalidExecutableHeader) {
		t.Fatalf("expected ErrInvalidExecutableHeader on failing assemble, got %v", err)
	}

	// Verify all previous outputs are byte-for-byte intact and no staging dirs/partials remain.
	gotManifest, _ := os.ReadFile(res1.ManifestPath)
	gotSig, _ := os.ReadFile(res1.SignaturePath)
	gotSums, _ := os.ReadFile(res1.SHA256SumsPath)
	gotCopiedArch, _ := os.ReadFile(filepath.Join(assembleOut, meta.Archive))
	if !bytes.Equal(origManifest, gotManifest) || !bytes.Equal(origSig, gotSig) || !bytes.Equal(origSums, gotSums) || !bytes.Equal(origCopiedArch, gotCopiedArch) {
		t.Fatal("failed AssembleRelease mutated previous successful outputs")
	}
	if _, err := os.Stat(filepath.Join(assembleOut, "wefty_v0.2.0_darwin_arm64.tar.gz")); !os.IsNotExist(err) {
		t.Fatal("failed AssembleRelease leaked invalid archive into OutputDir")
	}
	if entries, _ := os.ReadDir(assembleOut); len(entries) != 4 {
		t.Fatalf("failed AssembleRelease left extra/staging entries in OutputDir: got %d, want 4", len(entries))
	}
}
