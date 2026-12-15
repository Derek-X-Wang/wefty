package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/internal/releasepkg"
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

func writeSignedManifestFixture(t *testing.T, m releaseverify.Manifest, priv ed25519.PrivateKey, pubLine string) (string, string) {
	t.Helper()
	dir := t.TempDir()
	keyDir := t.TempDir()
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	sig, err := releaseverify.SignSSHSig(priv, raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, releaseverify.ManifestFilename), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, releaseverify.ManifestSignatureFilename), sig, 0o600); err != nil {
		t.Fatal(err)
	}
	pubPath := filepath.Join(keyDir, "key.pub")
	if err := os.WriteFile(pubPath, []byte(pubLine+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir, pubPath
}

func captureStdout(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	runErr := fn()
	_ = w.Close()
	os.Stdout = old
	out, readErr := io.ReadAll(r)
	_ = r.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}
	return string(out), runErr
}

func buildSyntheticPlatformArchive(t *testing.T, goos, goarch string) ([]byte, int64) {
	t.Helper()
	execBytes := fakeExec(goos, goarch)
	var tarBuf bytes.Buffer
	tw := tar.NewWriter(&tarBuf)
	for _, e := range []struct {
		name string
		body []byte
	}{
		{"bin/wefty", execBytes},
		{"bin/wefty-l1", execBytes},
		{"bin/wefty-l3", execBytes},
		{"bin/wefty-agent", execBytes},
		{releaseverify.SkillArchivePath, []byte("# skill\n")},
	} {
		if err := tw.WriteHeader(&tar.Header{Name: e.name, Typeflag: tar.TypeReg, Mode: 0o755, Size: int64(len(e.body))}); err != nil {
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
	if _, err := gz.Write(tarBuf.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return gzBuf.Bytes(), int64(tarBuf.Len())
}

func TestRunVerifyRejectsEmptyTargetsAndInvalidPolicyWithoutTargets(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	pubLine := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub)))

	base := releaseverify.Manifest{
		SchemaVersion: releaseverify.ManifestSchemaVersion,
		Repo:          releaseverify.DefaultRepo,
		Tag:           "v0.2.0",
		Version:       "v0.2.0",
		Commit:        strings.Repeat("a", 40),
		Channel:       "stable",
		KeyID:         "k1",
		Skills: map[string]releaseverify.FileDigest{
			releaseverify.SkillArchivePath: {SHA256: strings.Repeat("b", 64), Size: 8},
		},
		Targets: map[string]releaseverify.TargetAsset{},
	}

	t.Run("empty_targets_rejected", func(t *testing.T) {
		dir, pubPath := writeSignedManifestFixture(t, base, priv, pubLine)
		err := runVerify([]string{
			"--dir", dir,
			"--tag", "v0.2.0",
			"--public-key-file", pubPath,
			"--key-id", "k1",
		})
		if !errors.Is(err, releaseverify.ErrManifestInvalid) {
			t.Fatalf("want ErrManifestInvalid, got %v", err)
		}
	})

	t.Run("test_only_rejected_even_when_targets_empty", func(t *testing.T) {
		m := base
		m.TestOnly = true
		dir, pubPath := writeSignedManifestFixture(t, m, priv, pubLine)
		err := runVerify([]string{
			"--dir", dir,
			"--tag", "v0.2.0",
			"--public-key-file", pubPath,
			"--key-id", "k1",
		})
		if !errors.Is(err, releaseverify.ErrManifestInvalid) {
			t.Fatalf("want ErrManifestInvalid, got %v", err)
		}
	})

	t.Run("bad_schema_and_wrong_tag_rejected_even_when_targets_empty", func(t *testing.T) {
		m := base
		m.SchemaVersion = 99
		dir, pubPath := writeSignedManifestFixture(t, m, priv, pubLine)
		err := runVerify([]string{
			"--dir", dir,
			"--tag", "v0.2.0",
			"--public-key-file", pubPath,
			"--key-id", "k1",
		})
		if !errors.Is(err, releaseverify.ErrManifestInvalid) {
			t.Fatalf("want ErrManifestInvalid, got %v", err)
		}

		m2 := base
		m2.Tag = "v0.2.1"
		m2.Version = "v0.2.1"
		dir2, pubPath2 := writeSignedManifestFixture(t, m2, priv, pubLine)
		err = runVerify([]string{
			"--dir", dir2,
			"--tag", "v0.2.0",
			"--public-key-file", pubPath2,
			"--key-id", "k1",
		})
		if !errors.Is(err, releaseverify.ErrManifestInvalid) {
			t.Fatalf("want ErrManifestInvalid, got %v", err)
		}
	})
}

func TestRunVerifyOfflineNegativeControlsAndBoundaryEnforcement(t *testing.T) {
	origLimits := toolArchiveLimits
	t.Cleanup(func() { toolArchiveLimits = origLimits })

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	pubLine := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub)))
	key := releaseverify.TrustedKey{
		ID:        "k-offline-verify",
		PublicKey: pubLine,
		Status:    releaseverify.KeyActive,
		Role:      releaseverify.KeyRoleRelease,
	}

	archiveBytes, exactDecomp := buildSyntheticPlatformArchive(t, "linux", "amd64")
	exactComp := int64(len(archiveBytes))
	tag := "v0.2.0"
	archiveName := releaseverify.ArchiveName(tag, "linux", "amd64")

	archivesDir := t.TempDir()
	outDir := filepath.Join(t.TempDir(), "assembled")
	if err := os.WriteFile(filepath.Join(archivesDir, archiveName), archiveBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := releasepkg.AssembleRelease(releasepkg.AssembleOptions{
		Tag:         tag,
		Commit:      strings.Repeat("a", 40),
		GoVersion:   "1.27.4",
		PublishedAt: time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC),
		KeyID:       key.ID,
		PrivateKey:  priv,
		TrustedKeys: []releaseverify.TrustedKey{key},
		ArchivesDir: archivesDir,
		OutputDir:   outDir,
	}); err != nil {
		t.Fatal(err)
	}
	keyDir := t.TempDir()
	pubPath := filepath.Join(keyDir, "key.pub")
	if err := os.WriteFile(pubPath, []byte(pubLine+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Without --verify-negative-controls, reports negative_controls=false and roles=control-plane,join.
	out1, err := captureStdout(t, func() error {
		return runVerify([]string{
			"--dir", outDir,
			"--tag", tag,
			"--public-key-file", pubPath,
			"--key-id", key.ID,
		})
	})
	if err != nil {
		t.Fatalf("basic offline verify failed: %v", err)
	}
	if !strings.Contains(out1, "roles=control-plane,join, sums=true, negative_controls=false") {
		t.Fatalf("unexpected verify output: %q", out1)
	}

	// With --verify-negative-controls at exact cap-at-limit, runs negative controls and reports true.
	toolArchiveLimits = releaseverify.ArchiveLimits{
		MaxCompressedBytes:   exactComp,
		MaxDecompressedBytes: exactDecomp,
		MaxEntryBytes:        exactDecomp,
	}
	out2, err := captureStdout(t, func() error {
		return runVerify([]string{
			"--dir", outDir,
			"--tag", tag,
			"--public-key-file", pubPath,
			"--key-id", key.ID,
			"--verify-negative-controls",
		})
	})
	if err != nil {
		t.Fatalf("offline verify at exact cap with negative controls failed: %v", err)
	}
	if !strings.Contains(out2, "negative_controls=true") {
		t.Fatalf("expected negative_controls=true, got %q", out2)
	}

	// Compressed cap 1 byte below archive size fails with ErrCompressedLimitExceeded.
	toolArchiveLimits = releaseverify.ArchiveLimits{
		MaxCompressedBytes:   exactComp - 1,
		MaxDecompressedBytes: exactDecomp + 1024,
		MaxEntryBytes:        exactDecomp,
	}
	if err := runVerify([]string{
		"--dir", outDir,
		"--tag", tag,
		"--public-key-file", pubPath,
		"--key-id", key.ID,
	}); !errors.Is(err, releaseverify.ErrCompressedLimitExceeded) {
		t.Fatalf("want ErrCompressedLimitExceeded, got %v", err)
	}

	// Local archive exceeding signed target.Size by 1 byte fails even with default limits.
	toolArchiveLimits = releaseverify.DefaultArchiveLimits()
	oversized := append(append([]byte(nil), archiveBytes...), 0x00)
	if err := os.WriteFile(filepath.Join(outDir, archiveName), oversized, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := runVerify([]string{
		"--dir", outDir,
		"--tag", tag,
		"--public-key-file", pubPath,
		"--key-id", key.ID,
	}); !errors.Is(err, releaseverify.ErrCompressedLimitExceeded) {
		t.Fatalf("want ErrCompressedLimitExceeded on local archive exceeding signed target.Size, got %v", err)
	}

	// Non-regular archive path fails with ErrNotRegularFile.
	if err := os.Remove(filepath.Join(outDir, archiveName)); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(outDir, archiveName), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := runVerify([]string{
		"--dir", outDir,
		"--tag", tag,
		"--public-key-file", pubPath,
		"--key-id", key.ID,
	}); !errors.Is(err, releaseverify.ErrNotRegularFile) {
		t.Fatalf("want ErrNotRegularFile, got %v", err)
	}
}

func TestRunAssemblePublishesAtomicallyAndRefusesOccupiedDest(t *testing.T) {
	repoDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(repoDir, "go.mod"), []byte("module example.com/test\n\ngo 1.27.4\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	tag := "v0.0.0-test.1"
	archivesDir := t.TempDir()
	for _, platform := range releaseverify.SupportedPlatforms {
		goos, goarch, _ := strings.Cut(platform, "/")
		archBytes, _ := buildSyntheticPlatformArchive(t, goos, goarch)
		if err := os.WriteFile(filepath.Join(archivesDir, releaseverify.ArchiveName(tag, goos, goarch)), archBytes, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	parent := t.TempDir()
	outDir := filepath.Join(parent, "assembled")
	outJSON, err := captureStdout(t, func() error {
		return runAssemble([]string{
			"--repo-root", repoDir,
			"--tag", tag,
			"--commit", strings.Repeat("a", 40),
			"--archives-dir", archivesDir,
			"--out-dir", outDir,
			"--ephemeral-test-key",
			"--test-only",
		})
	})
	if err != nil {
		t.Fatalf("runAssemble into fresh dir failed: %v", err)
	}

	// Single promoted-directory invariant: exact 4 archives + manifest + sig + SHA256SUMS (7 files, zero test-allowed-signers).
	entries, err := os.ReadDir(outDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 7 {
		t.Fatalf("promoted dir has %d entries, want exact 7 (4 archives + manifest + sig + SHA256SUMS)", len(entries))
	}
	if _, err := os.Stat(filepath.Join(outDir, "test-allowed-signers")); !os.IsNotExist(err) {
		t.Fatal("promoted release directory must not contain test-allowed-signers")
	}

	// Verify the promoted directory offline with public key stored outside outDir.
	var meta struct {
		KeyID     string `json:"key_id"`
		PublicKey string `json:"public_key"`
	}
	if err := json.Unmarshal([]byte(outJSON), &meta); err != nil {
		t.Fatal(err)
	}
	pubPath := filepath.Join(t.TempDir(), "ephemeral.pub")
	if err := os.WriteFile(pubPath, []byte(meta.PublicKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := captureStdout(t, func() error {
		return runVerify([]string{
			"--dir", outDir,
			"--tag", tag,
			"--public-key-file", pubPath,
			"--key-id", meta.KeyID,
			"--allow-test-only",
			"--require-full-matrix",
		})
	}); err != nil {
		t.Fatalf("runVerify on atomically promoted 4-target dir failed: %v", err)
	}

	// Re-running into the now-occupied destination refuses with ErrOutputExists.
	err = runAssemble([]string{
		"--repo-root", repoDir,
		"--tag", tag,
		"--commit", strings.Repeat("a", 40),
		"--archives-dir", archivesDir,
		"--out-dir", outDir,
		"--ephemeral-test-key",
		"--test-only",
	})
	if !errors.Is(err, releasepkg.ErrOutputExists) {
		t.Fatalf("want ErrOutputExists on occupied destination, got %v", err)
	}
}

func TestRunAssembleAndVerifyAllNumericSHAPrefixTestTag(t *testing.T) {
	repoDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(repoDir, "go.mod"), []byte("module example.com/test\n\ngo 1.27.4\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Simulate a commit whose 12-char short SHA is all decimal digits (> math.MaxInt32).
	commitSHA := "123456789012" + strings.Repeat("0", 28)
	tag := "v0.0.0-test.g" + commitSHA[:12]

	archivesDir := t.TempDir()
	for _, platform := range releaseverify.SupportedPlatforms {
		goos, goarch, _ := strings.Cut(platform, "/")
		archBytes, _ := buildSyntheticPlatformArchive(t, goos, goarch)
		if err := os.WriteFile(filepath.Join(archivesDir, releaseverify.ArchiveName(tag, goos, goarch)), archBytes, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	outDir := filepath.Join(t.TempDir(), "assembled")
	outJSON, err := captureStdout(t, func() error {
		return runAssemble([]string{
			"--repo-root", repoDir,
			"--tag", tag,
			"--commit", commitSHA,
			"--archives-dir", archivesDir,
			"--out-dir", outDir,
			"--ephemeral-test-key",
			"--test-only",
			"--require-full-matrix",
		})
	})
	if err != nil {
		t.Fatalf("runAssemble with alphanumeric-prefixed numeric SHA tag %q failed: %v", tag, err)
	}

	var meta struct {
		KeyID     string `json:"key_id"`
		PublicKey string `json:"public_key"`
	}
	if err := json.Unmarshal([]byte(outJSON), &meta); err != nil {
		t.Fatal(err)
	}
	pubPath := filepath.Join(t.TempDir(), "ephemeral.pub")
	if err := os.WriteFile(pubPath, []byte(meta.PublicKey+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := captureStdout(t, func() error {
		return runVerify([]string{
			"--dir", outDir,
			"--tag", tag,
			"--public-key-file", pubPath,
			"--key-id", meta.KeyID,
			"--allow-test-only",
			"--require-full-matrix",
		})
	}); err != nil {
		t.Fatalf("runVerify with alphanumeric-prefixed numeric SHA tag %q failed: %v", tag, err)
	}
}
