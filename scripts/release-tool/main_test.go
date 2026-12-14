package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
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

func fakeLinuxAMD64ELF() []byte {
	hdr := make([]byte, 64)
	copy(hdr[0:4], []byte{0x7f, 'E', 'L', 'F'})
	hdr[4], hdr[5], hdr[6] = 2, 1, 1
	binary.LittleEndian.PutUint16(hdr[16:18], 2)
	binary.LittleEndian.PutUint16(hdr[18:20], 62)
	binary.LittleEndian.PutUint32(hdr[20:24], 1)
	binary.LittleEndian.PutUint16(hdr[52:54], 64)
	return hdr
}

func writeSignedManifestFixture(t *testing.T, m releaseverify.Manifest, priv ed25519.PrivateKey, pubLine string) (string, string) {
	t.Helper()
	dir := t.TempDir()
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
	pubPath := filepath.Join(dir, "key.pub")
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
		err := runVerify(t.Context(), []string{
			"--dir", dir,
			"--tag", "v0.2.0",
			"--public-key-file", pubPath,
			"--key-id", "k1",
		})
		if err == nil || !strings.Contains(err.Error(), "at least one target") {
			t.Fatalf("expected empty targets rejection, got %v", err)
		}
	})

	t.Run("test_only_rejected_even_when_targets_empty", func(t *testing.T) {
		m := base
		m.TestOnly = true
		dir, pubPath := writeSignedManifestFixture(t, m, priv, pubLine)
		err := runVerify(t.Context(), []string{
			"--dir", dir,
			"--tag", "v0.2.0",
			"--public-key-file", pubPath,
			"--key-id", "k1",
		})
		if err == nil || !strings.Contains(err.Error(), "test_only") {
			t.Fatalf("expected test_only rejection, got %v", err)
		}
	})

	t.Run("bad_schema_and_wrong_tag_rejected_even_when_targets_empty", func(t *testing.T) {
		m := base
		m.SchemaVersion = 99
		dir, pubPath := writeSignedManifestFixture(t, m, priv, pubLine)
		err := runVerify(t.Context(), []string{
			"--dir", dir,
			"--tag", "v0.2.0",
			"--public-key-file", pubPath,
			"--key-id", "k1",
		})
		if err == nil || !strings.Contains(err.Error(), "schema_version") {
			t.Fatalf("expected schema_version rejection, got %v", err)
		}

		m2 := base
		m2.Tag = "v0.2.1"
		m2.Version = "v0.2.1"
		dir2, pubPath2 := writeSignedManifestFixture(t, m2, priv, pubLine)
		err = runVerify(t.Context(), []string{
			"--dir", dir2,
			"--tag", "v0.2.0",
			"--public-key-file", pubPath2,
			"--key-id", "k1",
		})
		if err == nil || !strings.Contains(err.Error(), "does not match requested tag") {
			t.Fatalf("expected tag mismatch rejection, got %v", err)
		}
	})
}

func TestRunVerifyNegativeControlsReporting(t *testing.T) {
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
		ID:        "k-neg-report",
		PublicKey: pubLine,
		Status:    releaseverify.KeyActive,
		Role:      releaseverify.KeyRoleRelease,
	}

	archivesDir := t.TempDir()
	outDir := t.TempDir()
	elfBytes := fakeLinuxAMD64ELF()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, e := range []struct {
		name string
		body []byte
	}{
		{"bin/wefty", elfBytes},
		{"bin/wefty-l1", elfBytes},
		{"bin/wefty-l3", elfBytes},
		{"bin/wefty-agent", elfBytes},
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
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(archivesDir, releaseverify.ArchiveName("v0.2.0", "linux", "amd64")), buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := releasepkg.AssembleRelease(releasepkg.AssembleOptions{
		Tag:         "v0.2.0",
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

	pubPath := filepath.Join(outDir, "key.pub")
	if err := os.WriteFile(pubPath, []byte(pubLine+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Without --verify-negative-controls, reports negative_controls=false.
	out1, err := captureStdout(t, func() error {
		return runVerify(t.Context(), []string{
			"--dir", outDir,
			"--tag", "v0.2.0",
			"--public-key-file", pubPath,
			"--key-id", key.ID,
		})
	})
	if err != nil {
		t.Fatalf("basic verify failed: %v", err)
	}
	if !strings.Contains(out1, "matrix_e2e=false, negative_controls=false") {
		t.Fatalf("expected matrix_e2e=false, negative_controls=false; got %q", out1)
	}

	// With --verify-negative-controls alone (without --verify-all-targets),
	// negative controls actually execute and only then report negative_controls=true.
	out2, err := captureStdout(t, func() error {
		return runVerify(t.Context(), []string{
			"--dir", outDir,
			"--tag", "v0.2.0",
			"--public-key-file", pubPath,
			"--key-id", key.ID,
			"--verify-negative-controls",
		})
	})
	if err != nil {
		t.Fatalf("verify with --verify-negative-controls failed: %v", err)
	}
	if !strings.Contains(out2, "matrix_e2e=false, negative_controls=true") {
		t.Fatalf("expected matrix_e2e=false, negative_controls=true; got %q", out2)
	}
}

func TestCommandEntryPointsEnforceBoundedLocalArchiveInputs(t *testing.T) {
	origLimits := toolArchiveLimits
	t.Cleanup(func() { toolArchiveLimits = origLimits })

	// Create a minimal repo root with go.mod for runVerifyNative.
	repoDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(repoDir, "go.mod"), []byte("module example.com/test\n\ngo 1.27.4\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	elfBytes := fakeLinuxAMD64ELF()
	var tarBuf bytes.Buffer
	tw := tar.NewWriter(&tarBuf)
	for _, e := range []struct {
		name string
		body []byte
	}{
		{"bin/wefty", elfBytes},
		{"bin/wefty-l1", elfBytes},
		{"bin/wefty-l3", elfBytes},
		{"bin/wefty-agent", elfBytes},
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
	archiveBytes := gzBuf.Bytes()
	exactComp := int64(len(archiveBytes))
	exactDecomp := int64(tarBuf.Len())
	commit := strings.Repeat("a", 40)

	t.Run("verify_native_cap_at_limit_and_over_limit_and_non_regular", func(t *testing.T) {
		tag := "v0.0.0-test.1"
		archiveName := releaseverify.ArchiveName(tag, "linux", "amd64")
		archivesDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(archivesDir, archiveName), archiveBytes, 0o644); err != nil {
			t.Fatal(err)
		}

		// Exact compressed and decompressed cap passes.
		toolArchiveLimits = releaseverify.ArchiveLimits{
			MaxCompressedBytes:   exactComp,
			MaxDecompressedBytes: exactDecomp,
			MaxEntryBytes:        exactDecomp,
		}
		if err := runVerifyNative(t.Context(), []string{
			"--repo-root", repoDir,
			"--archives-dir", archivesDir,
			"--tag", tag,
			"--commit", commit,
			"--goos", "linux",
			"--goarch", "amd64",
			"--exec-version=false",
		}); err != nil {
			t.Fatalf("expected verify-native at exact cap (comp=%d, decomp=%d) to pass, got %v", exactComp, exactDecomp, err)
		}

		// Compressed 1 byte over limit fails before assembly/allocation.
		toolArchiveLimits = releaseverify.ArchiveLimits{
			MaxCompressedBytes:   exactComp - 1,
			MaxDecompressedBytes: exactDecomp + 1024,
			MaxEntryBytes:        exactDecomp,
		}
		if err := runVerifyNative(t.Context(), []string{
			"--repo-root", repoDir,
			"--archives-dir", archivesDir,
			"--tag", tag,
			"--commit", commit,
			"--goos", "linux",
			"--goarch", "amd64",
			"--exec-version=false",
		}); err == nil || !strings.Contains(err.Error(), "compressed archive size") {
			t.Fatalf("expected verify-native over compressed cap to fail, got %v", err)
		}

		// Non-regular local archive path (directory) fails closed.
		toolArchiveLimits = releaseverify.DefaultArchiveLimits()
		badDir := t.TempDir()
		if err := os.Mkdir(filepath.Join(badDir, archiveName), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := runVerifyNative(t.Context(), []string{
			"--repo-root", repoDir,
			"--archives-dir", badDir,
			"--tag", tag,
			"--commit", commit,
			"--goos", "linux",
			"--goarch", "amd64",
			"--exec-version=false",
		}); err == nil || !strings.Contains(err.Error(), "is not a regular file") {
			t.Fatalf("expected verify-native non-regular archive rejection, got %v", err)
		}
	})

	t.Run("verify_loopback_enforces_signed_target_size_and_compressed_cap_and_regular_file", func(t *testing.T) {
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
			ID:        "k-bound",
			PublicKey: pubLine,
			Status:    releaseverify.KeyActive,
			Role:      releaseverify.KeyRoleRelease,
		}
		tag := "v0.2.0"
		archiveName := releaseverify.ArchiveName(tag, "linux", "amd64")
		archivesDir := t.TempDir()
		outDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(archivesDir, archiveName), archiveBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := releasepkg.AssembleRelease(releasepkg.AssembleOptions{
			Tag:         tag,
			Commit:      commit,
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
		pubPath := filepath.Join(outDir, "key.pub")
		if err := os.WriteFile(pubPath, []byte(pubLine+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		// Exact cap passes.
		toolArchiveLimits = releaseverify.ArchiveLimits{
			MaxCompressedBytes:   exactComp,
			MaxDecompressedBytes: exactDecomp,
			MaxEntryBytes:        exactDecomp,
		}
		if err := runVerify(t.Context(), []string{
			"--dir", outDir,
			"--tag", tag,
			"--public-key-file", pubPath,
			"--key-id", key.ID,
			"--verify-negative-controls",
		}); err != nil {
			t.Fatalf("expected verify at exact cap to pass, got %v", err)
		}

		// Compressed cap 1 byte below archive size fails before serving.
		toolArchiveLimits = releaseverify.ArchiveLimits{
			MaxCompressedBytes:   exactComp - 1,
			MaxDecompressedBytes: exactDecomp + 1024,
			MaxEntryBytes:        exactDecomp,
		}
		if err := runVerify(t.Context(), []string{
			"--dir", outDir,
			"--tag", tag,
			"--public-key-file", pubPath,
			"--key-id", key.ID,
			"--verify-negative-controls",
		}); err == nil || !strings.Contains(err.Error(), "compressed archive size") {
			t.Fatalf("expected verify over compressed cap to fail, got %v", err)
		}

		// Local archive larger than signed target.Size by 1 byte fails even when MaxCompressedBytes is larger.
		toolArchiveLimits = releaseverify.DefaultArchiveLimits()
		oversized := append(append([]byte(nil), archiveBytes...), 0x00)
		if err := os.WriteFile(filepath.Join(outDir, archiveName), oversized, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := runVerify(t.Context(), []string{
			"--dir", outDir,
			"--tag", tag,
			"--public-key-file", pubPath,
			"--key-id", key.ID,
			"--verify-negative-controls",
		}); err == nil || !strings.Contains(err.Error(), "compressed archive size") {
			t.Fatalf("expected verify to reject local archive exceeding signed target.Size, got %v", err)
		}

		// Non-regular local archive path fails closed.
		if err := os.Remove(filepath.Join(outDir, archiveName)); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(filepath.Join(outDir, archiveName), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := runVerify(t.Context(), []string{
			"--dir", outDir,
			"--tag", tag,
			"--public-key-file", pubPath,
			"--key-id", key.ID,
			"--verify-negative-controls",
		}); err == nil || !strings.Contains(err.Error(), "is not a regular file") {
			t.Fatalf("expected verify to reject non-regular local archive, got %v", err)
		}
	})
}
