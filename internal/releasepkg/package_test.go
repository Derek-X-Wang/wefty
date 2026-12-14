package releasepkg

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/binary"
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

func TestPackageDeterminismAndFullFourTargetMatrix(t *testing.T) {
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

	// Windows target must be refused.
	if _, err := BuildAndPackageTarget(t.Context(), TargetBuildOptions{
		RepoRoot:            repo,
		Tag:                 "v0.2.0",
		Commit:              commit,
		GOOS:                "windows",
		GOARCH:              "amd64",
		OutputDir:           t.TempDir(),
		PrebuiltBinariesDir: t.TempDir(),
	}); err == nil {
		t.Fatal("expected Windows target to be rejected")
	}

	// Assemble full 4-target matrix with ephemeral key.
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
	sumsBytes, err := os.ReadFile(res.SHA256SumsPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"wefty_v0.2.0_darwin_arm64.tar.gz",
		"wefty_v0.2.0_darwin_amd64.tar.gz",
		"wefty_v0.2.0_linux_arm64.tar.gz",
		"wefty_v0.2.0_linux_amd64.tar.gz",
		releaseverify.ManifestFilename,
	} {
		if !strings.Contains(string(sumsBytes), want) {
			t.Errorf("SHA256SUMS missing %s:\n%s", want, sumsBytes)
		}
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
		if err := baseAssemble(dir, out); err == nil || !strings.Contains(err.Error(), "duplicate") {
			t.Fatalf("expected duplicate entry rejection, got %v", err)
		}
		if _, err := os.Stat(filepath.Join(out, releaseverify.ManifestSignatureFilename)); !os.IsNotExist(err) {
			t.Fatal("assembler must not write signature when input validation fails")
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
		if err := baseAssemble(dir, out); err == nil || !strings.Contains(err.Error(), "mislabeled binary") {
			t.Fatalf("expected mislabeled binary rejection, got %v", err)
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
		if err := baseAssemble(dir, out); err == nil || !strings.Contains(err.Error(), "unexpected or mislabeled archive") {
			t.Fatalf("expected mislabeled archive file rejection, got %v", err)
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
		if err := baseAssemble(dir, out); err == nil || !strings.Contains(err.Error(), "non-regular") {
			t.Fatalf("expected unsafe symlink rejection, got %v", err)
		}
	})
}
