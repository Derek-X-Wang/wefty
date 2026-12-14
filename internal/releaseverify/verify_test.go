package releaseverify

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"
)

func generateTestKeypair(t *testing.T, id string, status KeyStatus, role KeyRole) (ed25519.PrivateKey, TrustedKey) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return priv, TrustedKey{
		ID:        id,
		PublicKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub))),
		Status:    status,
		Role:      role,
	}
}

// minimalMachO returns a minimal valid 64-bit Mach-O header for arm64 or amd64.
func minimalMachO(arch string) []byte {
	var buf bytes.Buffer
	// MH_MAGIC_64 = 0xfeedfacf (little endian)
	_ = binary.Write(&buf, binary.LittleEndian, uint32(0xfeedfacf))
	var cpu uint32
	if arch == "arm64" {
		cpu = 0x0100000c // CPU_TYPE_ARM64
	} else {
		cpu = 0x01000007 // CPU_TYPE_X86_64
	}
	_ = binary.Write(&buf, binary.LittleEndian, cpu)
	_ = binary.Write(&buf, binary.LittleEndian, uint32(0)) // cpusubtype
	_ = binary.Write(&buf, binary.LittleEndian, uint32(2)) // MH_EXECUTE
	_ = binary.Write(&buf, binary.LittleEndian, uint32(0)) // ncmds
	_ = binary.Write(&buf, binary.LittleEndian, uint32(0)) // sizeofcmds
	_ = binary.Write(&buf, binary.LittleEndian, uint32(0)) // flags
	_ = binary.Write(&buf, binary.LittleEndian, uint32(0)) // reserved
	return buf.Bytes()
}

// minimalELF returns a minimal valid 64-bit little-endian ELF header for arm64 or amd64.
func minimalELF(arch string) []byte {
	hdr := make([]byte, 64)
	copy(hdr[0:4], []byte{0x7f, 'E', 'L', 'F'})
	hdr[4] = 2                                   // ELFCLASS64
	hdr[5] = 1                                   // ELFDATA2LSB
	hdr[6] = 1                                   // EV_CURRENT
	binary.LittleEndian.PutUint16(hdr[16:18], 2) // ET_EXEC
	if arch == "arm64" {
		binary.LittleEndian.PutUint16(hdr[18:20], 183) // EM_AARCH64
	} else {
		binary.LittleEndian.PutUint16(hdr[18:20], 62) // EM_X86_64
	}
	binary.LittleEndian.PutUint32(hdr[20:24], 1) // EV_CURRENT
	binary.LittleEndian.PutUint16(hdr[52:54], 64)
	return hdr
}

func fakeExecutableFor(goos, goarch string) []byte {
	if goos == "darwin" {
		return minimalMachO(goarch)
	}
	return minimalELF(goarch)
}

func sha256Hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

type tarItem struct {
	name     string
	body     []byte
	typeflag byte
	linkname string
	mode     int64
}

func buildTarGz(t *testing.T, items []tarItem) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, it := range items {
		tf := it.typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		mode := it.mode
		if mode == 0 {
			if tf == tar.TypeDir {
				mode = 0o755
			} else {
				mode = 0o644
			}
		}
		hdr := &tar.Header{
			Name:     it.name,
			Typeflag: tf,
			Linkname: it.linkname,
			Mode:     mode,
			Size:     int64(len(it.body)),
		}
		if tf != tar.TypeReg {
			hdr.Size = 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if tf == tar.TypeReg {
			if _, err := tw.Write(it.body); err != nil {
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
	return buf.Bytes()
}

type testReleaseServer struct {
	server        *httptest.Server
	latestTag     string
	latestDraft   bool
	latestPre     bool
	assets        map[string][]byte // "/<tag>/<file>" -> bytes
	redirectAsset map[string]string // "/<tag>/<file>" -> redirect Location
}

func newTestReleaseServer(t *testing.T) *testReleaseServer {
	t.Helper()
	s := &testReleaseServer{
		assets:        map[string][]byte{},
		redirectAsset: map[string]string{},
	}
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/repos/"+DefaultRepo+"/releases/latest" {
			if s.latestTag == "" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(githubLatestRelease{
				TagName:    s.latestTag,
				Draft:      s.latestDraft,
				Prerelease: s.latestPre,
			})
			return
		}
		if loc, ok := s.redirectAsset[r.URL.Path]; ok {
			http.Redirect(w, r, loc, http.StatusFound)
			return
		}
		if body, ok := s.assets[r.URL.Path]; ok {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(s.server.Close)
	return s
}

func (s *testReleaseServer) publishSignedRelease(t *testing.T, priv ed25519.PrivateKey, keyID, tag, goos, goarch string, testOnly bool, mutateManifest func(*Manifest), customTar []byte) (Manifest, []byte, []byte) {
	t.Helper()
	skillBytes := []byte("# wefty skill " + tag + "\n")
	binPayload := fakeExecutableFor(goos, goarch)
	archiveBytes := customTar
	if archiveBytes == nil {
		var items []tarItem
		for _, bin := range AllReleaseBinaries {
			items = append(items, tarItem{name: "bin/" + bin, body: binPayload, mode: 0o755})
		}
		items = append(items,
			tarItem{name: SkillArchivePath, body: skillBytes, mode: 0o644},
			tarItem{name: "LICENSE", body: []byte("MIT\n"), mode: 0o644},
			tarItem{name: "README.md", body: []byte("# wefty\n"), mode: 0o644},
		)
		archiveBytes = buildTarGz(t, items)
	}
	archiveName := ArchiveName(tag, goos, goarch)
	_, channel, err := parseReleaseTag(tag, true)
	if err != nil {
		t.Fatal(err)
	}
	bins := map[string]FileDigest{}
	for _, bin := range AllReleaseBinaries {
		bins[bin] = FileDigest{SHA256: sha256Hex(binPayload), Size: int64(len(binPayload))}
	}
	manifest := Manifest{
		SchemaVersion: ManifestSchemaVersion,
		Repo:          DefaultRepo,
		Tag:           tag,
		Version:       tag,
		Commit:        strings.Repeat("a", 40),
		Channel:       channel,
		PublishedAt:   "2026-12-14T12:00:00Z",
		GoVersion:     "1.27.4",
		KeyID:         keyID,
		TestOnly:      testOnly,
		Skills: map[string]FileDigest{
			SkillArchivePath: {SHA256: sha256Hex(skillBytes), Size: int64(len(skillBytes))},
		},
		Targets: map[string]TargetAsset{
			goos + "/" + goarch: {
				Archive:  archiveName,
				URL:      FixedTagAssetURL(s.server.URL+"/download", tag, archiveName),
				SHA256:   sha256Hex(archiveBytes),
				Size:     int64(len(archiveBytes)),
				Binaries: bins,
			},
		},
	}
	if mutateManifest != nil {
		mutateManifest(&manifest)
	}
	rawManifest, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	rawManifest = append(rawManifest, '\n')
	sig, err := SignSSHSig(priv, rawManifest)
	if err != nil {
		t.Fatal(err)
	}
	s.assets["/download/"+tag+"/"+ManifestFilename] = rawManifest
	s.assets["/download/"+tag+"/"+ManifestSignatureFilename] = sig
	s.assets["/download/"+tag+"/"+archiveName] = archiveBytes
	return manifest, rawManifest, sig
}

func TestDefaultClientFailsClosedWithEmptyProductionKeys(t *testing.T) {
	if len(TrustedKeys) != 0 {
		t.Fatalf("Gate 1 must not embed real signing keys, got %d keys", len(TrustedKeys))
	}
	c := DefaultClient()
	_, err := c.FetchAndVerifyManifest(t.Context(), "v0.2.0", "", false)
	if !errors.Is(err, ErrNoTrustedKeys) {
		t.Fatalf("expected ErrNoTrustedKeys, got %v", err)
	}
}

func TestSSHSigInteropWithRealSSHKeygen(t *testing.T) {
	sshKeygen, err := exec.LookPath("ssh-keygen")
	if err != nil {
		t.Skip("ssh-keygen not installed")
	}
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "test_ed25519")
	if out, err := exec.Command(sshKeygen, "-q", "-t", "ed25519", "-N", "", "-f", keyPath).CombinedOutput(); err != nil {
		t.Fatalf("ssh-keygen generate: %v: %s", err, out)
	}
	pubBytes, err := os.ReadFile(keyPath + ".pub")
	if err != nil {
		t.Fatal(err)
	}
	privBytes, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatal(err)
	}
	rawPriv, err := ssh.ParseRawPrivateKey(privBytes)
	if err != nil {
		t.Fatal(err)
	}
	edPriv, ok := rawPriv.(*ed25519.PrivateKey)
	if !ok {
		t.Fatalf("expected *ed25519.PrivateKey, got %T", rawPriv)
	}

	trusted := TrustedKey{
		ID:        "wefty-test-2026",
		PublicKey: strings.TrimSpace(string(pubBytes)),
		Status:    KeyActive,
		Role:      KeyRoleRelease,
	}
	payload := []byte(`{"schema_version":1,"tag":"v0.2.0"}` + "\n")
	payloadPath := filepath.Join(dir, "manifest.json")
	if err := os.WriteFile(payloadPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}

	// Direction 1: ssh-keygen -Y sign -> Go VerifySSHSig.
	cmd := exec.Command(sshKeygen, "-Y", "sign", "-f", keyPath, "-n", SSHSigNamespace, payloadPath)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("ssh-keygen -Y sign failed: %v: %s", err, out)
	}
	cliSig, err := os.ReadFile(payloadPath + ".sig")
	if err != nil {
		t.Fatal(err)
	}
	res, err := VerifySSHSig(payload, cliSig, []TrustedKey{trusted}, trusted.ID, time.Now())
	if err != nil {
		t.Fatalf("Go VerifySSHSig rejected ssh-keygen signature: %v", err)
	}
	if res.Key.ID != trusted.ID {
		t.Fatalf("matched key = %q, want %q", res.Key.ID, trusted.ID)
	}

	// Direction 2: Go SignSSHSig -> ssh-keygen -Y verify.
	goSig, err := SignSSHSig(*edPriv, payload)
	if err != nil {
		t.Fatal(err)
	}
	goSigPath := filepath.Join(dir, "go.sig")
	if err := os.WriteFile(goSigPath, goSig, 0o600); err != nil {
		t.Fatal(err)
	}
	signersLine, err := AllowedSignersLine(trusted)
	if err != nil {
		t.Fatal(err)
	}
	signersPath := filepath.Join(dir, "allowed_signers")
	if err := os.WriteFile(signersPath, []byte(signersLine+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	verifyCmd := exec.Command(sshKeygen, "-Y", "verify", "-f", signersPath, "-I", trusted.ID, "-n", SSHSigNamespace, "-s", goSigPath)
	verifyCmd.Stdin = bytes.NewReader(payload)
	if out, err := verifyCmd.CombinedOutput(); err != nil {
		t.Fatalf("ssh-keygen -Y verify rejected Go SignSSHSig: %v: %s", err, out)
	}
}

func TestVerifySSHSigKeyRotationAndRecoveryAndNegativeControls(t *testing.T) {
	priv1, key1 := generateTestKeypair(t, "wefty-release-2026", KeyActive, KeyRoleRelease)
	priv2, key2 := generateTestKeypair(t, "wefty-release-2027", KeyActive, KeyRoleRelease)
	privRec, keyRec := generateTestKeypair(t, "wefty-recovery-v1", KeyActive, KeyRoleRecovery)
	privUnknown, _ := generateTestKeypair(t, "attacker-key", KeyActive, KeyRoleRelease)

	payload := []byte("manifest bytes\n")
	sig1, _ := SignSSHSig(priv1, payload)
	sig2, _ := SignSSHSig(priv2, payload)
	sigRec, _ := SignSSHSig(privRec, payload)
	sigUnknown, _ := SignSSHSig(privUnknown, payload)

	// Overlap: both active keys verify cleanly.
	if _, err := VerifySSHSig(payload, sig1, []TrustedKey{key1, key2}, key1.ID, time.Now()); err != nil {
		t.Fatalf("overlap key1 failed: %v", err)
	}
	if _, err := VerifySSHSig(payload, sig2, []TrustedKey{key1, key2}, key2.ID, time.Now()); err != nil {
		t.Fatalf("overlap key2 failed: %v", err)
	}

	// Retiring key produces deprecation notice.
	retiringKey1 := key1
	retiringKey1.Status = KeyRetiring
	res, err := VerifySSHSig(payload, sig1, []TrustedKey{retiringKey1, key2}, key1.ID, time.Now())
	if err != nil {
		t.Fatalf("retiring key1 failed: %v", err)
	}
	if res.RetiringNotice == "" {
		t.Fatal("expected retiring notice for KeyRetiring")
	}

	// Emergency recovery key verifies cleanly.
	if _, err := VerifySSHSig(payload, sigRec, []TrustedKey{key1, keyRec}, keyRec.ID, time.Now()); err != nil {
		t.Fatalf("recovery key failed: %v", err)
	}

	// 1-byte flip in payload fails closed.
	tampered := append([]byte(nil), payload...)
	tampered[0] ^= 0xff
	if _, err := VerifySSHSig(tampered, sig1, []TrustedKey{key1}, key1.ID, time.Now()); err == nil {
		t.Fatal("1-byte manifest flip must fail signature verification")
	}

	// Unknown key fails closed.
	if _, err := VerifySSHSig(payload, sigUnknown, []TrustedKey{key1, key2}, "attacker-key", time.Now()); err == nil {
		t.Fatal("unknown key must be rejected")
	}

	// Key ID mismatch against key1 signature fails closed.
	if _, err := VerifySSHSig(payload, sig1, []TrustedKey{key1, key2}, key2.ID, time.Now()); err == nil {
		t.Fatal("key_id mismatch must be rejected")
	}

	// Expired key fails closed.
	expiredKey := key1
	expiredKey.NotAfter = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, err := VerifySSHSig(payload, sig1, []TrustedKey{expiredKey}, key1.ID, time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)); err == nil {
		t.Fatal("expired key must be rejected")
	}

	// Trailing data after PEM block fails closed.
	if _, err := VerifySSHSig(payload, append(sig1, []byte("junk")...), []TrustedKey{key1}, key1.ID, time.Now()); err == nil {
		t.Fatal("trailing data after PEM armor must be rejected")
	}

	// Wrong namespace fails closed.
	wrongNS := buildWrongNamespaceSig(t, priv1, payload, "wrong-namespace")
	if _, err := VerifySSHSig(payload, wrongNS, []TrustedKey{key1}, key1.ID, time.Now()); err == nil {
		t.Fatal("wrong sshsig namespace must be rejected")
	}
}

func buildWrongNamespaceSig(t *testing.T, priv ed25519.PrivateKey, payload []byte, ns string) []byte {
	t.Helper()
	signer, err := ssh.NewSignerFromKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	signed := buildSSHSigSignedData(ns, payload)
	sig, err := signer.Sign(rand.Reader, signed)
	if err != nil {
		t.Fatal(err)
	}
	body := ssh.Marshal(sshSigWire{
		Version:       sshSigVersion,
		PublicKey:     signer.PublicKey().Marshal(),
		Namespace:     ns,
		Reserved:      "",
		HashAlgorithm: sshSigHashAlgo,
		Signature:     ssh.Marshal(sig),
	})
	return pem.EncodeToMemory(&pem.Block{Type: sshSigPEMType, Bytes: append([]byte(sshSigMagic), body...)})
}

func TestDownloadAndStageHappyAndRoleIsolation(t *testing.T) {
	priv, key := generateTestKeypair(t, "wefty-release-2026", KeyActive, KeyRoleRelease)
	srv := newTestReleaseServer(t)
	srv.latestTag = "v0.2.0"
	srv.publishSignedRelease(t, priv, key.ID, "v0.2.0", "linux", "arm64", false, nil, nil)

	client := &Client{
		Repo:              DefaultRepo,
		APIBaseURL:        srv.server.URL,
		DownloadBaseURL:   srv.server.URL + "/download",
		Keys:              []TrustedKey{key},
		GOOS:              "linux",
		GOARCH:            "arm64",
		AllowLoopbackHTTP: true,
	}

	for _, tc := range []struct {
		name     string
		binaries []string
	}{
		{"control-plane", AllReleaseBinaries},
		{"join", []string{"wefty", "wefty-agent"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stage := t.TempDir()
			binDir := filepath.Join(stage, "bins")
			skillDir := filepath.Join(stage, "skills")
			workDir := filepath.Join(stage, "work")
			for _, d := range []string{binDir, skillDir, workDir} {
				if err := os.Mkdir(d, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			staged, err := client.DownloadAndStage(t.Context(), StageRequest{
				RequiredBinaries: tc.binaries,
				BinariesDir:      binDir,
				SkillsDir:        skillDir,
				WorkDir:          workDir,
			})
			if err != nil {
				t.Fatalf("DownloadAndStage failed: %v", err)
			}
			if staged.Verified.Manifest.Tag != "v0.2.0" {
				t.Fatalf("tag = %q, want v0.2.0", staged.Verified.Manifest.Tag)
			}
			entries, err := os.ReadDir(binDir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != len(tc.binaries) {
				t.Fatalf("staged %d binaries, want %d (role isolation)", len(entries), len(tc.binaries))
			}
			if tc.name == "join" {
				for _, forbidden := range []string{"wefty-l1", "wefty-l3"} {
					if _, err := os.Stat(filepath.Join(binDir, forbidden)); !os.IsNotExist(err) {
						t.Fatalf("join role must not stage %s", forbidden)
					}
				}
			}
			if _, err := os.Stat(filepath.Join(skillDir, "wefty", "SKILL.md")); err != nil {
				t.Fatalf("skill not staged: %v", err)
			}
		})
	}
}

func TestDownloadAndStageNegativeControls(t *testing.T) {
	priv, key := generateTestKeypair(t, "wefty-release-2026", KeyActive, KeyRoleRelease)

	newClient := func(srv *testReleaseServer, goos, goarch string) *Client {
		return &Client{
			Repo:              DefaultRepo,
			APIBaseURL:        srv.server.URL,
			DownloadBaseURL:   srv.server.URL + "/download",
			Keys:              []TrustedKey{key},
			GOOS:              goos,
			GOARCH:            goarch,
			AllowLoopbackHTTP: true,
		}
	}

	makeStage := func(t *testing.T) (string, string, string) {
		t.Helper()
		d := t.TempDir()
		b, s, w := filepath.Join(d, "b"), filepath.Join(d, "s"), filepath.Join(d, "w")
		for _, p := range []string{b, s, w} {
			_ = os.Mkdir(p, 0o700)
		}
		return b, s, w
	}

	t.Run("test_only_rejected_in_production", func(t *testing.T) {
		srv := newTestReleaseServer(t)
		srv.publishSignedRelease(t, priv, key.ID, "v0.2.0", "linux", "amd64", true, nil, nil)
		b, s, w := makeStage(t)
		_, err := newClient(srv, "linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", RequiredBinaries: AllReleaseBinaries, BinariesDir: b, SkillsDir: s, WorkDir: w,
		})
		if err == nil || !strings.Contains(err.Error(), "test_only") {
			t.Fatalf("expected test_only refusal, got %v", err)
		}
	})

	t.Run("wrong_repo", func(t *testing.T) {
		srv := newTestReleaseServer(t)
		srv.publishSignedRelease(t, priv, key.ID, "v0.2.0", "linux", "amd64", false, func(m *Manifest) {
			m.Repo = "attacker/wefty"
		}, nil)
		b, s, w := makeStage(t)
		if _, err := newClient(srv, "linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", RequiredBinaries: AllReleaseBinaries, BinariesDir: b, SkillsDir: s, WorkDir: w,
		}); err == nil || !strings.Contains(err.Error(), "repo") {
			t.Fatalf("expected repo refusal, got %v", err)
		}
	})

	t.Run("wrong_version_in_signed_manifest", func(t *testing.T) {
		srv := newTestReleaseServer(t)
		_, raw, sig := srv.publishSignedRelease(t, priv, key.ID, "v0.2.1", "linux", "amd64", false, nil, nil)
		// Serve v0.2.1's valid signed manifest under v0.2.0's URL (rollback / tag substitution).
		srv.assets["/download/v0.2.0/"+ManifestFilename] = raw
		srv.assets["/download/v0.2.0/"+ManifestSignatureFilename] = sig
		b, s, w := makeStage(t)
		if _, err := newClient(srv, "linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", RequiredBinaries: AllReleaseBinaries, BinariesDir: b, SkillsDir: s, WorkDir: w,
		}); err == nil || !strings.Contains(err.Error(), "does not match requested tag") {
			t.Fatalf("expected tag mismatch refusal, got %v", err)
		}
	})

	t.Run("wrong_platform_missing_target", func(t *testing.T) {
		srv := newTestReleaseServer(t)
		srv.publishSignedRelease(t, priv, key.ID, "v0.2.0", "linux", "amd64", false, nil, nil)
		b, s, w := makeStage(t)
		if _, err := newClient(srv, "darwin", "arm64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", RequiredBinaries: AllReleaseBinaries, BinariesDir: b, SkillsDir: s, WorkDir: w,
		}); err == nil || !strings.Contains(err.Error(), "darwin/arm64") {
			t.Fatalf("expected missing platform refusal, got %v", err)
		}
	})

	t.Run("windows_rejected", func(t *testing.T) {
		srv := newTestReleaseServer(t)
		srv.publishSignedRelease(t, priv, key.ID, "v0.2.0", "linux", "amd64", false, nil, nil)
		b, s, w := makeStage(t)
		if _, err := newClient(srv, "windows", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", RequiredBinaries: AllReleaseBinaries, BinariesDir: b, SkillsDir: s, WorkDir: w,
		}); err == nil || !strings.Contains(err.Error(), "unsupported platform") {
			t.Fatalf("expected windows refusal, got %v", err)
		}
	})

	t.Run("tampered_archive_fails_before_extraction", func(t *testing.T) {
		srv := newTestReleaseServer(t)
		srv.publishSignedRelease(t, priv, key.ID, "v0.2.0", "linux", "amd64", false, nil, nil)
		archiveKey := "/download/v0.2.0/" + ArchiveName("v0.2.0", "linux", "amd64")
		corrupt := append([]byte(nil), srv.assets[archiveKey]...)
		corrupt[len(corrupt)-1] ^= 0xff
		srv.assets[archiveKey] = corrupt
		b, s, w := makeStage(t)
		if _, err := newClient(srv, "linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", RequiredBinaries: AllReleaseBinaries, BinariesDir: b, SkillsDir: s, WorkDir: w,
		}); err == nil || !strings.Contains(err.Error(), "SHA-256 mismatch") {
			t.Fatalf("expected archive SHA-256 refusal, got %v", err)
		}
		entries, _ := os.ReadDir(b)
		if len(entries) != 0 {
			t.Fatalf("tampered archive must not extract anything, got %d files", len(entries))
		}
	})

	t.Run("archive_size_mismatch", func(t *testing.T) {
		srv := newTestReleaseServer(t)
		srv.publishSignedRelease(t, priv, key.ID, "v0.2.0", "linux", "amd64", false, nil, nil)
		archiveKey := "/download/v0.2.0/" + ArchiveName("v0.2.0", "linux", "amd64")
		srv.assets[archiveKey] = append(srv.assets[archiveKey], 'x')
		b, s, w := makeStage(t)
		if _, err := newClient(srv, "linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", RequiredBinaries: AllReleaseBinaries, BinariesDir: b, SkillsDir: s, WorkDir: w,
		}); err == nil || !strings.Contains(err.Error(), "size mismatch") {
			t.Fatalf("expected archive size refusal, got %v", err)
		}
	})

	t.Run("redirect_to_untrusted_host_blocked", func(t *testing.T) {
		srv := newTestReleaseServer(t)
		srv.publishSignedRelease(t, priv, key.ID, "v0.2.0", "linux", "amd64", false, nil, nil)
		archiveKey := "/download/v0.2.0/" + ArchiveName("v0.2.0", "linux", "amd64")
		srv.redirectAsset[archiveKey] = "https://evil.example/payload.tar.gz"
		b, s, w := makeStage(t)
		if _, err := newClient(srv, "linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", RequiredBinaries: AllReleaseBinaries, BinariesDir: b, SkillsDir: s, WorkDir: w,
		}); err == nil || !strings.Contains(err.Error(), "redirect blocked") {
			t.Fatalf("expected untrusted redirect refusal, got %v", err)
		}
	})

	t.Run("downgrade_refused_unless_explicit", func(t *testing.T) {
		srv := newTestReleaseServer(t)
		srv.publishSignedRelease(t, priv, key.ID, "v0.1.0", "linux", "amd64", false, nil, nil)
		b, s, w := makeStage(t)
		if _, err := newClient(srv, "linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.1.0", CurrentVersion: "v0.2.0", AllowDowngrade: false, RequiredBinaries: AllReleaseBinaries, BinariesDir: b, SkillsDir: s, WorkDir: w,
		}); err == nil || !strings.Contains(err.Error(), "refusing downgrade") {
			t.Fatalf("expected downgrade refusal, got %v", err)
		}
		if _, err := newClient(srv, "linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.1.0", CurrentVersion: "v0.2.0", AllowDowngrade: true, RequiredBinaries: AllReleaseBinaries, BinariesDir: b, SkillsDir: s, WorkDir: w,
		}); err != nil {
			t.Fatalf("explicit allow-downgrade should succeed: %v", err)
		}
	})

	t.Run("wrong_binary_architecture_header_refused", func(t *testing.T) {
		srv := newTestReleaseServer(t)
		// Put darwin/arm64 Mach-O inside a linux/amd64 tarball and sign it!
		wrongBin := minimalMachO("arm64")
		skillBytes := []byte("# skill\n")
		var items []tarItem
		for _, bin := range AllReleaseBinaries {
			items = append(items, tarItem{name: "bin/" + bin, body: wrongBin, mode: 0o755})
		}
		items = append(items, tarItem{name: SkillArchivePath, body: skillBytes, mode: 0o644})
		tarBytes := buildTarGz(t, items)
		srv.publishSignedRelease(t, priv, key.ID, "v0.2.0", "linux", "amd64", false, func(m *Manifest) {
			tAsset := m.Targets["linux/amd64"]
			for _, bin := range AllReleaseBinaries {
				tAsset.Binaries[bin] = FileDigest{SHA256: sha256Hex(wrongBin), Size: int64(len(wrongBin))}
			}
			m.Targets["linux/amd64"] = tAsset
			m.Skills[SkillArchivePath] = FileDigest{SHA256: sha256Hex(skillBytes), Size: int64(len(skillBytes))}
		}, tarBytes)
		b, s, w := makeStage(t)
		if _, err := newClient(srv, "linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", RequiredBinaries: AllReleaseBinaries, BinariesDir: b, SkillsDir: s, WorkDir: w,
		}); err == nil || !strings.Contains(err.Error(), "platform check failed") {
			t.Fatalf("expected ELF header mismatch refusal, got %v", err)
		}
	})

	t.Run("unsafe_archives_rejected", func(t *testing.T) {
		goodBin := fakeExecutableFor("linux", "amd64")
		skillBytes := []byte("# skill\n")
		baseItems := func() []tarItem {
			var items []tarItem
			for _, bin := range AllReleaseBinaries {
				items = append(items, tarItem{name: "bin/" + bin, body: goodBin, mode: 0o755})
			}
			items = append(items, tarItem{name: SkillArchivePath, body: skillBytes, mode: 0o644})
			return items
		}
		cases := []struct {
			name  string
			extra tarItem
		}{
			{"symlink", tarItem{name: "bin/evil", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"}},
			{"hardlink", tarItem{name: "bin/evil", typeflag: tar.TypeLink, linkname: "bin/wefty"}},
			{"traversal", tarItem{name: "../escape", body: []byte("x")}},
			{"absolute", tarItem{name: "/tmp/escape", body: []byte("x")}},
			{"unexpected_file", tarItem{name: "bin/unexpected", body: []byte("x")}},
			{"duplicate", tarItem{name: "bin/wefty", body: goodBin, mode: 0o755}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv := newTestReleaseServer(t)
				items := append(baseItems(), tc.extra)
				tarBytes := buildTarGz(t, items)
				srv.publishSignedRelease(t, priv, key.ID, "v0.2.0", "linux", "amd64", false, func(m *Manifest) {
					m.Skills[SkillArchivePath] = FileDigest{SHA256: sha256Hex(skillBytes), Size: int64(len(skillBytes))}
				}, tarBytes)
				b, s, w := makeStage(t)
				if _, err := newClient(srv, "linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
					Tag: "v0.2.0", RequiredBinaries: AllReleaseBinaries, BinariesDir: b, SkillsDir: s, WorkDir: w,
				}); err == nil {
					t.Fatalf("unsafe archive %s was not rejected", tc.name)
				}
			})
		}
	})

	t.Run("darwin_codesign_team_id_enforced", func(t *testing.T) {
		srv := newTestReleaseServer(t)
		srv.publishSignedRelease(t, priv, key.ID, "v0.2.0", "darwin", "arm64", false, func(m *Manifest) {
			tAsset := m.Targets["darwin/arm64"]
			tAsset.AppleNotarized = true
			tAsset.AppleTeamID = "TEAM123456"
			m.Targets["darwin/arm64"] = tAsset
		}, nil)

		// Wrong team ID fails closed.
		cBad := newClient(srv, "darwin", "arm64")
		cBad.CodesignRunner = func(_ context.Context, _ string, args ...string) ([]byte, error) {
			if args[0] == "--verify" {
				return nil, nil
			}
			return []byte("Authority=Developer ID Application: Evil\nTeamIdentifier=WRONG99999\n"), nil
		}
		b, s, w := makeStage(t)
		if _, err := cBad.DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", RequiredBinaries: AllReleaseBinaries, BinariesDir: b, SkillsDir: s, WorkDir: w,
		}); err == nil || !strings.Contains(err.Error(), "TeamIdentifier") {
			t.Fatalf("expected TeamIdentifier mismatch refusal, got %v", err)
		}

		// Matching team ID succeeds.
		cGood := newClient(srv, "darwin", "arm64")
		cGood.CodesignRunner = func(_ context.Context, _ string, args ...string) ([]byte, error) {
			if args[0] == "--verify" {
				return nil, nil
			}
			return []byte("Authority=Developer ID Application: Derek\nTeamIdentifier=TEAM123456\n"), nil
		}
		b2, s2, w2 := makeStage(t)
		if _, err := cGood.DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", RequiredBinaries: AllReleaseBinaries, BinariesDir: b2, SkillsDir: s2, WorkDir: w2,
		}); err != nil {
			t.Fatalf("expected matching TeamIdentifier to pass: %v", err)
		}
	})
}

func TestValidateURLProductionAllowlist(t *testing.T) {
	c := DefaultClient()
	for _, good := range []struct {
		u   string
		api bool
	}{
		{"https://api.github.com/repos/Derek-X-Wang/wefty/releases/latest", true},
		{"https://github.com/Derek-X-Wang/wefty/releases/download/v0.2.0/wefty-release-manifest.json", false},
		{"https://objects.githubusercontent.com/github-production-release-asset/123", false},
		{"https://release-assets.githubusercontent.com/github-production-release-asset/123", false},
	} {
		if err := c.ValidateURL(good.u, good.api); err != nil {
			t.Errorf("expected allowed URL %s (api=%v): %v", good.u, good.api, err)
		}
	}
	for _, bad := range []struct {
		u   string
		api bool
	}{
		{"http://github.com/Derek-X-Wang/wefty/releases/download/v0.2.0/a", false},
		{"https://evil.example/a", false},
		{"https://github.com/a", true},
		{"https://api.github.com/a", false},
		{"http://127.0.0.1:8080/a", false},
		{"https://user:pass@github.com/a", false},
	} {
		if err := c.ValidateURL(bad.u, bad.api); err == nil {
			t.Errorf("expected refused URL %s (api=%v)", bad.u, bad.api)
		}
	}
}

func TestCompareReleaseTags(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"v0.2.0", "v0.2.0", 0},
		{"v0.2.1", "v0.2.0", 1},
		{"v0.2.0-rc.1", "v0.2.0", -1},
		{"v0.2.0-alpha.1", "v0.2.0-beta.1", -1},
		{"v0.2.0-beta.2", "v0.2.0-rc.1", -1},
		{"v0.2.0-rc.2", "v0.2.0-rc.1", 1},
		{"v1.0.0", "v0.99.99", 1},
	}
	for _, tc := range cases {
		got, err := CompareReleaseTags(tc.a, tc.b, false)
		if err != nil {
			t.Fatalf("%s vs %s: %v", tc.a, tc.b, err)
		}
		if got != tc.want {
			t.Errorf("CompareReleaseTags(%s, %s) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
	for _, bad := range []string{"", "0.2.0", "v01.2.0", "v0.2", "v0.2.0-dev.1", "v0.2.0+meta", "main"} {
		if _, _, err := ParseReleaseTag(bad); err == nil {
			t.Errorf("ParseReleaseTag(%q) should fail", bad)
		}
	}
}

func gzipRawTar(t *testing.T, rawTar []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	if _, err := gz.Write(rawTar); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func buildRawTarBytes(t *testing.T, entries []tarItem) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, e := range entries {
		tf := e.typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		hdr := &tar.Header{
			Name:     e.name,
			Typeflag: tf,
			Linkname: e.linkname,
			Mode:     0o755,
			Size:     int64(len(e.body)),
		}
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
	return buf.Bytes()
}

func readAllBoundedTarGz(r *bytes.Reader, limits ArchiveLimits) error {
	btg, err := OpenBoundedTarGz(r, limits)
	if err != nil {
		return err
	}
	defer btg.Close()
	for {
		_, err := btg.Tar.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if _, err := io.Copy(io.Discard, btg.Tar); err != nil {
			return err
		}
	}
	return btg.VerifyEndOfStream()
}

func TestBoundedTarGzDecompressedLimitsAndTrailers(t *testing.T) {
	rawTar := buildRawTarBytes(t, []tarItem{
		{name: "bin/wefty", body: []byte("hello-wefty")},
	})
	gzArchive := gzipRawTar(t, rawTar)
	exactDecomp := int64(len(rawTar))
	exactComp := int64(len(gzArchive))

	t.Run("decompressed_exact_cap_at_limit_passes", func(t *testing.T) {
		if err := readAllBoundedTarGz(bytes.NewReader(gzArchive), ArchiveLimits{
			MaxCompressedBytes:   exactComp,
			MaxDecompressedBytes: exactDecomp,
			MaxEntryBytes:        exactDecomp,
		}); err != nil {
			t.Fatalf("expected exact cap-at-limit (comp=%d, decomp=%d) to pass, got %v", exactComp, exactDecomp, err)
		}
	})

	t.Run("decompressed_over_limit_by_one_byte_fails", func(t *testing.T) {
		err := readAllBoundedTarGz(bytes.NewReader(gzArchive), ArchiveLimits{
			MaxCompressedBytes:   exactComp + 1024,
			MaxDecompressedBytes: exactDecomp - 1,
			MaxEntryBytes:        exactDecomp,
		})
		if err == nil || !strings.Contains(err.Error(), "decompressed archive stream exceeded limit") {
			t.Fatalf("expected decompressed stream limit error, got %v", err)
		}
	})

	t.Run("compressed_over_limit_by_one_byte_fails", func(t *testing.T) {
		err := readAllBoundedTarGz(bytes.NewReader(gzArchive), ArchiveLimits{
			MaxCompressedBytes:   exactComp - 1,
			MaxDecompressedBytes: exactDecomp + 1024,
			MaxEntryBytes:        exactDecomp,
		})
		if err == nil || !strings.Contains(err.Error(), "compressed archive stream exceeded limit") {
			t.Fatalf("expected compressed stream limit error, got %v", err)
		}
	})

	t.Run("pax_metadata_bomb_blocked_before_tar_parses_entry", func(t *testing.T) {
		var tarBuf bytes.Buffer
		tw := tar.NewWriter(&tarBuf)
		// Oversized PAX extended header metadata (> 8 KiB) before a tiny file.
		hdr := &tar.Header{
			Name:       "bin/wefty",
			Typeflag:   tar.TypeReg,
			Mode:       0o755,
			Size:       4,
			Format:     tar.FormatPAX,
			PAXRecords: map[string]string{"WEFTY.pad": strings.Repeat("x", 16*1024)},
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte("tiny")); err != nil {
			t.Fatal(err)
		}
		if err := tw.Close(); err != nil {
			t.Fatal(err)
		}
		paxGz := gzipRawTar(t, tarBuf.Bytes())

		btg, err := OpenBoundedTarGz(bytes.NewReader(paxGz), ArchiveLimits{
			MaxCompressedBytes:   1 << 20,
			MaxDecompressedBytes: 4096, // smaller than PAX metadata alone
			MaxEntryBytes:        4096,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer btg.Close()
		_, err = btg.Tar.Next()
		if err == nil || !strings.Contains(err.Error(), "decompressed archive stream exceeded limit") {
			t.Fatalf("expected PAX metadata to hit decompressed stream cap inside tar.Next, got %v", err)
		}
	})

	t.Run("trailing_zero_padding_over_decompressed_cap_fails", func(t *testing.T) {
		padded := append(append([]byte(nil), rawTar...), make([]byte, 8192)...)
		paddedGz := gzipRawTar(t, padded)
		err := readAllBoundedTarGz(bytes.NewReader(paddedGz), ArchiveLimits{
			MaxCompressedBytes:   1 << 20,
			MaxDecompressedBytes: exactDecomp + 512,
			MaxEntryBytes:        exactDecomp + 512,
		})
		if err == nil || !strings.Contains(err.Error(), "decompressed archive stream exceeded limit") {
			t.Fatalf("expected trailing zero padding bomb to exceed decompressed limit, got %v", err)
		}
	})

	t.Run("nonzero_trailing_data_after_tar_eof_fails", func(t *testing.T) {
		smuggled := append(append([]byte(nil), rawTar...), []byte("SMUGGLED")...)
		smuggledGz := gzipRawTar(t, smuggled)
		err := readAllBoundedTarGz(bytes.NewReader(smuggledGz), ArchiveLimits{
			MaxCompressedBytes:   1 << 20,
			MaxDecompressedBytes: int64(len(smuggled)) + 1024,
			MaxEntryBytes:        int64(len(smuggled)),
		})
		if err == nil || !strings.Contains(err.Error(), "non-zero trailing data") {
			t.Fatalf("expected non-zero trailing data rejection, got %v", err)
		}
	})

	t.Run("concatenated_second_gzip_member_fails", func(t *testing.T) {
		secondGz := gzipRawTar(t, []byte("second-member"))
		multi := append(append([]byte(nil), gzArchive...), secondGz...)
		err := readAllBoundedTarGz(bytes.NewReader(multi), ArchiveLimits{
			MaxCompressedBytes:   1 << 20,
			MaxDecompressedBytes: 1 << 20,
			MaxEntryBytes:        1 << 20,
		})
		if err == nil || !strings.Contains(err.Error(), "trailing compressed data or concatenated gzip") {
			t.Fatalf("expected concatenated gzip member rejection, got %v", err)
		}
	})

	t.Run("corrupt_gzip_trailer_checksum_fails", func(t *testing.T) {
		corrupt := append([]byte(nil), gzArchive...)
		corrupt[len(corrupt)-5] ^= 0xff // flip byte in gzip CRC32 trailer
		err := readAllBoundedTarGz(bytes.NewReader(corrupt), ArchiveLimits{
			MaxCompressedBytes:   1 << 20,
			MaxDecompressedBytes: 1 << 20,
			MaxEntryBytes:        1 << 20,
		})
		if err == nil {
			t.Fatal("expected corrupt gzip CRC32 trailer to fail during end-of-stream verification")
		}
	})

	t.Run("client_download_and_stage_enforces_decompressed_stream_limit", func(t *testing.T) {
		priv, key := generateTestKeypair(t, "k1", KeyActive, KeyRoleRelease)
		execBytes := minimalELF("amd64")
		raw := buildRawTarBytes(t, []tarItem{
			{name: "bin/wefty", body: execBytes},
			{name: "bin/wefty-l1", body: execBytes},
			{name: "bin/wefty-l3", body: execBytes},
			{name: "bin/wefty-agent", body: execBytes},
			{name: SkillArchivePath, body: []byte("# skill\n")},
		})
		archGz := gzipRawTar(t, raw)
		archSum := sha256Hex(archGz)
		binSum := sha256Hex(execBytes)
		skillSum := sha256Hex([]byte("# skill\n"))

		var srv *httptest.Server
		var assets map[string][]byte
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b, ok := assets[r.URL.Path]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write(b)
		}))
		defer srv.Close()

		m := Manifest{
			SchemaVersion: 1,
			Repo:          DefaultRepo,
			Tag:           "v0.2.0",
			Version:       "v0.2.0",
			Commit:        strings.Repeat("a", 40),
			Channel:       "stable",
			PublishedAt:   "2026-12-14T00:00:00Z",
			GoVersion:     "1.27.4",
			KeyID:         key.ID,
			Skills:        map[string]FileDigest{SkillArchivePath: {SHA256: skillSum, Size: int64(len("# skill\n"))}},
			Targets: map[string]TargetAsset{
				"linux/amd64": {
					Archive: ArchiveName("v0.2.0", "linux", "amd64"),
					URL:     FixedTagAssetURL(srv.URL+"/download", "v0.2.0", ArchiveName("v0.2.0", "linux", "amd64")),
					SHA256:  archSum,
					Size:    int64(len(archGz)),
					Binaries: map[string]FileDigest{
						"wefty":       {SHA256: binSum, Size: int64(len(execBytes))},
						"wefty-l1":    {SHA256: binSum, Size: int64(len(execBytes))},
						"wefty-l3":    {SHA256: binSum, Size: int64(len(execBytes))},
						"wefty-agent": {SHA256: binSum, Size: int64(len(execBytes))},
					},
				},
			},
		}
		rawM, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		sig, err := SignSSHSig(priv, rawM)
		if err != nil {
			t.Fatal(err)
		}
		assets = map[string][]byte{
			"/download/v0.2.0/" + ManifestFilename:                        rawM,
			"/download/v0.2.0/" + ManifestSignatureFilename:               sig,
			"/download/v0.2.0/" + ArchiveName("v0.2.0", "linux", "amd64"): archGz,
		}

		makeStageDirs := func() (string, string, string) {
			base := t.TempDir()
			b, s, w := filepath.Join(base, "bins"), filepath.Join(base, "skills"), filepath.Join(base, "work")
			for _, d := range []string{b, s, w} {
				if err := os.MkdirAll(d, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			return b, s, w
		}

		// Exact cap-at-limit succeeds.
		cAt := &Client{
			Repo:              DefaultRepo,
			DownloadBaseURL:   srv.URL + "/download",
			Keys:              []TrustedKey{key},
			GOOS:              "linux",
			GOARCH:            "amd64",
			AllowLoopbackHTTP: true,
			ArchiveLimits: ArchiveLimits{
				MaxCompressedBytes:   int64(len(archGz)),
				MaxDecompressedBytes: int64(len(raw)),
				MaxEntryBytes:        int64(len(raw)),
			},
		}
		b1, s1, w1 := makeStageDirs()
		if _, err := cAt.DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", RequiredBinaries: AllReleaseBinaries, BinariesDir: b1, SkillsDir: s1, WorkDir: w1,
		}); err != nil {
			t.Fatalf("expected DownloadAndStage at exact decompressed cap (%d) to succeed, got %v", len(raw), err)
		}

		// Over-limit by 1 byte fails.
		cOver := *cAt
		cOver.ArchiveLimits.MaxDecompressedBytes = int64(len(raw)) - 1
		b2, s2, w2 := makeStageDirs()
		if _, err := cOver.DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", RequiredBinaries: AllReleaseBinaries, BinariesDir: b2, SkillsDir: s2, WorkDir: w2,
		}); err == nil || !strings.Contains(err.Error(), "decompressed archive stream exceeded limit") {
			t.Fatalf("expected DownloadAndStage over decompressed cap to fail, got %v", err)
		}
	})
}

func TestValidateManifestMetadataRejectsEmptyTargetsAndInvalidIdentity(t *testing.T) {
	base := Manifest{
		SchemaVersion: ManifestSchemaVersion,
		Repo:          DefaultRepo,
		Tag:           "v0.2.0",
		Version:       "v0.2.0",
		Commit:        strings.Repeat("a", 40),
		Channel:       "stable",
		KeyID:         "k1",
		Skills: map[string]FileDigest{
			SkillArchivePath: {SHA256: strings.Repeat("b", 64), Size: 10},
		},
		Targets: map[string]TargetAsset{
			"linux/amd64": {
				Archive: ArchiveName("v0.2.0", "linux", "amd64"),
				URL:     FixedTagAssetURL(DefaultDownloadBaseURL, "v0.2.0", ArchiveName("v0.2.0", "linux", "amd64")),
				SHA256:  strings.Repeat("c", 64),
				Size:    100,
				Binaries: map[string]FileDigest{
					"wefty":       {SHA256: strings.Repeat("d", 64), Size: 10},
					"wefty-l1":    {SHA256: strings.Repeat("d", 64), Size: 10},
					"wefty-l3":    {SHA256: strings.Repeat("d", 64), Size: 10},
					"wefty-agent": {SHA256: strings.Repeat("d", 64), Size: 10},
				},
			},
		},
	}
	opts := ManifestValidationOptions{
		ExpectedRepo:    DefaultRepo,
		ExpectedTag:     "v0.2.0",
		DownloadBaseURL: DefaultDownloadBaseURL,
	}
	if err := ValidateAllManifestTargets(base, opts); err != nil {
		t.Fatalf("expected valid base manifest to pass: %v", err)
	}

	t.Run("empty_targets_rejected", func(t *testing.T) {
		m := base
		m.Targets = map[string]TargetAsset{}
		if err := ValidateManifestMetadata(m, opts); err == nil || !strings.Contains(err.Error(), "at least one target") {
			t.Fatalf("expected empty targets error from ValidateManifestMetadata, got %v", err)
		}
		if err := ValidateAllManifestTargets(m, opts); err == nil || !strings.Contains(err.Error(), "at least one target") {
			t.Fatalf("expected empty targets error from ValidateAllManifestTargets, got %v", err)
		}
	})

	t.Run("bad_schema_with_empty_targets_rejected", func(t *testing.T) {
		m := base
		m.SchemaVersion = 2
		m.Targets = nil
		if err := ValidateAllManifestTargets(m, opts); err == nil || !strings.Contains(err.Error(), "schema_version") {
			t.Fatalf("expected schema_version error, got %v", err)
		}
	})

	t.Run("test_only_without_allow_flag_rejected_even_with_empty_targets", func(t *testing.T) {
		m := base
		m.TestOnly = true
		m.Targets = nil
		if err := ValidateAllManifestTargets(m, opts); err == nil || !strings.Contains(err.Error(), "test_only") {
			t.Fatalf("expected test_only rejection, got %v", err)
		}
	})

	t.Run("unsupported_target_key_rejected", func(t *testing.T) {
		m := base
		m.Targets = map[string]TargetAsset{"freebsd/amd64": base.Targets["linux/amd64"]}
		if err := ValidateAllManifestTargets(m, opts); err == nil || !strings.Contains(err.Error(), "unsupported target") {
			t.Fatalf("expected unsupported target rejection, got %v", err)
		}
	})
}
