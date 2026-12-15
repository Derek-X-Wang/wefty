package releaseverify

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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

func minimalMachO(arch string) []byte {
	var buf bytes.Buffer
	_ = binary.Write(&buf, binary.LittleEndian, uint32(0xfeedfacf))
	cpu := uint32(0x01000007) // amd64
	if arch == "arm64" {
		cpu = 0x0100000c
	}
	_ = binary.Write(&buf, binary.LittleEndian, cpu)
	_ = binary.Write(&buf, binary.LittleEndian, uint32(0))
	_ = binary.Write(&buf, binary.LittleEndian, uint32(2)) // MH_EXECUTE
	_ = binary.Write(&buf, binary.LittleEndian, uint32(0))
	_ = binary.Write(&buf, binary.LittleEndian, uint32(0))
	_ = binary.Write(&buf, binary.LittleEndian, uint32(0))
	_ = binary.Write(&buf, binary.LittleEndian, uint32(0))
	return buf.Bytes()
}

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
	name       string
	body       []byte
	typeflag   byte
	linkname   string
	mode       int64
	paxRecords map[string]string
}

func buildRawTarBytes(t *testing.T, items []tarItem) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, it := range items {
		tf := it.typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		mode := it.mode
		if mode == 0 {
			mode = 0o755
		}
		hdr := &tar.Header{
			Name:       it.name,
			Typeflag:   tf,
			Linkname:   it.linkname,
			Mode:       mode,
			Size:       int64(len(it.body)),
			ModTime:    time.Unix(0, 0).UTC(),
			PAXRecords: it.paxRecords,
		}
		if len(it.paxRecords) > 0 {
			hdr.Format = tar.FormatPAX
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
	return buf.Bytes()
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

func standardArchiveItems(goos, goarch string) []tarItem {
	execBytes := fakeExecutableFor(goos, goarch)
	return []tarItem{
		{name: "bin/wefty", body: execBytes},
		{name: "bin/wefty-l1", body: execBytes},
		{name: "bin/wefty-l3", body: execBytes},
		{name: "bin/wefty-agent", body: execBytes},
		{name: SkillArchivePath, body: []byte("# wefty skill\n"), mode: 0o644},
		{name: "LICENSE", body: []byte("MIT\n"), mode: 0o644},
		{name: "README.md", body: []byte("# wefty\n"), mode: 0o644},
	}
}

func TestSSHSigInteropWithRealSSHKeygen(t *testing.T) {
	sshKeygen, err := exec.LookPath("ssh-keygen")
	if err != nil {
		t.Skip("ssh-keygen not installed")
	}
	tmp := t.TempDir()
	keyPath := filepath.Join(tmp, "id_ed25519")
	cmd := exec.Command(sshKeygen, "-q", "-t", "ed25519", "-N", "", "-f", keyPath)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("ssh-keygen failed: %v: %s", err, out)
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
	edPriv := *rawPriv.(*ed25519.PrivateKey)

	key := TrustedKey{
		ID:        "wefty-test-2026",
		PublicKey: strings.TrimSpace(string(pubBytes)),
		Status:    KeyActive,
		Role:      KeyRoleRelease,
	}
	allowedLine, err := AllowedSignersLine(key)
	if err != nil {
		t.Fatal(err)
	}
	allowedPath := filepath.Join(tmp, "allowed_signers")
	if err := os.WriteFile(allowedPath, []byte(allowedLine+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	payload := []byte(`{"schema_version":1,"tag":"v0.2.0"}` + "\n")
	payloadPath := filepath.Join(tmp, "manifest.json")
	if err := os.WriteFile(payloadPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}

	// Direction 1: Go signs -> ssh-keygen -Y verify verifies.
	goSig, err := SignSSHSig(edPriv, payload)
	if err != nil {
		t.Fatalf("SignSSHSig failed: %v", err)
	}
	goSigPath := filepath.Join(tmp, "manifest.json.sig")
	if err := os.WriteFile(goSigPath, goSig, 0o600); err != nil {
		t.Fatal(err)
	}
	verifyCmd := exec.Command(sshKeygen, "-Y", "verify", "-f", allowedPath, "-I", key.ID, "-n", SSHSigNamespace, "-s", goSigPath)
	verifyCmd.Stdin = bytes.NewReader(payload)
	if out, err := verifyCmd.CombinedOutput(); err != nil {
		t.Fatalf("ssh-keygen -Y verify failed on Go signature: %v: %s", err, out)
	}

	// Direction 2: ssh-keygen -Y sign signs -> Go VerifySSHSig verifies.
	signCmd := exec.Command(sshKeygen, "-Y", "sign", "-f", keyPath, "-n", SSHSigNamespace, payloadPath)
	if out, err := signCmd.CombinedOutput(); err != nil {
		t.Fatalf("ssh-keygen -Y sign failed: %v: %s", err, out)
	}
	cliSig, err := os.ReadFile(payloadPath + ".sig")
	if err != nil {
		t.Fatal(err)
	}
	res, err := VerifySSHSig(payload, cliSig, []TrustedKey{key}, key.ID, time.Now())
	if err != nil {
		t.Fatalf("VerifySSHSig failed on ssh-keygen signature: %v", err)
	}
	if res.Key.ID != key.ID {
		t.Fatalf("verified key id = %q, want %q", res.Key.ID, key.ID)
	}
}

func TestVerifySSHSigKeyRotationRecoveryAndErrorCategories(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	privActive, keyActive := generateTestKeypair(t, "release-2026", KeyActive, KeyRoleRelease)
	privRetiring, keyRetiring := generateTestKeypair(t, "release-2025", KeyRetiring, KeyRoleRelease)
	privRecovery, keyRecovery := generateTestKeypair(t, "recovery-2026", KeyActive, KeyRoleRecovery)
	privUntrusted, _ := generateTestKeypair(t, "rogue", KeyActive, KeyRoleRelease)

	payload := []byte("canonical-manifest-bytes\n")

	// Empty keyset fails closed with ErrNoTrustedKeys.
	sigActive, err := SignSSHSig(privActive, payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifySSHSig(payload, sigActive, nil, keyActive.ID, now); !errors.Is(err, ErrNoTrustedKeys) {
		t.Fatalf("expected ErrNoTrustedKeys, got %v", err)
	}

	keys := []TrustedKey{keyActive, keyRetiring, keyRecovery}

	// Retiring key verifies with deprecation notice.
	sigRetiring, err := SignSSHSig(privRetiring, payload)
	if err != nil {
		t.Fatal(err)
	}
	res, err := VerifySSHSig(payload, sigRetiring, keys, keyRetiring.ID, now)
	if err != nil {
		t.Fatalf("retiring key should verify: %v", err)
	}
	if res.RetiringNotice == "" {
		t.Fatalf("expected retiring notice for retiring key")
	}

	// Recovery key verifies.
	sigRecovery, err := SignSSHSig(privRecovery, payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifySSHSig(payload, sigRecovery, keys, keyRecovery.ID, now); err != nil {
		t.Fatalf("recovery key should verify: %v", err)
	}

	// Tampered payload fails with ErrSignatureInvalid.
	if _, err := VerifySSHSig([]byte("tampered\n"), sigActive, keys, keyActive.ID, now); !errors.Is(err, ErrSignatureInvalid) {
		t.Fatalf("expected ErrSignatureInvalid on tampered payload, got %v", err)
	}

	// Untrusted signer fails with ErrSignatureInvalid.
	sigRogue, err := SignSSHSig(privUntrusted, payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifySSHSig(payload, sigRogue, keys, keyActive.ID, now); !errors.Is(err, ErrSignatureInvalid) {
		t.Fatalf("expected ErrSignatureInvalid on untrusted key, got %v", err)
	}

	// Wrong namespace fails with ErrSignatureInvalid.
	signer, _ := ssh.NewSignerFromKey(privActive)
	wrongSigned := buildSSHSigSignedData("wrong-namespace", payload)
	wrongInner, _ := signer.Sign(rand.Reader, wrongSigned)
	wrongBody := ssh.Marshal(sshSigWire{
		Version:       sshSigVersion,
		PublicKey:     signer.PublicKey().Marshal(),
		Namespace:     "wrong-namespace",
		HashAlgorithm: sshSigHashAlgo,
		Signature:     ssh.Marshal(wrongInner),
	})
	wrongArmored := pem.EncodeToMemory(&pem.Block{Type: sshSigPEMType, Bytes: append([]byte(sshSigMagic), wrongBody...)})
	if _, err := VerifySSHSig(payload, wrongArmored, keys, keyActive.ID, now); !errors.Is(err, ErrSignatureInvalid) {
		t.Fatalf("expected ErrSignatureInvalid on wrong namespace, got %v", err)
	}

	// Expired key fails with ErrSignatureInvalid.
	expiredKey := keyActive
	expiredKey.NotAfter = now.Add(-time.Hour)
	if _, err := VerifySSHSig(payload, sigActive, []TrustedKey{expiredKey}, expiredKey.ID, now); !errors.Is(err, ErrSignatureInvalid) {
		t.Fatalf("expected ErrSignatureInvalid on expired key, got %v", err)
	}

	// Malformed OpenSSH allowed_signers principals are rejected by Validate and AllowedSignersLine.
	for _, badID := range []string{"", "bad key", "bad\nkey", "a,b", "*", "wefty-*", `bad"quote`, "#comment", "-leading-dash"} {
		badKey := keyActive
		badKey.ID = badID
		if _, err := badKey.Validate(); !errors.Is(err, ErrSignatureInvalid) {
			t.Errorf("TrustedKey.Validate(%q): want ErrSignatureInvalid, got %v", badID, err)
		}
		if _, err := AllowedSignersLine(badKey); !errors.Is(err, ErrSignatureInvalid) {
			t.Errorf("AllowedSignersLine(%q): want ErrSignatureInvalid, got %v", badID, err)
		}
	}
}

func TestCompareReleaseTagsAndManifestValidationErrorCategories(t *testing.T) {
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
		if _, _, err := ParseReleaseTag(bad); !errors.Is(err, ErrManifestInvalid) {
			t.Errorf("ParseReleaseTag(%q) want ErrManifestInvalid, got %v", bad, err)
		}
	}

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

	for _, tc := range []struct {
		name    string
		mutate  func(m *Manifest)
		wantErr error
	}{
		{"empty_targets", func(m *Manifest) { m.Targets = map[string]TargetAsset{} }, ErrManifestInvalid},
		{"bad_schema_even_with_empty_targets", func(m *Manifest) { m.SchemaVersion = 2; m.Targets = nil }, ErrManifestInvalid},
		{"test_only_disallowed_even_with_empty_targets", func(m *Manifest) { m.TestOnly = true; m.Targets = nil }, ErrManifestInvalid},
		{"wrong_repo", func(m *Manifest) { m.Repo = "evil/wefty" }, ErrManifestInvalid},
		{"wrong_tag", func(m *Manifest) { m.Tag = "v0.2.1"; m.Version = "v0.2.1" }, ErrManifestInvalid},
		{"invalid_key_id_principal", func(m *Manifest) { m.KeyID = "bad key\n*" }, ErrManifestInvalid},
		{"windows_target", func(m *Manifest) { m.Targets["windows/amd64"] = base.Targets["linux/amd64"] }, ErrUnsupportedPlatform},
		{"unknown_platform", func(m *Manifest) { m.Targets = map[string]TargetAsset{"freebsd/amd64": base.Targets["linux/amd64"]} }, ErrUnsupportedPlatform},
		{"oversized_archive_declared", func(m *Manifest) {
			t := m.Targets["linux/amd64"]
			t.Size = MaxCompressedArchiveBytes + 1
			m.Targets = map[string]TargetAsset{"linux/amd64": t}
		}, ErrCompressedLimitExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := base
			m.Targets = map[string]TargetAsset{}
			for k, v := range base.Targets {
				m.Targets[k] = v
			}
			tc.mutate(&m)
			if err := ValidateAllManifestTargets(m, opts); !errors.Is(err, tc.wantErr) {
				t.Fatalf("got %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestSharedStreamingWalkerBoundsTrailersAndErrorCategories(t *testing.T) {
	rawTar := buildRawTarBytes(t, standardArchiveItems("linux", "amd64"))
	gzArchive := gzipRawTar(t, rawTar)
	exactComp := int64(len(gzArchive))
	exactDecomp := int64(len(rawTar))
	maxEntry := int64(len(minimalELF("amd64")))

	t.Run("exact_caps_pass_and_verify_both_roles", func(t *testing.T) {
		insp, err := InspectArchiveReader(bytes.NewReader(gzArchive), "linux", "amd64", ArchiveLimits{
			MaxCompressedBytes:   exactComp,
			MaxDecompressedBytes: exactDecomp,
			MaxEntryBytes:        maxEntry,
		})
		if err != nil {
			t.Fatalf("expected exact caps (comp=%d, decomp=%d, entry=%d) to pass, got %v", exactComp, exactDecomp, maxEntry, err)
		}
		if insp.ArchiveDigest.Size != exactComp || insp.ArchiveDigest.SHA256 != sha256Hex(gzArchive) {
			t.Fatalf("archive digest mismatch: %+v", insp.ArchiveDigest)
		}
		if !slices.Equal(insp.RolesVerified, []string{"control-plane", "join"}) {
			t.Fatalf("roles verified = %v, want [control-plane join]", insp.RolesVerified)
		}
	})

	t.Run("compressed_over_limit_by_one_byte", func(t *testing.T) {
		_, err := InspectArchiveReader(bytes.NewReader(gzArchive), "linux", "amd64", ArchiveLimits{
			MaxCompressedBytes:   exactComp - 1,
			MaxDecompressedBytes: exactDecomp + 1024,
			MaxEntryBytes:        exactDecomp,
		})
		if !errors.Is(err, ErrCompressedLimitExceeded) {
			t.Fatalf("want ErrCompressedLimitExceeded, got %v", err)
		}
	})

	t.Run("decompressed_over_limit_by_one_byte", func(t *testing.T) {
		_, err := InspectArchiveReader(bytes.NewReader(gzArchive), "linux", "amd64", ArchiveLimits{
			MaxCompressedBytes:   exactComp + 1024,
			MaxDecompressedBytes: exactDecomp - 1,
			MaxEntryBytes:        exactDecomp,
		})
		if !errors.Is(err, ErrDecompressedLimitExceeded) {
			t.Fatalf("want ErrDecompressedLimitExceeded, got %v", err)
		}
	})

	t.Run("entry_over_limit_by_one_byte", func(t *testing.T) {
		_, err := InspectArchiveReader(bytes.NewReader(gzArchive), "linux", "amd64", ArchiveLimits{
			MaxCompressedBytes:   exactComp + 1024,
			MaxDecompressedBytes: exactDecomp + 1024,
			MaxEntryBytes:        maxEntry - 1,
		})
		if !errors.Is(err, ErrEntryLimitExceeded) {
			t.Fatalf("want ErrEntryLimitExceeded, got %v", err)
		}
	})

	t.Run("pax_metadata_bomb_blocked_before_tar_parses_entry", func(t *testing.T) {
		paxTar := buildRawTarBytes(t, []tarItem{{
			name:       "bin/wefty",
			body:       minimalELF("amd64"),
			paxRecords: map[string]string{"WEFTY.pad": strings.Repeat("x", 16*1024)},
		}})
		paxGz := gzipRawTar(t, paxTar)
		_, err := InspectArchiveReader(bytes.NewReader(paxGz), "linux", "amd64", ArchiveLimits{
			MaxCompressedBytes:   1 << 20,
			MaxDecompressedBytes: 4096,
			MaxEntryBytes:        4096,
		})
		if !errors.Is(err, ErrDecompressedLimitExceeded) {
			t.Fatalf("want ErrDecompressedLimitExceeded on PAX metadata bomb, got %v", err)
		}
	})

	t.Run("trailing_zero_padding_over_decompressed_cap", func(t *testing.T) {
		padded := append(append([]byte(nil), rawTar...), make([]byte, 8192)...)
		paddedGz := gzipRawTar(t, padded)
		_, err := InspectArchiveReader(bytes.NewReader(paddedGz), "linux", "amd64", ArchiveLimits{
			MaxCompressedBytes:   1 << 20,
			MaxDecompressedBytes: exactDecomp + 512,
			MaxEntryBytes:        exactDecomp,
		})
		if !errors.Is(err, ErrDecompressedLimitExceeded) {
			t.Fatalf("want ErrDecompressedLimitExceeded on trailing zeros, got %v", err)
		}
	})

	t.Run("nonzero_trailing_data_after_tar_eof", func(t *testing.T) {
		smuggled := append(append([]byte(nil), rawTar...), []byte("SMUGGLED")...)
		smuggledGz := gzipRawTar(t, smuggled)
		_, err := InspectArchiveReader(bytes.NewReader(smuggledGz), "linux", "amd64", DefaultArchiveLimits())
		if !errors.Is(err, ErrArchiveTrailerInvalid) {
			t.Fatalf("want ErrArchiveTrailerInvalid on non-zero trailing data, got %v", err)
		}
	})

	t.Run("concatenated_second_gzip_member", func(t *testing.T) {
		multi := append(append([]byte(nil), gzArchive...), gzipRawTar(t, []byte("second"))...)
		_, err := InspectArchiveReader(bytes.NewReader(multi), "linux", "amd64", DefaultArchiveLimits())
		if !errors.Is(err, ErrArchiveTrailerInvalid) {
			t.Fatalf("want ErrArchiveTrailerInvalid on concatenated gzip, got %v", err)
		}
	})

	t.Run("corrupt_gzip_crc32_trailer", func(t *testing.T) {
		corrupt := append([]byte(nil), gzArchive...)
		corrupt[len(corrupt)-5] ^= 0xff
		_, err := InspectArchiveReader(bytes.NewReader(corrupt), "linux", "amd64", DefaultArchiveLimits())
		if !errors.Is(err, ErrArchiveTrailerInvalid) {
			t.Fatalf("want ErrArchiveTrailerInvalid on corrupt gzip CRC, got %v", err)
		}
	})

	t.Run("unsafe_entries_and_header_mismatch_categories", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			items   []tarItem
			wantErr error
		}{
			{"symlink", append(standardArchiveItems("linux", "amd64"), tarItem{name: "bin/link", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"}), ErrUnsafeArchiveEntryType},
			{"hardlink", append(standardArchiveItems("linux", "amd64"), tarItem{name: "bin/hlink", typeflag: tar.TypeLink, linkname: "bin/wefty"}), ErrUnsafeArchiveEntryType},
			{"traversal", append(standardArchiveItems("linux", "amd64"), tarItem{name: "../evil", body: []byte("x")}), ErrUnsafeArchivePath},
			{"absolute", append(standardArchiveItems("linux", "amd64"), tarItem{name: "/etc/evil", body: []byte("x")}), ErrUnsafeArchivePath},
			{"unexpected_file", append(standardArchiveItems("linux", "amd64"), tarItem{name: "bin/extra", body: []byte("x")}), ErrUnexpectedArchiveEntry},
			{"duplicate_entry", append(standardArchiveItems("linux", "amd64"), tarItem{name: "bin/wefty", body: minimalELF("amd64")}), ErrDuplicateArchiveEntry},
			{"mislabeled_macho_in_linux", []tarItem{
				{name: "bin/wefty", body: minimalMachO("arm64")},
				{name: "bin/wefty-l1", body: minimalELF("amd64")},
				{name: "bin/wefty-l3", body: minimalELF("amd64")},
				{name: "bin/wefty-agent", body: minimalELF("amd64")},
				{name: SkillArchivePath, body: []byte("# skill\n")},
			}, ErrInvalidExecutableHeader},
			{"missing_binary", []tarItem{
				{name: "bin/wefty", body: minimalELF("amd64")},
				{name: "bin/wefty-l1", body: minimalELF("amd64")},
				{name: "bin/wefty-agent", body: minimalELF("amd64")},
				{name: SkillArchivePath, body: []byte("# skill\n")},
			}, ErrMissingArchiveEntry},
		} {
			t.Run(tc.name, func(t *testing.T) {
				gz := gzipRawTar(t, buildRawTarBytes(t, tc.items))
				_, err := InspectArchiveReader(bytes.NewReader(gz), "linux", "amd64", DefaultArchiveLimits())
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("got %v, want %v", err, tc.wantErr)
				}
			})
		}
	})

	t.Run("non_regular_file_rejected", func(t *testing.T) {
		dir := t.TempDir()
		if _, err := InspectArchiveFile(dir, "linux", "amd64", DefaultArchiveLimits(), nil); !errors.Is(err, ErrNotRegularFile) {
			t.Fatalf("want ErrNotRegularFile, got %v", err)
		}
	})
}

func TestVerifyOfflineReleaseDirHappyAndErrorCategories(t *testing.T) {
	priv, key := generateTestKeypair(t, "k1", KeyActive, KeyRoleRelease)
	dir := t.TempDir()
	tag := "v0.2.0"

	rawTar := buildRawTarBytes(t, standardArchiveItems("linux", "amd64"))
	archBytes := gzipRawTar(t, rawTar)
	archName := ArchiveName(tag, "linux", "amd64")
	if err := os.WriteFile(filepath.Join(dir, archName), archBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	elf := minimalELF("amd64")
	elfDig := FileDigest{SHA256: sha256Hex(elf), Size: int64(len(elf))}
	skillBytes := []byte("# wefty skill\n")
	skillDig := FileDigest{SHA256: sha256Hex(skillBytes), Size: int64(len(skillBytes))}

	m := Manifest{
		SchemaVersion: ManifestSchemaVersion,
		Repo:          DefaultRepo,
		Tag:           tag,
		Version:       tag,
		Commit:        strings.Repeat("a", 40),
		Channel:       "stable",
		PublishedAt:   "2026-12-14T00:00:00Z",
		GoVersion:     "1.27.4",
		KeyID:         key.ID,
		Skills:        map[string]FileDigest{SkillArchivePath: skillDig},
		Targets: map[string]TargetAsset{
			"linux/amd64": {
				Archive: archName,
				URL:     FixedTagAssetURL(DefaultDownloadBaseURL, tag, archName),
				SHA256:  sha256Hex(archBytes),
				Size:    int64(len(archBytes)),
				Binaries: map[string]FileDigest{
					"wefty":       elfDig,
					"wefty-l1":    elfDig,
					"wefty-l3":    elfDig,
					"wefty-agent": elfDig,
				},
			},
		},
	}
	rawM, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	rawM = append(rawM, '\n')
	sig, err := SignSSHSig(priv, rawM)
	if err != nil {
		t.Fatal(err)
	}
	sums := sha256Hex(rawM) + "  " + ManifestFilename + "\n" + sha256Hex(archBytes) + "  " + archName + "\n"
	if err := os.WriteFile(filepath.Join(dir, ManifestFilename), rawM, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ManifestSignatureFilename), sig, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, SHA256SumsFilename), []byte(sums), 0o644); err != nil {
		t.Fatal(err)
	}

	opts := OfflineVerifyOptions{
		Dir:                   dir,
		ExpectedRepo:          DefaultRepo,
		ExpectedTag:           tag,
		TrustedKeys:           []TrustedKey{key},
		ExpectedKeyID:         key.ID,
		VerifySHA256Sums:      true,
		RequireExactInventory: true,
	}
	res, err := VerifyOfflineReleaseDir(opts)
	if err != nil {
		t.Fatalf("expected valid offline dir to pass: %v", err)
	}
	if !res.SumsVerified || !slices.Equal(res.RolesVerified, []string{"control-plane", "join"}) {
		t.Fatalf("unexpected verify result: sums=%v roles=%v", res.SumsVerified, res.RolesVerified)
	}

	// Extra unverified file (e.g. stray sidecar or empty unsigned archive) breaks exact inventory invariant.
	strayPath := filepath.Join(dir, "test-allowed-signers")
	if err := os.WriteFile(strayPath, []byte("extra\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyOfflineReleaseDir(opts); !errors.Is(err, ErrUnexpectedArchiveEntry) {
		t.Fatalf("want ErrUnexpectedArchiveEntry on extra file in release dir, got %v", err)
	}
	if err := os.Remove(strayPath); err != nil {
		t.Fatal(err)
	}

	// Requiring full matrix fails on 1-target dir with ErrManifestInvalid.
	fullOpts := opts
	fullOpts.RequireFullMatrix = true
	if _, err := VerifyOfflineReleaseDir(fullOpts); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("want ErrManifestInvalid for incomplete matrix, got %v", err)
	}

	// Local archive exceeding signed target.Size by 1 byte fails with ErrCompressedLimitExceeded.
	oversized := append(append([]byte(nil), archBytes...), 0x00)
	if err := os.WriteFile(filepath.Join(dir, archName), oversized, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyOfflineReleaseDir(opts); !errors.Is(err, ErrCompressedLimitExceeded) {
		t.Fatalf("want ErrCompressedLimitExceeded on oversized local archive, got %v", err)
	}

	// Restoring archive and tampering SHA256SUMS fails with ErrDigestMismatch.
	if err := os.WriteFile(filepath.Join(dir, archName), archBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, SHA256SumsFilename), []byte(strings.Repeat("0", 64)+"  "+archName+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyOfflineReleaseDir(opts); !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("want ErrDigestMismatch on tampered SHA256SUMS, got %v", err)
	}
}
