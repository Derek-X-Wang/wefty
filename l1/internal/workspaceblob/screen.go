package workspaceblob

import (
	"bytes"
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

// This narrow candidate understands printable ASCII path components and
// small UTF-8 text blobs. It refuses suspected credential names and private
// key header indicators, including incomplete key material. It has no key
// validation, archive/encoding interpretation or general secret detection.
// The per-blob cap bounds temporary memory inside the existing whole-version
// raw/stored byte, object, entry and depth limits.
const maxScreenedTextBytes = 1 << 20

var (
	ErrSuspectedCredential = errors.New("Workspace screening refused a suspected credential")
	ErrScreeningIncomplete = errors.New("Workspace screening could not complete within supported input and bounds")
)

// ScreenCompleteTreeReferences uses the same verified, read-only traversal as
// CheckCompleteTreeReferences, with the same caller-held lifecycle protection
// and stable reference requirement. It stops on the first refusal and releases no
// names, digests, content or underlying error details. Success only describes
// the supported screening rules during the guarded read.
func (s *Store) ScreenCompleteTreeReferences(root Tree, references map[string]ObjectRef, limits ConfirmationLimits) error {
	if s == nil || s.root == nil {
		return ErrScreeningIncomplete
	}
	err := s.checkCompleteTreeReferences(root, references, limits, true)
	if errors.Is(err, ErrSuspectedCredential) {
		return ErrSuspectedCredential
	}
	if err != nil {
		return ErrScreeningIncomplete
	}
	return nil
}

func screenEntry(entry TreeEntry) error {
	// The tree decoder already validates Git path components and modes. This
	// smaller screening namespace refuses ambiguous or unsupported components.
	name := entry.Name
	for _, r := range name {
		if r < ' ' || r > '~' || r == '\\' || r == ':' {
			return ErrScreeningIncomplete
		}
	}
	if strings.HasSuffix(name, " ") || strings.HasSuffix(name, ".") {
		return ErrScreeningIncomplete
	}
	name = strings.Map(lowerASCII, name)
	switch name {
	case ".env", ".ssh", "id_rsa", "id_dsa", "id_ecdsa", "id_ed25519", "id_ecdsa_sk", "id_ed25519_sk":
		return ErrSuspectedCredential
	}
	if strings.HasPrefix(name, ".env.") || strings.HasSuffix(name, ".pem") || strings.HasSuffix(name, ".key") ||
		strings.HasSuffix(name, ".p12") || strings.HasSuffix(name, ".pfx") || strings.HasSuffix(name, ".ppk") {
		return ErrSuspectedCredential
	}
	if entry.Mode != File && entry.Mode != Executable && entry.Mode != Directory {
		return ErrScreeningIncomplete
	}
	return nil
}

func screenText(body []byte) error {
	// Conservative indicators, including PEM/OpenSSH and armored PGP keys.
	// No actual key parsing is required to refuse a suspected key.
	if bytes.Contains(body, []byte("PRIVATE KEY-----")) || bytes.Contains(body, []byte("PRIVATE KEY BLOCK-----")) ||
		bytes.Contains(body, []byte("PuTTY-User-Key-File-")) {
		return ErrSuspectedCredential
	}
	if !utf8.Valid(body) {
		return ErrScreeningIncomplete
	}
	for len(body) != 0 {
		r, size := utf8.DecodeRune(body)
		if unicode.IsControl(r) && r != '\t' && r != '\r' && r != '\n' {
			return ErrScreeningIncomplete
		}
		body = body[size:]
	}
	return nil
}
