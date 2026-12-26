package releaseverify

import (
	"errors"
	"fmt"
	"regexp"
	"time"

	"golang.org/x/crypto/ssh"
)

// validKeyIDPattern restricts signing key IDs / OpenSSH allowed_signers
// principals to safe ASCII identifiers (no whitespace, newlines, commas,
// quotes, wildcards, or comment characters).
var validKeyIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

// IsValidKeyID reports whether id is a valid release signing key identifier
// and safe OpenSSH allowed_signers principal.
func IsValidKeyID(id string) bool {
	return validKeyIDPattern.MatchString(id)
}

// KeyStatus indicates the lifecycle state of a release signing key.
type KeyStatus string

const (
	// KeyActive accepts signed release manifests without deprecation warning.
	KeyActive KeyStatus = "active"
	// KeyRetiring still verifies older or overlap-window releases, surfacing a
	// deprecation notice so operators know a key rotation is underway.
	KeyRetiring KeyStatus = "retiring"
)

// KeyRole distinguishes routine release signing keys from offline recovery keys.
type KeyRole string

const (
	KeyRoleRelease  KeyRole = "release"
	KeyRoleRecovery KeyRole = "recovery"
)

// TrustedKey describes one Ed25519 release manifest signing public key.
type TrustedKey struct {
	ID        string    `json:"id"`
	PublicKey string    `json:"public_key"` // OpenSSH "ssh-ed25519 AAAA..." format
	Status    KeyStatus `json:"status"`
	NotBefore time.Time `json:"not_before,omitempty"`
	NotAfter  time.Time `json:"not_after,omitempty"`
	Role      KeyRole   `json:"role"`
}

// TrustedKeys is the compiled-in production release signing keyset.
//
// In the secretless source/verification stages, this keyset is intentionally
// empty so no production release trust is activated until the owner performs
// Gate 2 key setup and separate operational rollout approval.
var TrustedKeys []TrustedKey

// DefaultToSignedReleases explicitly controls whether future device upgrade and
// automatic status/doctor checks default to signed GitHub Releases.
//
// It is intentionally decoupled from TrustedKeys so Gate 2 can embed real
// signing public keys before Gate 3/4 publish and verify the first stable
// release. Real default activation requires separate owner approval flipping
// this flag to true after a verified stable release exists.
var DefaultToSignedReleases = false

// SignedReleasesActive reports whether default signed-release rollout is both
// explicitly activated and backed by at least one compiled-in production key.
func SignedReleasesActive() bool {
	return DefaultToSignedReleases && len(TrustedKeys) > 0
}

// ErrNoTrustedKeys is returned when a verifier has no configured public keys.
var ErrNoTrustedKeys = errors.New("no trusted release signing keys are configured")

// Validate ensures a TrustedKey entry is well-formed and uses Ed25519.
func (k TrustedKey) Validate() (ssh.PublicKey, error) {
	if !IsValidKeyID(k.ID) {
		return nil, fmt.Errorf("%w: trusted key id %q must match %s", ErrSignatureInvalid, k.ID, validKeyIDPattern.String())
	}
	switch k.Status {
	case KeyActive, KeyRetiring:
	default:
		return nil, fmt.Errorf("%w: trusted key %q has unsupported status %q", ErrSignatureInvalid, k.ID, k.Status)
	}
	switch k.Role {
	case KeyRoleRelease, KeyRoleRecovery:
	default:
		return nil, fmt.Errorf("%w: trusted key %q has unsupported role %q", ErrSignatureInvalid, k.ID, k.Role)
	}
	pub, _, _, _, err := ssh.ParseAuthorizedKey([]byte(k.PublicKey))
	if err != nil {
		return nil, fmt.Errorf("%w: trusted key %q invalid OpenSSH public key: %v", ErrSignatureInvalid, k.ID, err)
	}
	if pub.Type() != ssh.KeyAlgoED25519 {
		return nil, fmt.Errorf("%w: trusted key %q must be %s, got %s", ErrSignatureInvalid, k.ID, ssh.KeyAlgoED25519, pub.Type())
	}
	if !k.NotBefore.IsZero() && !k.NotAfter.IsZero() && k.NotAfter.Before(k.NotBefore) {
		return nil, fmt.Errorf("%w: trusted key %q has not_after before not_before", ErrSignatureInvalid, k.ID)
	}
	return pub, nil
}

// EffectiveAt checks whether the key is within its configured validity window.
func (k TrustedKey) EffectiveAt(at time.Time) error {
	if at.IsZero() {
		return nil
	}
	if !k.NotBefore.IsZero() && at.Before(k.NotBefore) {
		return fmt.Errorf("%w: signing key %q is not valid before %s", ErrSignatureInvalid, k.ID, k.NotBefore.UTC().Format(time.RFC3339))
	}
	if !k.NotAfter.IsZero() && at.After(k.NotAfter) {
		return fmt.Errorf("%w: signing key %q expired at %s", ErrSignatureInvalid, k.ID, k.NotAfter.UTC().Format(time.RFC3339))
	}
	return nil
}
