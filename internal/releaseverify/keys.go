package releaseverify

import (
	"errors"
	"fmt"
	"time"

	"golang.org/x/crypto/ssh"
)

// KeyStatus indicates the lifecycle state of an embedded release signing key.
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

// TrustedKey describes one compiled-in release manifest signing public key.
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
// In the secretless Gate 1 source stage, this keyset is intentionally empty so
// production signed-release verification fails closed until the owner performs
// Gate 2 key setup and embeds the real release and offline recovery public keys.
var TrustedKeys []TrustedKey

// DefaultToSignedReleases explicitly controls whether bare `wefty upgrade` and
// automatic `status`/`doctor` update checks default to signed GitHub Releases.
//
// It is intentionally decoupled from TrustedKeys so Gate 2 can embed real
// signing public keys before Gate 3/4 publish the first stable release. Real
// default activation requires separate owner approval flipping this flag to
// true after a verified stable release exists. Explicit signed-release requests
// (`--release`, `--version TAG`) always enter signed mode and fail closed
// regardless of this flag.
var DefaultToSignedReleases = false

// SignedReleasesActive reports whether signed-release default rollout is both
// explicitly activated and backed by at least one compiled-in production key.
func SignedReleasesActive() bool {
	return DefaultToSignedReleases && len(TrustedKeys) > 0
}

// ErrNoTrustedKeys is returned when a verifier has no configured public keys.
var ErrNoTrustedKeys = errors.New("no trusted release signing keys are configured in this build")

// Validate ensures a TrustedKey entry is well-formed and uses Ed25519.
func (k TrustedKey) Validate() (ssh.PublicKey, error) {
	if k.ID == "" {
		return nil, errors.New("trusted key id must not be empty")
	}
	switch k.Status {
	case KeyActive, KeyRetiring:
	default:
		return nil, fmt.Errorf("trusted key %q has unsupported status %q", k.ID, k.Status)
	}
	switch k.Role {
	case KeyRoleRelease, KeyRoleRecovery:
	default:
		return nil, fmt.Errorf("trusted key %q has unsupported role %q", k.ID, k.Role)
	}
	pub, _, _, _, err := ssh.ParseAuthorizedKey([]byte(k.PublicKey))
	if err != nil {
		return nil, fmt.Errorf("trusted key %q invalid OpenSSH public key: %w", k.ID, err)
	}
	if pub.Type() != ssh.KeyAlgoED25519 {
		return nil, fmt.Errorf("trusted key %q must be %s, got %s", k.ID, ssh.KeyAlgoED25519, pub.Type())
	}
	if !k.NotBefore.IsZero() && !k.NotAfter.IsZero() && k.NotAfter.Before(k.NotBefore) {
		return nil, fmt.Errorf("trusted key %q has not_after before not_before", k.ID)
	}
	return pub, nil
}

// EffectiveAt checks whether the key is within its configured validity window.
func (k TrustedKey) EffectiveAt(at time.Time) error {
	if at.IsZero() {
		return nil
	}
	if !k.NotBefore.IsZero() && at.Before(k.NotBefore) {
		return fmt.Errorf("signing key %q is not valid before %s", k.ID, k.NotBefore.UTC().Format(time.RFC3339))
	}
	if !k.NotAfter.IsZero() && at.After(k.NotAfter) {
		return fmt.Errorf("signing key %q expired at %s", k.ID, k.NotAfter.UTC().Format(time.RFC3339))
	}
	return nil
}
