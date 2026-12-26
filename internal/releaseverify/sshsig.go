package releaseverify

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha512"
	"encoding/pem"
	"errors"
	"fmt"
	"strings"
	"time"

	"golang.org/x/crypto/ssh"
)

const (
	// SSHSigNamespace domain-separates Wefty release manifest signatures from
	// any other OpenSSH signature usage.
	SSHSigNamespace = "wefty-release-manifest-v1"
	sshSigMagic     = "SSHSIG"
	sshSigVersion   = 1
	sshSigHashAlgo  = "sha512"
	sshSigPEMType   = "SSH SIGNATURE"
)

type sshSigWire struct {
	Version       uint32
	PublicKey     []byte
	Namespace     string
	Reserved      string
	HashAlgorithm string
	Signature     []byte
}

type sshSigSignedData struct {
	Namespace     string
	Reserved      string
	HashAlgorithm string
	Hash          []byte
}

// VerifySignatureResult reports which trusted key verified a manifest signature.
type VerifySignatureResult struct {
	Key            TrustedKey
	RetiringNotice string
}

// SignSSHSig signs payload using an Ed25519 private key in OpenSSH PROTOCOL.sshsig
// v1 format with namespace SSHSigNamespace and SHA-512 hashing.
func SignSSHSig(privateKey ed25519.PrivateKey, payload []byte) ([]byte, error) {
	if len(privateKey) != ed25519.PrivateKeySize {
		return nil, errors.New("ed25519 private key required")
	}
	signer, err := ssh.NewSignerFromKey(privateKey)
	if err != nil {
		return nil, fmt.Errorf("create ssh signer: %w", err)
	}
	pubWire := signer.PublicKey().Marshal()
	signed := buildSSHSigSignedData(SSHSigNamespace, payload)
	sig, err := signer.Sign(rand.Reader, signed)
	if err != nil {
		return nil, fmt.Errorf("sign sshsig payload: %w", err)
	}
	if sig.Format != ssh.KeyAlgoED25519 {
		return nil, fmt.Errorf("unexpected ssh signature format %q", sig.Format)
	}
	sigWire := ssh.Marshal(sig)
	body := ssh.Marshal(sshSigWire{
		Version:       sshSigVersion,
		PublicKey:     pubWire,
		Namespace:     SSHSigNamespace,
		Reserved:      "",
		HashAlgorithm: sshSigHashAlgo,
		Signature:     sigWire,
	})
	raw := append([]byte(sshSigMagic), body...)
	return pem.EncodeToMemory(&pem.Block{
		Type:  sshSigPEMType,
		Bytes: raw,
	}), nil
}

// VerifySSHSig verifies an armored OpenSSH PROTOCOL.sshsig v1 signature over the
// exact payload bytes against keys, requiring expectedKeyID and SSHSigNamespace.
func VerifySSHSig(payload, armoredSig []byte, keys []TrustedKey, expectedKeyID string, at time.Time) (VerifySignatureResult, error) {
	if len(keys) == 0 {
		return VerifySignatureResult{}, ErrNoTrustedKeys
	}
	if strings.TrimSpace(expectedKeyID) == "" {
		return VerifySignatureResult{}, fmt.Errorf("%w: manifest key_id must not be empty", ErrSignatureInvalid)
	}
	block, rest := pem.Decode(armoredSig)
	if block == nil || block.Type != sshSigPEMType {
		return VerifySignatureResult{}, fmt.Errorf("%w: invalid SSH signature armor", ErrSignatureInvalid)
	}
	if len(bytes.TrimSpace(rest)) != 0 {
		return VerifySignatureResult{}, fmt.Errorf("%w: unexpected trailing data after SSH signature armor", ErrSignatureInvalid)
	}
	if len(block.Bytes) < len(sshSigMagic) || string(block.Bytes[:len(sshSigMagic)]) != sshSigMagic {
		return VerifySignatureResult{}, fmt.Errorf("%w: invalid SSHSIG magic header", ErrSignatureInvalid)
	}
	var wire sshSigWire
	if err := ssh.Unmarshal(block.Bytes[len(sshSigMagic):], &wire); err != nil {
		return VerifySignatureResult{}, fmt.Errorf("%w: decode SSHSIG blob: %v", ErrSignatureInvalid, err)
	}
	if wire.Version != sshSigVersion {
		return VerifySignatureResult{}, fmt.Errorf("%w: unsupported SSHSIG version %d", ErrSignatureInvalid, wire.Version)
	}
	if wire.Namespace != SSHSigNamespace {
		return VerifySignatureResult{}, fmt.Errorf("%w: SSHSIG namespace %q does not match %q", ErrSignatureInvalid, wire.Namespace, SSHSigNamespace)
	}
	if wire.Reserved != "" {
		return VerifySignatureResult{}, fmt.Errorf("%w: SSHSIG reserved field must be empty", ErrSignatureInvalid)
	}
	if wire.HashAlgorithm != sshSigHashAlgo {
		return VerifySignatureResult{}, fmt.Errorf("%w: unsupported SSHSIG hash algorithm %q (want %s)", ErrSignatureInvalid, wire.HashAlgorithm, sshSigHashAlgo)
	}
	embeddedPub, err := ssh.ParsePublicKey(wire.PublicKey)
	if err != nil {
		return VerifySignatureResult{}, fmt.Errorf("%w: parse SSHSIG public key: %v", ErrSignatureInvalid, err)
	}
	if embeddedPub.Type() != ssh.KeyAlgoED25519 {
		return VerifySignatureResult{}, fmt.Errorf("%w: unsupported SSHSIG key type %q (want %s)", ErrSignatureInvalid, embeddedPub.Type(), ssh.KeyAlgoED25519)
	}
	var sig ssh.Signature
	if err := ssh.Unmarshal(wire.Signature, &sig); err != nil {
		return VerifySignatureResult{}, fmt.Errorf("%w: decode SSHSIG inner signature: %v", ErrSignatureInvalid, err)
	}
	if sig.Format != ssh.KeyAlgoED25519 {
		return VerifySignatureResult{}, fmt.Errorf("%w: unsupported SSHSIG signature format %q", ErrSignatureInvalid, sig.Format)
	}

	var matchedKey *TrustedKey
	var matchedPub ssh.PublicKey
	for i := range keys {
		candidate := keys[i]
		pub, err := candidate.Validate()
		if err != nil {
			return VerifySignatureResult{}, err
		}
		if candidate.ID != expectedKeyID {
			continue
		}
		if bytes.Equal(pub.Marshal(), embeddedPub.Marshal()) {
			matchedKey = &candidate
			matchedPub = pub
			break
		}
	}
	if matchedKey == nil {
		return VerifySignatureResult{}, fmt.Errorf("%w: signing key %q is not in the trusted keyset or does not match signature public key", ErrSignatureInvalid, expectedKeyID)
	}
	if err := matchedKey.EffectiveAt(at); err != nil {
		return VerifySignatureResult{}, err
	}
	signed := buildSSHSigSignedData(SSHSigNamespace, payload)
	if err := matchedPub.Verify(signed, &sig); err != nil {
		return VerifySignatureResult{}, fmt.Errorf("%w: release manifest signature verification failed: %v", ErrSignatureInvalid, err)
	}
	result := VerifySignatureResult{Key: *matchedKey}
	if matchedKey.Status == KeyRetiring {
		result.RetiringNotice = fmt.Sprintf("release signed with retiring key %q; upgrade to a newer release when available", matchedKey.ID)
	}
	return result, nil
}

func buildSSHSigSignedData(namespace string, payload []byte) []byte {
	digest := sha512.Sum512(payload)
	body := ssh.Marshal(sshSigSignedData{
		Namespace:     namespace,
		Reserved:      "",
		HashAlgorithm: sshSigHashAlgo,
		Hash:          digest[:],
	})
	out := make([]byte, 0, len(sshSigMagic)+len(body))
	out = append(out, sshSigMagic...)
	out = append(out, body...)
	return out
}

// AllowedSignersLine formats a TrustedKey as an OpenSSH allowed_signers entry
// restricted to SSHSigNamespace for use with `ssh-keygen -Y verify`.
func AllowedSignersLine(key TrustedKey) (string, error) {
	pub, err := key.Validate()
	if err != nil {
		return "", err
	}
	authorized := strings.TrimSpace(string(ssh.MarshalAuthorizedKey(pub)))
	return fmt.Sprintf("%s namespaces=%q %s", key.ID, SSHSigNamespace, authorized), nil
}
