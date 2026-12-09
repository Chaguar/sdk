/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

// package identity has the bare minimum for Fabric signing identities.
package identity

import (
	"bytes"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"

	"github.com/Chaguar/common/api/msppb"
	"github.com/Chaguar/common/cmd/common/signer"
	"github.com/hyperledger/fabric-lib-go/bccsp"
	"github.com/hyperledger/fabric-protos-go-apiv2/msp"
	"google.golang.org/protobuf/proto"
)

// Signer is a Fabric signing identity. The private key type found in the MSP
// directory selects the signature algorithm — ECDSA, ed25519 or ML-DSA — so
// callers never branch on it.
type Signer struct {
	signer     *signer.Signer
	signcert   []byte
	mspID      string
	serialized []byte
}

// SignerFromMSP creates a standard Fabric identity from an msp folder, reading
// the first private key under keystore/ and the first certificate under
// signcerts/.
func SignerFromMSP(dir, mspID string) (Signer, error) {
	keystore := filepath.Join(dir, "keystore")
	// cryptogen names the key <hash>_sk; fabric-ca names it priv-key.pem.
	keyPath, err := firstMatch(keystore, "*_sk", "*.pem")
	if err != nil {
		return Signer{}, err
	}
	if keyPath == "" {
		return Signer{}, fmt.Errorf("no private key found in path %s", keystore)
	}

	signcerts := filepath.Join(dir, "signcerts")
	certPath, err := firstMatch(signcerts, "*.pem")
	if err != nil {
		return Signer{}, err
	}
	if certPath == "" {
		return Signer{}, fmt.Errorf("no signcert found in path %s", signcerts)
	}

	inner, err := signer.NewSigner(signer.Config{
		MSPID:        mspID,
		IdentityPath: certPath,
		KeyPath:      keyPath,
		// HashFunc does not select the signature algorithm — the key type does,
		// and Sign never reads it. It is the hash used to derive a certificate's
		// ID, and is unused here because WithCertificateHash computes that
		// itself. It must still be set: an empty value reaches the default
		// branch of certificate.DigestCert and errors.
		HashFunc: bccsp.SHA256,
	})
	if err != nil {
		return Signer{}, fmt.Errorf("load signing identity from %s: %w", dir, err)
	}

	certPEM, err := readCertPEM(certPath)
	if err != nil {
		return Signer{}, err
	}
	serialized, err := proto.Marshal(&msp.SerializedIdentity{Mspid: mspID, IdBytes: certPEM})
	if err != nil {
		return Signer{}, fmt.Errorf("serialize certificate identity: %w", err)
	}

	return Signer{
		signer:     inner,
		signcert:   certPEM,
		mspID:      mspID,
		serialized: serialized,
	}, nil
}

// Sign returns a signature over msg using the algorithm of the signer's private
// key. ECDSA signs a SHA-256 digest of msg and returns a low-S DER-encoded
// signature, byte-compatible with earlier releases of this package; ed25519 and
// ML-DSA sign msg itself, as Fabric's MSP expects for those algorithms.
func (s Signer) Sign(msg []byte) ([]byte, error) {
	return s.signer.Sign(msg)
}

// WithCertificateHash returns a copy using the lowercase hex SHA-256 of the
// sign certificate's DER encoding as its certificate ID, for Fabric-X consumers
// supporting cached identities. It does not hash the PEM text or normalize the
// certificate. The original signer and signature generation are unchanged.
//
// The certificate must already be registered in the channel MSP's known_certs.
// This default matches MSPs using SHA-256 identity identifiers and certificates
// with low-S ECDSA signatures, such as those produced by configtxgen or fabric-ca.
// For a different MSP hash configuration or a high-S certificate that the MSP
// normalizes, use WithCertificateID with the MSP's registered identifier instead.
// Registration and correspondence to the signing key are checked by the receiver.
func (s Signer) WithCertificateHash() (Signer, error) {
	block, _ := pem.Decode(s.signcert)
	if block == nil || block.Type != "CERTIFICATE" {
		return Signer{}, fmt.Errorf("failed to decode PEM sign certificate")
	}
	if _, err := x509.ParseCertificate(block.Bytes); err != nil {
		return Signer{}, fmt.Errorf("parse sign certificate: %w", err)
	}
	digest := sha256.Sum256(block.Bytes)
	return s.WithCertificateID(hex.EncodeToString(digest[:]))
}

// WithCertificateID returns a copy that serializes a registered certificate ID
// instead of the full certificate, for Fabric-X consumers supporting cached
// identities. The original signer and signature generation are unchanged.
//
// certificateID must be the identity identifier assigned by the channel MSP to
// this signer's certificate, which must already be registered in its known_certs
// configuration. Hash configuration and certificate normalization can affect that
// identifier. This method rejects empty IDs and returns serialization errors;
// registration and correspondence to the signing key are checked by the receiving
// MSP, not by this method.
func (s Signer) WithCertificateID(certificateID string) (Signer, error) {
	if certificateID == "" {
		return Signer{}, fmt.Errorf("certificate ID must not be empty")
	}
	serialized, err := proto.Marshal(msppb.NewIdentityWithIDOfCert(s.mspID, certificateID))
	if err != nil {
		return Signer{}, fmt.Errorf("serialize certificate ID identity: %w", err)
	}
	s.serialized = serialized
	return s, nil
}

// Serialize returns a copy of the cached MSP identity: the full certificate by
// default, or the ID configured by WithCertificateHash or WithCertificateID.
// Serialization errors are returned when constructing or configuring the signer;
// this method retains the standard Fabric signer signature and returns a nil error.
func (s Signer) Serialize() ([]byte, error) {
	return bytes.Clone(s.serialized), nil
}

// firstMatch returns the first file in dir matching the earliest of patterns
// that matches anything, or "" when none do. filepath.Glob returns its matches
// sorted, so the choice is deterministic when a directory holds several. The
// error case is a malformed pattern, which reaching here means a glob
// metacharacter in dir itself.
func firstMatch(dir string, patterns ...string) (string, error) {
	for _, pattern := range patterns {
		matches, err := filepath.Glob(filepath.Join(dir, pattern))
		if err != nil {
			return "", fmt.Errorf("bad MSP path pattern %q in %s: %w", pattern, dir, err)
		}
		if len(matches) > 0 {
			return matches[0], nil
		}
	}
	return "", nil
}

// readCertPEM reads the signcert for serialization. It performs no validation:
// signer.NewSigner has already parsed this same file and rejected it unless it
// is a single PEM block holding a valid x509 certificate.
func readCertPEM(path string) ([]byte, error) {
	//nolint:gosec // path is a glob match under the MSP directory the operator configured, not caller input.
	return os.ReadFile(path)
}
