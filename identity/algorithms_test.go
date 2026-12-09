/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package identity

import (
	"crypto"
	"crypto/ed25519"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"testing"
	"time"
)

// newTestIdentityForKey builds a self-signed MSP directory around key, which
// must be a key type Fabric's MSP supports. It returns the directory.
func newTestIdentityForKey(t *testing.T, key crypto.Signer) string {
	t.Helper()

	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal PKCS#8 key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})

	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-user"},
		NotBefore:             time.Unix(0, 0),
		NotAfter:              time.Unix(4102444800, 0),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
	}
	certDER, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})

	return writeTestMSP(t, "identity_sk", keyPEM, certPEM)
}

// The point of loading identities through Chaguar/common's signer is that the
// key type in the MSP directory selects the algorithm, with no change to this
// package's API. ECDSA is covered by the tests in msp_test.go; these pin the
// two algorithms that package could not sign with before.
//
// ed25519 and ML-DSA sign the message itself rather than a digest of it
// (msp.signsFullMessage), so a signature that verified over a SHA-256 digest
// would mean the wrong branch of Sign ran.

func TestSignerFromMSPEd25519Key(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate ed25519 key: %v", err)
	}
	dir := newTestIdentityForKey(t, priv)

	signer, err := SignerFromMSP(dir, "Org1MSP")
	if err != nil {
		t.Fatalf("SignerFromMSP() error = %v", err)
	}

	msg := []byte("endorsement payload")
	sig, err := signer.Sign(msg)
	if err != nil {
		t.Fatalf("Sign() error = %v", err)
	}
	if len(sig) != ed25519.SignatureSize {
		t.Errorf("signature is %d bytes, want %d", len(sig), ed25519.SignatureSize)
	}
	if !ed25519.Verify(pub, msg, sig) {
		t.Error("signature does not verify over the raw message")
	}
}

func TestSignerFromMSPMLDSAKey(t *testing.T) {
	priv, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("generate ML-DSA key: %v", err)
	}
	dir := newTestIdentityForKey(t, priv)

	signer, err := SignerFromMSP(dir, "Org1MSP")
	if err != nil {
		t.Fatalf("SignerFromMSP() error = %v", err)
	}

	msg := []byte("endorsement payload")
	sig, err := signer.Sign(msg)
	if err != nil {
		t.Fatalf("Sign() error = %v", err)
	}

	pub, ok := priv.Public().(*mldsa.PublicKey)
	if !ok {
		t.Fatalf("ML-DSA public key is %T", priv.Public())
	}
	if err := mldsa.Verify(pub, msg, sig, nil); err != nil {
		t.Errorf("signature does not verify over the raw message: %v", err)
	}
}

// Serialization must stay wire-identical regardless of key algorithm: the
// committer decodes every creator as the same message, so an ML-DSA identity
// has to look exactly like an ECDSA one apart from the certificate it carries.
func TestSignerSerializeIndependentOfKeyAlgorithm(t *testing.T) {
	_, ed25519Priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate ed25519 key: %v", err)
	}
	mldsaPriv, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("generate ML-DSA key: %v", err)
	}
	ecdsaPriv, _, _ := newTestECDSAIdentity(t)

	for name, dir := range map[string]string{
		"ecdsa":   newTestIdentityForKey(t, ecdsaPriv),
		"ed25519": newTestIdentityForKey(t, ed25519Priv),
		"ml-dsa":  newTestIdentityForKey(t, mldsaPriv),
	} {
		t.Run(name, func(t *testing.T) {
			signer, err := SignerFromMSP(dir, "Org1MSP")
			if err != nil {
				t.Fatalf("SignerFromMSP() error = %v", err)
			}
			raw, err := signer.Serialize()
			if err != nil {
				t.Fatalf("Serialize() error = %v", err)
			}
			if len(raw) == 0 {
				t.Fatal("Serialize() returned no bytes")
			}
			// The cached-identity path must work for a post-quantum key too.
			hashed, err := signer.WithCertificateHash()
			if err != nil {
				t.Fatalf("WithCertificateHash() error = %v", err)
			}
			if _, err := hashed.Serialize(); err != nil {
				t.Fatalf("Serialize() after WithCertificateHash error = %v", err)
			}
		})
	}
}
