/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package integration

import (
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	sdk "github.com/hyperledger/fabric-x-sdk"
	"github.com/hyperledger/fabric-x-sdk/blocks"
	"github.com/hyperledger/fabric-x-sdk/endorsement"
	efabx "github.com/hyperledger/fabric-x-sdk/endorsement/fabricx"
	"github.com/hyperledger/fabric-x-sdk/identity"
)

// The tests in this file only make sense against the real committer: the
// in-process backends do not verify signatures or resolve identities.

var peerOrg0Users = path.Join("..", "testdata", "crypto", "peerOrganizations", "peer-org-0.com", "users")

// clientUserMSP is the ECDSA identity the rest of the suite signs with. The
// committer test node's genesis block registers its certificate in
// peer-org-0's known_certs, so it can also be referenced by its hash.
var clientUserMSP = path.Join(peerOrg0Users, "client@peer-org-0.com", "msp")

// mldsaUserMSP is the ML-DSA identity that `make init-x` adds to peer-org-0
// (see testdata/cryptogen-mldsa.yaml). It is not in the genesis block's
// known_certs, so it can only be sent as a full certificate.
var mldsaUserMSP = path.Join(peerOrg0Users, "mldsa@peer-org-0.com", "msp")

// testMLDSA checks that the committer accepts an endorsement signed by an
// ML-DSA identity, and that it really verifies that signature: an otherwise
// identical transaction with one flipped signature byte is rejected.
func testMLDSA(t *testing.T, s *testSetup) {
	requireCertAlgorithm(t, mldsaUserMSP, x509.MLDSA)
	signer, err := identity.SignerFromMSP(mldsaUserMSP, "peer-org-0")
	if err != nil {
		t.Fatalf("SignerFromMSP: %v", err)
	}
	prefix := t.Name() + "/" + rand.Text()

	t.Run("Valid", func(t *testing.T) {
		key := prefix + "/valid"
		tx := s.endorseAs(t, signer, key)
		s.submitUnsigned(t, tx)
		s.requireStatus(t, tx, blocks.StatusCommitted)
		s.waitForKeyValue(t, key, "v")
	})

	t.Run("TamperedSignature", func(t *testing.T) {
		key := prefix + "/tampered"
		end := s.endorseAs(t, signer, key)
		// Byte 0 is part of ML-DSA's challenge hash, so the signature still
		// decodes but no longer verifies.
		end.Responses[0].Endorsement.Signature[0] ^= 0xff
		s.submitUnsigned(t, end)
		s.requireRejected(t, end, key, blocks.StatusInvalidSignature)
	})
}

// testCertificateHash checks that the committer resolves an endorser identity
// sent as the SHA-256 of its certificate (identity.Signer.WithCertificateHash)
// instead of the full certificate.
func testCertificateHash(t *testing.T, s *testSetup) {
	full, err := identity.SignerFromMSP(clientUserMSP, "peer-org-0")
	if err != nil {
		t.Fatalf("SignerFromMSP: %v", err)
	}
	prefix := t.Name() + "/" + rand.Text()

	t.Run("Registered", func(t *testing.T) {
		hashed, err := full.WithCertificateHash()
		if err != nil {
			t.Fatalf("WithCertificateHash: %v", err)
		}
		key := prefix + "/registered"
		tx := s.endorseAs(t, hashed, key)
		s.submitUnsigned(t, tx)
		s.requireStatus(t, tx, blocks.StatusCommitted)
		s.waitForKeyValue(t, key, "v")
	})

	// No certificate in known_certs hashes to all zeros, so the committer
	// cannot resolve this ID. This also shows that the registered case above
	// did not pass by accident.
	t.Run("Unregistered", func(t *testing.T) {
		unregistered, err := full.WithCertificateID(strings.Repeat("0", 64))
		if err != nil {
			t.Fatalf("WithCertificateID: %v", err)
		}
		key := prefix + "/unregistered"
		end := s.endorseAs(t, unregistered, key)
		s.submitUnsigned(t, end)
		s.requireRejected(t, end, key, blocks.StatusInvalidSignature)
	})
}

// signedTx is an endorsed transaction and its ID.
type signedTx struct {
	sdk.Endorsement
	txID string
}

// endorseAs returns a transaction that writes "v" to key, created and
// endorsed by signer alone.
func (s *testSetup) endorseAs(t *testing.T, signer sdk.Signer, key string) signedTx {
	t.Helper()
	inv, err := efabx.NewInvocationBuilder(signer).NewInvocation(s.channel, s.namespace, "1.0", 0, [][]byte{[]byte("invoke")})
	if err != nil {
		t.Fatalf("NewInvocation: %v", err)
	}
	resp, err := efabx.NewEndorsementBuilder(signer).Endorse(inv, endorsement.Success(blocks.ReadWriteSet{
		Writes: []blocks.KVWrite{{Key: key, Value: []byte("v")}},
	}, "", nil, nil))
	if err != nil {
		t.Fatalf("Endorse: %v", err)
	}
	return signedTx{
		Endorsement: sdk.Endorsement{Proposal: inv.Proposal, Responses: []*peer.ProposalResponse{resp}},
		txID:        inv.TxID,
	}
}

// submitUnsigned submits tx in an unsigned envelope. s.submitter cannot be
// used: it signs as client@peer-org-0, and the packager refuses to sign a
// proposal another identity built. Neither the committer nor the test
// committer's mock orderer checks the envelope signature, so these tests
// cover what the committer verifies: the endorsement and the endorser's
// identity.
func (s *testSetup) submitUnsigned(t *testing.T, tx signedTx) {
	t.Helper()
	if err := s.unsignedSubmitter.Submit(t.Context(), tx.Endorsement); err != nil {
		t.Fatalf("Submit: %v", err)
	}
}

// requireRejected waits until signed is in a block and checks that it was
// rejected with want and did not write key. It waits for the transaction
// itself rather than committing a sentinel after it: signed went through
// unsignedSubmitter, a different orderer stream than s.submitter, so a
// sentinel could be ordered first.
func (s *testSetup) requireRejected(t *testing.T, signed signedTx, key string, want blocks.Status) {
	t.Helper()
	s.requireStatus(t, signed, want)
	if rec, err := s.localDB.Get(s.namespace, key); err != nil || rec != nil {
		t.Errorf("Get(%q) = (%v, %v), want no record", key, rec, err)
	}
}

// requireStatus waits until tx is in a block and fails the test unless its
// status is want, so a failure reports the committer's verdict, not a timeout.
func (s *testSetup) requireStatus(t *testing.T, tx signedTx, want blocks.Status) {
	t.Helper()
	if got := s.waitForTx(t, tx.txID); got.Status != want {
		t.Fatalf("status = %v, want %v", got.Status, want)
	}
}

// requireCertAlgorithm fails the test unless the signcert in mspDir has the
// given key algorithm, so a test cannot pass by silently using another one.
func requireCertAlgorithm(t *testing.T, mspDir string, want x509.PublicKeyAlgorithm) {
	t.Helper()
	cert, err := x509.ParseCertificate(signcertDER(t, mspDir))
	if err != nil {
		t.Fatalf("parse signcert: %v", err)
	}
	if cert.PublicKeyAlgorithm != want {
		t.Fatalf("signcert key algorithm = %v, want %v", cert.PublicKeyAlgorithm, want)
	}
}

func signcertDER(t *testing.T, mspDir string) []byte {
	t.Helper()
	certs, err := filepath.Glob(filepath.Join(mspDir, "signcerts", "*.pem"))
	if err != nil || len(certs) != 1 {
		t.Fatalf("expected one signcert in %s (rerun make init-x): %v %v", mspDir, certs, err)
	}
	certPEM, err := os.ReadFile(certs[0])
	if err != nil {
		t.Fatalf("read signcert: %v", err)
	}
	block, _ := pem.Decode(certPEM)
	if block == nil {
		t.Fatalf("no PEM block in %s", certs[0])
	}
	return block.Bytes
}
