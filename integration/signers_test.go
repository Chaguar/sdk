/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package integration

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"os"
	"path"
	"path/filepath"
	"testing"

	"github.com/Chaguar/common/api/msppb"
	"github.com/hyperledger/fabric-protos-go-apiv2/peer"
	sdk "github.com/hyperledger/fabric-x-sdk"
	"github.com/hyperledger/fabric-x-sdk/blocks"
	"github.com/hyperledger/fabric-x-sdk/endorsement"
	efabx "github.com/hyperledger/fabric-x-sdk/endorsement/fabricx"
	"github.com/hyperledger/fabric-x-sdk/identity"
	"google.golang.org/protobuf/proto"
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

// testMLDSA checks that the committer accepts a transaction whose creator and
// endorsement come from an ML-DSA identity, and that it really verifies that
// signature: the same transaction with one flipped signature byte is rejected.
func testMLDSA(t *testing.T, s *testSetup) {
	requireCertAlgorithm(t, mldsaUserMSP, x509.MLDSA)
	signer, err := identity.SignerFromMSP(mldsaUserMSP, "peer-org-0")
	if err != nil {
		t.Fatalf("SignerFromMSP: %v", err)
	}
	f := newSignerFlow(t, s, signer)
	prefix := t.Name() + "/" + rand.Text()

	t.Run("Valid", func(t *testing.T) {
		key := prefix + "/valid"
		f.submit(t, f.endorse(t, key))
		s.waitForKeyValue(t, key, "v")
	})

	t.Run("TamperedSignature", func(t *testing.T) {
		key := prefix + "/tampered"
		end := f.endorse(t, key)
		// Byte 0 is part of ML-DSA's challenge hash, so the signature still
		// decodes but no longer verifies.
		end.Responses[0].Endorsement.Signature[0] ^= 0xff
		f.submit(t, end)
		s.requireRejected(t, prefix+"/sentinel", end, key, blocks.StatusInvalidSignature)
	})
}

// testCertificateHash checks that the committer resolves an identity sent as
// the SHA-256 of its certificate (identity.Signer.WithCertificateHash) instead
// of the full certificate, for the creator, the endorsement and the envelope.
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
		requireCertificateID(t, hashed, certHash(t, clientUserMSP))

		f := newSignerFlow(t, s, hashed)
		key := prefix + "/registered"
		f.submit(t, f.endorse(t, key))
		s.waitForKeyValue(t, key, "v")
	})

	// The ML-DSA user's certificate is valid for peer-org-0 but not in the
	// channel's known_certs, so the committer cannot resolve its hash. This
	// also shows that the registered case above did not pass by accident.
	t.Run("Unregistered", func(t *testing.T) {
		unknownID := certHash(t, mldsaUserMSP)
		unregistered, err := full.WithCertificateID(unknownID)
		if err != nil {
			t.Fatalf("WithCertificateID: %v", err)
		}
		f := newSignerFlow(t, s, unregistered)
		key := prefix + "/unregistered"
		end := f.endorse(t, key)
		f.submit(t, end)
		s.requireRejected(t, prefix+"/sentinel", end, key, blocks.StatusInvalidSignature)
	})
}

// signerFlow builds and endorses Fabric-X transactions with a single signer,
// and submits them unsigned through s.unsignedSubmitter. The committer never
// checks the envelope signature, and the test committer's mock orderer does
// not either, so these tests cover only what the committer verifies: the
// endorsement and the endorser's identity.
type signerFlow struct {
	s           *testSetup
	invocations endorsement.InvocationBuilder
	builder     endorsement.Builder
}

func newSignerFlow(t *testing.T, s *testSetup, signer sdk.Signer) *signerFlow {
	t.Helper()
	if s.unsignedSubmitter == nil {
		t.Fatal("unsignedSubmitter is only set up for the real Fabric-X committer")
	}
	return &signerFlow{
		s:           s,
		invocations: efabx.NewInvocationBuilder(signer),
		builder:     efabx.NewEndorsementBuilder(signer),
	}
}

// signedTx is an endorsed transaction and its ID.
type signedTx struct {
	sdk.Endorsement
	txID string
}

// endorse returns a single-endorsement transaction that writes "v" to key.
func (f *signerFlow) endorse(t *testing.T, key string) signedTx {
	t.Helper()
	inv, err := f.invocations.NewInvocation(f.s.channel, f.s.namespace, "1.0", 0, [][]byte{[]byte("invoke")})
	if err != nil {
		t.Fatalf("NewInvocation: %v", err)
	}
	resp, err := f.builder.Endorse(inv, endorsement.Success(blocks.ReadWriteSet{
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

func (f *signerFlow) submit(t *testing.T, tx signedTx) {
	t.Helper()
	if err := f.s.unsignedSubmitter.Submit(t.Context(), tx.Endorsement); err != nil {
		t.Fatalf("Submit: %v", err)
	}
}

// requireRejected waits until signed has been processed (by committing a
// sentinel after it) and checks that it was rejected with want and did not
// write key.
func (s *testSetup) requireRejected(t *testing.T, sentinelKey string, signed signedTx, key string, want blocks.Status) {
	t.Helper()
	s.sentinel(t, sentinelKey)

	tx := s.capture.findTx(signed.txID)
	if tx == nil {
		t.Fatalf("transaction %s not found in any block", signed.txID)
	}
	if tx.Status != want {
		t.Errorf("status = %v, want %v", tx.Status, want)
	}
	if rec, err := s.localDB.Get(s.namespace, key); err != nil || rec != nil {
		t.Errorf("Get(%q) = (%v, %v), want no record", key, rec, err)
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

// requireCertificateID fails the test unless signer serializes as a
// certificate ID equal to want, rather than as a full certificate.
func requireCertificateID(t *testing.T, signer sdk.Signer, want string) {
	t.Helper()
	serialized, err := signer.Serialize()
	if err != nil {
		t.Fatalf("Serialize: %v", err)
	}
	var id msppb.Identity
	if err := proto.Unmarshal(serialized, &id); err != nil {
		t.Fatalf("unmarshal identity: %v", err)
	}
	if got := id.GetCertificateId(); got != want {
		t.Fatalf("certificate ID = %q, want %q", got, want)
	}
}

// certHash is the lowercase hex SHA-256 of the DER signcert in mspDir.
func certHash(t *testing.T, mspDir string) string {
	t.Helper()
	digest := sha256.Sum256(signcertDER(t, mspDir))
	return hex.EncodeToString(digest[:])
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
