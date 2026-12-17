// Package siauth owns the storage-integrity token lanes: the statement tokens
// (v2 for writes, v3 for snapshot queries), the snapshot-query reservation
// control tokens (v1 and v2) and the snapshot schema certificate, with their
// payload types, signers, verifiers and shared conformance vectors.
//
// Every lane is a compact JWS in the canonical profile of pkg/auth. This
// package defines the payloads and the verification rules; pkg/auth supplies
// the key holder (auth.CompactSigner), the ingress policy values
// (auth.EthValidator's MaxTokenAge and AllowedAddresses) and the encoding and
// recovery primitives. pkg/auth does not import this package (internal design
// doc 2026-12-16-repo-consolidation).
//
// Each lane carries its own purpose claim. The claim separates a lane from the
// others only where the verifier checks it: every verifier in this package
// requires its own purpose, but the plain query verifier of pkg/auth reads
// none, so it does not refuse a token for the purpose it carries.
package siauth

import (
	"fmt"

	"github.com/housegate/housegate/pkg/auth"
)

// Signer signs the storage-integrity token lanes with the key of an
// auth.CompactSigner: statement v2 and v3 and snapshot-query control v1 and
// v2. It adds each lane's purpose claim and issuance time and leaves the
// encoding and the signature to the compact signer.
type Signer struct {
	compact auth.CompactSigner
}

// NewSigner returns a Signer over c. c must not be nil: the Signer calls it on
// every use and does not check it.
func NewSigner(c auth.CompactSigner) *Signer {
	return &Signer{compact: c}
}

// Address returns the address of the underlying compact signer, which is the
// address the signed tokens recover to.
func (s *Signer) Address() string { return s.compact.Address() }

// StatementSignerFor returns the statement-v2 signer for a query signer. A
// signer that implements StatementSignerV2 itself is returned as it is, so a
// host-supplied implementation keeps signing its own statement tokens. One
// that implements auth.CompactSigner, as *auth.RelaySigner does, is wrapped
// with NewSigner. Any other signer is refused.
func StatementSignerFor(s auth.Signer) (StatementSignerV2, error) {
	if native, ok := s.(StatementSignerV2); ok {
		return native, nil
	}
	if compact, ok := s.(auth.CompactSigner); ok {
		return NewSigner(compact), nil
	}
	return nil, fmt.Errorf("signer %T implements neither siauth.StatementSignerV2 nor auth.CompactSigner", s)
}
