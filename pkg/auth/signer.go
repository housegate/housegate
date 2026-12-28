package auth

import "time"

// Signer produces JWS tokens binding a query's SQL.
//
// *RelaySigner is the production implementation; library users may
// inject their own (e.g. a KMS-backed signer, or a test stub).
type Signer interface {
	// Address returns the lowercase 0x-prefixed Ethereum address of
	// this signer; the verifying side's allowlist must contain it.
	Address() string

	// SignToken returns a JWS compact-serialized token whose payload
	// binds the SQL via Keccak256.
	SignToken(sql string) (string, error)
}

// CompactSigner signs a caller-defined JSON payload as a compact JWS in this
// package's canonical profile (RelaySigner.SignCompactJWS describes the
// encoding). It is the port through which a package outside auth defines a
// token lane of its own over a signer's key, so that auth need not know the
// lane's payload type (internal design doc 2026-12-16-repo-consolidation).
//
// An implementation signs what it is given. Whoever holds a CompactSigner can
// therefore mint a token with any claims for that key, the query and
// peer-login lanes included; hand it only to code that is trusted with the
// key.
type CompactSigner interface {
	// Address returns the lowercase 0x-prefixed Ethereum address that the
	// signed tokens recover to.
	Address() string

	// SignCompactJWS returns the compact serialisation of payload under
	// CanonicalJWSProtectedHeader. It adds no claim to the payload.
	SignCompactJWS(payload any) (string, error)
}

// Compile-time guards: *RelaySigner must satisfy Signer and CompactSigner,
// *EthValidator the validator of interserver request tokens.
var (
	_ Signer               = (*RelaySigner)(nil)
	_ CompactSigner        = (*RelaySigner)(nil)
	_ InterserverValidator = (*EthValidator)(nil)
)

// PeerSigner produces peer-relay JWS tokens that authenticate one
// housegate proxy to another at handshake time.
//
// *RelaySigner is the production implementation; library users may
// inject their own (e.g. KMS-backed). The audience argument is the
// receiving proxy's identity claim (typically its indexer-id
// stringified) and ttl bounds the token's validity window.
type PeerSigner interface {
	// Address returns the lowercase 0x-prefixed Ethereum address of
	// this signer; the verifier on the receiving side must trust it as a
	// peer: in AllowedAddresses when it configures an allowlist, otherwise
	// as a registered indexer signer.
	Address() string
	// SignPeerLogin returns a JWS compact-serialized token whose
	// payload binds (audience, iat, exp, purpose=peer-relay).
	SignPeerLogin(audience string, ttl time.Duration) (string, error)
}

// InterserverValidator verifies the token of one interserver request and
// returns the recovered signer address. The token must carry
// InterserverPurpose, the audience, and the method and target of the request
// it is presented with, and its signer must be a trusted peer by the rule of
// a peer login.
type InterserverValidator interface {
	ValidateInterserverRequest(token, expectedAudience, method, target string) (string, error)
}

// PeerValidator verifies peer-relay JWS tokens and returns the
// recovered signer address. expectedAudience is the receiving proxy's
// identity claim — implementations must reject tokens whose `aud`
// does not match.
//
// ValidatePeerLogin admits a remote() loopback login, whose session skips
// auth and rewrite, so an implementation should also refuse a token that
// carries JWSPeerPayload.Forwarded. The credential plugin checks the claim
// itself as well (PeerLoginIsForwarded).
type PeerValidator interface {
	ValidatePeerLogin(token, expectedAudience string) (string, error)
}

// PeerForwardValidator verifies the login of a forward pivot, whose session
// runs auth and rewrite on the client's own SQL. It is separate from
// PeerValidator so that a host's validator keeps compiling. One that does not
// implement it has its ValidatePeerLogin called for forward pivots too.
type PeerForwardValidator interface {
	ValidatePeerForwardLogin(token, expectedAudience string) (string, error)
}

// IndexerSignerSet authorizes privileged peer sessions. Returning true allows
// the caller to skip local query checks. Permissionless topology membership
// alone must never authorize a peer. The client allowlist only narrows access.
type IndexerSignerSet interface {
	// IsIndexerSigner reports whether this signer is trusted for raw peer SQL.
	IsIndexerSigner(address string) bool
}

// Compile-time guards.
var (
	_ PeerSigner           = (*RelaySigner)(nil)
	_ PeerValidator        = (*EthValidator)(nil)
	_ PeerForwardValidator = (*EthValidator)(nil)
)
