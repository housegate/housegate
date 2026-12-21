package replicationproxy

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/housegate/housegate/pkg/auth"
)

const (
	DefaultInterserverPeerUserHeader  = "X-Housegate-Peer-User"
	DefaultInterserverPeerTokenHeader = "X-Housegate-Peer-Token"

	// DefaultInterserverTokenTTL is how long the token of an interserver
	// request is valid. A token is minted for each request right before it
	// is sent and checked when the request arrives, before any of its body
	// or of the answer moves, so it needs to outlive the way there and the
	// difference of the two clocks, not the transfer.
	DefaultInterserverTokenTTL = time.Minute
)

var (
	ErrInvalidInterserverPeerAuthOptions = errors.New("replicationproxy: invalid interserver peer auth options")
	ErrInterserverPeerAuth               = errors.New("replicationproxy: interserver peer auth failed")
)

// InterserverPeerAuthOptions configures the HouseGate-owned HTTP headers used
// to carry the token of an interserver request between interserver proxies.
type InterserverPeerAuthOptions struct {
	Signer    auth.CompactSigner
	Validator auth.InterserverValidator
	// TokenTTL overrides DefaultInterserverTokenTTL; zero uses the default.
	TokenTTL    time.Duration
	UserHeader  string
	TokenHeader string
}

// InterserverPeerAuth signs and validates the tokens of interserver requests,
// carried in explicit HTTP headers. They are a lane of their own
// (auth.InterserverPurpose), bound to the method, path and query of the
// request and valid for a minute: the
// hop is plain HTTP, and a token read off it must not log in on the native
// port as a peer, nor authorise another request. It does not reuse the
// native ClickHouse __peer__ user/password envelope either.
type InterserverPeerAuth struct {
	signer      auth.CompactSigner
	validator   auth.InterserverValidator
	tokenTTL    time.Duration
	userHeader  string
	tokenHeader string
}

func NewInterserverPeerAuth(options InterserverPeerAuthOptions) (*InterserverPeerAuth, error) {
	if options.Signer == nil {
		return nil, fmt.Errorf("signer: %w", ErrInvalidInterserverPeerAuthOptions)
	}
	if options.Validator == nil {
		return nil, fmt.Errorf("validator: %w", ErrInvalidInterserverPeerAuthOptions)
	}
	if options.TokenTTL == 0 {
		options.TokenTTL = DefaultInterserverTokenTTL
	}
	if options.TokenTTL < 0 {
		return nil, fmt.Errorf("token ttl %s: %w", options.TokenTTL, ErrInvalidInterserverPeerAuthOptions)
	}
	userHeader := strings.TrimSpace(options.UserHeader)
	if userHeader == "" {
		userHeader = DefaultInterserverPeerUserHeader
	}
	tokenHeader := strings.TrimSpace(options.TokenHeader)
	if tokenHeader == "" {
		tokenHeader = DefaultInterserverPeerTokenHeader
	}
	return &InterserverPeerAuth{
		signer:      options.Signer,
		validator:   options.Validator,
		tokenTTL:    options.TokenTTL,
		userHeader:  userHeader,
		tokenHeader: tokenHeader,
	}, nil
}

func (a *InterserverPeerAuth) Attach(req *http.Request, targetIndexerID uint64) error {
	if req == nil {
		return fmt.Errorf("nil request: %w", ErrInterserverPeerAuth)
	}
	audience := strconv.FormatUint(targetIndexerID, 10)
	token, err := auth.SignInterserverRequest(a.signer, audience, req.Method, req.URL.RequestURI(), a.tokenTTL)
	if err != nil {
		return fmt.Errorf("sign interserver request (audience=%s): %w", audience, err)
	}
	req.Header.Set(a.userHeader, a.signer.Address())
	req.Header.Set(a.tokenHeader, token)
	return nil
}

func (a *InterserverPeerAuth) Validate(req *http.Request, selfIndexerID uint64) (string, error) {
	if req == nil {
		return "", fmt.Errorf("nil request: %w", ErrInterserverPeerAuth)
	}
	claimedUser := strings.TrimSpace(req.Header.Get(a.userHeader))
	if claimedUser == "" {
		return "", fmt.Errorf("missing %s: %w", a.userHeader, ErrInterserverPeerAuth)
	}
	token := strings.TrimSpace(req.Header.Get(a.tokenHeader))
	if token == "" {
		return "", fmt.Errorf("missing %s: %w", a.tokenHeader, ErrInterserverPeerAuth)
	}
	expectedAudience := strconv.FormatUint(selfIndexerID, 10)
	recoveredUser, err := a.validator.ValidateInterserverRequest(token, expectedAudience, req.Method, req.URL.RequestURI())
	if err != nil {
		return "", fmt.Errorf("validate interserver request (audience=%s): %w", expectedAudience, err)
	}
	if !strings.EqualFold(claimedUser, recoveredUser) {
		return "", fmt.Errorf("peer user header %q does not match token signer %q: %w", claimedUser, recoveredUser, ErrInterserverPeerAuth)
	}
	return recoveredUser, nil
}
