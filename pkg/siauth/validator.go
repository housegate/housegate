package siauth

import (
	"context"

	"github.com/housegate/housegate/pkg/auth"
)

// Validator applies an auth.EthValidator's ingress policy to the
// storage-integrity token lanes: statement v2 and v3 and snapshot-query
// control v1 and v2. Each lane's method verifies the token as the lane defines
// and then checks its age against the validator's MaxTokenAge and its signer
// against the validator's AllowedAddresses.
//
// Both values are read from the auth.EthValidator on every call, so a change
// made to it after NewValidator takes effect on the next call. The lane
// methods read no other field: Enabled and AllowNoAuth do not switch them off.
type Validator struct {
	eth *auth.EthValidator
}

// NewValidator returns a Validator over v. v must not be nil: the Validator
// reads it on every call and does not check it.
func NewValidator(v *auth.EthValidator) *Validator {
	return &Validator{eth: v}
}

// ValidateQuery is the underlying auth.EthValidator's ValidateQuery, unchanged.
// It makes a Validator an auth.Validator, so that the one value given to the
// storage-integrity ingress authenticates the query token and the statement
// token under the same policy.
func (v *Validator) ValidateQuery(ctx context.Context, meta auth.QueryMeta) (auth.ValidationResult, error) {
	return v.eth.ValidateQuery(ctx, meta)
}

// ValidateQueryPurpose is the underlying auth.EthValidator's
// ValidateQueryPurpose, unchanged. The storage-integrity ingress requires it
// of its validator whenever it is configured with a query purpose.
func (v *Validator) ValidateQueryPurpose(ctx context.Context, meta auth.QueryMeta, expectedPurpose string) (auth.ValidationResult, error) {
	return v.eth.ValidateQueryPurpose(ctx, meta, expectedPurpose)
}

// Compile-time guard: the ingress takes its validator as an auth.Validator.
var _ auth.Validator = (*Validator)(nil)
