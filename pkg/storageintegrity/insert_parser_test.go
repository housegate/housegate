package storageintegrity

import (
	"errors"
	"testing"

	"github.com/housegate/housegate/pkg/sqlsurface"
)

// The lexer's sentinel errors are declared in pkg/sqlsurface; this package
// keeps its exported names as the same values, so errors.Is answers the same
// for callers that match on either name.
func TestScannerErrors_KeepIdentity(t *testing.T) {
	for _, tc := range []struct {
		name string
		si   error
		core error
	}{
		{"ErrBackslashEscapedIdentifier", ErrBackslashEscapedIdentifier, sqlsurface.ErrBackslashEscapedIdentifier},
		{"ErrNestedBlockComment", ErrNestedBlockComment, sqlsurface.ErrNestedBlockComment},
		{"ErrBareHash", ErrBareHash, sqlsurface.ErrScannerBareHash},
	} {
		if !errors.Is(tc.si, tc.core) || !errors.Is(tc.core, tc.si) {
			t.Errorf("%s: storageintegrity value %v is not the sqlsurface value %v", tc.name, tc.si, tc.core)
		}
	}
	if errors.Is(ErrBareHash, sqlsurface.ErrBareHash) {
		t.Error("ErrBareHash must stay distinct from sqlsurface.ErrBareHash, the error of sqlsurface.Scan")
	}
}
