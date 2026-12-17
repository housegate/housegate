package module_test

import (
	"reflect"
	"testing"

	"github.com/housegate/housegate/pkg/module"
	"github.com/housegate/housegate/pkg/rewriter"
)

// inert implements the three interfaces with nothing but zero values.
type (
	inert       struct{}
	inertServer struct{}
	inertAgent  struct{}
)

var _ module.Module = inert{}

func (inert) Name() string                                              { return "inert" }
func (inert) BeginServer(module.ServerEnv) (module.ServerModule, error) { return inertServer{}, nil }
func (inert) BeginAgent(module.AgentEnv) (module.AgentModule, error)    { return inertAgent{}, nil }

func (inertServer) RewriterOptions() (o *rewriter.StorageIntegrityOptions)               { return }
func (inertServer) Contribute() (c module.ServerContribution, err error)                 { return }
func (inertAgent) Contribute(module.AgentChainEnv) (c module.AgentContribution, _ error) { return }

// TestContributionZeroValueIsInert: a module sets only what it adds, so every
// field of a contribution has to have a nil that means "not set". A field
// without one (a number, a bool, a struct) could not be told from a value that a
// module chose. The root package tests that the builders accept the zero values.
func TestContributionZeroValueIsInert(t *testing.T) {
	server, err := inertServer{}.Contribute()
	if err != nil {
		t.Fatal(err)
	}
	agent, err := inertAgent{}.Contribute(module.AgentChainEnv{})
	if err != nil {
		t.Fatal(err)
	}
	for _, contribution := range []any{server, agent} {
		v := reflect.ValueOf(contribution)
		for i := range v.NumField() {
			name := v.Type().String() + "." + v.Type().Field(i).Name
			switch v.Field(i).Kind() {
			case reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
				if !v.Field(i).IsNil() {
					t.Errorf("the zero value of %s is not nil", name)
				}
			default:
				t.Errorf("%s is a %s, which has no nil that means \"not set\"", name, v.Field(i).Kind())
			}
		}
	}
}
