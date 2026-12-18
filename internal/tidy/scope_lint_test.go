package tidy

import (
	"reflect"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
)

// systemMethods run as the system over whole plans: no caller's view applies to them.
var systemMethods = map[string]string{
	"Sweep":      "staleness is a fact of the index, flagged for every plan; reads are filtered by the reader's scope",
	"SweepAll":   "the same, after a rebuild or periodically",
	"ClusterKey": "an identifier of a cluster, computed from its members; callers check the cluster is visible first",
}

// Every Store method that reads or changes a plan takes the caller's authz.Scope: a new one without
// it fails here, until it is listed above with its reason.
func TestStoreMethodsTakeAScope(t *testing.T) {
	scopeType := reflect.TypeOf(authz.Scope{})
	typ := reflect.TypeOf(&Store{})
	for i := 0; i < typ.NumMethod(); i++ {
		m := typ.Method(i)
		if _, ok := systemMethods[m.Name]; ok {
			continue
		}
		has := false
		for j := 1; j < m.Type.NumIn(); j++ {
			if m.Type.In(j) == scopeType {
				has = true
			}
		}
		if !has {
			t.Errorf("Store.%s takes no authz.Scope: add it, or list the method in systemMethods with its reason", m.Name)
		}
	}
	for name := range systemMethods {
		if _, ok := typ.MethodByName(name); !ok {
			t.Errorf("systemMethods lists %s, which no longer exists", name)
		}
	}
}
