package duplicates

import (
	"reflect"
	"testing"

	"github.com/VincentChalnot/cafi/internal/authz"
)

// Every method of Store that returns clusters takes the caller's authz.Scope (directly or in
// its filter): a new one without it fails here.
func TestStoreMethodsTakeAScope(t *testing.T) {
	scopeType := reflect.TypeOf(authz.Scope{})
	typ := reflect.TypeOf(&Store{})
	for i := 0; i < typ.NumMethod(); i++ {
		m := typ.Method(i)
		ok := false
		for j := 1; j < m.Type.NumIn(); j++ {
			in := m.Type.In(j)
			if in == scopeType {
				ok = true
			}
			if in.Kind() == reflect.Struct {
				if f, has := in.FieldByName("Scope"); has && f.Type == scopeType {
					ok = true
				}
			}
		}
		if !ok {
			t.Errorf("Store.%s takes no authz.Scope", m.Name)
		}
	}
}
