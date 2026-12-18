package authn

import (
	"fmt"
	"reflect"
	"strings"
)

// expandConfig replaces ${NAME} in every string setting of c with the value of
// the environment variable NAME, so that deployment-specific values (the public
// URL, the issuer, the client id, the login groups) stay out of the file.
//
// An unset or empty variable is an error naming the variable: a setting is never
// silently empty. The settings that already name a variable (the `*_env` ones)
// are left alone, and only the variable's name ever appears in an error, never
// its value. `$NAME` and a `$` that does not open `${` are literal.
func expandConfig(c *Config, getenv func(string) string) error {
	return expandValue(reflect.ValueOf(c).Elem(), "", getenv)
}

func expandValue(v reflect.Value, path string, getenv func(string) string) error {
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		return expandValue(v.Elem(), path, getenv)
	case reflect.Struct:
		t := v.Type()
		for i := 0; i < t.NumField(); i++ {
			key := strings.Split(t.Field(i).Tag.Get("toml"), ",")[0]
			if key == "" || key == "-" {
				continue
			}
			p := key
			if path != "" {
				p = path + "." + key
			}
			if strings.HasSuffix(key, "_env") {
				continue
			}
			if err := expandValue(v.Field(i), p, getenv); err != nil {
				return err
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			if err := expandValue(v.Index(i), fmt.Sprintf("%s[%d]", path, i), getenv); err != nil {
				return err
			}
		}
	case reflect.String:
		out, err := expandString(v.String(), path, getenv)
		if err != nil {
			return err
		}
		v.SetString(out)
	}
	return nil
}

func expandString(s, path string, getenv func(string) string) (string, error) {
	if !strings.Contains(s, "${") {
		return s, nil
	}
	var b strings.Builder
	for {
		i := strings.Index(s, "${")
		if i < 0 {
			b.WriteString(s)
			return b.String(), nil
		}
		b.WriteString(s[:i])
		s = s[i+2:]
		j := strings.IndexByte(s, '}')
		if j < 0 {
			return "", fmt.Errorf("%s: unterminated ${ (write ${NAME})", path)
		}
		name := s[:j]
		if !validEnvName(name) {
			return "", fmt.Errorf("%s: ${...} must hold an environment variable name such as ${CAFI_PUBLIC_URL}", path)
		}
		val := getenv(name)
		if val == "" {
			return "", fmt.Errorf("%s: environment variable %s is unset or empty", path, name)
		}
		b.WriteString(val)
		s = s[j+1:]
	}
}

func validEnvName(n string) bool {
	if n == "" {
		return false
	}
	for i, r := range n {
		switch {
		case r == '_', r >= 'A' && r <= 'Z', r >= 'a' && r <= 'z':
		case r >= '0' && r <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}
