package fakellm

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"regexp"
	"sort"
	"strings"
)

// Validate checks v (a value decoded by encoding/json into any) against a JSON
// schema. It supports the subset that constrained decoding backends (OpenAI
// structured outputs, llama.cpp grammars) accept in practice: type, enum,
// const, properties, required, additionalProperties (boolean or schema), items,
// minItems, maxItems, minLength, maxLength, pattern, minimum, maximum, anyOf,
// oneOf, and local $ref ("#/$defs/x", "#/definitions/x"). Other keywords are
// ignored.
func Validate(schema map[string]any, v any) error {
	return validate(schema, schema, v, "$")
}

func resolveRef(root, s map[string]any) (map[string]any, error) {
	ref, ok := s["$ref"].(string)
	if !ok {
		return s, nil
	}
	if !strings.HasPrefix(ref, "#/") {
		return nil, fmt.Errorf("unsupported $ref %q", ref)
	}
	var cur any = root
	for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("unresolvable $ref %q", ref)
		}
		cur = m[part]
	}
	m, ok := cur.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("unresolvable $ref %q", ref)
	}
	return m, nil
}

func validate(root, s map[string]any, v any, at string) error {
	s, err := resolveRef(root, s)
	if err != nil {
		return err
	}
	if alts, ok := s["anyOf"].([]any); ok {
		return validateAlternatives(root, alts, v, at, false)
	}
	if alts, ok := s["oneOf"].([]any); ok {
		return validateAlternatives(root, alts, v, at, true)
	}
	if c, ok := s["const"]; ok && !jsonEqual(c, v) {
		return fmt.Errorf("%s: want constant %v, got %v", at, c, v)
	}
	if enum, ok := s["enum"].([]any); ok {
		found := false
		for _, e := range enum {
			if jsonEqual(e, v) {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("%s: %v is not one of %v", at, v, enum)
		}
	}
	if t, ok := s["type"]; ok {
		if !typeMatches(t, v) {
			return fmt.Errorf("%s: want type %v, got %s", at, t, jsonType(v))
		}
	}
	switch x := v.(type) {
	case map[string]any:
		props, _ := s["properties"].(map[string]any)
		if req, ok := s["required"].([]any); ok {
			for _, r := range req {
				if name, _ := r.(string); name != "" {
					if _, present := x[name]; !present {
						return fmt.Errorf("%s: missing required property %q", at, name)
					}
				}
			}
		}
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if ps, ok := props[k].(map[string]any); ok {
				if err := validate(root, ps, x[k], at+"."+k); err != nil {
					return err
				}
				continue
			}
			switch ap := s["additionalProperties"].(type) {
			case bool:
				if !ap {
					return fmt.Errorf("%s: unexpected property %q", at, k)
				}
			case map[string]any:
				if err := validate(root, ap, x[k], at+"."+k); err != nil {
					return err
				}
			}
		}
	case []any:
		if n, ok := num(s["minItems"]); ok && float64(len(x)) < n {
			return fmt.Errorf("%s: %d items, want at least %v", at, len(x), n)
		}
		if n, ok := num(s["maxItems"]); ok && float64(len(x)) > n {
			return fmt.Errorf("%s: %d items, want at most %v", at, len(x), n)
		}
		if is, ok := s["items"].(map[string]any); ok {
			for i, e := range x {
				if err := validate(root, is, e, fmt.Sprintf("%s[%d]", at, i)); err != nil {
					return err
				}
			}
		}
	case string:
		l := float64(len([]rune(x)))
		if n, ok := num(s["minLength"]); ok && l < n {
			return fmt.Errorf("%s: string shorter than %v", at, n)
		}
		if n, ok := num(s["maxLength"]); ok && l > n {
			return fmt.Errorf("%s: string longer than %v", at, n)
		}
		if p, ok := s["pattern"].(string); ok {
			re, err := regexp.Compile(p)
			if err != nil {
				return fmt.Errorf("%s: bad pattern %q: %w", at, p, err)
			}
			if !re.MatchString(x) {
				return fmt.Errorf("%s: %q does not match %q", at, x, p)
			}
		}
	case float64:
		if n, ok := num(s["minimum"]); ok && x < n {
			return fmt.Errorf("%s: %v below minimum %v", at, x, n)
		}
		if n, ok := num(s["maximum"]); ok && x > n {
			return fmt.Errorf("%s: %v above maximum %v", at, x, n)
		}
	}
	return nil
}

func validateAlternatives(root map[string]any, alts []any, v any, at string, exactlyOne bool) error {
	matches := 0
	var first error
	for _, a := range alts {
		as, ok := a.(map[string]any)
		if !ok {
			continue
		}
		if err := validate(root, as, v, at); err == nil {
			matches++
		} else if first == nil {
			first = err
		}
	}
	switch {
	case matches == 0:
		return fmt.Errorf("%s: matches none of the alternatives (%v)", at, first)
	case exactlyOne && matches > 1:
		return fmt.Errorf("%s: matches %d alternatives, want exactly one", at, matches)
	}
	return nil
}

func num(v any) (float64, bool) {
	f, ok := v.(float64)
	return f, ok
}

func jsonType(v any) string {
	switch x := v.(type) {
	case nil:
		return "null"
	case bool:
		return "boolean"
	case float64:
		if x == float64(int64(x)) {
			return "integer"
		}
		return "number"
	case string:
		return "string"
	case []any:
		return "array"
	default:
		return "object"
	}
}

func typeMatches(t any, v any) bool {
	switch tt := t.(type) {
	case string:
		got := jsonType(v)
		return got == tt || (tt == "number" && got == "integer")
	case []any:
		for _, one := range tt {
			if typeMatches(one, v) {
				return true
			}
		}
	}
	return false
}

func jsonEqual(a, b any) bool {
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	return string(ja) == string(jb)
}

// Generate builds a deterministic instance of a schema: the same schema and
// seed always give the same value, and different seeds spread over enum
// choices. Every declared property is emitted.
func Generate(schema map[string]any, seed string) any {
	return generate(schema, schema, seed, "$", 0)
}

func pick(seed, at string, n int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(seed + "\x00" + at))
	return int(h.Sum32() % uint32(n))
}

func generate(root, s map[string]any, seed, at string, depth int) any {
	if depth > 8 {
		return nil
	}
	s, err := resolveRef(root, s)
	if err != nil {
		return nil
	}
	if c, ok := s["const"]; ok {
		return c
	}
	if enum, ok := s["enum"].([]any); ok && len(enum) > 0 {
		return enum[pick(seed, at, len(enum))]
	}
	for _, key := range []string{"anyOf", "oneOf"} {
		if alts, ok := s[key].([]any); ok && len(alts) > 0 {
			if as, ok := alts[0].(map[string]any); ok {
				return generate(root, as, seed, at, depth+1)
			}
		}
	}
	t := s["type"]
	if ts, ok := t.([]any); ok && len(ts) > 0 {
		t = ts[0]
	}
	if t == nil && s["properties"] != nil {
		t = "object"
	}
	switch t {
	case "object":
		props, _ := s["properties"].(map[string]any)
		out := map[string]any{}
		for k, p := range props {
			if ps, ok := p.(map[string]any); ok {
				out[k] = generate(root, ps, seed, at+"."+k, depth+1)
			}
		}
		return out
	case "array":
		n := 1
		if m, ok := num(s["minItems"]); ok {
			n = int(m)
		}
		if m, ok := num(s["maxItems"]); ok && float64(n) > m {
			n = int(m)
		}
		out := make([]any, 0, n)
		if is, ok := s["items"].(map[string]any); ok {
			for i := range n {
				out = append(out, generate(root, is, seed, fmt.Sprintf("%s[%d]", at, i), depth+1))
			}
		}
		return out
	case "string":
		str := "exemple"
		if m, ok := num(s["minLength"]); ok {
			for float64(len([]rune(str))) < m {
				str += "x"
			}
		}
		if m, ok := num(s["maxLength"]); ok && float64(len([]rune(str))) > m {
			str = string([]rune(str)[:int(m)])
		}
		return str
	case "integer", "number":
		if m, ok := num(s["minimum"]); ok {
			return m
		}
		return float64(0)
	case "boolean":
		return false
	}
	return nil
}
