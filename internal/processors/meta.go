package processors

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Meta is one metadata value. Value is always set; Num and TS are set when the
// value parses as a number or a timestamp, so the API can range-filter.
type Meta struct {
	Key   string
	Value string
	Num   *float64
	TS    *time.Time
}

var timeLayouts = []string{
	time.RFC3339Nano, time.RFC3339,
	"2006:01:02 15:04:05Z07:00", "2006:01:02 15:04:05",
	"2006-01-02 15:04:05", "2006-01-02T15:04:05",
}

func typed(key, v string) Meta {
	m := Meta{Key: key, Value: v}
	if f, err := strconv.ParseFloat(v, 64); err == nil && !strings.ContainsAny(v, "nNiI") { // not NaN/Inf
		m.Num = &f
		return m
	}
	if len(v) >= 10 && v[0] >= '1' && v[0] <= '2' {
		for _, l := range timeLayouts {
			if t, err := time.Parse(l, v); err == nil {
				t = t.UTC()
				m.TS = &t
				break
			}
		}
	}
	return m
}

// maxMetaValue bounds one value: a metadata field is not a place for blobs.
const maxMetaValue = 4096

// ParseMetadata flattens a JSON document into key/value pairs: nested objects
// join their keys with ".", array elements are numbered (streams.0.codec_name),
// null is dropped. pointer ("/0/result") selects the part to flatten first.
func ParseMetadata(doc []byte, pointer, prefix string) ([]Meta, error) {
	dec := json.NewDecoder(bytes.NewReader(doc))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return nil, fmt.Errorf("output is not JSON: %w", err)
	}
	if pointer != "" {
		for _, seg := range strings.Split(strings.TrimPrefix(pointer, "/"), "/") {
			seg = strings.ReplaceAll(strings.ReplaceAll(seg, "~1", "/"), "~0", "~")
			switch n := root.(type) {
			case map[string]any:
				root = n[seg]
			case []any:
				i, err := strconv.Atoi(seg)
				if err != nil || i < 0 || i >= len(n) {
					return nil, fmt.Errorf("json_pointer %q: no element %q", pointer, seg)
				}
				root = n[i]
			default:
				return nil, fmt.Errorf("json_pointer %q: cannot descend into %q", pointer, seg)
			}
			if root == nil {
				return nil, fmt.Errorf("json_pointer %q: nothing at %q", pointer, seg)
			}
		}
	}
	var out []Meta
	var walk func(key string, v any)
	walk = func(key string, v any) {
		switch n := v.(type) {
		case map[string]any:
			keys := make([]string, 0, len(n))
			for k := range n {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				walk(join(key, k), n[k])
			}
		case []any:
			for i, e := range n {
				walk(join(key, strconv.Itoa(i)), e)
			}
		case nil:
		case string:
			if s := strings.TrimSpace(cleanText([]byte(n))); s != "" {
				if len(s) > maxMetaValue {
					s = s[:maxMetaValue]
				}
				out = append(out, typed(key, s))
			}
		case json.Number:
			out = append(out, typed(key, n.String()))
		case bool:
			out = append(out, Meta{Key: key, Value: strconv.FormatBool(n)})
		}
	}
	walk("", root)
	// The prefix is a plain string: "exif." + "Make".
	for i := range out {
		out[i].Key = prefix + out[i].Key
	}
	return out, nil
}

func join(a, b string) string {
	if a == "" {
		return b
	}
	return a + "." + b
}
