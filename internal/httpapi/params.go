package httpapi

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
)

// maxBody bounds request bodies.
const maxBody = 1 << 20

// query reads query parameters and rejects unknown ones (spec 02 §3): a typo
// in a parameter name must surface as an error, not be ignored.
type query struct {
	v   url.Values
	err *apiError
}

func newQuery(r *http.Request, allowed ...string) *query {
	q := &query{v: r.URL.Query()}
	ok := map[string]bool{}
	for _, a := range allowed {
		ok[a] = true
	}
	var unknown []string
	for k := range q.v {
		if !ok[k] {
			unknown = append(unknown, k)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		q.err = errf(http.StatusBadRequest, CodeBadRequest, "unknown query parameter(s): "+strings.Join(unknown, ", ")).
			with("allowed", sortedKeys(ok))
	}
	return q
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func (q *query) fail(e *apiError) {
	if q.err == nil {
		q.err = e
	}
}

func (q *query) str(name string) string { return q.v.Get(name) }

// integer reads an integer in [min, max], def when absent.
func (q *query) integer(name string, def, min, max int) int {
	s := q.v.Get(name)
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		q.fail(errf(http.StatusBadRequest, CodeBadRequest, fmt.Sprintf("%s must be an integer", name)))
		return def
	}
	if n < min || n > max {
		q.fail(errf(http.StatusUnprocessableEntity, CodeInvalidQuery, fmt.Sprintf("%s must be between %d and %d", name, min, max)).
			with("parameter", name).with("min", min).with("max", max))
		return def
	}
	return n
}

// enum reads a value among allowed, def when absent.
func (q *query) enum(name, def string, allowed ...string) string {
	s := q.v.Get(name)
	if s == "" {
		return def
	}
	for _, a := range allowed {
		if s == a {
			return s
		}
	}
	q.fail(errf(http.StatusUnprocessableEntity, CodeInvalidQuery, fmt.Sprintf("%s must be one of %s", name, strings.Join(allowed, ", "))).
		with("parameter", name).with("allowed", allowed))
	return def
}

// decodeBody decodes a JSON body strictly: unknown fields and trailing data
// are rejected.
func decodeBody(w http.ResponseWriter, r *http.Request, dst any) *apiError {
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var tooBig *http.MaxBytesError
		if asMaxBytes(err, &tooBig) {
			return errf(http.StatusRequestEntityTooLarge, codeRequestTooLarge, "request body too large")
		}
		return errf(http.StatusBadRequest, CodeBadRequest, "invalid JSON body: "+err.Error())
	}
	if _, err := dec.Token(); err != io.EOF {
		return errf(http.StatusBadRequest, CodeBadRequest, "invalid JSON body: unexpected data after the document")
	}
	return nil
}

// decodeOptionalBody is decodeBody for requests whose body may be left out.
func decodeOptionalBody(w http.ResponseWriter, r *http.Request, dst any) *apiError {
	r.Body = http.MaxBytesReader(w, r.Body, maxBody)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return errf(http.StatusRequestEntityTooLarge, codeRequestTooLarge, "request body too large")
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	r.Body = io.NopCloser(strings.NewReader(string(raw)))
	return decodeBody(w, r, dst)
}

// normalizePath cleans a folder path the way the index stores it: no leading
// or trailing slash, "" for the root.
func normalizePath(p string) (string, *apiError) {
	p = strings.Trim(p, "/")
	if p == "" {
		return "", nil
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", errf(http.StatusUnprocessableEntity, CodeInvalidQuery, "path must not contain empty, . or .. segments").with("parameter", "path")
		}
	}
	return p, nil
}
