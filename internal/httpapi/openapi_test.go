package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/VincentChalnot/cafi/internal/duplicates"
)

type openAPI map[string]any

func loadOpenAPI(t *testing.T) openAPI {
	t.Helper()
	data, err := os.ReadFile("../../api/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("api/openapi.yaml: %v", err)
	}
	return openAPI(doc)
}

func (d openAPI) lookup(ref string) map[string]any {
	var cur any = map[string]any(d)
	for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
		m, _ := cur.(map[string]any)
		cur = m[part]
	}
	m, _ := cur.(map[string]any)
	return m
}

// operations returns "METHOD /path" for every operation of the document.
func (d openAPI) operations() []string {
	var out []string
	paths, _ := d["paths"].(map[string]any)
	for p, item := range paths {
		for method := range item.(map[string]any) {
			out = append(out, strings.ToUpper(method)+" "+p)
		}
	}
	sort.Strings(out)
	return out
}

// The OpenAPI document is a contract artifact (spec 03 §1): it must describe
// exactly the routes the server serves.
func TestOpenAPIDescribesTheRoutes(t *testing.T) {
	doc := loadOpenAPI(t)
	routes := New(Config{}).Routes()
	sort.Strings(routes)
	if got, want := strings.Join(doc.operations(), "\n"), strings.Join(routes, "\n"); got != want {
		t.Errorf("OpenAPI operations differ from the routes.\nOpenAPI:\n%s\nRoutes:\n%s", got, want)
	}
}

func TestOpenAPIReferencesResolve(t *testing.T) {
	doc := loadOpenAPI(t)
	var walk func(v any, at string)
	walk = func(v any, at string) {
		switch x := v.(type) {
		case map[string]any:
			if ref, ok := x["$ref"].(string); ok && doc.lookup(ref) == nil {
				t.Errorf("%s: unresolved reference %s", at, ref)
			}
			for k, c := range x {
				walk(c, at+"/"+k)
			}
		case []any:
			for i, c := range x {
				walk(c, fmt.Sprintf("%s/%d", at, i))
			}
		}
	}
	walk(map[string]any(doc), "#")
}

// schemaErrors validates a decoded JSON value against a subset of OpenAPI
// schema (type, nullable, required, properties, additionalProperties, items,
// enum). It exists to catch drift between the handlers and the document.
func (d openAPI) schemaErrors(schema map[string]any, v any, at string) []string {
	if ref, ok := schema["$ref"].(string); ok {
		schema = d.lookup(ref)
	}
	if v == nil {
		if n, _ := schema["nullable"].(bool); n {
			return nil
		}
		return []string{at + ": null is not allowed"}
	}
	var errs []string
	if enum, ok := schema["enum"].([]any); ok {
		found := false
		for _, e := range enum {
			if fmt.Sprint(e) == fmt.Sprint(v) {
				found = true
			}
		}
		if !found {
			errs = append(errs, fmt.Sprintf("%s: %v not in %v", at, v, enum))
		}
	}
	switch schema["type"] {
	case "object":
		m, ok := v.(map[string]any)
		if !ok {
			return append(errs, at+": not an object")
		}
		if req, ok := schema["required"].([]any); ok {
			for _, r := range req {
				if _, present := m[r.(string)]; !present {
					errs = append(errs, at+": missing required property "+r.(string))
				}
			}
		}
		props, _ := schema["properties"].(map[string]any)
		for k, val := range m {
			if ps, ok := props[k].(map[string]any); ok {
				errs = append(errs, d.schemaErrors(ps, val, at+"."+k)...)
			} else if ap, ok := schema["additionalProperties"].(map[string]any); ok {
				errs = append(errs, d.schemaErrors(ap, val, at+"."+k)...)
			}
		}
	case "array":
		a, ok := v.([]any)
		if !ok {
			return append(errs, at+": not an array")
		}
		if items, ok := schema["items"].(map[string]any); ok {
			for i, e := range a {
				errs = append(errs, d.schemaErrors(items, e, fmt.Sprintf("%s[%d]", at, i))...)
			}
		}
	case "string":
		if _, ok := v.(string); !ok {
			errs = append(errs, at+": not a string")
		}
	case "integer":
		if f, ok := v.(float64); !ok || f != float64(int64(f)) {
			errs = append(errs, fmt.Sprintf("%s: %v is not an integer", at, v))
		}
	case "number":
		if _, ok := v.(float64); !ok {
			errs = append(errs, at+": not a number")
		}
	case "boolean":
		if _, ok := v.(bool); !ok {
			errs = append(errs, at+": not a boolean")
		}
	}
	return errs
}

// responseSchema returns the 200 (or given status) JSON schema of an operation.
func (d openAPI) responseSchema(method, path, status string) map[string]any {
	op := d["paths"].(map[string]any)[path].(map[string]any)[strings.ToLower(method)].(map[string]any)
	resp := op["responses"].(map[string]any)[status].(map[string]any)
	if ref, ok := resp["$ref"].(string); ok {
		resp = d.lookup(ref)
	}
	content := resp["content"].(map[string]any)["application/json"].(map[string]any)
	return content["schema"].(map[string]any)
}

// Live responses must satisfy the schemas of the document, successes and
// errors alike.
func TestResponsesMatchOpenAPI(t *testing.T) {
	e := newEnv(t, nil)
	doc := loadOpenAPI(t)
	root := e.folder("home", "")
	id := itoa(int(root["id"].(float64)))
	// Duplicate clusters: blobA is at two paths, so there is one exact cluster.
	if _, err := duplicates.BuildClusters(context.Background(), e.d.Pool, duplicates.BuildOptions{}); err != nil {
		t.Fatal(err)
	}
	cl := e.get("/api/v1/duplicates/clusters?kind=exact")
	e.expect(cl, 200, "")
	clusters := list(cl.body["clusters"])
	if len(clusters) == 0 {
		t.Fatalf("no exact cluster: %s", cl.raw)
	}
	clusterID := itoa(int(clusters[0].(map[string]any)["id"].(float64)))

	for _, c := range []struct {
		method, pattern, url, body string
		status                     int
	}{
		{"GET", "/healthz", "/healthz", "", 200},
		{"GET", "/readyz", "/readyz", "", 200},
		{"GET", "/api/v1/session", "/api/v1/session", "", 200},
		{"GET", "/api/v1/sources", "/api/v1/sources", "", 200},
		{"GET", "/api/v1/stats", "/api/v1/stats", "", 200},
		{"GET", "/api/v1/sources/{code}/folder", "/api/v1/sources/home/folder?path=docs", "", 200},
		{"GET", "/api/v1/sources/{code}/folder/chain", "/api/v1/sources/home/folder/chain?path=docs/2024&limit=2&order=-size", "", 200},
		{"GET", "/api/v1/folders", "/api/v1/folders?q=docs", "", 200},
		{"GET", "/api/v1/projects", "/api/v1/projects?role=any", "", 200},
		{"GET", "/api/v1/folders/{id}", "/api/v1/folders/" + id, "", 200},
		{"GET", "/api/v1/folders/{id}/children", "/api/v1/folders/" + id + "/children", "", 200},
		{"GET", "/api/v1/folders/{id}/files", "/api/v1/folders/" + id + "/files", "", 200},
		{"POST", "/api/v1/search", "/api/v1/search", `{"q": "acme", "facets": ["mime_type", "source", "mtime_year"]}`, 200},
		{"POST", "/api/v1/search", "/api/v1/search", `{}`, 200},
		{"GET", "/api/v1/blobs/{blake3}", "/api/v1/blobs/blobA", "", 200},
		{"GET", "/api/v1/duplicates", "/api/v1/duplicates", "", 200},
		{"GET", "/api/v1/duplicates/clusters", "/api/v1/duplicates/clusters", "", 200},
		{"GET", "/api/v1/duplicates/clusters/{id}", "/api/v1/duplicates/clusters/" + clusterID, "", 200},
		{"GET", "/api/v1/blobs/{blake3}/duplicates", "/api/v1/blobs/" + strings.Repeat("0", 64) + "/duplicates", "", 404},
	} {
		token := e.token
		if c.url == "/healthz" || c.url == "/readyz" {
			token = ""
		}
		r := e.do(c.method, c.url, c.body, token)
		e.expect(r, c.status, "")
		raw, _ := json.Marshal(r.body)
		var v any
		_ = json.Unmarshal(raw, &v)
		schema := doc.responseSchema(c.method, c.pattern, fmt.Sprint(c.status))
		if errs := doc.schemaErrors(schema, v, c.method+" "+c.url); len(errs) > 0 {
			t.Errorf("%s %s does not match the OpenAPI schema:\n  %s\n%s", c.method, c.url, strings.Join(errs, "\n  "), r.raw)
		}
	}

	// Errors share one envelope.
	for _, url := range []string{"/api/v1/folders/99999", "/api/v1/sources/home/folder?path=zzz", "/api/v1/sources?nope=1"} {
		r := e.get(url)
		var v any
		_ = json.Unmarshal(r.raw, &v)
		errSchema := doc.lookup("#/components/schemas/Error")
		if errs := doc.schemaErrors(errSchema, v, url); len(errs) > 0 {
			t.Errorf("error body of %s: %v", url, errs)
		}
	}
}
