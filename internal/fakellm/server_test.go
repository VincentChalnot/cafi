package fakellm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

var classifySchema = map[string]any{
	"type":                 "object",
	"additionalProperties": false,
	"required":             []any{"kind", "theme", "confidence"},
	"properties": map[string]any{
		"kind":       map[string]any{"type": "string", "enum": []any{"project", "thematic_block", "mixed"}},
		"theme":      map[string]any{"type": "string", "minLength": float64(1)},
		"confidence": map[string]any{"type": "number", "minimum": float64(0), "maximum": float64(1)},
		"reasons":    map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
	},
}

func chatBody(prompt string, schema map[string]any) []byte {
	req := map[string]any{
		"model":    "qwen",
		"messages": []any{map[string]any{"role": "system", "content": "classify"}, map[string]any{"role": "user", "content": prompt}},
	}
	if schema != nil {
		req["response_format"] = map[string]any{"type": "json_schema", "json_schema": map[string]any{"name": "classification", "strict": true, "schema": schema}}
	}
	b, _ := json.Marshal(req)
	return b
}

func post(t *testing.T, url string, body []byte) (*http.Response, []byte, error) {
	t.Helper()
	resp, err := http.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return resp, data, err
}

// content extracts choices[0].message.content from a chat completion.
func content(t *testing.T, data []byte) string {
	t.Helper()
	var r struct {
		Choices []struct {
			Message struct{ Content string }
		}
	}
	if err := json.Unmarshal(data, &r); err != nil || len(r.Choices) != 1 {
		t.Fatalf("not a chat completion: %s (%v)", data, err)
	}
	return r.Choices[0].Message.Content
}

func newServer(t *testing.T, s *Server) string {
	t.Helper()
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return ts.URL
}

func TestDefaultAnswerSatisfiesSchemaAndIsDeterministic(t *testing.T) {
	s := New()
	url := newServer(t, s)
	answers := map[string]bool{}
	for _, prompt := range []string{"folder A", "folder A", "folder B", "folder C", "folder D", "folder E"} {
		resp, data, err := post(t, url+"/v1/chat/completions", chatBody(prompt, classifySchema))
		if err != nil || resp.StatusCode != 200 {
			t.Fatalf("status %v err %v: %s", resp, err, data)
		}
		var v any
		if err := json.Unmarshal([]byte(content(t, data)), &v); err != nil {
			t.Fatalf("content is not JSON: %v", err)
		}
		if err := Validate(classifySchema, v); err != nil {
			t.Fatalf("default answer violates schema: %v", err)
		}
		answers[content(t, data)] = true
		if prompt == "folder A" && len(answers) != 1 {
			t.Fatal("the same prompt gave different answers")
		}
	}
	if len(answers) < 2 {
		t.Error("enum choices never vary with the prompt")
	}
	if len(s.ChatRequests()) != 6 {
		t.Errorf("recorded %d chat requests", len(s.ChatRequests()))
	}
}

func TestScriptQueueThenRulesThenDefault(t *testing.T) {
	s := New()
	s.Script(Reply{JSON: map[string]any{"kind": "project", "theme": "Code", "confidence": 0.9}})
	s.When(Contains("Factures"), Reply{JSON: map[string]any{"kind": "thematic_block", "theme": "Factures", "confidence": 0.8}})
	url := newServer(t, s)

	ask := func(prompt string) map[string]any {
		_, data, err := post(t, url+"/v1/chat/completions", chatBody(prompt, classifySchema))
		if err != nil {
			t.Fatal(err)
		}
		var v map[string]any
		if err := json.Unmarshal([]byte(content(t, data)), &v); err != nil {
			t.Fatalf("%s", data)
		}
		return v
	}
	if got := ask("Factures EDF")["theme"]; got != "Code" { // queue wins over rule
		t.Errorf("first answer theme = %v", got)
	}
	if got := ask("Factures EDF")["theme"]; got != "Factures" {
		t.Errorf("rule answer theme = %v", got)
	}
	if got := ask("Autre")["kind"]; got == nil {
		t.Error("default answer has no kind")
	}
}

func TestScriptedAnswerContradictingSchemaIsRejected(t *testing.T) {
	s := New()
	s.Script(
		Reply{JSON: map[string]any{"kind": "banana", "theme": "x", "confidence": 0.5}},
		Reply{Content: "not json"},
		Invalid(),
	)
	url := newServer(t, s)
	for i := range 2 {
		resp, data, _ := post(t, url+"/v1/chat/completions", chatBody("p", classifySchema))
		if resp.StatusCode != 500 || !strings.Contains(string(data), "fakellm_script_error") {
			t.Errorf("script mistake %d: status %d %s", i, resp.StatusCode, data)
		}
	}
	// Invalid() is delivered as is.
	resp, data, err := post(t, url+"/v1/chat/completions", chatBody("p", classifySchema))
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("%v %v", resp, err)
	}
	var v any
	if json.Unmarshal([]byte(content(t, data)), &v) == nil {
		t.Errorf("Invalid() content parsed as JSON: %s", content(t, data))
	}
}

func TestUnavailableThenAvailable(t *testing.T) {
	s := New()
	url := newServer(t, s)
	s.SetAvailable(false)
	for _, path := range []string{"/v1/models", "/health"} {
		resp, err := http.Get(url + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Errorf("%s while down: %d", path, resp.StatusCode)
		}
	}
	resp, _, _ := post(t, url+"/v1/chat/completions", chatBody("p", nil))
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("chat while down: %d", resp.StatusCode)
	}
	s.SetAvailable(true)
	resp, data, _ := post(t, url+"/v1/chat/completions", chatBody("p", nil))
	if resp.StatusCode != 200 || content(t, data) != "ok" {
		t.Errorf("after recovery: %d %s", resp.StatusCode, data)
	}
	// The control endpoint toggles the same switch.
	if _, _, err := post(t, url+"/_fake/available", []byte(`{"available": false}`)); err != nil {
		t.Fatal(err)
	}
	resp, _, _ = post(t, url+"/v1/chat/completions", chatBody("p", nil))
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("chat after control call: %d", resp.StatusCode)
	}
}

func TestMidRequestCutAndDroppedConnection(t *testing.T) {
	s := New()
	s.Script(Reply{Content: "a fairly long answer so that there is something to cut", Fault: FaultCutMidResponse}, Reply{Fault: FaultDropConnection})
	url := newServer(t, s)

	resp, err := http.Post(url+"/v1/chat/completions", "application/json", bytes.NewReader(chatBody("p", nil)))
	if err != nil {
		t.Fatalf("headers should have been received: %v", err)
	}
	_, err = io.ReadAll(resp.Body)
	resp.Body.Close()
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("body read error = %v, want unexpected EOF", err)
	}

	_, err = http.Post(url+"/v1/chat/completions", "application/json", bytes.NewReader(chatBody("p", nil)))
	if err == nil {
		t.Error("dropped connection produced a response")
	}

	// The server survives and answers the next request.
	resp2, data, err := post(t, url+"/v1/chat/completions", chatBody("p", nil))
	if err != nil || resp2.StatusCode != 200 || content(t, data) != "ok" {
		t.Errorf("after faults: %v %v %s", resp2, err, data)
	}
}

func TestLatencyAndClientTimeout(t *testing.T) {
	s := New()
	s.Script(Reply{Content: "slow", Delay: Duration(300 * time.Millisecond)})
	url := newServer(t, s)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", url+"/v1/chat/completions", bytes.NewReader(chatBody("p", nil)))
	if _, err := http.DefaultClient.Do(req); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("client with a short timeout got %v", err)
	}

	s.SetLatency(80 * time.Millisecond)
	start := time.Now()
	resp, data, err := post(t, url+"/v1/chat/completions", chatBody("p", nil))
	if err != nil || resp.StatusCode != 200 || content(t, data) != "ok" {
		t.Fatalf("%v %v %s", resp, err, data)
	}
	if d := time.Since(start); d < 80*time.Millisecond {
		t.Errorf("answered after %v, want >= 80ms", d)
	}
}

func TestHTTPErrorModelsAuthAndStream(t *testing.T) {
	s := New(WithModels("qwen-fake", "other"), WithAPIKey("secret"))
	s.Script(Reply{Fault: FaultHTTPError, Status: 429})
	url := newServer(t, s)

	do := func(method, path string, body []byte, key string) (*http.Response, []byte) {
		req, _ := http.NewRequest(method, url+path, bytes.NewReader(body))
		if key != "" {
			req.Header.Set("Authorization", "Bearer "+key)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		return resp, data
	}
	if resp, _ := do("GET", "/v1/models", nil, ""); resp.StatusCode != 401 {
		t.Errorf("missing key: %d", resp.StatusCode)
	}
	resp, data := do("GET", "/v1/models", nil, "secret")
	var models struct{ Data []struct{ ID string } }
	if err := json.Unmarshal(data, &models); resp.StatusCode != 200 || err != nil || len(models.Data) != 2 || models.Data[0].ID != "qwen-fake" {
		t.Errorf("models: %d %s", resp.StatusCode, data)
	}
	if resp, _ := do("POST", "/v1/chat/completions", chatBody("p", nil), "secret"); resp.StatusCode != 429 {
		t.Errorf("scripted HTTP error: %d", resp.StatusCode)
	}
	streaming := bytes.Replace(chatBody("p", nil), []byte(`{`), []byte(`{"stream":true,`), 1)
	if resp, _ := do("POST", "/v1/chat/completions", streaming, "secret"); resp.StatusCode != 400 {
		t.Errorf("stream request: %d", resp.StatusCode)
	}
	if resp, _ := do("POST", "/v1/chat/completions", []byte(`{"messages":[]}`), "secret"); resp.StatusCode != 400 {
		t.Errorf("empty messages: %d", resp.StatusCode)
	}
}

func TestEmbeddings(t *testing.T) {
	s := New(WithEmbeddingDim(32))
	url := newServer(t, s)
	get := func(inputs ...string) [][]float64 {
		body, _ := json.Marshal(map[string]any{"model": "emb", "input": inputs})
		resp, data, err := post(t, url+"/v1/embeddings", body)
		if err != nil || resp.StatusCode != 200 {
			t.Fatalf("%v %v %s", resp, err, data)
		}
		var r struct {
			Data []struct{ Embedding []float64 }
		}
		if err := json.Unmarshal(data, &r); err != nil {
			t.Fatal(err)
		}
		var out [][]float64
		for _, d := range r.Data {
			out = append(out, d.Embedding)
		}
		return out
	}
	e := get("factures edf électricité", "factures edf électricité", "facture edf mars", "recette de tarte aux pommes")
	if len(e) != 4 || len(e[0]) != 32 {
		t.Fatalf("shape %d x %d", len(e), len(e[0]))
	}
	cos := func(a, b []float64) float64 {
		var s float64
		for i := range a {
			s += a[i] * b[i]
		}
		return s
	}
	if math.Abs(cos(e[0], e[0])-1) > 1e-9 || cos(e[0], e[1]) < 0.999999 {
		t.Error("vectors are not unit length or not deterministic")
	}
	if cos(e[0], e[2]) <= cos(e[0], e[3]) {
		t.Errorf("related texts (%.2f) should be closer than unrelated (%.2f)", cos(e[0], e[2]), cos(e[0], e[3]))
	}
}

func TestFromScript(t *testing.T) {
	s, err := FromScript([]byte(`{
		"models": ["m1"],
		"latency": "1ms",
		"queue": [{"json": {"kind": "mixed", "theme": "x", "confidence": 1}}, {"fault": "unavailable"}],
		"rules": [{"contains": "tmp", "reply": {"content": "rule"}}]
	}`))
	if err != nil {
		t.Fatal(err)
	}
	url := newServer(t, s)
	_, data, _ := post(t, url+"/v1/chat/completions", chatBody("whatever", classifySchema))
	if !strings.Contains(content(t, data), `"mixed"`) {
		t.Errorf("queue reply: %s", data)
	}
	if resp, _, _ := post(t, url+"/v1/chat/completions", chatBody("whatever", nil)); resp.StatusCode != 503 {
		t.Errorf("queued fault: %d", resp.StatusCode)
	}
	_, data, _ = post(t, url+"/v1/chat/completions", chatBody("a tmp folder", nil))
	if content(t, data) != "rule" {
		t.Errorf("rule: %s", data)
	}
	if _, err := FromScript([]byte(`{"modles": []}`)); err == nil {
		t.Error("unknown field accepted")
	}
}

func TestValidate(t *testing.T) {
	schema := map[string]any{
		"type":     "object",
		"required": []any{"a"},
		"properties": map[string]any{
			"a": map[string]any{"type": "integer", "minimum": float64(1)},
			"b": map[string]any{"type": []any{"string", "null"}},
			"c": map[string]any{"$ref": "#/$defs/tag"},
		},
		"additionalProperties": false,
		"$defs":                map[string]any{"tag": map[string]any{"type": "string", "pattern": "^t-"}},
	}
	cases := []struct {
		doc string
		ok  bool
	}{
		{`{"a": 1}`, true},
		{`{"a": 1, "b": null, "c": "t-x"}`, true},
		{`{}`, false},
		{`{"a": 0}`, false},
		{`{"a": 1.5}`, false},
		{`{"a": 1, "z": 1}`, false},
		{`{"a": 1, "c": "x"}`, false},
		{`{"a": 1, "b": 3}`, false},
		{`[]`, false},
	}
	for _, c := range cases {
		var v any
		if err := json.Unmarshal([]byte(c.doc), &v); err != nil {
			t.Fatal(err)
		}
		if err := Validate(schema, v); (err == nil) != c.ok {
			t.Errorf("%s: err=%v, want ok=%v", c.doc, err, c.ok)
		}
	}
}
