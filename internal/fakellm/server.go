// Package fakellm is a deterministic, scriptable fake of an OpenAI-compatible
// HTTP API (the subset llama.cpp and OpenAI share: /v1/chat/completions with
// JSON-schema constrained output, /v1/models, /v1/embeddings). It exists so CI
// can exercise LLM clients without a model: scripted answers, but also
// unavailability, latency, a connection cut in the middle of a response, and
// invalid JSON.
//
// Use Handler with httptest.NewServer in Go tests, or cmd/cafi-fakellm for a
// standalone process (docker compose, manual runs).
package fakellm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// DefaultModel is the model id reported by /v1/models when none is configured.
const DefaultModel = "fake-model"

// Fault is a way for the server to misbehave.
type Fault string

const (
	FaultNone Fault = ""
	// FaultUnavailable answers 503 with an OpenAI-style error body.
	FaultUnavailable Fault = "unavailable"
	// FaultHTTPError answers Reply.Status (default 500) with an error body.
	FaultHTTPError Fault = "http_error"
	// FaultDropConnection closes the connection without sending anything.
	FaultDropConnection Fault = "drop_connection"
	// FaultCutMidResponse sends the status line, the headers and the first
	// half of the body, then closes the connection: the client sees an
	// unexpected EOF while reading a response that promised more bytes.
	FaultCutMidResponse Fault = "cut_mid_response"
)

// Reply is what the server does for one chat completion request.
type Reply struct {
	// Content is the assistant message verbatim.
	Content string `json:"content,omitempty"`
	// JSON, when non-nil, is marshalled and used as Content.
	JSON any `json:"json,omitempty"`
	// Raw disables the schema check on Content: set it for answers that are
	// deliberately wrong (see Invalid).
	Raw bool `json:"raw,omitempty"`
	// Delay is waited before answering. It stops early if the client gives
	// up, so a Delay longer than the client timeout simulates a hang.
	Delay Duration `json:"delay,omitempty"`
	// Fault makes the server misbehave instead of answering.
	Fault Fault `json:"fault,omitempty"`
	// Status is the HTTP status for FaultHTTPError.
	Status int `json:"status,omitempty"`
	// FinishReason defaults to "stop".
	FinishReason string `json:"finish_reason,omitempty"`
}

// Invalid is a reply whose content is not valid JSON (truncated mid-object, as
// a model that ran out of tokens would produce).
func Invalid() Reply {
	return Reply{Content: `{"kind": "project", "theme": "Dév`, Raw: true, FinishReason: "length"}
}

// Duration is a time.Duration that JSON-decodes from a string like "250ms".
type Duration time.Duration

// UnmarshalJSON accepts "1s"-style strings or integer milliseconds.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		v, err := time.ParseDuration(s)
		*d = Duration(v)
		return err
	}
	var ms int64
	if err := json.Unmarshal(b, &ms); err != nil {
		return err
	}
	*d = Duration(time.Duration(ms) * time.Millisecond)
	return nil
}

// MarshalJSON encodes the duration as a string.
func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(time.Duration(d).String()) }

// Matcher selects the requests a rule applies to.
type Matcher func(*ChatRequest) bool

// Contains matches requests whose messages contain text (case-sensitive).
func Contains(text string) Matcher {
	return func(r *ChatRequest) bool {
		for _, m := range r.Messages {
			if strings.Contains(m.Content, text) {
				return true
			}
		}
		return false
	}
}

// Always matches every request.
func Always() Matcher { return func(*ChatRequest) bool { return true } }

type rule struct {
	match Matcher
	reply Reply
}

// Request is a request received by the server.
type Request struct {
	Method string
	Path   string
	Body   []byte
	// Chat is the decoded body of a chat completion request, if any.
	Chat *ChatRequest
	At   time.Time
}

// Server is the fake. The zero value is not usable: call New.
type Server struct {
	mu        sync.Mutex
	queue     []Reply
	rules     []rule
	fallback  func(*ChatRequest) Reply
	models    []string
	embedDim  int
	apiKey    string
	latency   time.Duration
	fault     Fault
	requests  []Request
	chatCount int
	concepts  map[string]string
	rejects   []string
}

// Option configures New.
type Option func(*Server)

// WithModels sets the model ids listed by /v1/models (the first one is the
// default model reported in answers).
func WithModels(ids ...string) Option { return func(s *Server) { s.models = ids } }

// WithEmbeddingDim sets the dimension of /v1/embeddings vectors (default 64).
func WithEmbeddingDim(n int) Option { return func(s *Server) { s.embedDim = n } }

// WithEmbeddingConcepts declares groups of words that mean the same thing to
// the embedding model (see EmbedWith): a query shares no word with a document
// yet finds it, as a real model would.
func WithEmbeddingConcepts(groups ...[]string) Option {
	return func(s *Server) {
		s.concepts = map[string]string{}
		for _, g := range groups {
			for _, w := range g {
				s.concepts[strings.ToLower(w)] = strings.ToLower(g[0])
			}
		}
	}
}

// RejectEmbeddingInputsContaining makes every embedding request that holds an
// input with this text fail with HTTP 400 (an input the model cannot take),
// whichever route it came by.
func (s *Server) RejectEmbeddingInputsContaining(text string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rejects = append(s.rejects, text)
}

// WithAPIKey requires "Authorization: Bearer <key>" on every /v1 request.
func WithAPIKey(key string) Option { return func(s *Server) { s.apiKey = key } }

// New returns a server that answers every chat completion with a value
// generated from the request's JSON schema (see Generate), or "ok" without one.
func New(opts ...Option) *Server {
	s := &Server{models: []string{DefaultModel}, embedDim: 64}
	for _, o := range opts {
		o(s)
	}
	s.fallback = defaultReply
	return s
}

func defaultReply(r *ChatRequest) Reply {
	if r.ResponseFormat != nil && r.ResponseFormat.JSONSchema != nil {
		return Reply{JSON: Generate(r.ResponseFormat.JSONSchema.Schema, r.Prompt())}
	}
	return Reply{Content: "ok"}
}

// Script queues replies consumed in order, one per chat completion request,
// before any rule or the default answer.
func (s *Server) Script(replies ...Reply) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queue = append(s.queue, replies...)
}

// When adds a persistent rule: requests matching match get reply. Rules are
// tried in the order they were added, after the queue.
func (s *Server) When(match Matcher, reply Reply) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rules = append(s.rules, rule{match, reply})
}

// SetDefault replaces the answer given when neither the queue nor a rule
// matches.
func (s *Server) SetDefault(f func(*ChatRequest) Reply) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fallback = f
}

// SetFault makes every /v1 request fail with fault until it is set back to
// FaultNone: the endpoint is "down" for all routes, health checks included.
func (s *Server) SetFault(f Fault) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fault = f
}

// SetAvailable is SetFault(FaultUnavailable) or SetFault(FaultNone).
func (s *Server) SetAvailable(ok bool) {
	if ok {
		s.SetFault(FaultNone)
	} else {
		s.SetFault(FaultUnavailable)
	}
}

// SetLatency delays every answer by d (in addition to Reply.Delay).
func (s *Server) SetLatency(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.latency = d
}

// Requests returns a copy of the requests received so far.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Request(nil), s.requests...)
}

// ChatRequests returns the chat completion requests received so far.
func (s *Server) ChatRequests() []*ChatRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*ChatRequest
	for _, r := range s.requests {
		if r.Chat != nil {
			out = append(out, r.Chat)
		}
	}
	return out
}

// Reset forgets recorded requests and unconsumed queued replies; rules and
// settings are kept.
func (s *Server) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests, s.queue, s.chatCount = nil, nil, 0
}

// Handler returns the HTTP handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/chat/completions", s.guard(s.chat))
	mux.HandleFunc("GET /v1/models", s.guard(s.listModels))
	mux.HandleFunc("POST /v1/embeddings", s.guard(s.embeddings))
	mux.HandleFunc("POST /embed", s.guard(s.teiEmbed))
	mux.HandleFunc("POST /api/embed", s.guard(s.ollamaEmbed))
	mux.HandleFunc("GET /health", s.guard(func(w http.ResponseWriter, r *http.Request, _ []byte) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	}))
	mux.HandleFunc("POST /_fake/available", s.setAvailable)
	mux.HandleFunc("GET /_fake/requests", s.dumpRequests)
	return mux
}

// guard records the request, enforces the API key and the global fault mode,
// then calls next with the body.
func (s *Server) guard(next func(http.ResponseWriter, *http.Request, []byte)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return
		}
		req := Request{Method: r.Method, Path: r.URL.Path, Body: body, At: time.Now()}
		if r.URL.Path == "/v1/chat/completions" {
			var c ChatRequest
			if json.Unmarshal(body, &c) == nil {
				req.Chat = &c
			}
		}
		s.mu.Lock()
		s.requests = append(s.requests, req)
		fault, latency, key := s.fault, s.latency, s.apiKey
		s.mu.Unlock()

		if key != "" && r.Header.Get("Authorization") != "Bearer "+key {
			writeError(w, http.StatusUnauthorized, "invalid_api_key", "Incorrect API key provided")
			return
		}
		if !sleep(r, latency) {
			return
		}
		if fault != FaultNone {
			applyFault(w, fault, 0, nil)
			return
		}
		next(w, r, body)
	}
}

// sleep waits for d or until the client goes away. It reports whether the
// request should continue.
func sleep(r *http.Request, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-r.Context().Done():
		return false
	}
}

func (s *Server) chat(w http.ResponseWriter, r *http.Request, body []byte) {
	var req ChatRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid JSON body: "+err.Error())
		return
	}
	if len(req.Messages) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "messages: at least one message is required")
		return
	}
	if req.Stream {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "stream=true is not supported by the fake server")
		return
	}

	s.mu.Lock()
	s.chatCount++
	n := s.chatCount
	reply, ok := Reply{}, false
	if len(s.queue) > 0 {
		reply, s.queue, ok = s.queue[0], s.queue[1:], true
	}
	if !ok {
		for _, ru := range s.rules {
			if ru.match(&req) {
				reply, ok = ru.reply, true
				break
			}
		}
	}
	fallback := s.fallback
	model := s.models[0]
	s.mu.Unlock()
	if !ok {
		reply = fallback(&req)
	}

	if !sleep(r, time.Duration(reply.Delay)) {
		return
	}
	content := reply.Content
	if reply.JSON != nil {
		b, err := json.Marshal(reply.JSON)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "fakellm_script_error", "cannot marshal scripted JSON: "+err.Error())
			return
		}
		content = string(b)
	}
	if req.Model != "" {
		model = req.Model
	}
	finish := reply.FinishReason
	if finish == "" {
		finish = "stop"
	}
	resp := map[string]any{
		"id":      fmt.Sprintf("chatcmpl-fake-%d", n),
		"object":  "chat.completion",
		"created": 1700000000 + n,
		"model":   model,
		"choices": []any{map[string]any{
			"index":         0,
			"message":       map[string]any{"role": "assistant", "content": content},
			"finish_reason": finish,
		}},
		"usage": map[string]int{
			"prompt_tokens":     countTokens(req.Prompt()),
			"completion_tokens": countTokens(content),
			"total_tokens":      countTokens(req.Prompt()) + countTokens(content),
		},
	}
	out, _ := json.Marshal(resp)
	if reply.Fault != FaultNone {
		applyFault(w, reply.Fault, reply.Status, out)
		return
	}
	// A scripted answer that contradicts the schema the client sent is a
	// mistake in the test, not something a constrained decoder could emit:
	// say so loudly instead of passing it on.
	if !reply.Raw && req.ResponseFormat != nil && req.ResponseFormat.JSONSchema != nil {
		var v any
		if err := json.Unmarshal([]byte(content), &v); err != nil {
			writeError(w, http.StatusInternalServerError, "fakellm_script_error",
				"scripted reply is not JSON but the request carries a JSON schema (use Raw/Invalid for deliberate invalid output): "+err.Error())
			return
		}
		if err := Validate(req.ResponseFormat.JSONSchema.Schema, v); err != nil {
			writeError(w, http.StatusInternalServerError, "fakellm_script_error",
				"scripted reply violates the request's JSON schema (set Raw for deliberate violations): "+err.Error())
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(out)
}

func (s *Server) listModels(w http.ResponseWriter, _ *http.Request, _ []byte) {
	s.mu.Lock()
	ids := append([]string(nil), s.models...)
	s.mu.Unlock()
	data := make([]any, 0, len(ids))
	for _, id := range ids {
		data = append(data, map[string]any{"id": id, "object": "model", "created": 1700000000, "owned_by": "fakellm"})
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data})
}

// inputsOf reads the "input" (or "inputs") field of an embedding request: a
// string or a list of strings.
func inputsOf(v any) ([]string, error) {
	switch in := v.(type) {
	case string:
		return []string{in}, nil
	case []any:
		var out []string
		for _, e := range in {
			str, ok := e.(string)
			if !ok {
				return nil, fmt.Errorf("only strings are supported")
			}
			out = append(out, str)
		}
		return out, nil
	}
	return nil, fmt.Errorf("input is required")
}

// embedAll computes the vectors, or the error message of a rejected request.
func (s *Server) embedAll(inputs []string, dim int) ([][]float64, string) {
	s.mu.Lock()
	rejects, concepts := append([]string(nil), s.rejects...), s.concepts
	s.mu.Unlock()
	out := make([][]float64, len(inputs))
	for i, in := range inputs {
		for _, r := range rejects {
			if strings.Contains(in, r) {
				return nil, "input " + fmt.Sprint(i) + " cannot be embedded"
			}
		}
		out[i] = EmbedWith(in, dim, concepts)
	}
	return out, ""
}

func (s *Server) embeddings(w http.ResponseWriter, _ *http.Request, body []byte) {
	var req struct {
		Model      string `json:"model"`
		Input      any    `json:"input"`
		Dimensions int    `json:"dimensions"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "invalid JSON body: "+err.Error())
		return
	}
	inputs, err := inputsOf(req.Input)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", "input: "+err.Error())
		return
	}
	s.mu.Lock()
	dim, model := s.embedDim, s.models[0]
	s.mu.Unlock()
	if req.Dimensions > 0 {
		dim = req.Dimensions
	}
	if req.Model != "" {
		model = req.Model
	}
	vecs, bad := s.embedAll(inputs, dim)
	if bad != "" {
		writeError(w, http.StatusBadRequest, "invalid_request_error", bad)
		return
	}
	data := make([]any, 0, len(inputs))
	tokens := 0
	for i, in := range inputs {
		data = append(data, map[string]any{"object": "embedding", "index": i, "embedding": vecs[i]})
		tokens += countTokens(in)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"object": "list", "data": data, "model": model,
		"usage": map[string]int{"prompt_tokens": tokens, "total_tokens": tokens},
	})
}

// teiEmbed is HuggingFace text-embeddings-inference's native route: POST /embed
// {"inputs": "text" | ["text", ...]} answers [[...], ...].
func (s *Server) teiEmbed(w http.ResponseWriter, _ *http.Request, body []byte) {
	var req struct {
		Inputs any `json:"inputs"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "invalid JSON body: " + err.Error(), "error_type": "Validation"})
		return
	}
	inputs, err := inputsOf(req.Inputs)
	if err != nil {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "inputs: " + err.Error(), "error_type": "Validation"})
		return
	}
	s.mu.Lock()
	dim := s.embedDim
	s.mu.Unlock()
	vecs, bad := s.embedAll(inputs, dim)
	if bad != "" {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": bad, "error_type": "Validation"})
		return
	}
	writeJSON(w, http.StatusOK, vecs)
}

// ollamaEmbed is Ollama's route: POST /api/embed {"model", "input"} answers
// {"model", "embeddings": [[...]]}.
func (s *Server) ollamaEmbed(w http.ResponseWriter, _ *http.Request, body []byte) {
	var req struct {
		Model string `json:"model"`
		Input any    `json:"input"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body: " + err.Error()})
		return
	}
	inputs, err := inputsOf(req.Input)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "input: " + err.Error()})
		return
	}
	s.mu.Lock()
	dim := s.embedDim
	s.mu.Unlock()
	vecs, bad := s.embedAll(inputs, dim)
	if bad != "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": bad})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"model": req.Model, "embeddings": vecs})
}

// setAvailable is a control endpoint for standalone runs.
func (s *Server) setAvailable(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Available bool `json:"available"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	s.SetAvailable(body.Available)
	writeJSON(w, http.StatusOK, map[string]bool{"available": body.Available})
}

// dumpRequests is a control endpoint for standalone runs: it lists chat
// requests received so far.
func (s *Server) dumpRequests(w http.ResponseWriter, _ *http.Request) {
	reqs := s.Requests()
	out := make([]any, 0, len(reqs))
	for _, r := range reqs {
		out = append(out, map[string]any{"method": r.Method, "path": r.Path, "at": r.At.UTC().Format(time.RFC3339Nano), "body": json.RawMessage(validJSONOrNull(r.Body))})
	}
	writeJSON(w, http.StatusOK, out)
}

func validJSONOrNull(b []byte) []byte {
	if json.Valid(b) {
		return b
	}
	return []byte("null")
}

func applyFault(w http.ResponseWriter, f Fault, status int, full []byte) {
	switch f {
	case FaultUnavailable:
		writeError(w, http.StatusServiceUnavailable, "server_error", "Service Unavailable: model is loading or the server is overloaded")
	case FaultHTTPError:
		if status == 0 {
			status = http.StatusInternalServerError
		}
		writeError(w, status, "server_error", "simulated server error")
	case FaultDropConnection:
		panic(http.ErrAbortHandler)
	case FaultCutMidResponse:
		if full == nil {
			full = []byte(`{"id":"chatcmpl-fake-cut","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"` + strings.Repeat("x", 64) + `"}}]}`)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", fmt.Sprint(len(full)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(full[:len(full)/2])
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		panic(http.ErrAbortHandler)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	var buf bytes.Buffer
	_ = json.NewEncoder(&buf).Encode(v)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(buf.Bytes())
}

func writeError(w http.ResponseWriter, status int, typ, msg string) {
	writeJSON(w, status, map[string]any{"error": map[string]any{"message": msg, "type": typ, "code": status}})
}

func countTokens(s string) int { return len(strings.Fields(s)) }
