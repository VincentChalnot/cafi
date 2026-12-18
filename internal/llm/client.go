// Package llm is a client for an OpenAI-compatible chat completions endpoint
// with JSON-schema constrained output (llama.cpp's server, vLLM, OpenAI).
//
// It is built for a model that is not always there: the endpoint is a desktop
// that may be off. An absent endpoint, a request cut in the middle, a timeout
// and a model that is still loading are all reported as Unavailable: the caller
// puts the work back and asks again later, and nothing is ever failed for them.
// Only an answer that arrives and cannot be used is a problem of the work
// itself.
package llm

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
)

// UnavailableError: the endpoint did not give an answer (connection refused,
// timeout, cut response, 5xx, overload). The work is retried later, whole.
type UnavailableError struct{ Cause error }

func (e *UnavailableError) Error() string {
	return "the LLM endpoint is unavailable: " + e.Cause.Error()
}
func (e *UnavailableError) Unwrap() error { return e.Cause }

// RequestError is a rejection by the server (4xx): something is wrong with the
// request or the configuration, not with the moment.
type RequestError struct {
	Status int
	Body   string
}

func (e *RequestError) Error() string {
	return fmt.Sprintf("the LLM server rejected the request (HTTP %d): %s", e.Status, e.Body)
}

// Unavailable reports whether err means "try again later".
func Unavailable(err error) bool {
	var u *UnavailableError
	return errors.As(err, &u)
}

// Request is one constrained completion.
type Request struct {
	System string
	User   string
	// SchemaName and Schema constrain the output: a JSON Schema object.
	SchemaName string
	Schema     map[string]any
	// MaxTokens overrides the configured limit for this request (0: configured).
	MaxTokens int
}

// Result is the model's answer.
type Result struct {
	Content      string
	Model        string
	FinishReason string
	PromptTokens int
	OutputTokens int
	Duration     time.Duration
}

// Truncated reports an answer cut by the token limit: its JSON is incomplete.
func (r *Result) Truncated() bool { return r.FinishReason == "length" }

// Client calls the endpoint. Requests are serialised to the configured
// concurrency: the model is the bottleneck.
type Client struct {
	cfg  aiconfig.LLM
	key  string
	http *http.Client
	sem  chan struct{}

	mu    sync.Mutex
	model string
}

// New builds a client; key is an optional bearer token.
func New(cfg aiconfig.LLM, key string) *Client {
	n := max(cfg.Concurrency, 1)
	return &Client{cfg: cfg, key: key, http: &http.Client{}, sem: make(chan struct{}, n), model: cfg.Model}
}

// Config is the configuration the client was built with.
func (c *Client) Config() aiconfig.LLM { return c.cfg }

func (c *Client) url(path string) string { return strings.TrimRight(c.cfg.Endpoint, "/") + path }

func (c *Client) do(ctx context.Context, method, path string, body []byte) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.url(path), bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.key != "" {
		req.Header.Set("Authorization", "Bearer "+c.key)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, 0, &UnavailableError{err}
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		// The connection died while the answer was coming: the request must be
		// made again as a whole.
		return nil, resp.StatusCode, &UnavailableError{err}
	}
	return raw, resp.StatusCode, nil
}

func transientStatus(s int) bool {
	return s == http.StatusRequestTimeout || s == http.StatusTooManyRequests || s >= 500
}

// Ping asks whether the endpoint is up and ready (a model still loading answers
// 503 on llama.cpp). Cheap: used to wait for an absent endpoint.
func (c *Client) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, status, err := c.do(ctx, http.MethodGet, "/v1/models", nil)
	if err != nil {
		return err
	}
	if status/100 != 2 {
		if transientStatus(status) {
			return &UnavailableError{fmt.Errorf("HTTP %d", status)}
		}
		return &RequestError{Status: status}
	}
	return nil
}

// ModelName is the model sent with requests: the configured one, else the first
// the server lists.
func (c *Client) ModelName(ctx context.Context) (string, error) {
	c.mu.Lock()
	m := c.model
	c.mu.Unlock()
	if m != "" {
		return m, nil
	}
	raw, status, err := c.do(ctx, http.MethodGet, "/v1/models", nil)
	if err != nil {
		return "", err
	}
	if status/100 != 2 {
		if transientStatus(status) {
			return "", &UnavailableError{fmt.Errorf("HTTP %d", status)}
		}
		return "", &RequestError{Status: status, Body: strings.TrimSpace(string(raw))}
	}
	var list struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &list); err != nil || len(list.Data) == 0 {
		return "", fmt.Errorf("the LLM server lists no model")
	}
	c.mu.Lock()
	c.model = list.Data[0].ID
	c.mu.Unlock()
	return list.Data[0].ID, nil
}

// Complete runs one constrained completion. It waits for a free slot (the
// concurrency), enforces the request timeout, and classifies failures: a
// cut, a timeout, an unreachable or overloaded server is *UnavailableError.
func (c *Client) Complete(ctx context.Context, r Request) (*Result, error) {
	select {
	case c.sem <- struct{}{}:
		defer func() { <-c.sem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	model, err := c.ModelName(ctx)
	if err != nil {
		return nil, err
	}
	body := map[string]any{
		"model": model,
		"messages": []map[string]string{
			{"role": "system", "content": r.System},
			{"role": "user", "content": r.User},
		},
		"temperature": c.cfg.Temperature,
		"max_tokens":  cmp.Or(r.MaxTokens, c.cfg.MaxTokens),
		"stream":      false,
		"response_format": map[string]any{
			"type":        "json_schema",
			"json_schema": map[string]any{"name": r.SchemaName, "strict": true, "schema": r.Schema},
		},
	}
	for k, v := range c.cfg.ExtraBody {
		if _, set := body[k]; !set {
			body[k] = v
		}
	}
	if c.cfg.Seed != 0 {
		body["seed"] = c.cfg.Seed
	}
	b, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	rctx, cancel := context.WithTimeout(ctx, time.Duration(c.cfg.Timeout))
	defer cancel()
	start := time.Now()
	raw, status, err := c.do(rctx, http.MethodPost, "/v1/chat/completions", b)
	if err != nil {
		if ctx.Err() != nil { // our caller gave up, not the endpoint
			return nil, ctx.Err()
		}
		return nil, err
	}
	if status/100 != 2 {
		msg := strings.TrimSpace(truncate(string(raw), 300))
		if transientStatus(status) {
			return nil, &UnavailableError{&RequestError{Status: status, Body: msg}}
		}
		return nil, &RequestError{Status: status, Body: msg}
	}
	var resp struct {
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil || len(resp.Choices) == 0 {
		// A body that is not an answer is a broken connection as far as the work
		// is concerned (a proxy error page, a cut response).
		return nil, &UnavailableError{fmt.Errorf("unexpected answer from the LLM server: %.120q", raw)}
	}
	return &Result{
		Content: resp.Choices[0].Message.Content, Model: firstNonEmpty(resp.Model, model), FinishReason: resp.Choices[0].FinishReason,
		PromptTokens: resp.Usage.PromptTokens, OutputTokens: resp.Usage.CompletionTokens, Duration: time.Since(start),
	}, nil
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

// IsNetError is exported for tests of the classification.
func IsNetError(err error) bool {
	var ne net.Error
	return errors.As(err, &ne)
}
