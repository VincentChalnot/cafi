// Package embed turns text into vectors through an HTTP embedding service and
// keeps the vectors of the extracted content up to date (spec 06).
package embed

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
)

// RequestError is an HTTP answer that is not a success.
type RequestError struct {
	Status int
	Body   string
}

func (e *RequestError) Error() string {
	return fmt.Sprintf("embedding service answered HTTP %d: %s", e.Status, e.Body)
}

// inputStatus reports whether an HTTP status says "this input is wrong": the
// request is malformed (400), too large (413) or fails the model's validation
// (422). Any other 4xx (401, 403, 404, a route that is not there, a proxy that
// does not know the service...) says nothing about the text.
func inputStatus(status int) bool {
	return status == http.StatusBadRequest || status == http.StatusRequestEntityTooLarge || status == http.StatusUnprocessableEntity
}

// Transient reports whether an error says "the service is not there (now)"
// rather than "this input is wrong": network failures, timeouts, overload,
// server errors, and every 4xx that is not about the input (refused
// credentials, a missing route: the service is unavailable to this worker).
// Such errors never count against a blob; the workers poll.
func Transient(err error) bool {
	var re *RequestError
	if errors.As(err, &re) {
		return re.Status >= 500 || (re.Status >= 400 && !inputStatus(re.Status))
	}
	var ne net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) || errors.As(err, &ne) ||
		strings.Contains(err.Error(), "connection")
}

// Rejected reports whether the service refused the input itself (400, 413,
// 422): retrying the same text is pointless.
func Rejected(err error) bool {
	var re *RequestError
	return errors.As(err, &re) && inputStatus(re.Status)
}

// Client talks to an embedding service.
type Client struct {
	cfg  aiconfig.Embedder
	key  string
	http *http.Client
}

// NewClient builds a client; key is an optional bearer token.
func NewClient(cfg aiconfig.Embedder, key string) *Client {
	return &Client{cfg: cfg, key: key, http: &http.Client{Timeout: 0}}
}

// Config returns the configuration the client was built with.
func (c *Client) Config() aiconfig.Embedder { return c.cfg }

func (c *Client) url() string {
	base := strings.TrimRight(c.cfg.Endpoint, "/")
	switch c.cfg.Api {
	case "tei":
		if strings.HasSuffix(base, "/embed") {
			return base
		}
		return base + "/embed"
	case "ollama":
		if strings.HasSuffix(base, "/api/embed") {
			return base
		}
		return base + "/api/embed"
	}
	if strings.HasSuffix(base, "/embeddings") {
		return base
	}
	return base + "/v1/embeddings"
}

func (c *Client) body(texts []string) ([]byte, error) {
	switch c.cfg.Api {
	case "tei":
		return json.Marshal(map[string]any{"inputs": texts, "truncate": true})
	case "ollama":
		return json.Marshal(map[string]any{"model": c.cfg.Model, "input": texts, "truncate": true})
	}
	return json.Marshal(map[string]any{"model": c.cfg.Model, "input": texts})
}

func (c *Client) parse(raw []byte, n int) ([][]float32, error) {
	var vecs [][]float32
	switch c.cfg.Api {
	case "tei":
		if err := json.Unmarshal(raw, &vecs); err != nil {
			return nil, fmt.Errorf("unexpected answer from the embedding service: %w", err)
		}
	case "ollama":
		var r struct {
			Embeddings [][]float32 `json:"embeddings"`
		}
		if err := json.Unmarshal(raw, &r); err != nil {
			return nil, fmt.Errorf("unexpected answer from the embedding service: %w", err)
		}
		vecs = r.Embeddings
	default:
		var r struct {
			Data []struct {
				Index     int       `json:"index"`
				Embedding []float32 `json:"embedding"`
			} `json:"data"`
		}
		if err := json.Unmarshal(raw, &r); err != nil {
			return nil, fmt.Errorf("unexpected answer from the embedding service: %w", err)
		}
		sort.Slice(r.Data, func(i, j int) bool { return r.Data[i].Index < r.Data[j].Index })
		for _, d := range r.Data {
			vecs = append(vecs, d.Embedding)
		}
	}
	if len(vecs) != n {
		return nil, fmt.Errorf("the embedding service returned %d vectors for %d texts", len(vecs), n)
	}
	return vecs, nil
}

// DimensionError is a vector of the wrong size: a configuration mistake (the
// model is not the one the dimension was written for), not a transient failure.
type DimensionError struct{ Got, Want int }

func (e *DimensionError) Error() string {
	return fmt.Sprintf("the embedding service returned %d-dimensional vectors, the configuration says %d", e.Got, e.Want)
}

// Embed returns one vector per text, verified against the configured dimension
// and normalised when configured. It does not add prefixes (see Passages and
// Query).
func (c *Client) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if len(texts) == 0 {
		return nil, nil
	}
	body, err := c.body(texts)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(c.cfg.Timeout))
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.key != "" {
		req.Header.Set("Authorization", "Bearer "+c.key)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 256<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode/100 != 2 {
		return nil, &RequestError{Status: resp.StatusCode, Body: strings.TrimSpace(truncate(string(raw), 300))}
	}
	vecs, err := c.parse(raw, len(texts))
	if err != nil {
		return nil, err
	}
	for _, v := range vecs {
		if len(v) != c.cfg.Dimension {
			return nil, &DimensionError{Got: len(v), Want: c.cfg.Dimension}
		}
		if c.cfg.NormalizeOn() {
			normalize(v)
		}
	}
	return vecs, nil
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}

func normalize(v []float32) {
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	if sum == 0 {
		return
	}
	inv := float32(1 / math.Sqrt(sum))
	for i := range v {
		v[i] *= inv
	}
}

// Passages embeds document chunks (with the passage prefix).
func (c *Client) Passages(ctx context.Context, texts []string) ([][]float32, error) {
	return c.Embed(ctx, withPrefix(c.cfg.PassagePrefix, texts))
}

// Query embeds a search query (with the query prefix).
func (c *Client) Query(ctx context.Context, q string) ([]float32, error) {
	v, err := c.Embed(ctx, withPrefix(c.cfg.QueryPrefix, []string{q}))
	if err != nil {
		return nil, err
	}
	return v[0], nil
}

// Labels embeds theme labels (with the label prefix).
func (c *Client) Labels(ctx context.Context, labels []string) ([][]float32, error) {
	return c.Embed(ctx, withPrefix(c.cfg.LabelPrefix, labels))
}

func withPrefix(p string, texts []string) []string {
	if p == "" {
		return texts
	}
	out := make([]string, len(texts))
	for i, t := range texts {
		out[i] = p + t
	}
	return out
}
