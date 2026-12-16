// Package aiconfig reads the configuration of the model-backed services of the
// server: the embedding service (C6) and, later, the LLM. It is a TOML file of
// its own (CAFI_AI_FILE), separate from the content processors: these are HTTP
// services with their own lifecycle, not commands run per blob.
package aiconfig

import (
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/processors"
	toml "github.com/pelletier/go-toml/v2"
)

// Duration is a time.Duration written "60s".
type Duration = processors.Duration

// Embedder configures the embedding service.
type Embedder struct {
	Enabled *bool `toml:"enabled"`
	// Endpoint is the base URL of the service ("http://embeddings:80"); the
	// route depends on Api. CAFI_EMBEDDER_URL overrides it, CAFI_EMBEDDER_API_KEY
	// supplies a bearer token.
	Endpoint string `toml:"endpoint"`
	// Api is the request shape: "openai" (/v1/embeddings: OpenAI, llama.cpp,
	// TEI's compatible route), "tei" (TEI's native /embed) or "ollama" (/api/embed).
	Api string `toml:"api"`
	// Model is the model name sent to the service and recorded as the model code.
	Model string `toml:"model"`
	// Dimension of the vectors (at most 768 by default policy, 4000 hard limit).
	Dimension int `toml:"dimension"`
	// Normalize L2-normalises the vectors on arrival (cosine search assumes unit
	// vectors; harmless when the service already does it).
	Normalize *bool `toml:"normalize"`
	// Prefixes the model needs: e5 models are trained with "query: " on queries
	// and "passage: " on documents. LabelPrefix is used for theme labels, which
	// are compared with one another (e5: "query: " for symmetric tasks).
	QueryPrefix   string `toml:"query_prefix"`
	PassagePrefix string `toml:"passage_prefix"`
	LabelPrefix   string `toml:"label_prefix"`
	// BatchSize is the number of texts per request; Concurrency the number of
	// workers; Timeout the limit of one request.
	BatchSize   int      `toml:"batch_size"`
	Concurrency int      `toml:"concurrency"`
	Timeout     Duration `toml:"timeout"`
	// MaxAttempts is how often a blob is tried before it fails (default 3);
	// an endpoint that is down never counts: the workers poll it.
	MaxAttempts int `toml:"max_attempts"`
	// PollInterval is how often an unreachable endpoint is tried again (60 s).
	PollInterval Duration `toml:"poll_interval"`
	// MaxChunksPerBlob bounds what one blob can cost (default 2000).
	MaxChunksPerBlob int `toml:"max_chunks_per_blob"`
	// IndexMaxRows: the HNSW index is built at startup while the model has at
	// most this many vectors; above, `cafi-server embed index` builds it
	// (default 200000).
	IndexMaxRows int64 `toml:"index_max_rows"`

	Chunking  Chunking            `toml:"chunking"`
	Supersede map[string][]string `toml:"supersede"`
	Search    SearchWeights       `toml:"search"`
}

// Chunking cuts a block that exceeds what the model can take. Chunks never
// cross block boundaries.
type Chunking struct {
	MaxChars int `toml:"max_chars"`
	Overlap  int `toml:"overlap"`
}

// SearchWeights are the weights of the arms of the fusion (spec 06 §5.2), in
// configuration and not in the API.
type SearchWeights struct {
	// K is the number of candidates each arm returns (default 200).
	K int `toml:"k"`
	// RRFK is the constant of reciprocal rank fusion (60).
	RRFK     int     `toml:"rrf_k"`
	Filename float64 `toml:"weight_filename"`
	Content  float64 `toml:"weight_content"`
	Semantic float64 `toml:"weight_semantic"`
}

// Config is the AI configuration file.
type Config struct {
	Embedder Embedder `toml:"embedder"`
}

// On reports whether the embedder is enabled.
func (e Embedder) On() bool { return e.Enabled == nil || *e.Enabled }

// Load reads a file; the environment overrides the endpoint and carries the key.
func Load(file string) (*Config, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("reading the AI configuration: %w", err)
	}
	return Parse(data, file)
}

// Parse parses and validates a configuration. Unknown keys are errors.
func Parse(data []byte, name string) (*Config, error) {
	var c Config
	dec := toml.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		if se, ok := err.(*toml.StrictMissingError); ok {
			return nil, fmt.Errorf("AI configuration %s: %s", name, se.String())
		}
		return nil, fmt.Errorf("AI configuration %s: %w", name, err)
	}
	if err := c.Embedder.finish(); err != nil {
		return nil, fmt.Errorf("AI configuration %s: %w", name, err)
	}
	return &c, nil
}

// finish applies defaults and validates. A disabled embedder is not validated
// beyond its syntax: its section may be a placeholder.
func (e *Embedder) finish() error {
	if u := os.Getenv("CAFI_EMBEDDER_URL"); u != "" {
		e.Endpoint = u
	}
	if !e.On() {
		return nil
	}
	if e.Api == "" {
		e.Api = "openai"
	}
	switch e.Api {
	case "openai", "tei", "ollama":
	default:
		return fmt.Errorf("[embedder] api %q must be openai, tei or ollama", e.Api)
	}
	if e.Endpoint == "" {
		return fmt.Errorf("[embedder] endpoint is required (or CAFI_EMBEDDER_URL)")
	}
	if !strings.HasPrefix(e.Endpoint, "http://") && !strings.HasPrefix(e.Endpoint, "https://") {
		return fmt.Errorf("[embedder] endpoint %q must be an http(s) URL", e.Endpoint)
	}
	if e.Model == "" {
		return fmt.Errorf("[embedder] model is required")
	}
	if e.Dimension < 1 || e.Dimension > 768 {
		return fmt.Errorf("[embedder] dimension %d: it must be between 1 and 768 (the storage policy: halfvec, 768 dimensions at most)", e.Dimension)
	}
	if e.BatchSize == 0 {
		e.BatchSize = 32
	}
	if e.Concurrency == 0 {
		e.Concurrency = 2
	}
	if e.BatchSize < 1 || e.Concurrency < 1 {
		return fmt.Errorf("[embedder] batch_size and concurrency must be positive")
	}
	if e.Timeout == 0 {
		e.Timeout = Duration(60 * time.Second)
	}
	if e.PollInterval == 0 {
		e.PollInterval = Duration(60 * time.Second)
	}
	if e.MaxAttempts == 0 {
		e.MaxAttempts = 3
	}
	if e.MaxChunksPerBlob == 0 {
		e.MaxChunksPerBlob = 2000
	}
	if e.IndexMaxRows == 0 {
		e.IndexMaxRows = 200000
	}
	if e.Chunking.MaxChars == 0 {
		e.Chunking.MaxChars = 1500
	}
	if e.Chunking.Overlap == 0 && e.Chunking.MaxChars >= 400 {
		e.Chunking.Overlap = e.Chunking.MaxChars / 10
	}
	if e.Chunking.MaxChars < 100 || e.Chunking.Overlap < 0 || e.Chunking.Overlap >= e.Chunking.MaxChars/2 {
		return fmt.Errorf("[embedder.chunking] max_chars must be at least 100 and overlap below half of it")
	}
	if e.LabelPrefix == "" {
		e.LabelPrefix = e.QueryPrefix
	}
	s := &e.Search
	if s.K == 0 {
		s.K = 200
	}
	if s.RRFK == 0 {
		s.RRFK = 60
	}
	if s.Filename == 0 {
		s.Filename = 1
	}
	if s.Content == 0 {
		s.Content = 1
	}
	if s.Semantic == 0 {
		s.Semantic = 1
	}
	if s.K < 10 || s.K > 1000 {
		return fmt.Errorf("[embedder.search] k must be between 10 and 1000")
	}
	return nil
}

// NormalizeOn reports whether vectors are normalised on arrival (default true).
func (e Embedder) NormalizeOn() bool { return e.Normalize == nil || *e.Normalize }

// APIKey is the bearer token of the embedding service, from the environment.
func APIKey() string { return os.Getenv("CAFI_EMBEDDER_API_KEY") }
