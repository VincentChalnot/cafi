// Package aiconfig reads the configuration of the model-backed services of the
// server: the embedding service (C6) and, later, the LLM. It is a TOML file of
// its own (CAFI_AI_FILE), separate from the content processors: these are HTTP
// services with their own lifecycle, not commands run per blob.
package aiconfig

import (
	"fmt"
	"net/url"
	"os"
	"reflect"
	"regexp"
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

// LLM configures the chat model used by classification (C7): any server that
// speaks the OpenAI chat completions API with JSON-schema constrained output
// (llama.cpp's server, vLLM, OpenAI).
type LLM struct {
	Enabled *bool `toml:"enabled"`
	// Endpoint is the base URL ("http://desktop:8080"); LLM_BASE_URL overrides it
	// and LLM_API_KEY carries a bearer token.
	Endpoint string `toml:"endpoint"`
	// Model is sent with every request; empty takes the first model the server
	// lists (llama.cpp serves one).
	Model string `toml:"model"`
	// Timeout bounds one request (a 35B model on a desktop GPU is slow: minutes).
	// A request that exceeds it is cut and the node goes back to the queue.
	Timeout Duration `toml:"timeout"`
	// PollInterval: an absent endpoint is asked again this often, with no time
	// window and no definitive failure (plan decision 7).
	PollInterval Duration `toml:"poll_interval"`
	// Concurrency is the number of simultaneous requests (1: the model is the
	// bottleneck and the machine is shared).
	Concurrency int     `toml:"concurrency"`
	Temperature float64 `toml:"temperature"`
	MaxTokens   int     `toml:"max_tokens"`
	// Seed makes sampling reproducible where the server supports it (0 = unset).
	Seed int `toml:"seed"`
	// ExtraBody is merged into every request body, for what the server needs
	// beyond the OpenAI API. llama.cpp with a reasoning model (Qwen3...) must be
	// told not to think, or the thinking eats max_tokens and the answer is cut:
	//   [llm.extra_body.chat_template_kwargs]
	//   enable_thinking = false
	ExtraBody map[string]any `toml:"extra_body"`
	// PromptsDir holds instance-level prompt overrides (see internal/classify).
	PromptsDir string `toml:"prompts_dir"`
}

// On reports whether the LLM is enabled: explicitly, or by having an endpoint.
func (l LLM) On() bool {
	if l.Enabled != nil {
		return *l.Enabled
	}
	return l.Endpoint != ""
}

// Classify tunes classification: what the summary of a folder holds, how
// coherence is scored, how themes are consolidated.
type Classify struct {
	// Run starts the classification workers inside "serve" (otherwise the queue is
	// worked by "cafi-server classify run"). Enqueueing is always explicit.
	Run bool `toml:"run"`
	// MaxAttempts is how often a node is tried when the answer is unusable
	// before it is left "to review" (an unavailable endpoint never counts).
	MaxAttempts int `toml:"max_attempts"`
	// GenericNames and GenericPatterns extend the built-in list of folder names
	// that say nothing ("Nouveau dossier", "tmp"): case- and accent-insensitive
	// exact names, and regular expressions.
	GenericNames    []string `toml:"generic_names"`
	GenericPatterns []string `toml:"generic_patterns"`
	// FileBatch is how many files of a mixed folder go in one request.
	FileBatch int `toml:"file_batch"`
	// Taxonomy names the themes already validated: offered to the model as the
	// vocabulary to reuse.
	VocabularySize int `toml:"vocabulary_size"`

	Summary   Summary   `toml:"summary"`
	Coherence Coherence `toml:"coherence"`
	Taxonomy  Taxonomy  `toml:"taxonomy"`
	Rescan    Rescan    `toml:"rescan"`
}

// Rescan tunes what happens on the server after a sync session changed a source
// that was classified.
type Rescan struct {
	// Enabled (default true): after the folders of a source are recomputed, the
	// folders whose files changed, and their ancestors, go back in the queue.
	Enabled *bool `toml:"enabled"`
	// HumanChange (0 to 1, default 0.3): a human decision is never overwritten;
	// when its folder changed by at least this much since the decision it is
	// flagged "to review" instead. The measure is the biggest of the share of
	// files added or removed, the share of names that differ and the change of size.
	HumanChange float64 `toml:"human_change"`
}

// On reports whether rescans requeue.
func (r Rescan) On() bool { return r.Enabled == nil || *r.Enabled }

// Summary bounds the summary of a folder sent to the model.
type Summary struct {
	SampleNames  int `toml:"sample_names"`
	Excerpts     int `toml:"excerpts"`
	ExcerptChars int `toml:"excerpt_chars"`
	Children     int `toml:"children"`
	FewShot      int `toml:"few_shot"`
	// MaxChars is the hard cap of the whole summary.
	MaxChars int `toml:"max_chars"`
}

// Coherence tunes the score computed without the LLM.
type Coherence struct {
	// Threshold above which a folder is a candidate thematic_block.
	Threshold float64 `toml:"threshold"`
	// LowThreshold below which a thematic_block verdict of the LLM disagrees
	// with the score.
	LowThreshold float64 `toml:"low_threshold"`
	// ThemeSimilarity: two theme labels at least this similar (cosine of their
	// embeddings) count as the same theme.
	ThemeSimilarity float64 `toml:"theme_similarity"`
	WeightTheme     float64 `toml:"weight_theme"`
	WeightDates     float64 `toml:"weight_dates"`
	WeightPrefix    float64 `toml:"weight_prefix"`
	// DateScaleDays: the date component is exp(-span/scale).
	DateScaleDays float64 `toml:"date_scale_days"`
}

// Taxonomy tunes the consolidation of theme labels.
type Taxonomy struct {
	// Similarity: labels at least this similar join one category.
	Similarity float64 `toml:"similarity"`
}

// Config is the AI configuration file.
type Config struct {
	Embedder Embedder `toml:"embedder"`
	LLM      LLM      `toml:"llm"`
	Classify Classify `toml:"classify"`
	PDFEval  PDFEval  `toml:"pdf_eval"`
}

// PDFEval configures the I8 harness (cafi-server pdfeval): which extraction
// methods are compared on a sample of PDFs.
type PDFEval struct {
	// Sample is the default number of PDFs (the --sample flag overrides it).
	Sample int `toml:"sample"`
	// ExcerptChars is how much of an extract the classifier gets; 0 takes
	// [classify.summary] excerpt_chars, i.e. what classification really sees.
	ExcerptChars int `toml:"excerpt_chars"`
	// MinTextChars: an extract shorter than this counts as empty.
	MinTextChars int `toml:"min_text_chars"`
	// Methods are compared pairwise. Empty: pdftotext on two pages, pdf2md, and
	// Docling (reported skipped until configured).
	Methods []EvalMethod `toml:"method"`
}

// EvalMethod is one way to turn a PDF into text. Either Command (an argv run in
// the processors' sandbox: {input} and {output_dir} are substituted, the text is
// read from stdout) or URL (an HTTP service, Docling-serve's convert endpoint).
// With neither, the method is reported as not configured and skipped.
type EvalMethod struct {
	Name    string   `toml:"name"`
	Command []string `toml:"command"`
	Timeout Duration `toml:"timeout"`

	// HTTP service.
	URL string `toml:"url"`
	// Path of the conversion endpoint (default /v1/convert/file), Health the path
	// asked at startup to know whether the service is there (default /health).
	Path   string `toml:"path"`
	Health string `toml:"health"`
	// Field is the multipart field carrying the PDF (default "files"), Form the
	// other fields (default to_formats = "md"), Result the dotted path of the text in
	// the JSON answer (default document.md_content).
	Field  string            `toml:"field"`
	Form   map[string]string `toml:"form"`
	Result string            `toml:"result"`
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
	if err := c.LLM.finish(); err != nil {
		return nil, fmt.Errorf("AI configuration %s: %w", name, err)
	}
	if err := c.Classify.finish(); err != nil {
		return nil, fmt.Errorf("AI configuration %s: %w", name, err)
	}
	if err := c.PDFEval.finish(); err != nil {
		return nil, fmt.Errorf("AI configuration %s: %w", name, err)
	}
	return &c, nil
}

func (l *LLM) finish() error {
	if u := os.Getenv("LLM_BASE_URL"); u != "" {
		l.Endpoint = u
	}
	if !l.On() {
		return nil
	}
	if l.Endpoint == "" {
		return fmt.Errorf("[llm] endpoint is required (or LLM_BASE_URL)")
	}
	if !strings.HasPrefix(l.Endpoint, "http://") && !strings.HasPrefix(l.Endpoint, "https://") {
		return fmt.Errorf("[llm] endpoint %q must be an http(s) URL", l.Endpoint)
	}
	if l.Timeout == 0 {
		l.Timeout = Duration(5 * time.Minute)
	}
	if l.PollInterval == 0 {
		l.PollInterval = Duration(60 * time.Second)
	}
	if l.Concurrency == 0 {
		l.Concurrency = 1
	}
	if l.Concurrency < 1 {
		return fmt.Errorf("[llm] concurrency must be positive")
	}
	if l.MaxTokens == 0 {
		l.MaxTokens = 1024
	}
	if l.Temperature < 0 || l.Temperature > 2 {
		return fmt.Errorf("[llm] temperature must be between 0 and 2")
	}
	return nil
}

func (c *Classify) finish() error {
	if c.MaxAttempts == 0 {
		c.MaxAttempts = 3
	}
	if c.FileBatch == 0 {
		c.FileBatch = 20
	}
	if c.VocabularySize == 0 {
		c.VocabularySize = 30
	}
	sm := &c.Summary
	for _, d := range []struct {
		v   *int
		def int
	}{{&sm.SampleNames, 30}, {&sm.Excerpts, 3}, {&sm.ExcerptChars, 300}, {&sm.Children, 25}, {&sm.FewShot, 3}, {&sm.MaxChars, 12000}} {
		if *d.v == 0 {
			*d.v = d.def
		}
		if *d.v < 0 {
			return fmt.Errorf("[classify.summary] values must not be negative")
		}
	}
	co := &c.Coherence
	if co.Threshold == 0 {
		co.Threshold = 0.75
	}
	if co.LowThreshold == 0 {
		co.LowThreshold = 0.35
	}
	if co.ThemeSimilarity == 0 {
		co.ThemeSimilarity = 0.85
	}
	if co.WeightTheme == 0 && co.WeightDates == 0 && co.WeightPrefix == 0 {
		co.WeightTheme, co.WeightDates, co.WeightPrefix = 0.5, 0.2, 0.3
	}
	if co.DateScaleDays == 0 {
		co.DateScaleDays = 365
	}
	if co.Threshold <= co.LowThreshold || co.Threshold > 1 || co.LowThreshold < 0 {
		return fmt.Errorf("[classify.coherence] threshold must be above low_threshold, both within 0 and 1")
	}
	if co.ThemeSimilarity <= 0 || co.ThemeSimilarity > 1 {
		return fmt.Errorf("[classify.coherence] theme_similarity must be within 0 and 1")
	}
	if c.Rescan.HumanChange == 0 {
		c.Rescan.HumanChange = 0.3
	}
	if c.Rescan.HumanChange < 0 || c.Rescan.HumanChange > 1 {
		return fmt.Errorf("[classify.rescan] human_change must be within 0 and 1")
	}
	if c.Taxonomy.Similarity == 0 {
		c.Taxonomy.Similarity = 0.88
	}
	if c.Taxonomy.Similarity <= 0 || c.Taxonomy.Similarity > 1 {
		return fmt.Errorf("[classify.taxonomy] similarity must be within 0 and 1")
	}
	return nil
}

// LLMKey is the bearer token of the LLM server, from the environment.
func LLMKey() string { return os.Getenv("LLM_API_KEY") }

// finish applies defaults and validates. A disabled embedder is not validated
// beyond its syntax: its section may be a placeholder.
func (e *Embedder) finish() error {
	if u := os.Getenv("CAFI_EMBEDDER_URL"); u != "" {
		e.Endpoint = u
	}
	if reflect.ValueOf(*e).IsZero() { // no [embedder] section, no environment: the service is not configured
		off := false
		e.Enabled = &off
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

var methodName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,31}$`)

func (p *PDFEval) finish() error {
	if p.Sample == 0 {
		p.Sample = 30
	}
	if p.Sample < 1 || p.ExcerptChars < 0 {
		return fmt.Errorf("[pdf_eval] sample must be positive and excerpt_chars not negative")
	}
	if p.MinTextChars == 0 {
		p.MinTextChars = 20
	}
	if len(p.Methods) == 0 {
		p.Methods = []EvalMethod{
			{Name: "pdftotext-2p", Command: []string{"pdftotext", "-layout", "-enc", "UTF-8", "-f", "1", "-l", "2", "{input}", "-"}},
			{Name: "pdf2md", Command: []string{"pdf2md", "{input}"}, Timeout: Duration(5 * time.Minute)},
			{Name: "docling"},
		}
	}
	if len(p.Methods) < 2 {
		return fmt.Errorf("[pdf_eval] at least two methods are needed to compare")
	}
	seen := map[string]bool{}
	for i := range p.Methods {
		m := &p.Methods[i]
		if !methodName.MatchString(m.Name) || seen[m.Name] {
			return fmt.Errorf("[pdf_eval] method #%d: the name %q must be lower case letters, digits, . _ - and unique", i+1, m.Name)
		}
		seen[m.Name] = true
		if len(m.Command) > 0 && m.URL != "" {
			return fmt.Errorf("[pdf_eval] method %s: give a command or a url, not both", m.Name)
		}
		if m.Timeout == 0 {
			m.Timeout = Duration(2 * time.Minute)
		}
		if m.URL != "" {
			if !strings.HasPrefix(m.URL, "http://") && !strings.HasPrefix(m.URL, "https://") {
				return fmt.Errorf("[pdf_eval] method %s: url must be http(s)", m.Name)
			}
			m.URL = strings.TrimRight(m.URL, "/")
			if m.Path == "" {
				m.Path = "/v1/convert/file"
			}
			if m.Health == "" {
				m.Health = "/health"
			}
			if m.Field == "" {
				m.Field = "files"
			}
			if m.Form == nil {
				m.Form = map[string]string{"to_formats": "md"}
			}
			if m.Result == "" {
				m.Result = "document.md_content"
			}
		}
	}
	return nil
}

// PublicEndpoint is an endpoint without credentials, path or query ("" when it is not a URL with a host): what may be
// shown to a user.
func PublicEndpoint(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return ""
	}
	return u.Scheme + "://" + u.Host
}
