// Package processors runs the extraction commands that turn a blob's bytes
// into searchable text and metadata (spec 04 §5).
//
// Processors are declared in a TOML file mounted into the server container
// (CAFI_PROCESSORS_FILE): declarative, reviewable and immutable within an
// image, so no database row can ever become a command to run. A processor is an
// argv array (never a shell string) run in a sandbox: its own process group,
// resource limits, a private working directory, capped output; or one of the
// builtin extractors for formats that need no external tool.
package processors

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	toml "github.com/pelletier/go-toml/v2"
)

// Size is a byte count written "200MB", "2GiB", "512KB" or a bare number of
// bytes. KB, MB, GB, TB are decimal (as the NAS and disks count), KiB, MiB, GiB,
// TiB binary.
type Size int64

// UnmarshalText implements encoding.TextUnmarshaler.
func (s *Size) UnmarshalText(b []byte) error {
	v, err := ParseSize(string(b))
	*s = Size(v)
	return err
}

// ParseSize parses a Size.
func ParseSize(in string) (int64, error) {
	t := strings.TrimSpace(in)
	if t == "" {
		return 0, fmt.Errorf("empty size")
	}
	i := len(t)
	for i > 0 && !unicode.IsDigit(rune(t[i-1])) && t[i-1] != '.' {
		i--
	}
	num, unit := strings.TrimSpace(t[:i]), strings.ToLower(strings.TrimSpace(t[i:]))
	f, err := strconv.ParseFloat(num, 64)
	if err != nil || f < 0 {
		return 0, fmt.Errorf("invalid size %q", in)
	}
	mult, ok := map[string]float64{
		"": 1, "b": 1,
		"kb": 1e3, "mb": 1e6, "gb": 1e9, "tb": 1e12,
		"kib": 1 << 10, "mib": 1 << 20, "gib": 1 << 30, "tib": 1 << 40,
	}[unit]
	if !ok {
		return 0, fmt.Errorf("invalid size %q: unknown unit %q", in, unit)
	}
	return int64(f * mult), nil
}

// Duration is a time.Duration written "120s", "20m".
type Duration time.Duration

// UnmarshalText implements encoding.TextUnmarshaler.
func (d *Duration) UnmarshalText(b []byte) error {
	v, err := time.ParseDuration(strings.TrimSpace(string(b)))
	*d = Duration(v)
	return err
}

// Output kinds of a processor.
const (
	OutputText = "text"
	OutputJSON = "json"
)

// Block modes of a text output.
const (
	BlockWhole    = "whole"
	BlockFormfeed = "formfeed"
	// "lines:<n>" is also accepted.
)

// Processor is one [[processor]] entry.
type Processor struct {
	Code string `toml:"code" json:"code"`
	// MatchMIME holds exact MIME types or prefixes ending in "/*"; MatchExtension
	// (".docx") is an alternative when MIME sniffing is unhelpful (the client
	// reports text/plain for all source code, application/zip for a docx).
	MatchMIME      []string `toml:"match_mime" json:"match_mime,omitempty"`
	MatchExtension []string `toml:"match_extension" json:"match_extension,omitempty"`
	// ExcludeExtension removes files that another processor claims.
	ExcludeExtension []string `toml:"exclude_extension" json:"exclude_extension,omitempty"`
	MaxSize          Size     `toml:"max_size" json:"max_size,omitempty"`
	Timeout          Duration `toml:"timeout" json:"timeout"`
	// Command is the argv: {input} {output_dir} {mime} {blake3} {size} are
	// substituted inside elements, never interpreted by a shell. Empty with
	// Builtin.
	Command []string `toml:"command" json:"command,omitempty"`
	// Builtin selects an in-process extractor instead of a command: "text",
	// "head", "docx", "odt".
	Builtin string `toml:"builtin" json:"builtin,omitempty"`
	// BuiltinMaxBytes bounds what a builtin reads (default 4 MiB, 1 MiB for
	// text).
	BuiltinMaxBytes Size `toml:"builtin_max_bytes" json:"builtin_max_bytes,omitempty"`
	// BuiltinLines is the number of lines of the "head" builtin (default 80).
	BuiltinLines int `toml:"builtin_lines" json:"builtin_lines,omitempty"`

	Output string `toml:"output" json:"output"`
	// TextFile reads the text from this file of {output_dir} instead of stdout.
	TextFile  string `toml:"text_file" json:"text_file,omitempty"`
	BlockMode string `toml:"block_mode" json:"block_mode,omitempty"`
	BlockKind string `toml:"block_kind" json:"block_kind,omitempty"`
	// MetadataPrefix is prepended to the keys of a json output; JSONPointer
	// ("/0/result") selects the part of the document to flatten.
	MetadataPrefix string `toml:"metadata_prefix" json:"metadata_prefix,omitempty"`
	JSONPointer    string `toml:"json_pointer" json:"json_pointer,omitempty"`

	// Priority orders the processors of one blob: lower first (default 50).
	Priority int   `toml:"priority" json:"priority"`
	Enabled  *bool `toml:"enabled" json:"enabled"`

	// Conditions: the processor is skipped (recorded as skipped, not as an
	// error) when any of them holds. They are how OCR runs only when nothing
	// else produced text.
	//
	// SkipIfContentFrom: another processor of the list already produced at
	// least [content] min_text_chars characters for the blob ("*": any).
	SkipIfContentFrom []string `toml:"skip_if_content_from" json:"skip_if_content_from,omitempty"`
	// SkipIfImported: imported text of one of these kinds ("text", "ocr")
	// exists for the blob (importers, C3).
	SkipIfImported []string `toml:"skip_if_imported" json:"skip_if_imported,omitempty"`
	// SkipIfMetadata: metadata whose key starts with one of these prefixes
	// exists for the blob (a client probe already read the headers).
	SkipIfMetadata []string `toml:"skip_if_metadata" json:"skip_if_metadata,omitempty"`

	// SkipExitCodes are exit statuses that mean "nothing to extract here" (ffprobe
	// exits 1 on a file that is not media): recorded as skipped, not as a failure.
	SkipExitCodes []int `toml:"skip_exit_codes" json:"skip_exit_codes,omitempty"`

	// Per-processor sandbox overrides; zero uses [sandbox].
	MaxMemory Size `toml:"max_memory" json:"max_memory,omitempty"`

	// Service names a long-lived helper that answers for Command without starting a process per blob
	// (internal/processors/service.go): "magika". The command stays what defines the output and what runs
	// when the helper cannot. It changes how a result is made, never the result, so it is not part of Hash.
	Service string `toml:"service" json:"service,omitempty"`
	// ServiceWorkers is the number of helpers that may run (default 1: one helper answers in milliseconds).
	ServiceWorkers int `toml:"service_workers" json:"service_workers,omitempty"`
	// ServiceThreads caps the threads of the libraries of each helper (default 1).
	ServiceThreads int `toml:"service_threads" json:"service_threads,omitempty"`
	// ServiceRecycle replaces a helper after this many requests (default 20000; 0 never), and
	// ServiceMaxRSS after a request that leaves it above this much resident memory (default 1GiB).
	ServiceRecycle int  `toml:"service_recycle" json:"service_recycle,omitempty"`
	ServiceMaxRSS  Size `toml:"service_max_rss" json:"service_max_rss,omitempty"`
}

// IsEnabled reports whether the processor is enabled (default true).
func (p *Processor) IsEnabled() bool { return p.Enabled == nil || *p.Enabled }

// ContentPolicy says what content indexation leaves alone (plan C4).
type ContentPolicy struct {
	// SkipProjects ignores blobs that only exist inside detected projects or in
	// dependency directories (vendor, node_modules…): the
	// project is classified as a whole (C2), its files are not indexed, and what
	// a dependency directory holds is other people's code.
	SkipProjects *bool `toml:"skip_projects" json:"skip_projects"`
	// SkipPaths are "<source>:<folder prefix>" ("*" for any source): subtrees another tool manages, such as the Immich library. A
	// blob that also lives elsewhere is still indexed.
	SkipPaths []string `toml:"skip_paths" json:"skip_paths,omitempty"`
	// MinTextChars is how much text makes a text layer: a PDF whose pdftotext
	// output is shorter has no text layer (default 20).
	MinTextChars int `toml:"min_text_chars" json:"min_text_chars,omitempty"`
}

// SplitSkipPath splits a skip_paths entry "<source>:<folder>" into the source
// code ("" for "*") and the folder prefix without slashes around it.
func SplitSkipPath(entry string) (source, folder string, err error) {
	source, folder, ok := strings.Cut(entry, ":")
	folder = strings.Trim(folder, "/")
	if !ok || source == "" || folder == "" {
		return "", "", fmt.Errorf("%q must be <source>:<folder>, with * for any source", entry)
	}
	if source == "*" {
		source = ""
	}
	return source, folder, nil
}

// Projects reports whether project content is skipped (default true).
func (c ContentPolicy) Projects() bool { return c.SkipProjects == nil || *c.SkipProjects }

// Pull is the per-session pull budget and flow control (spec 04 §2.2, §2.3).
type Pull struct {
	// Concurrency is the number of simultaneous transfers (default 2).
	Concurrency int `toml:"concurrency" json:"concurrency"`
	// MaxTransfers, MaxBytes and MaxDuration end the drain of a session when
	// the first is reached (defaults: 1000 transfers, 2GB, 30m).
	MaxTransfers int      `toml:"max_transfers" json:"max_transfers"`
	MaxBytes     Size     `toml:"max_bytes" json:"max_bytes"`
	MaxDuration  Duration `toml:"max_duration" json:"max_duration"`
	ChunkSize    Size     `toml:"chunk_size" json:"chunk_size"`
	// StallTimeout cancels a transfer that goes this long without a chunk.
	StallTimeout Duration `toml:"stall_timeout" json:"stall_timeout"`
}

// Sandbox bounds what a processor can consume.
type Sandbox struct {
	// MaxMemory is RLIMIT_AS (default 4GiB; 0 after defaulting = unlimited
	// per processor via max_memory = "0" is not possible: use a large value).
	MaxMemory Size `toml:"max_memory" json:"max_memory"`
	// MaxFileSize is RLIMIT_FSIZE: the largest file a processor may write.
	MaxFileSize Size `toml:"max_file_size" json:"max_file_size"`
	// MaxOutputDir caps the total size of {output_dir}.
	MaxOutputDir Size `toml:"max_output_dir" json:"max_output_dir"`
	// MaxStdout caps the captured stdout (default 64MiB).
	MaxStdout Size `toml:"max_stdout" json:"max_stdout"`
}

// Config is the processors file.
type Config struct {
	Content    ContentPolicy `toml:"content"`
	Pull       Pull          `toml:"pull"`
	Sandbox    Sandbox       `toml:"sandbox"`
	Processors []Processor   `toml:"processor"`
}

// Load reads and validates a processors file.
func Load(file string) (*Config, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("reading processors file: %w", err)
	}
	return Parse(data, file)
}

// Parse parses and validates the content of a processors file. Unknown keys are
// errors: a misspelt condition must not silently disappear.
func Parse(data []byte, name string) (*Config, error) {
	var c Config
	dec := toml.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		var se *toml.StrictMissingError
		if ok := asStrict(err, &se); ok {
			return nil, fmt.Errorf("processors file %s: %s", name, se.String())
		}
		return nil, fmt.Errorf("processors file %s: %w", name, err)
	}
	if err := c.finish(); err != nil {
		return nil, fmt.Errorf("processors file %s: %w", name, err)
	}
	return &c, nil
}

func asStrict(err error, target **toml.StrictMissingError) bool {
	if se, ok := err.(*toml.StrictMissingError); ok {
		*target = se
		return true
	}
	return false
}

var builtins = map[string]bool{"text": true, "head": true, "docx": true, "odt": true}

func (c *Config) finish() error {
	if c.Content.MinTextChars == 0 {
		c.Content.MinTextChars = 20
	}
	p := &c.Pull
	if p.Concurrency == 0 {
		p.Concurrency = 2
	}
	if p.MaxTransfers == 0 {
		p.MaxTransfers = 1000
	}
	if p.MaxBytes == 0 {
		p.MaxBytes = 2 * 1000 * 1000 * 1000
	}
	if p.MaxDuration == 0 {
		p.MaxDuration = Duration(30 * time.Minute)
	}
	if p.ChunkSize == 0 {
		p.ChunkSize = 512 << 10
	}
	if p.ChunkSize > 2<<20 {
		return fmt.Errorf("[pull] chunk_size %d exceeds 2MiB: gRPC messages are limited to 4MiB", p.ChunkSize)
	}
	if p.StallTimeout == 0 {
		p.StallTimeout = Duration(60 * time.Second)
	}
	sb := &c.Sandbox
	if sb.MaxMemory == 0 {
		sb.MaxMemory = 4 << 30
	}
	if sb.MaxFileSize == 0 {
		sb.MaxFileSize = 1 << 30
	}
	if sb.MaxOutputDir == 0 {
		sb.MaxOutputDir = 1 << 30
	}
	if sb.MaxStdout == 0 {
		sb.MaxStdout = 64 << 20
	}
	for i, pfx := range c.Content.SkipPaths {
		if _, _, err := SplitSkipPath(pfx); err != nil {
			return fmt.Errorf("[content] skip_paths[%d]: %w", i, err)
		}
	}

	seen := map[string]bool{}
	for i := range c.Processors {
		pr := &c.Processors[i]
		if pr.Code == "" {
			return fmt.Errorf("processor #%d has no code", i+1)
		}
		if seen[pr.Code] {
			return fmt.Errorf("processor code %q is used twice: a code is never reused", pr.Code)
		}
		seen[pr.Code] = true
		if pr.Priority == 0 {
			pr.Priority = 50
		}
		if pr.Output == "" {
			pr.Output = OutputText
		}
		if pr.Output != OutputText && pr.Output != OutputJSON {
			return fmt.Errorf("processor %s: output %q must be text or json (artifacts come with spec 05)", pr.Code, pr.Output)
		}
		if pr.Timeout == 0 {
			pr.Timeout = Duration(60 * time.Second)
		}
		if (len(pr.Command) == 0) == (pr.Builtin == "") {
			return fmt.Errorf("processor %s: give either command or builtin", pr.Code)
		}
		if pr.Service != "" {
			if _, ok := services[pr.Service]; !ok {
				return fmt.Errorf("processor %s: unknown service %q (known: %s)", pr.Code, pr.Service, strings.Join(ServiceNames(), ", "))
			}
			if len(pr.Command) == 0 || pr.Output != OutputJSON {
				return fmt.Errorf("processor %s: a service gives the JSON a command prints: give command and output = \"json\"", pr.Code)
			}
			if pr.ServiceWorkers == 0 {
				pr.ServiceWorkers = 1
			}
			if pr.ServiceThreads == 0 {
				pr.ServiceThreads = 1
			}
			if pr.ServiceRecycle == 0 {
				pr.ServiceRecycle = 20000
			}
			if pr.ServiceMaxRSS == 0 {
				pr.ServiceMaxRSS = 1 << 30
			}
			if pr.ServiceWorkers < 0 || pr.ServiceThreads < 0 || pr.ServiceRecycle < 0 {
				return fmt.Errorf("processor %s: service_workers, service_threads and service_recycle must be positive", pr.Code)
			}
		} else if pr.ServiceWorkers != 0 || pr.ServiceThreads != 0 || pr.ServiceRecycle != 0 || pr.ServiceMaxRSS != 0 {
			return fmt.Errorf("processor %s: service_* settings need service", pr.Code)
		}
		if pr.Builtin != "" {
			if !builtins[pr.Builtin] {
				return fmt.Errorf("processor %s: unknown builtin %q", pr.Code, pr.Builtin)
			}
			if pr.Output != OutputText {
				return fmt.Errorf("processor %s: builtins produce text", pr.Code)
			}
			if pr.BuiltinMaxBytes == 0 {
				pr.BuiltinMaxBytes = 4 << 20
				if pr.Builtin == "text" {
					pr.BuiltinMaxBytes = 1 << 20
				}
			}
			if pr.Builtin == "head" && pr.BuiltinLines == 0 {
				pr.BuiltinLines = 80
			}
		}
		if len(pr.MatchMIME)+len(pr.MatchExtension) == 0 {
			return fmt.Errorf("processor %s matches nothing: give match_mime or match_extension", pr.Code)
		}
		for _, e := range append(append([]string{}, pr.MatchExtension...), pr.ExcludeExtension...) {
			if !strings.HasPrefix(e, ".") || len(e) < 2 {
				return fmt.Errorf("processor %s: extension %q must start with a dot", pr.Code, e)
			}
		}
		if pr.Output == OutputText {
			if pr.BlockMode == "" {
				pr.BlockMode = BlockWhole
			}
			if err := checkBlockMode(pr.BlockMode); err != nil {
				return fmt.Errorf("processor %s: %w", pr.Code, err)
			}
			if pr.BlockKind == "" {
				pr.BlockKind = BlockWhole
				if pr.BlockMode == BlockFormfeed {
					pr.BlockKind = "page"
				}
			}
		}
		for _, k := range pr.SkipIfImported {
			if k != "text" && k != "ocr" {
				return fmt.Errorf("processor %s: skip_if_imported %q must be text or ocr", pr.Code, k)
			}
		}
		if err := pr.checkPlaceholders(); err != nil {
			return err
		}
		pr.MatchExtension, pr.ExcludeExtension = lower(pr.MatchExtension), lower(pr.ExcludeExtension)
		pr.MatchMIME = lower(pr.MatchMIME)
	}
	for _, pr := range c.Processors {
		for _, code := range pr.SkipIfContentFrom {
			if code != "*" && !seen[code] {
				return fmt.Errorf("processor %s: skip_if_content_from names unknown processor %q", pr.Code, code)
			}
		}
	}
	return nil
}

func lower(in []string) []string {
	out := make([]string, len(in))
	for i, v := range in {
		out[i] = strings.ToLower(v)
	}
	return out
}

var placeholderLike = regexp.MustCompile(`\{[a-z_0-9]+\}`)

var placeholders = []string{"{input}", "{output_dir}", "{mime}", "{blake3}", "{size}"}

func (p *Processor) checkPlaceholders() error {
	for _, a := range p.Command {
		for _, m := range placeholderLike.FindAllString(a, -1) {
			if !slices.Contains(placeholders, m) {
				return fmt.Errorf("processor %s: unknown placeholder %s in %q (known: %s)", p.Code, m, a, strings.Join(placeholders, " "))
			}
		}
	}
	if p.TextFile != "" && (path.IsAbs(p.TextFile) || strings.Contains(p.TextFile, "..")) {
		return fmt.Errorf("processor %s: text_file must be a plain file name inside output_dir", p.Code)
	}
	return nil
}

func checkBlockMode(m string) error {
	switch {
	case m == BlockWhole, m == BlockFormfeed:
		return nil
	case strings.HasPrefix(m, "lines:"):
		if n, err := strconv.Atoi(strings.TrimPrefix(m, "lines:")); err != nil || n < 1 {
			return fmt.Errorf("block_mode %q: lines:<n> needs a positive number", m)
		}
		return nil
	}
	return fmt.Errorf("block_mode %q must be whole, formfeed or lines:<n>", m)
}

// Hash fingerprints the effective configuration of the processor (not its
// binary): results computed under another hash are stale.
func (p *Processor) Hash() string {
	q := *p
	q.Service, q.ServiceWorkers, q.ServiceThreads, q.ServiceRecycle, q.ServiceMaxRSS = "", 0, 0, 0, 0
	b, _ := json.Marshal(struct {
		P       Processor `json:"p"`
		Builtin int       `json:"builtin_version"`
	}{q, builtinVersion})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:12])
}

// builtinVersion changes when a builtin extractor changes its output.
const builtinVersion = 1

// Enabled returns the enabled processors in execution order (priority, then
// code).
func (c *Config) Enabled() []*Processor {
	var out []*Processor
	for i := range c.Processors {
		if c.Processors[i].IsEnabled() {
			out = append(out, &c.Processors[i])
		}
	}
	sortProcessors(out)
	return out
}
