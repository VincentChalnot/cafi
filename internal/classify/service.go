package classify

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/llm"
)

// LLM is the model endpoint (internal/llm.Client).
type LLM interface {
	Complete(ctx context.Context, r llm.Request) (*llm.Result, error)
	ModelName(ctx context.Context) (string, error)
	Ping(ctx context.Context) error
}

// Embedder is the embedding service (internal/embed.Service), optional: without
// it themes are grouped by their exact label and few-shot examples come from the
// tree only.
type Embedder interface {
	ActiveModel() *db.EmbedModel
	QueryVector(ctx context.Context, q string) ([]float32, error)
	LabelVectors(ctx context.Context, ownerID int, labels []string) (map[string][]float32, error)
}

// Metrics counts what the model did since the service was built.
type Metrics struct {
	Requests   atomic.Int64 // answers received
	Retried    atomic.Int64 // first answers that were unusable (a second request followed)
	Unusable   atomic.Int64 // requests that were unusable twice: marked to review
	LLMSeconds atomic.Int64 // milliseconds spent waiting for answers
}

// MetricsSnapshot is a copy of Metrics.
type MetricsSnapshot struct {
	Requests, Retried, Unusable int64
	LLMTime                     time.Duration
}

// Metrics returns the counters.
func (s *Service) Metrics() MetricsSnapshot {
	return MetricsSnapshot{s.metrics.Requests.Load(), s.metrics.Retried.Load(), s.metrics.Unusable.Load(), time.Duration(s.metrics.LLMSeconds.Load()) * time.Millisecond}
}

// ErrUnavailable is returned by Step when the endpoint is not there: the work
// was put back and nothing was lost.
var ErrUnavailable = errors.New("the LLM endpoint is unavailable")

var errSkipped = errors.New("skipped")

// Service classifies the folders of the queue, bottom-up.
type Service struct {
	// Curator holds what does not need the model: corrections, examples, themes.
	*Curator
	LLM LLM

	LLMCfg  aiconfig.LLM
	Prompts *Prompts
	// Lease is how long a claimed folder may go unrenewed before another worker
	// takes it back (default 1 hour: a mixed folder is many requests).
	Lease time.Duration

	metrics Metrics
	seen    struct {
		sync.Mutex
		byOwner map[int]llmSeen
	}
	instance string
	wake     chan struct{}
	wg       sync.WaitGroup
}

// New builds the service from the AI configuration; emb may be nil.
func New(database *db.DB, client LLM, emb Embedder, cfg *aiconfig.Config, log *slog.Logger) (*Service, error) {
	prompts, err := LoadPrompts(cfg.LLM.PromptsDir)
	if err != nil {
		return nil, err
	}
	host, _ := os.Hostname()
	cur, err := NewCurator(database, emb, cfg.Classify, log)
	if err != nil {
		return nil, err
	}
	return &Service{
		Curator: cur, LLM: client, LLMCfg: cfg.LLM, Prompts: prompts,
		Lease: time.Hour, instance: fmt.Sprintf("%s:%d", host, os.Getpid()), wake: make(chan struct{}, 1),
	}, nil
}

// Wake tells the workers there is something to do.
func (s *Service) Wake() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Start resets the work left in flight by a previous run and starts the
// workers. They stop with ctx.
func (s *Service) Start(ctx context.Context) error {
	if n, err := s.DB.ResetClassificationsInFlight(ctx); err != nil {
		return err
	} else if n > 0 {
		s.Log.Info("classification: put back the folders that were in flight", "folders", n)
	}
	for range max(s.LLMCfg.Concurrency, 1) {
		s.wg.Add(1)
		go s.worker(ctx)
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for sleep(ctx, time.Minute) {
			if n, err := s.DB.ReclaimStaleClassifications(ctx, s.Lease); err == nil && n > 0 {
				s.Log.Warn("classification: reclaimed expired leases", "folders", n)
			}
		}
	}()
	return nil
}

// Wait blocks until the workers have stopped.
func (s *Service) Wait() { s.wg.Wait() }

func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

func (s *Service) worker(ctx context.Context) {
	defer s.wg.Done()
	for ctx.Err() == nil {
		did, err := s.Step(ctx)
		switch {
		case errors.Is(err, ErrUnavailable):
			s.waitEndpoint(ctx)
		case err != nil && ctx.Err() == nil:
			s.Log.Error("classification", "error", err)
			sleep(ctx, 5*time.Second)
		case !did:
			select {
			case <-s.wake:
			case <-ctx.Done():
			case <-time.After(30 * time.Second):
			}
		}
	}
}

// llmSeen is the last state of the endpoint written for one owner.
type llmSeen struct {
	up bool
	at time.Time
}

// noteLLM records for the dashboard whether the endpoint answered. It writes when
// the state changes and otherwise at most every 30 seconds.
func (s *Service) noteLLM(ctx context.Context, ownerID int, up bool, model string, cause error) {
	s.seen.Lock()
	if last, ok := s.seen.byOwner[ownerID]; ok && last.up == up && time.Since(last.at) < 30*time.Second {
		s.seen.Unlock()
		return
	}
	if s.seen.byOwner == nil {
		s.seen.byOwner = map[int]llmSeen{}
	}
	s.seen.byOwner[ownerID] = llmSeen{up: up, at: time.Now()}
	s.seen.Unlock()
	msg := ""
	if cause != nil {
		msg = "LLM endpoint unavailable"
	}
	if err := s.DB.SetLLMState(context.WithoutCancel(ctx), ownerID, up, model, publicEndpoint(s.LLMCfg.Endpoint), msg); err != nil {
		s.Log.Warn("classification: cannot record the state of the LLM endpoint", "error", err)
	}
}

// publicEndpoint is the endpoint without credentials or query.
func publicEndpoint(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

// WaitEndpoint blocks until the endpoint answers, asking every poll interval,
// with no time limit and no failure.
func (s *Service) WaitEndpoint(ctx context.Context) { s.waitEndpoint(ctx) }

func (s *Service) waitEndpoint(ctx context.Context) {
	poll := time.Duration(s.LLMCfg.PollInterval)
	first := true
	for ctx.Err() == nil {
		err := s.LLM.Ping(ctx)
		if err == nil {
			s.Log.Info("classification: the LLM endpoint is back")
			return
		}
		if llm.Unavailable(err) {
			if first {
				s.Log.Warn("classification: the LLM endpoint is unavailable, asking again later", "every", poll, "error", err)
				first = false
			}
		} else {
			s.Log.Error("classification: the LLM endpoint answers with an error", "error", err)
		}
		if !sleep(ctx, poll) {
			return
		}
	}
}

// Step classifies the next folder. It reports whether a folder was taken. When
// the endpoint is unavailable (absent, cut mid-request, timed out) the folder
// goes back to the queue untouched and Step returns ErrUnavailable.
func (s *Service) Step(ctx context.Context) (bool, error) {
	c, err := s.DB.ClaimClassification(ctx, s.instance)
	if err != nil || c == nil {
		return false, err
	}
	err = s.process(ctx, c)
	switch {
	case err == nil:
		return true, s.DB.FinishClassification(context.WithoutCancel(ctx), c.SourceID, c.Path, db.ClassifyDone, "")
	case errors.Is(err, errSkipped):
		return true, s.DB.FinishClassification(ctx, c.SourceID, c.Path, db.ClassifySkipped, err.Error())
	case ctx.Err() != nil:
		_ = s.DB.ReleaseClassification(context.WithoutCancel(ctx), c.SourceID, c.Path, 0)
		return true, ctx.Err()
	case llm.Unavailable(err):
		_ = s.DB.ReleaseClassification(ctx, c.SourceID, c.Path, 0)
		var ue *llm.UnavailableError
		cause := err
		if errors.As(err, &ue) {
			cause = ue.Cause
		}
		s.noteLLM(ctx, c.OwnerID, false, "", cause)
		return true, fmt.Errorf("%w: %v", ErrUnavailable, cause)
	default:
		failed, e := s.DB.RetryClassification(ctx, c.SourceID, c.Path, 30*time.Second*time.Duration(c.Attempts+1), s.Cfg.MaxAttempts, err.Error())
		if e != nil {
			return true, e
		}
		s.Log.Error("classification of a folder failed", "source", c.SourceID, "path", c.Path, "attempt", c.Attempts+1, "final", failed, "error", err)
		return true, nil
	}
}

// Drain classifies until nothing is claimable. With wait, an unavailable
// endpoint is waited out; otherwise Drain returns ErrUnavailable.
func (s *Service) Drain(ctx context.Context, wait bool) (int, error) {
	n := 0
	for ctx.Err() == nil {
		did, err := s.Step(ctx)
		if did && err == nil {
			n++
		}
		switch {
		case errors.Is(err, ErrUnavailable) && wait:
			s.waitEndpoint(ctx)
		case err != nil:
			return n, err
		case !did:
			return n, nil
		}
	}
	return n, ctx.Err()
}

func (s *Service) process(ctx context.Context, c *db.ClassifyClaim) error {
	f, err := s.DB.FolderOf(ctx, c.SourceID, c.Path)
	if errors.Is(err, db.ErrNotFound) {
		return fmt.Errorf("%w: the folder no longer exists", errSkipped)
	}
	if err != nil {
		return err
	}
	if f.DependencyDir != nil {
		// Queued before the marker table said so: other people's code is not classified.
		return fmt.Errorf("%w: a dependency directory (%s)", errSkipped, *f.DependencyDir)
	}
	if f.Project != nil && f.Project.Role == "root" {
		if err := s.recordMarker(ctx, f); err != nil {
			return err
		}
	}
	model, err := s.LLM.ModelName(ctx)
	if err != nil {
		return err
	}
	s.noteLLM(ctx, c.OwnerID, true, model, nil)
	sum, err := s.builder.Build(ctx, f)
	if err != nil {
		return err
	}
	if sum.Vocabulary, err = s.vocabulary(ctx, c.OwnerID); err != nil {
		return err
	}
	if sum.Examples, err = s.examples(ctx, f, sum); err != nil {
		return err
	}
	sum.Fit(s.Cfg.Summary.MaxChars)
	hash := sum.Hash()

	cur, err := s.DB.CurrentDecision(ctx, c.SourceID, db.NodeFolder, c.Path)
	if err != nil {
		return err
	}
	if cur == nil || cur.Source != db.SrcHuman {
		prior, err := s.DB.LLMDecisionFor(ctx, c.SourceID, db.NodeFolder, c.Path, s.Prompts.Folder.Version, model, hash)
		if err != nil {
			return err
		}
		if prior == nil {
			if err := s.decideFolder(ctx, f, sum, model, hash); err != nil {
				return err
			}
		}
	}
	cur, err = s.DB.CurrentDecision(ctx, c.SourceID, db.NodeFolder, c.Path)
	if err != nil || cur == nil {
		return err
	}
	if err := s.scoreCoherence(ctx, c.OwnerID, f, cur); err != nil {
		return err
	}
	// The baseline of the next rescan.
	if err := s.DB.SnapshotFolder(ctx, f.SourceID, f.Path); err != nil {
		return err
	}
	if cur.Kind == db.KindMixed {
		return s.classifyFiles(ctx, f, sum, model)
	}
	return nil
}

// recordMarker records the baseline verdict of the marker detection on a
// project root; the model's verdict, when it comes, goes on top.
func (s *Service) recordMarker(ctx context.Context, f *db.Folder) error {
	p := f.Project
	conf, review := 0.9, false
	if deref(p.Confidence) != "high" {
		conf, review = 0.4, true
	}
	h := sha256.Sum256([]byte(deref(p.Type) + "|" + deref(p.Confidence) + "|" + strings.Join(p.Markers, ",")))
	_, _, err := s.DB.InsertDecision(ctx, db.Decision{
		SourceID: f.SourceID, NodeType: db.NodeFolder, Path: f.Path, Kind: db.KindProject,
		Theme: MarkerTheme(deref(p.Type), deref(p.Category)), Confidence: conf, Source: db.SrcMarker, NeedsReview: review,
		Reasons:   []string{markerReason(p)},
		InputHash: hex.EncodeToString(h[:16]), SummaryVersion: SummaryVersion,
	})
	return err
}

// markerReason says what the baseline verdict rests on.
func markerReason(p *db.ProjectInfo) string {
	if r := deref(p.ReviewReason); r != "" {
		return fmt.Sprintf("%s: %s (%s packages): a guess, the folder is probably a project whose manifest is missing or elsewhere", r, strings.Join(p.Markers, ", "), deref(p.Type))
	}
	return fmt.Sprintf("project markers found (%s): %s", deref(p.Type), strings.Join(p.Markers, ", "))
}

// ask sends the request, and sends it once more with the reason when the answer
// cannot be used. It returns the unusable reason (both attempts failed) or an
// error (endpoint unavailable or request rejected).
//
// maxTokens is the token budget for the answer (0: the configured one). An answer
// cut by the limit is asked again with twice the budget: the same request would
// be cut at the same place.
func (s *Service) ask(ctx context.Context, system, user, name string, schema map[string]any, maxTokens int, check func(*llm.Result) error) (invalid string, err error) {
	req := llm.Request{System: system, User: user, SchemaName: name, Schema: schema, MaxTokens: maxTokens}
	for attempt := range 2 {
		res, err := s.LLM.Complete(ctx, req)
		if err != nil {
			return "", err
		}
		s.metrics.Requests.Add(1)
		s.metrics.LLMSeconds.Add(res.Duration.Milliseconds())
		if cerr := check(res); cerr == nil {
			return "", nil
		} else {
			invalid = cerr.Error()
		}
		if attempt == 0 {
			s.metrics.Retried.Add(1)
			s.Log.Warn("classification: unusable answer, asking once more", "reason", invalid)
			req.User = user + "\n\nYour previous answer was rejected: " + invalid + ". Answer again with a valid JSON object only."
			if res.Truncated() {
				req.MaxTokens = 2 * cmp.Or(maxTokens, s.LLMCfg.MaxTokens)
			}
		}
	}
	s.metrics.Unusable.Add(1)
	return invalid, nil
}

func (s *Service) decideFolder(ctx context.Context, f *db.Folder, sum *Summary, model, hash string) error {
	var ans *FolderAnswer
	invalid, err := s.ask(ctx, s.Prompts.Folder.Text, sum.Render(), "folder_classification", folderSchema, 0, func(r *llm.Result) error {
		a, err := ParseFolderAnswer(r)
		ans = a
		return err
	})
	if err != nil {
		return err
	}
	d := db.Decision{
		SourceID: f.SourceID, NodeType: db.NodeFolder, Path: f.Path, Source: db.SrcLLM,
		PromptVersion: s.Prompts.Folder.Version, Model: model, InputHash: hash, SummaryVersion: SummaryVersion,
	}
	if invalid != "" {
		// Twice unusable: the folder is marked to review rather than guessed.
		d.Kind, d.NeedsReview, d.Note = db.KindUnknown, true, "the model gave no usable answer: "+invalid
		d.Reasons = []string{d.Note}
	} else {
		d.Kind, d.Theme, d.Confidence, d.Reasons = ans.Kind, ans.Theme, ans.Confidence, ans.Reasons
		d.NeedsReview = ans.Confidence < 0.5
		if p := f.Project; p != nil && p.Role == "root" && deref(p.Confidence) == "high" && ans.Kind != db.KindProject {
			d.NeedsReview = true
			d.Note = "disagrees with the project markers"
		}
	}
	_, _, err = s.DB.InsertDecision(ctx, d)
	return err
}

// ---- files of a mixed folder -------------------------------------------------

type fileEntry struct {
	Index    int    `json:"index"`
	Name     string `json:"name"`
	SizeKB   int64  `json:"size_kb"`
	Type     string `json:"type,omitempty"`
	Modified string `json:"modified"`
	Excerpt  string `json:"excerpt,omitempty"`
}

type fileContext struct {
	Folder     *Summary    `json:"folder"`
	Vocabulary []string    `json:"theme_vocabulary,omitempty"`
	Files      []fileEntry `json:"files"`
}

const maxMixedFiles = 5000

// classifyFiles classifies the files of a mixed folder in batches, each with the
// context of the folder.
func (s *Service) classifyFiles(ctx context.Context, f *db.Folder, sum *Summary, model string) error {
	files, err := s.DB.FolderFileList(ctx, f, maxMixedFiles)
	if err != nil {
		return err
	}
	lite := *sum
	lite.FileNames, lite.Excerpts, lite.Examples = nil, nil, nil
	for from := 0; from < len(files); from += s.Cfg.FileBatch {
		batch := files[from:min(from+s.Cfg.FileBatch, len(files))]
		names := make([]string, len(batch))
		for i, b := range batch {
			names[i] = b.Filename
		}
		excerpts, err := s.DB.FileExcerpts(ctx, f, names, s.Cfg.Summary.ExcerptChars)
		if err != nil {
			return err
		}
		entries := make([]fileEntry, len(batch))
		for i, b := range batch {
			entries[i] = fileEntry{Index: i, Name: clip(b.Filename, 120), SizeKB: b.Size >> 10, Type: b.Mime, Modified: day(b.Mtime), Excerpt: excerpts[b.Filename]}
		}
		user := compactJSON(fileContext{Folder: &lite, Vocabulary: sum.Vocabulary, Files: entries})
		sh := sha256.Sum256([]byte(user))
		hash := hex.EncodeToString(sh[:16])
		first := path.Join(f.Path, batch[0].Filename)
		if prior, err := s.DB.LLMDecisionFor(ctx, f.SourceID, db.NodeFileNode, first, s.Prompts.Files.Version, model, hash); err != nil {
			return err
		} else if prior != nil {
			continue
		}
		answers, invalid, err := s.askFiles(ctx, user, len(batch))
		if err != nil {
			return err
		}
		for i, b := range batch {
			d := db.Decision{
				SourceID: f.SourceID, NodeType: db.NodeFileNode, Path: path.Join(f.Path, b.Filename), Kind: db.KindFile, Source: db.SrcLLM,
				PromptVersion: s.Prompts.Files.Version, Model: model, InputHash: hash, SummaryVersion: SummaryVersion,
			}
			if invalid != "" {
				d.Kind, d.NeedsReview, d.Note = db.KindUnknown, true, "the model gave no usable answer: "+invalid
				d.Reasons = []string{d.Note}
			} else {
				d.Theme, d.Confidence, d.Reasons = answers[i].Theme, answers[i].Confidence, []string{answers[i].Reason}
				d.NeedsReview = answers[i].Confidence < 0.5
			}
			if _, _, err := s.DB.InsertDecision(ctx, d); err != nil {
				return err
			}
		}
	}
	return nil
}

// filesTokens is the answer budget of a batch: about 80 tokens per file (index,
// theme, confidence and a reason) on top of the JSON frame, at least the
// configured limit.
func filesTokens(n, configured int) int { return max(configured, 80*n+200) }

// askFiles sends a batch of n files (the JSON of a fileContext) and returns the
// answers, or the reason the model's answer stayed unusable after the retry.
func (s *Service) askFiles(ctx context.Context, user string, n int) (answers []FileAnswer, invalid string, err error) {
	invalid, err = s.ask(ctx, s.Prompts.Files.Text, user, "files_classification", filesSchema, filesTokens(n, s.LLMCfg.MaxTokens), func(r *llm.Result) error {
		a, err := ParseFilesAnswer(r, n)
		answers = a
		return err
	})
	return answers, invalid, err
}
