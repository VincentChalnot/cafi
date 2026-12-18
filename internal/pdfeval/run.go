package pdfeval

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/VincentChalnot/cafi/internal/classify"
	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/llm"
	"github.com/VincentChalnot/cafi/internal/staging"
)

// Judge classifies a document in the context of its folder: classify.Service.
type Judge interface {
	JudgeDocument(ctx context.Context, folder *db.Folder, doc classify.Document) (classify.Verdict, error)
	WaitEndpoint(ctx context.Context)
}

// Options configure a run.
type Options struct {
	DB      *db.DB
	Judge   Judge
	Methods []Extractor
	// Roots gives, by source code, a directory of this machine holding that
	// source's files (a remote source mounted here), as `duplicates phash --root`
	// does. A rooted source is readable like a local one, but a file is only used
	// when its BLAKE3 matches the blob, whatever its size and mtime say.
	Roots map[string]string
	// Source restricts the sample to one source code ("" for all) and Owner to the
	// sources of one username ("" for all); Seed and Sample make it reproducible.
	Source string
	Owner  string
	Seed   int64
	Sample int
	// ExcerptChars is how much of an extract the classifier gets (what the real
	// pipeline sends: [classify.summary] excerpt_chars).
	ExcerptChars int
	// MinTextChars: a shorter extract counts as empty.
	MinTextChars int
	// BlindNames gives the classifier "document.pdf" instead of the file name:
	// names often carry the topic and then hide what the extract adds.
	BlindNames bool
	// Wait waits for an unavailable model endpoint instead of giving up.
	Wait bool
	// PromptVersion is the version of the files prompt in use, for the report.
	PromptVersion string
	// Progress receives aggregate progress lines only.
	Progress func(string)
}

// MethodReport is what one method did over the sample.
type MethodReport struct {
	Name string `json:"name"`
	// Status is "ok" or "skipped" (with SkipReason: tool not installed, service
	// not reachable, not configured).
	Status     string `json:"status"`
	SkipReason string `json:"skip_reason,omitempty"`
	Attempted  int    `json:"attempted"`
	Succeeded  int    `json:"succeeded"`
	Failed     int    `json:"failed"`
	// FailedBy counts failures by kind (timeout, tool_error, output_limit, other).
	FailedBy map[string]int `json:"failed_by,omitempty"`
	// Empty: succeeded, but with less than min_text_chars of text.
	Empty int `json:"empty"`
	// Seconds is the extraction time of the successful runs.
	Seconds   Seconds `json:"seconds"`
	MeanChars float64 `json:"mean_chars"`
	// Classified is how many extracts were judged; Unusable those the model gave
	// no usable answer on; ToReview those it was unsure about.
	Classified int `json:"classified"`
	Unusable   int `json:"unusable"`
	ToReview   int `json:"to_review"`
	JudgeErrs  int `json:"judge_errors"`
}

// PairReport is the agreement of two methods on the PDFs both could extract.
type PairReport struct {
	A     string `json:"a"`
	B     string `json:"b"`
	Kind  Rate   `json:"kind"`
	Theme Rate   `json:"theme"`
}

// Report is everything the harness says: aggregates, never a path, a name or a
// word of a document.
type Report struct {
	Seed         int64 `json:"seed"`
	Requested    int   `json:"requested"`
	Population   int   `json:"population"`
	RemoteOnly   int   `json:"remote_only"`
	Sampled      int   `json:"sampled"`
	Unavailable  int   `json:"unavailable"`
	ExcerptChars int   `json:"excerpt_chars"`
	BlindNames   bool  `json:"blind_names"`
	// KindMeaning documents what "kind" is for a file decision.
	KindMeaning string         `json:"kind_meaning"`
	Methods     []MethodReport `json:"methods"`
	Pairs       []PairReport   `json:"pairs"`
	PromptFiles string         `json:"prompt_files"`
	Seconds     float64        `json:"seconds"`
}

var spaces = regexp.MustCompile(`\s+`)

func clipRunes(s string, n int) string {
	if n <= 0 || utf8.RuneCountInString(s) <= n {
		return s
	}
	r := []rune(s)
	return string(r[:n])
}

type verdictOrNone struct {
	v  classify.Verdict
	ok bool
}

// Run samples the PDFs, extracts, classifies and aggregates.
func Run(ctx context.Context, opt Options) (*Report, error) {
	started := time.Now()
	say := opt.Progress
	if say == nil {
		say = func(string) {}
	}
	rooted := make([]string, 0, len(opt.Roots))
	for code := range opt.Roots {
		rooted = append(rooted, code)
	}
	refs, population, remote, err := opt.DB.PDFSample(ctx, opt.Owner, opt.Source, strconv.FormatInt(opt.Seed, 10), opt.Sample, rooted)
	if err != nil {
		return nil, err
	}
	// Themes are compared in the taxonomy of the owner of each PDF.
	refOwner := make([]int, len(refs))
	ownerOfSource := map[int]int{}
	resolvers := map[int]*classify.ThemeResolver{}
	for i, ref := range refs {
		owner, ok := ownerOfSource[ref.SourceID]
		if !ok {
			if owner, err = opt.DB.SourceOwner(ctx, ref.SourceID); err != nil {
				return nil, err
			}
			ownerOfSource[ref.SourceID] = owner
		}
		refOwner[i] = owner
		if resolvers[owner] == nil {
			if resolvers[owner], err = classify.LoadResolver(ctx, opt.DB, owner); err != nil {
				return nil, err
			}
		}
	}
	rep := &Report{
		Seed: opt.Seed, Requested: opt.Sample, Population: population, RemoteOnly: remote, Sampled: len(refs),
		ExcerptChars: opt.ExcerptChars, BlindNames: opt.BlindNames, PromptFiles: opt.PromptVersion,
		KindMeaning: "outcome of the file decision: file (a verdict the model stands behind), review (confidence under 0.5) or unknown (no usable answer)",
	}
	type method struct {
		ex      Extractor
		rep     *MethodReport
		times   []time.Duration
		chars   int
		skipped bool
		results []verdictOrNone
	}
	var ms []*method
	for _, ex := range opt.Methods {
		m := &method{ex: ex, rep: &MethodReport{Name: ex.Name(), Status: "ok", FailedBy: map[string]int{}}, results: make([]verdictOrNone, len(refs))}
		if reason := ex.Available(ctx); reason != "" {
			m.skipped = true
			m.rep.Status, m.rep.SkipReason = "skipped", reason
		}
		ms = append(ms, m)
	}

	for i, ref := range refs {
		root := ref.SourcePath
		if override, ok := opt.Roots[ref.SourceCode]; ok {
			root = override
		}
		folder, err := opt.DB.FolderOf(ctx, ref.SourceID, ref.Folder)
		if err != nil {
			rep.Unavailable++
			continue
		}
		snap, err := staging.SnapshotLocal(ctx, "", root, ref.Folder, ref.Filename, ref.Size, ref.Blake3, 2<<30)
		if err != nil {
			rep.Unavailable++
			continue
		}
		name := ref.Filename
		if opt.BlindNames {
			name = "document.pdf"
		}
		for _, m := range ms {
			if m.skipped {
				continue
			}
			m.rep.Attempted++
			t0 := time.Now()
			text, err := m.ex.Extract(ctx, snap.Path)
			elapsed := time.Since(t0)
			if err != nil {
				if ctx.Err() != nil {
					_ = snap.Close()
					return nil, ctx.Err()
				}
				m.rep.Failed++
				m.rep.FailedBy[FailureKind(err)]++
				continue
			}
			m.rep.Succeeded++
			m.times = append(m.times, elapsed)
			text = spaces.ReplaceAllString(text, " ")
			chars := utf8.RuneCountInString(text)
			m.chars += chars
			if chars < opt.MinTextChars {
				m.rep.Empty++
			}
			doc := classify.Document{Name: name, Size: ref.Size, Mime: "application/pdf", Modified: time.Unix(ref.Mtime, 0), Excerpt: clipRunes(text, opt.ExcerptChars)}
			var v classify.Verdict
			for {
				v, err = opt.Judge.JudgeDocument(ctx, folder, doc)
				if err != nil && llm.Unavailable(err) && opt.Wait && ctx.Err() == nil {
					opt.Judge.WaitEndpoint(ctx)
					continue
				}
				break
			}
			if err != nil {
				if ctx.Err() != nil {
					_ = snap.Close()
					return nil, ctx.Err()
				}
				if llm.Unavailable(err) {
					_ = snap.Close()
					return nil, fmt.Errorf("the model endpoint is unavailable (use --wait to wait for it): %w", err)
				}
				m.rep.JudgeErrs++
				continue
			}
			m.rep.Classified++
			switch v.Outcome {
			case classify.OutcomeUnknown:
				m.rep.Unusable++
			case classify.OutcomeReview:
				m.rep.ToReview++
			}
			m.results[i] = verdictOrNone{v, true}
		}
		if err := snap.Close(); err != nil {
			return nil, err
		}
		say(fmt.Sprintf("%d/%d PDFs", i+1, len(refs)))
	}

	for _, m := range ms {
		m.rep.Seconds = Summarize(m.times)
		if m.rep.Succeeded > 0 {
			m.rep.MeanChars = float64(m.chars) / float64(m.rep.Succeeded)
		}
		if len(m.rep.FailedBy) == 0 {
			m.rep.FailedBy = nil
		}
		rep.Methods = append(rep.Methods, *m.rep)
	}
	for a := 0; a < len(ms); a++ {
		for b := a + 1; b < len(ms); b++ {
			if ms[a].skipped || ms[b].skipped {
				continue
			}
			var n, kindAgree, themeN, themeAgree int
			for i := range refs {
				x, y := ms[a].results[i], ms[b].results[i]
				if !x.ok || !y.ok {
					continue
				}
				n++
				if x.v.Outcome == y.v.Outcome {
					kindAgree++
				}
				if x.v.Outcome != classify.OutcomeUnknown && y.v.Outcome != classify.OutcomeUnknown {
					themeN++
					if resolvers[refOwner[i]].Same(x.v.Theme, y.v.Theme) {
						themeAgree++
					}
				}
			}
			rep.Pairs = append(rep.Pairs, PairReport{A: ms[a].ex.Name(), B: ms[b].ex.Name(), Kind: newRate(kindAgree, n), Theme: newRate(themeAgree, themeN)})
		}
	}
	rep.Seconds = time.Since(started).Seconds()
	return rep, nil
}
