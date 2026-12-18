package classify

import (
	"context"
	"time"

	"github.com/VincentChalnot/cafi/internal/db"
)

// Document is a file to judge outside the index: what the file classifier gets
// about a file of a mixed folder, with the text standing for its content given by
// the caller (the I8 harness compares ways of producing it).
type Document struct {
	Name     string
	Size     int64
	Mime     string
	Modified time.Time
	Excerpt  string
}

// Outcomes of judging a document.
const (
	// OutcomeFile: a usable verdict, confident enough to stand.
	OutcomeFile = "file"
	// OutcomeReview: a usable verdict the model is unsure about (under 0.5): the
	// decision would be marked to review.
	OutcomeReview = "review"
	// OutcomeUnknown: no usable answer after the retry.
	OutcomeUnknown = "unknown"
)

// Verdict is the file classifier's decision on a document.
type Verdict struct {
	// Outcome is OutcomeFile, OutcomeReview or OutcomeUnknown: the "kind" of a
	// file decision (a file has no project/block/mixed kind; what can differ is
	// whether the model produced a verdict it stands behind).
	Outcome    string
	Theme      string
	Confidence float64
}

// JudgeDocument classifies one document with the file classifier (the "files"
// prompt) in the context of its folder, as it would be if it were in a mixed
// folder, and records nothing. The folder context is the summary of the folder
// without its names, excerpts and examples, exactly as classifyFiles builds it.
func (s *Service) JudgeDocument(ctx context.Context, folder *db.Folder, doc Document) (Verdict, error) {
	sum, err := s.builder.Build(ctx, folder)
	if err != nil {
		return Verdict{}, err
	}
	ownerID, err := s.DB.SourceOwner(ctx, folder.SourceID)
	if err != nil {
		return Verdict{}, err
	}
	if sum.Vocabulary, err = s.vocabulary(ctx, ownerID); err != nil {
		return Verdict{}, err
	}
	lite := *sum
	lite.FileNames, lite.Excerpts, lite.Examples = nil, nil, nil
	user := compactJSON(fileContext{Folder: &lite, Vocabulary: sum.Vocabulary, Files: []fileEntry{{
		Index: 0, Name: clip(doc.Name, 120), SizeKB: doc.Size >> 10, Type: doc.Mime, Modified: doc.Modified.UTC().Format("2006-01-02"), Excerpt: clip(doc.Excerpt, 4000),
	}}})
	answers, invalid, err := s.askFiles(ctx, user, 1)
	if err != nil {
		return Verdict{}, err
	}
	if invalid != "" {
		return Verdict{Outcome: OutcomeUnknown}, nil
	}
	a := answers[0]
	v := Verdict{Outcome: OutcomeFile, Theme: a.Theme, Confidence: a.Confidence}
	if a.Confidence < 0.5 {
		v.Outcome = OutcomeReview
	}
	return v, nil
}

// Same reports whether two theme labels are one theme: the same label once case,
// accents and plurals are folded, or two labels of one category of the taxonomy.
func (r *ThemeResolver) Same(a, b string) bool {
	return r.Canonical(a) == r.Canonical(b) || singular(Normalize(a)) == singular(Normalize(b))
}
