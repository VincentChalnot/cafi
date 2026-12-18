package classify

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/VincentChalnot/cafi/internal/db"
	"github.com/VincentChalnot/cafi/internal/llm"
)

// FolderAnswer is the model's verdict on a folder.
type FolderAnswer struct {
	Kind       string   `json:"kind"`
	Theme      string   `json:"theme"`
	Confidence float64  `json:"confidence"`
	Reasons    []string `json:"reasons"`
}

// FileAnswer is the model's verdict on one file of a mixed folder.
type FileAnswer struct {
	Index      int     `json:"index"`
	Theme      string  `json:"theme"`
	Confidence float64 `json:"confidence"`
	Reason     string  `json:"reason"`
}

func decodeStrict(content string, v any) error {
	dec := json.NewDecoder(strings.NewReader(content))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("not the expected JSON: %w", err)
	}
	if _, err := dec.Token(); err != io.EOF {
		return fmt.Errorf("not the expected JSON: trailing data after the object")
	}
	return nil
}

// ParseFolderAnswer checks a model answer. The error says what is wrong in
// terms the model can act on (it is sent back on the retry).
func ParseFolderAnswer(res *llm.Result) (*FolderAnswer, error) {
	if res.Truncated() {
		return nil, fmt.Errorf("the answer was cut by the token limit")
	}
	var a FolderAnswer
	if err := decodeStrict(res.Content, &a); err != nil {
		return nil, err
	}
	switch a.Kind {
	case db.KindProject, db.KindBlock, db.KindMixed:
	default:
		return nil, fmt.Errorf("kind %q is not one of project, thematic_block, mixed", a.Kind)
	}
	if a.Confidence < 0 || a.Confidence > 1 || a.Confidence != a.Confidence {
		return nil, fmt.Errorf("confidence %v is not between 0 and 1", a.Confidence)
	}
	a.Theme = strings.TrimSpace(a.Theme)
	if utf8.RuneCountInString(a.Theme) > 80 {
		return nil, fmt.Errorf("theme is longer than 80 characters")
	}
	if a.Kind == db.KindMixed {
		a.Theme = ""
	} else if a.Theme == "" {
		return nil, fmt.Errorf("a %s needs a theme", a.Kind)
	}
	var reasons []string
	for _, r := range a.Reasons {
		if r = strings.TrimSpace(r); r != "" {
			reasons = append(reasons, r)
		}
	}
	if len(reasons) == 0 {
		return nil, fmt.Errorf("reasons must hold at least one sentence")
	}
	a.Reasons = reasons
	return &a, nil
}

// ParseFilesAnswer checks the answer for a batch of n files: one entry per
// index, exactly.
func ParseFilesAnswer(res *llm.Result, n int) ([]FileAnswer, error) {
	if res.Truncated() {
		return nil, fmt.Errorf("the answer was cut by the token limit")
	}
	var a struct {
		Files []FileAnswer `json:"files"`
	}
	if err := decodeStrict(res.Content, &a); err != nil {
		return nil, err
	}
	out := make([]FileAnswer, n)
	seen := make([]bool, n)
	for _, f := range a.Files {
		if f.Index < 0 || f.Index >= n {
			return nil, fmt.Errorf("index %d is not one of the %d files", f.Index, n)
		}
		if seen[f.Index] {
			return nil, fmt.Errorf("index %d appears twice", f.Index)
		}
		if f.Confidence < 0 || f.Confidence > 1 {
			return nil, fmt.Errorf("confidence %v of file %d is not between 0 and 1", f.Confidence, f.Index)
		}
		f.Theme = strings.TrimSpace(f.Theme)
		if f.Theme == "" || utf8.RuneCountInString(f.Theme) > 80 {
			return nil, fmt.Errorf("file %d needs a theme of 1 to 80 characters", f.Index)
		}
		seen[f.Index] = true
		out[f.Index] = f
	}
	for i, ok := range seen {
		if !ok {
			return nil, fmt.Errorf("file %d has no entry", i)
		}
	}
	return out, nil
}

// compactJSON renders v without HTML escaping, as the model should read it.
func compactJSON(v any) string {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
	return strings.TrimSpace(buf.String())
}
