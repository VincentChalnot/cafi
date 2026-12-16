package classify

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

//go:embed prompts/*.md
var embeddedPrompts embed.FS

// Prompt names. The prompts are English text in the repository
// (internal/classify/prompts), each starting with its version line. Editing a
// prompt means bumping its version: the decisions keep the version that made
// them, which is how two prompts are compared on the same folders.
const (
	PromptFolder = "folder"
	PromptFiles  = "files"
)

// Prompt is a system prompt and its version.
type Prompt struct {
	Name    string
	Version string
	Text    string
	// Override is the file the prompt was taken from when the instance
	// overrides the one of the repository.
	Override string
}

// Prompts are the system prompts in use.
type Prompts struct {
	Folder, Files Prompt
}

// LoadPrompts reads the embedded prompts and, when dir is set, replaces each
// one for which dir holds a file of the same name (folder.md, files.md). An
// overriding prompt carries the version of its first line plus a short hash of
// its text, so a local edit never passes for the version it was copied from.
func LoadPrompts(dir string) (*Prompts, error) {
	load := func(name string) (Prompt, error) {
		if dir != "" {
			p := filepath.Join(dir, name+".md")
			if raw, err := os.ReadFile(p); err == nil {
				pr, err := parsePrompt(name, string(raw))
				if err != nil {
					return Prompt{}, fmt.Errorf("prompt override %s: %w", p, err)
				}
				sum := sha256.Sum256(raw)
				pr.Version += "+local." + hex.EncodeToString(sum[:4])
				pr.Override = p
				return pr, nil
			} else if !os.IsNotExist(err) {
				return Prompt{}, err
			}
		}
		raw, err := embeddedPrompts.ReadFile("prompts/" + name + ".md")
		if err != nil {
			return Prompt{}, err
		}
		return parsePrompt(name, string(raw))
	}
	var ps Prompts
	var err error
	if ps.Folder, err = load(PromptFolder); err != nil {
		return nil, err
	}
	if ps.Files, err = load(PromptFiles); err != nil {
		return nil, err
	}
	return &ps, nil
}

// parsePrompt splits the "version: X" header from the text.
func parsePrompt(name, raw string) (Prompt, error) {
	head, body, ok := strings.Cut(raw, "\n---\n")
	version := strings.TrimSpace(strings.TrimPrefix(head, "version:"))
	if !ok || !strings.HasPrefix(head, "version:") || version == "" || strings.ContainsAny(version, " \n") {
		return Prompt{}, fmt.Errorf("the first lines must be \"version: <id>\" then \"---\"")
	}
	body = strings.TrimSpace(body)
	if body == "" {
		return Prompt{}, fmt.Errorf("empty prompt")
	}
	return Prompt{Name: name, Version: version, Text: body}, nil
}

// The answer schemas. Constrained decoding makes the model produce valid JSON
// of this shape; the values are still checked (see validate).
var folderSchema = map[string]any{
	"type": "object", "additionalProperties": false,
	"required": []string{"kind", "theme", "confidence", "reasons"},
	"properties": map[string]any{
		"kind":       map[string]any{"type": "string", "enum": []string{"project", "thematic_block", "mixed"}},
		"theme":      map[string]any{"type": "string", "maxLength": 80},
		"confidence": map[string]any{"type": "number", "minimum": 0, "maximum": 1},
		"reasons":    map[string]any{"type": "array", "maxItems": 5, "items": map[string]any{"type": "string", "maxLength": 300}},
	},
}

var filesSchema = map[string]any{
	"type": "object", "additionalProperties": false, "required": []string{"files"},
	"properties": map[string]any{
		"files": map[string]any{"type": "array", "items": map[string]any{
			"type": "object", "additionalProperties": false,
			"required": []string{"index", "theme", "confidence", "reason"},
			"properties": map[string]any{
				"index":      map[string]any{"type": "integer", "minimum": 0},
				"theme":      map[string]any{"type": "string", "maxLength": 80},
				"confidence": map[string]any{"type": "number", "minimum": 0, "maximum": 1},
				"reason":     map[string]any{"type": "string", "maxLength": 300},
			},
		}},
	},
}
