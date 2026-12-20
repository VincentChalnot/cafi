package fakellm

import (
	"encoding/json"
	"hash/fnv"
	"math"
	"strings"
	"unicode"
)

// ChatRequest is the subset of an OpenAI chat completion request the fake
// understands.
type ChatRequest struct {
	Model          string          `json:"model"`
	Messages       []Message       `json:"messages"`
	ResponseFormat *ResponseFormat `json:"response_format,omitempty"`
	Temperature    *float64        `json:"temperature,omitempty"`
	MaxTokens      *int            `json:"max_tokens,omitempty"`
	Stream         bool            `json:"stream,omitempty"`
}

// Prompt is the concatenation of all message contents; it seeds the default
// answers, so identical prompts always get identical answers.
func (r *ChatRequest) Prompt() string {
	var sb strings.Builder
	for _, m := range r.Messages {
		sb.WriteString(m.Role)
		sb.WriteString(": ")
		sb.WriteString(m.Content)
		sb.WriteString("\n")
	}
	return sb.String()
}

// Message is a chat message. Content is the text; multi-part contents are
// flattened to their text parts.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// UnmarshalJSON accepts content given as a string or as an array of
// {"type":"text","text":...} parts.
func (m *Message) UnmarshalJSON(b []byte) error {
	var raw struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	m.Role = raw.Role
	var s string
	if err := json.Unmarshal(raw.Content, &s); err == nil {
		m.Content = s
		return nil
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw.Content, &parts); err != nil {
		m.Content = ""
		return nil
	}
	var texts []string
	for _, p := range parts {
		if p.Type == "text" {
			texts = append(texts, p.Text)
		}
	}
	m.Content = strings.Join(texts, "\n")
	return nil
}

// ResponseFormat is the structured-output request.
type ResponseFormat struct {
	Type       string      `json:"type"`
	JSONSchema *JSONSchema `json:"json_schema,omitempty"`
}

// JSONSchema wraps the schema the answer must satisfy.
type JSONSchema struct {
	Name   string         `json:"name"`
	Strict bool           `json:"strict,omitempty"`
	Schema map[string]any `json:"schema"`
}

// Embed returns the deterministic embedding of text: a hashed bag of words,
// L2-normalised. Texts sharing words get a higher cosine similarity, which is
// all clustering tests need.
func Embed(text string, dim int) []float64 { return EmbedWith(text, dim, nil) }

// EmbedWith is Embed with concepts: a word that is a key of concepts is replaced
// by the space-separated tokens of its value before hashing, so texts that share
// a concept but no word ("car", "vehicle") get close vectors. A key with several
// words is a phrase: a text that is exactly that phrase (once split and lowered)
// is replaced as a whole. A leading "query:" or "passage:" (the prefixes e5
// models need) is ignored.
func EmbedWith(text string, dim int, concepts map[string]string) []float64 {
	v := make([]float64, dim)
	text = strings.TrimSpace(text)
	for _, p := range []string{"query:", "passage:"} {
		text = strings.TrimPrefix(text, p)
	}
	words := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
	tokens := words
	if c, ok := concepts[strings.Join(words, " ")]; ok && len(words) > 1 {
		tokens = strings.Fields(c) // a whole phrase that is a known label
	} else if len(concepts) > 0 {
		tokens = make([]string, 0, len(words))
		for _, w := range words {
			if c, ok := concepts[w]; ok {
				tokens = append(tokens, strings.Fields(c)...)
			} else {
				tokens = append(tokens, w)
			}
		}
	}
	for _, w := range tokens {
		h := fnv.New64a()
		_, _ = h.Write([]byte(w))
		sum := h.Sum64()
		sign := 1.0
		if sum&1 == 1 {
			sign = -1
		}
		v[int((sum>>1)%uint64(dim))] += sign
	}
	var norm float64
	for _, x := range v {
		norm += x * x
	}
	if norm == 0 {
		v[0] = 1
		return v
	}
	norm = math.Sqrt(norm)
	for i := range v {
		v[i] /= norm
	}
	return v
}
