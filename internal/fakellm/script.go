package fakellm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"time"
)

// ScriptFile is the JSON form of a server configuration, for standalone runs.
//
//	{
//	  "models": ["qwen-fake"],
//	  "embedding_dim": 64,
//	  "embedding_concepts": [["voyage", "voyages", "vacances"]],
//	  "api_key": "",
//	  "latency": "50ms",
//	  "fault": "",
//	  "queue": [ {"json": {"kind": "project"}}, {"fault": "unavailable"} ],
//	  "rules": [ {"contains": "Factures", "reply": {"json": {"kind": "thematic_block"}}} ]
//	}
type ScriptFile struct {
	Models       []string `json:"models"`
	EmbeddingDim int      `json:"embedding_dim"`
	// EmbeddingConcepts are groups of words that mean the same thing to the embeddings.
	EmbeddingConcepts [][]string `json:"embedding_concepts"`
	APIKey            string     `json:"api_key"`
	Latency           Duration   `json:"latency"`
	Fault             Fault      `json:"fault"`
	Queue             []Reply    `json:"queue"`
	Rules             []FileRule `json:"rules"`
}

// FileRule is a rule of a ScriptFile; Contains matches message text.
type FileRule struct {
	Contains string `json:"contains"`
	Reply    Reply  `json:"reply"`
}

// LoadScript builds a server from a JSON script file.
func LoadScript(path string) (*Server, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return FromScript(data)
}

// FromScript builds a server from the JSON form of a ScriptFile. Unknown
// fields are rejected so typos do not go unnoticed.
func FromScript(data []byte) (*Server, error) {
	var sf ScriptFile
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&sf); err != nil {
		return nil, fmt.Errorf("decoding script: %w", err)
	}
	var opts []Option
	if len(sf.Models) > 0 {
		opts = append(opts, WithModels(sf.Models...))
	}
	if sf.EmbeddingDim > 0 {
		opts = append(opts, WithEmbeddingDim(sf.EmbeddingDim))
	}
	if len(sf.EmbeddingConcepts) > 0 {
		opts = append(opts, WithEmbeddingConcepts(sf.EmbeddingConcepts...))
	}
	if sf.APIKey != "" {
		opts = append(opts, WithAPIKey(sf.APIKey))
	}
	s := New(opts...)
	s.SetLatency(time.Duration(sf.Latency))
	s.SetFault(sf.Fault)
	s.Script(sf.Queue...)
	for _, r := range sf.Rules {
		if r.Contains == "" {
			s.When(Always(), r.Reply)
		} else {
			s.When(Contains(r.Contains), r.Reply)
		}
	}
	return s, nil
}
