package aiconfig

import (
	"testing"
	"time"
)

func TestReferenceConfigurationParses(t *testing.T) {
	c, err := Load("../../config/ai.toml")
	if err != nil {
		t.Fatal(err)
	}
	e := c.Embedder
	if !e.On() || e.Model != "intfloat/multilingual-e5-small" || e.Dimension != 384 || e.QueryPrefix != "query: " || e.PassagePrefix != "passage: " ||
		e.Chunking.MaxChars != 1500 || e.Supersede["pdftext"][0] != "pdf2md" || e.Search.K != 200 || !e.NormalizeOn() {
		t.Errorf("%+v", e)
	}
}

func TestDefaultsAndOverrides(t *testing.T) {
	t.Setenv("CAFI_EMBEDDER_URL", "")
	c, err := Parse([]byte("[embedder]\nendpoint = \"http://e:80\"\nmodel = \"m\"\ndimension = 8\n"), "t")
	if err != nil {
		t.Fatal(err)
	}
	e := c.Embedder
	if e.Api != "openai" || e.BatchSize != 32 || e.Concurrency != 2 || time.Duration(e.Timeout) != 60*time.Second || time.Duration(e.PollInterval) != time.Minute ||
		e.Chunking.MaxChars != 1500 || e.Chunking.Overlap != 150 || e.Search.RRFK != 60 || e.Search.Semantic != 1 || e.MaxAttempts != 3 {
		t.Errorf("defaults: %+v", e)
	}
	t.Setenv("CAFI_EMBEDDER_URL", "https://embed.example.org")
	c, err = Parse([]byte("[embedder]\nendpoint = \"http://e:80\"\nmodel = \"m\"\ndimension = 8\n"), "t")
	if err != nil || c.Embedder.Endpoint != "https://embed.example.org" {
		t.Errorf("env override: %v %v", c.Embedder.Endpoint, err)
	}
	// A disabled section need not be valid.
	t.Setenv("CAFI_EMBEDDER_URL", "")
	if c, err := Parse([]byte("[embedder]\nenabled = false\n"), "t"); err != nil || c.Embedder.On() {
		t.Errorf("disabled: %v", err)
	}
}

func TestMistakesAreRefused(t *testing.T) {
	t.Setenv("CAFI_EMBEDDER_URL", "")
	ok := "endpoint = \"http://e:80\"\nmodel = \"m\"\ndimension = 8\n"
	for name, doc := range map[string]string{
		"unknown key":     "[embedder]\n" + ok + "batchsize = 4\n",
		"unknown table":   "[embeder]\n" + ok,
		"no endpoint":     "[embedder]\nmodel = \"m\"\ndimension = 8\n",
		"not http":        "[embedder]\nendpoint = \"embeddings:80\"\nmodel = \"m\"\ndimension = 8\n",
		"no model":        "[embedder]\nendpoint = \"http://e\"\ndimension = 8\n",
		"no dimension":    "[embedder]\nendpoint = \"http://e\"\nmodel = \"m\"\n",
		"too many dims":   "[embedder]\nendpoint = \"http://e\"\nmodel = \"m\"\ndimension = 1536\n",
		"bad api":         "[embedder]\napi = \"grpc\"\n" + ok,
		"bad batch":       "[embedder]\nbatch_size = -1\n" + ok,
		"bad overlap":     "[embedder.chunking]\nmax_chars = 200\noverlap = 150\n[embedder]\n" + ok,
		"tiny chunks":     "[embedder.chunking]\nmax_chars = 20\n[embedder]\n" + ok,
		"k out of range":  "[embedder.search]\nk = 5\n[embedder]\n" + ok,
		"bad duration":    "[embedder]\ntimeout = \"soon\"\n" + ok,
		"not toml at all": "[[[",
	} {
		if _, err := Parse([]byte(doc), "t"); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestLLMAndClassifySections(t *testing.T) {
	t.Setenv("LLM_BASE_URL", "")
	c, err := Parse([]byte("[llm]\nendpoint = \"http://desktop:8080\"\n"), "t")
	if err != nil {
		t.Fatal(err)
	}
	if !c.LLM.On() || c.LLM.Concurrency != 1 || time.Duration(c.LLM.PollInterval) != time.Minute || time.Duration(c.LLM.Timeout) != 5*time.Minute ||
		c.Classify.MaxAttempts != 3 || c.Classify.Summary.MaxChars != 12000 || c.Classify.Coherence.Threshold != 0.75 || c.Embedder.On() {
		t.Errorf("defaults: %+v / %+v", c.LLM, c.Classify)
	}
	// No [llm] section: classification is simply not configured.
	if c, err := Parse([]byte("[classify]\nrun = true\n"), "t"); err != nil || c.LLM.On() {
		t.Errorf("no llm section: %v", err)
	}
	// The environment names the endpoint, enabling a bare section.
	t.Setenv("LLM_BASE_URL", "http://env:1234")
	if c, err := Parse([]byte("[llm]\nmodel = \"qwen\"\n"), "t"); err != nil || c.LLM.Endpoint != "http://env:1234" {
		t.Errorf("env: %v %+v", err, c)
	}
	t.Setenv("LLM_BASE_URL", "")
	for name, doc := range map[string]string{
		"enabled without an endpoint": "[llm]\nenabled = true\n",
		"not a URL":                   "[llm]\nendpoint = \"desktop:8080\"\n",
		"temperature":                 "[llm]\nendpoint = \"http://x\"\ntemperature = 3\n",
		"thresholds inverted":         "[classify.coherence]\nthreshold = 0.2\nlow_threshold = 0.5\n",
		"taxonomy":                    "[classify.taxonomy]\nsimilarity = 2\n",
		"negative summary":            "[classify.summary]\nexcerpts = -1\n",
	} {
		if _, err := Parse([]byte(doc), "t"); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
}
