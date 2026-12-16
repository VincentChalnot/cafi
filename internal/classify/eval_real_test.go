package classify

import (
	"bytes"
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/llm"
)

// TestEvaluateAgainstARealEndpoint runs the evaluation harness with a real
// model on the fixtures tree. It is on demand: set CAFI_EVAL_LLM_URL to the
// OpenAI-compatible endpoint (llama.cpp's server...), and optionally
// LLM_API_KEY, CAFI_EVAL_MIN_KIND (minimum share of correct kinds, default 0:
// report only) and CAFI_EVAL_PROMPTS_DIR (prompt overrides to try). The report
// is printed with -v. Needs DATABASE_URL like the other database tests; it can
// take a long time (one request per folder, concurrency 1).
func TestEvaluateAgainstARealEndpoint(t *testing.T) {
	url := os.Getenv("CAFI_EVAL_LLM_URL")
	if url == "" {
		t.Skip("set CAFI_EVAL_LLM_URL to evaluate a real model on the fixtures tree")
	}
	s := newFixtures(t, "", false)
	// A reasoning model must not think: the thinking eats max_tokens and cuts the
	// answer. CAFI_EVAL_LLM_TOML replaces these [llm] lines.
	extra := os.Getenv("CAFI_EVAL_LLM_TOML")
	if extra == "" {
		extra = "[llm.extra_body.chat_template_kwargs]\nenable_thinking = false\n"
	}
	cfg := testConfig(t, url, extra)
	cfg.LLM.Timeout = aiconfig.Duration(15 * time.Minute)
	cfg.LLM.PromptsDir = os.Getenv("CAFI_EVAL_PROMPTS_DIR")
	svc, err := New(s.d, llm.New(cfg.LLM, aiconfig.LLMKey()), nil, cfg, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	s.svc = svc
	s.enqueue("", false)
	start := time.Now()
	if _, err := svc.Drain(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	rep, err := Evaluate(context.Background(), s.d, s.src, s.m, nil)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	rep.Print(&out, 60)
	elapsed := time.Since(start)
	m := svc.Metrics()
	var folders int
	_ = s.d.Pool.QueryRow(context.Background(), `SELECT count(*) FROM classify_queue WHERE status = 'done'`).Scan(&folders)
	var unusable string
	rows, err := s.d.Pool.Query(context.Background(), `SELECT node_type || ' ' || path || ': ' || note FROM decisions WHERE kind = 'unknown' ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var l string
		_ = rows.Scan(&l)
		unusable += "\n  marked to review: " + l
	}
	rows.Close()
	t.Logf("prompt %s / %s, model %s\n%d folders in %s = %.0f folders/hour; %d requests (%s waiting for the model), %d first answers unusable (%.1f%%), %d requests unusable twice%s\n%s",
		svc.Prompts.Folder.Version, svc.Prompts.Files.Version, os.Getenv("CAFI_EVAL_LLM_URL"), folders, elapsed.Round(time.Second), float64(folders)/elapsed.Hours(),
		m.Requests, m.LLMTime.Round(time.Second), m.Retried, 100*float64(m.Retried)/float64(max(m.Requests, 1)), m.Unusable, unusable, out.String())
	if min, _ := strconv.ParseFloat(os.Getenv("CAFI_EVAL_MIN_KIND"), 64); rep.KindAccuracy() < min {
		t.Errorf("kind accuracy %.2f is below the required %.2f", rep.KindAccuracy(), min)
	}
}
