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
	cfg := testConfig(t, url, "")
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
	t.Logf("prompt %s, %s\n%s", svc.Prompts.Folder.Version, time.Since(start).Round(time.Second), out.String())
	if min, _ := strconv.ParseFloat(os.Getenv("CAFI_EVAL_MIN_KIND"), 64); rep.KindAccuracy() < min {
		t.Errorf("kind accuracy %.2f is below the required %.2f", rep.KindAccuracy(), min)
	}
}
