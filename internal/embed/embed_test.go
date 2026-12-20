package embed

import (
	"context"
	"math"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/fakellm"
)

func cfgFor(url, api string, dim int) aiconfig.Embedder {
	on := true
	return aiconfig.Embedder{Enabled: &on, Endpoint: url, Api: api, Model: "intfloat/multilingual-e5-small", Dimension: dim,
		BatchSize: 4, Concurrency: 1, Timeout: aiconfig.Duration(2 * time.Second), QueryPrefix: "query: ", PassagePrefix: "passage: ", LabelPrefix: "query: "}
}

func TestClientSpeaksTheThreeShapes(t *testing.T) {
	fake := fakellm.New(fakellm.WithEmbeddingDim(8))
	ts := httptest.NewServer(fake.Handler())
	defer ts.Close()
	var first [][]float32
	for _, api := range []string{"openai", "tei", "ollama"} {
		c := NewClient(cfgFor(ts.URL, api, 8), "")
		vecs, err := c.Embed(context.Background(), []string{"bonjour le monde", "hello world", "x"})
		if err != nil || len(vecs) != 3 || len(vecs[0]) != 8 {
			t.Fatalf("%s: %v %v", api, vecs, err)
		}
		var norm float64
		for _, x := range vecs[0] {
			norm += float64(x) * float64(x)
		}
		if math.Abs(norm-1) > 1e-4 {
			t.Errorf("%s: norm %f", api, norm)
		}
		if first == nil {
			first = vecs
		} else if vecs[0][0] != first[0][0] || vecs[1][3] != first[1][3] {
			t.Errorf("%s: another vector than openai for the same text", api)
		}
	}
	// Routes: a URL that already names the route is used as is.
	c := NewClient(cfgFor(ts.URL+"/v1/embeddings", "openai", 8), "")
	if _, err := c.Embed(context.Background(), []string{"a"}); err != nil {
		t.Errorf("explicit route: %v", err)
	}
}

func TestPrefixesAndAuth(t *testing.T) {
	fake := fakellm.New(fakellm.WithEmbeddingDim(8), fakellm.WithAPIKey("secret"))
	ts := httptest.NewServer(fake.Handler())
	defer ts.Close()
	if _, err := NewClient(cfgFor(ts.URL, "openai", 8), "").Embed(context.Background(), []string{"a"}); err == nil {
		t.Fatal("a missing key was accepted")
	} else if re, ok := err.(*RequestError); !ok || re.Status != 401 || !Transient(err) || Rejected(err) {
		t.Errorf("401: %v", err) // refused credentials say nothing about the text: the service is unavailable to this worker
	}
	c := NewClient(cfgFor(ts.URL, "openai", 8), "secret")
	if _, err := c.Query(context.Background(), "voiture de société"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Passages(context.Background(), []string{"politique des véhicules"}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Labels(context.Background(), []string{"Factures"}); err != nil {
		t.Fatal(err)
	}
	var sent []string
	for _, r := range fake.Requests() {
		if strings.Contains(r.Path, "embeddings") {
			sent = append(sent, string(r.Body))
		}
	}
	// (the first, unauthenticated request is recorded too)
	joined := strings.Join(sent, "\n")
	for _, want := range []string{`query: voiture de société`, `passage: politique des véhicules`, `query: Factures`} {
		if !strings.Contains(joined, want) {
			t.Errorf("no request carried %q:\n%s", want, joined)
		}
	}
	// Prefixes are configuration, not a constant.
	cfg := cfgFor(ts.URL, "openai", 8)
	cfg.QueryPrefix = ""
	fake.Reset()
	if _, err := NewClient(cfg, "secret").Query(context.Background(), "plain"); err != nil {
		t.Fatal(err)
	}
	if body := string(fake.Requests()[0].Body); strings.Contains(body, "query:") {
		t.Errorf("an empty prefix was still added: %s", body)
	}
}

func TestClientErrorsAreClassified(t *testing.T) {
	fake := fakellm.New(fakellm.WithEmbeddingDim(8))
	ts := httptest.NewServer(fake.Handler())
	defer ts.Close()
	c := NewClient(cfgFor(ts.URL, "openai", 8), "")
	ctx := context.Background()

	fake.SetAvailable(false)
	if _, err := c.Embed(ctx, []string{"a"}); !Transient(err) || Rejected(err) {
		t.Errorf("503: %v", err)
	}
	fake.SetFault(fakellm.FaultDropConnection)
	if _, err := c.Embed(ctx, []string{"a"}); !Transient(err) {
		t.Errorf("dropped connection: %v", err)
	}
	fake.SetFault(fakellm.FaultCutMidResponse)
	if _, err := c.Embed(ctx, []string{"a"}); !Transient(err) {
		t.Errorf("cut mid-response: %v", err)
	}
	fake.SetFault(fakellm.FaultNone)
	fake.SetLatency(3 * time.Second)
	if _, err := c.Embed(ctx, []string{"a"}); !Transient(err) {
		t.Errorf("timeout: %v", err)
	}
	fake.SetLatency(0)
	fake.RejectEmbeddingInputsContaining("POISON")
	if _, err := c.Embed(ctx, []string{"a", "POISON"}); !Rejected(err) || Transient(err) {
		t.Errorf("rejected input: %v", err)
	}
	// A model whose vectors are not the configured size is a configuration error.
	if _, err := NewClient(cfgFor(ts.URL, "openai", 16), "").Embed(ctx, []string{"a"}); err == nil || Transient(err) {
		t.Errorf("dimension: %v", err)
	} else if _, ok := err.(*DimensionError); !ok {
		t.Errorf("dimension error type: %T", err)
	}
	// Nothing listening at all.
	ts.Close()
	if _, err := c.Embed(ctx, []string{"a"}); !Transient(err) {
		t.Errorf("connection refused: %v", err)
	}
}

func TestChunks(t *testing.T) {
	if Chunks("", 100, 10) != nil {
		t.Error("empty text has chunks")
	}
	if got := Chunks("court", 100, 10); len(got) != 1 || got[0] != (Span{0, 5}) {
		t.Errorf("short: %v", got)
	}
	// 40 sentences of 30 characters.
	text := strings.Repeat("Une phrase de longueur fixe. ", 40)
	r := []rune(text)
	spans := Chunks(text, 300, 30)
	if len(spans) < 4 {
		t.Fatalf("%d chunks", len(spans))
	}
	if spans[0].Start != 0 || spans[len(spans)-1].End != len(r) {
		t.Errorf("does not cover the text: %v", spans)
	}
	for i, sp := range spans {
		if sp.End-sp.Start > 300 || sp.End <= sp.Start {
			t.Errorf("chunk %d: %v", i, sp)
		}
		if i > 0 {
			if sp.Start >= spans[i-1].End {
				t.Errorf("chunks %d and %d do not overlap: %v %v", i-1, i, spans[i-1], sp)
			}
			if sp.Start <= spans[i-1].Start {
				t.Errorf("no progress: %v %v", spans[i-1], sp)
			}
		}
		// Cut at a sentence end or a space, not in a word.
		if sp.End < len(r) && r[sp.End-1] != ' ' && r[sp.End-1] != '\n' {
			t.Errorf("chunk %d ends inside a word: %q", i, string(r[sp.End-5:sp.End]))
		}
	}
	// No break opportunity: cut at the limit, still progressing. Multi-byte runes.
	long := strings.Repeat("é", 1000)
	spans = Chunks(long, 300, 50)
	if spans[0] != (Span{0, 300}) || spans[1].Start != 250 || spans[len(spans)-1].End != 1000 {
		t.Errorf("unbroken text: %v", spans)
	}
	// Paragraph breaks win.
	para := strings.Repeat("a", 250) + "\n\n" + strings.Repeat("b", 250)
	if sp := Chunks(para, 300, 20); sp[0].End != 252 {
		t.Errorf("paragraph: %v", sp)
	}
}
