package llm

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/fakellm"
)

var schema = map[string]any{
	"type": "object", "additionalProperties": false, "required": []string{"kind"},
	"properties": map[string]any{"kind": map[string]any{"type": "string", "enum": []string{"project", "mixed"}}},
}

func cfg(url string) aiconfig.LLM {
	on := true
	return aiconfig.LLM{Enabled: &on, Endpoint: url, Timeout: aiconfig.Duration(time.Second), PollInterval: aiconfig.Duration(50 * time.Millisecond),
		Concurrency: 1, MaxTokens: 100, Seed: 7}
}

func req() Request {
	return Request{System: "classify", User: "folder Documents/Factures", SchemaName: "k", Schema: schema}
}

func TestCompleteSendsAConstrainedRequestAndReadsTheAnswer(t *testing.T) {
	fake := fakellm.New(fakellm.WithModels("qwen-test"), fakellm.WithAPIKey("k"))
	fake.Script(fakellm.Reply{JSON: map[string]any{"kind": "mixed"}})
	ts := httptest.NewServer(fake.Handler())
	defer ts.Close()
	c := New(cfg(ts.URL), "k")
	res, err := c.Complete(context.Background(), req())
	if err != nil {
		t.Fatal(err)
	}
	if res.Content != `{"kind":"mixed"}` || res.Model != "qwen-test" || res.Truncated() || res.PromptTokens == 0 {
		t.Errorf("result: %+v", res)
	}
	var chat *fakellm.ChatRequest
	for _, r := range fake.Requests() {
		if r.Chat != nil {
			chat = r.Chat
		}
	}
	if chat == nil || chat.Model != "qwen-test" || chat.ResponseFormat == nil || chat.ResponseFormat.Type != "json_schema" {
		t.Fatalf("request: %+v", chat)
	}
	if chat.Messages[0].Role != "system" || chat.Messages[1].Role != "user" || !strings.Contains(chat.Prompt(), "Documents/Factures") {
		t.Errorf("messages: %+v", chat.Messages)
	}
	// Extra body fields (a reasoning model told not to think) are sent, without
	// overriding what the client sets itself.
	conf2 := cfg(ts.URL)
	conf2.ExtraBody = map[string]any{"chat_template_kwargs": map[string]any{"enable_thinking": false}, "temperature": 9}
	fake.Reset()
	fake.Script(fakellm.Reply{JSON: map[string]any{"kind": "project"}})
	if _, err := New(conf2, "k").Complete(context.Background(), req()); err != nil {
		t.Fatal(err)
	}
	raw := fake.Requests()[len(fake.Requests())-1].Body
	if !strings.Contains(string(raw), `"chat_template_kwargs":{"enable_thinking":false}`) || strings.Contains(string(raw), `"temperature":9`) {
		t.Errorf("body: %s", raw)
	}
	// A configured model name wins over the server's list.
	conf := cfg(ts.URL)
	conf.Model = "other"
	fake.Reset()
	fake.Script(fakellm.Reply{JSON: map[string]any{"kind": "project"}})
	if _, err := New(conf, "k").Complete(context.Background(), req()); err != nil {
		t.Fatal(err)
	}
	if got := fake.ChatRequests()[0].Model; got != "other" {
		t.Errorf("model sent: %q", got)
	}
}

func TestAbsentCutAndSlowEndpointsAreUnavailableNeverFailures(t *testing.T) {
	fake := fakellm.New()
	ts := httptest.NewServer(fake.Handler())
	c := New(cfg(ts.URL), "")
	ctx := context.Background()

	fake.SetAvailable(false) // a model that is loading answers 503
	if _, err := c.Complete(ctx, req()); !Unavailable(err) {
		t.Errorf("503: %v", err)
	}
	if err := c.Ping(ctx); !Unavailable(err) {
		t.Errorf("ping during the load: %v", err)
	}
	fake.SetFault(fakellm.FaultNone)
	if err := c.Ping(ctx); err != nil {
		t.Errorf("ping: %v", err)
	}
	fake.Script(fakellm.Reply{Fault: fakellm.FaultCutMidResponse, JSON: map[string]any{"kind": "mixed"}})
	if _, err := c.Complete(ctx, req()); !Unavailable(err) {
		t.Errorf("cut in the middle of the response: %v", err)
	}
	fake.Script(fakellm.Reply{Fault: fakellm.FaultDropConnection})
	if _, err := c.Complete(ctx, req()); !Unavailable(err) {
		t.Errorf("dropped connection: %v", err)
	}
	fake.Script(fakellm.Reply{Delay: fakellm.Duration(3 * time.Second), JSON: map[string]any{"kind": "mixed"}})
	start := time.Now()
	if _, err := c.Complete(ctx, req()); !Unavailable(err) || time.Since(start) > 2*time.Second {
		t.Errorf("a request over the timeout: %v after %s", err, time.Since(start))
	}
	// Our caller giving up is not the endpoint's fault.
	cctx, cancel := context.WithCancel(ctx)
	fake.Script(fakellm.Reply{Delay: fakellm.Duration(time.Second), JSON: map[string]any{"kind": "mixed"}})
	go func() { time.Sleep(100 * time.Millisecond); cancel() }()
	if _, err := c.Complete(cctx, req()); !errors.Is(err, context.Canceled) || Unavailable(err) {
		t.Errorf("cancelled: %v", err)
	}
	// Nobody listening.
	ts.Close()
	if _, err := c.Complete(ctx, req()); !Unavailable(err) {
		t.Errorf("connection refused: %v", err)
	}
	if err := c.Ping(ctx); !Unavailable(err) {
		t.Errorf("ping, connection refused: %v", err)
	}
}

func TestRejectionsAndTruncationAreNotUnavailability(t *testing.T) {
	fake := fakellm.New(fakellm.WithAPIKey("right"))
	ts := httptest.NewServer(fake.Handler())
	defer ts.Close()
	// Wrong key: a configuration problem, not a moment to wait out.
	_, err := New(cfg(ts.URL), "wrong").Complete(context.Background(), req())
	var re *RequestError
	if !errors.As(err, &re) || re.Status != 401 || Unavailable(err) {
		t.Errorf("401: %v", err)
	}
	c := New(cfg(ts.URL), "right")
	fake.Script(fakellm.Invalid())
	res, err := c.Complete(context.Background(), req())
	if err != nil || !res.Truncated() || !strings.HasPrefix(res.Content, `{"kind"`) {
		t.Errorf("a truncated answer is an answer for the caller to judge: %+v %v", res, err)
	}
	fake.Script(fakellm.Reply{Status: 500, Fault: fakellm.FaultHTTPError})
	if _, err := c.Complete(context.Background(), req()); !Unavailable(err) {
		t.Errorf("500: %v", err)
	}
}

func TestRequestsAreSerialisedToTheConcurrency(t *testing.T) {
	fake := fakellm.New()
	ts := httptest.NewServer(fake.Handler())
	defer ts.Close()
	fake.SetLatency(150 * time.Millisecond)
	c := New(cfg(ts.URL), "")
	done := make(chan time.Duration, 2)
	start := time.Now()
	for range 2 {
		go func() {
			if _, err := c.Complete(context.Background(), req()); err != nil {
				t.Error(err)
			}
			done <- time.Since(start)
		}()
	}
	first, second := <-done, <-done
	if second < 280*time.Millisecond {
		t.Errorf("two requests ran together with a concurrency of 1: %s and %s", first, second)
	}
}
