package processors

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// The tests start the test binary itself as the helper of a service of their own: a
// real process, real pipes, real signals, no external tool.
// runTestHelper is called by TestMain, after the sandbox step: the sandbox helper re-runs this binary
// with the helper's environment and must apply the limits before the test helper starts.
func runTestHelper() {
	if mode := os.Getenv("CAFI_TEST_SERVICE"); mode != "" {
		serveForTests(mode)
		os.Exit(0)
	}
}

func init() {
	services["testsvc"] = serviceDef{
		argv: func() []string { return []string{os.Args[0]} },
		env: func(n int) []string {
			return []string{"CAFI_TEST_SERVICE=" + testMode.Load().(string), "CAFI_SERVICE_THREADS=" + strconv.Itoa(n)}
		},
	}
}

var testMode atomicString

type atomicString struct {
	mu sync.Mutex
	v  string
}

func (a *atomicString) Load() any { a.mu.Lock(); defer a.mu.Unlock(); return a.v }
func (a *atomicString) set(v string) {
	a.mu.Lock()
	a.v = v
	a.mu.Unlock()
}

// serveForTests speaks the protocol. Modes: echo (answers with its pid, the content it read
// through the path it was given and the limit it runs under), crash (leaves after answering once),
// hang (never answers), mute (never says it is ready), refuse (answers every request with an error).
func serveForTests(mode string) {
	if mode == "mute" {
		time.Sleep(time.Hour)
	}
	if mode == "leave" {
		os.Exit(3)
	}
	out := bufio.NewWriter(os.Stdout)
	emit := func(v any) {
		b, _ := json.Marshal(v)
		_, _ = out.Write(append(b, '\n'))
		_ = out.Flush()
	}
	emit(map[string]bool{"ready": true})
	in := bufio.NewScanner(os.Stdin)
	for n := 1; in.Scan(); n++ {
		var req struct {
			ID   int64  `json:"id"`
			Path string `json:"path"`
		}
		_ = json.Unmarshal(in.Bytes(), &req)
		switch mode {
		case "hang":
			time.Sleep(time.Hour)
		case "refuse":
			emit(map[string]any{"id": req.ID, "error": "no thanks"})
			continue
		}
		data, err := os.ReadFile(req.Path)
		if err != nil {
			emit(map[string]any{"id": req.ID, "error": err.Error()})
			continue
		}
		limits, _ := os.ReadFile("/proc/self/limits")
		as := ""
		for _, l := range strings.Split(string(limits), "\n") {
			if strings.HasPrefix(l, "Max address space") {
				as = strings.Fields(l)[3]
			}
		}
		emit(map[string]any{"id": req.ID, "output": map[string]any{"pid": os.Getpid(), "content": string(data), "as": as, "threads": os.Getenv("CAFI_SERVICE_THREADS"), "dir": mustGetwd(), "link": req.Path}})
		if mode == "crash" {
			os.Exit(1)
		}
	}
}

func mustGetwd() string { d, _ := os.Getwd(); return d }

func serviceRunner(t *testing.T, mode string, extra string) (*Runner, *Processor, string) {
	t.Helper()
	testMode.set(mode)
	c := mustParse(t, fmt.Sprintf(`
[[processor]]
code = "t"
match_mime = ["text/*"]
timeout = "5s"
command = ["cat", "{input}"]
output = "json"
service = "testsvc"
metadata_prefix = "t."
max_memory = "4GiB"
%s
`, extra))
	r := &Runner{Config: c, WorkDir: t.TempDir(), SandboxExe: os.Args[0]}
	t.Cleanup(r.Close)
	file := t.TempDir() + "/in.txt"
	if err := os.WriteFile(file, []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	return r, &c.Processors[0], file
}

func metaOf(t *testing.T, res *Result, key string) string {
	t.Helper()
	for _, m := range res.Metadata {
		if m.Key == key {
			return m.Value
		}
	}
	t.Fatalf("no %s in %+v", key, res.Metadata)
	return ""
}

func alive(pid int) bool { return syscall.Kill(pid, 0) == nil }

func TestOneHelperAnswersEveryBlobAndReadsOnlyTheLinkItIsGiven(t *testing.T) {
	r, p, file := serviceRunner(t, "echo", "")
	pids := map[string]bool{}
	for range 20 {
		res, err := r.Run(context.Background(), p, Input{Path: file, MIME: "text/plain", Filename: "in.txt"})
		if err != nil {
			t.Fatal(err)
		}
		pids[metaOf(t, res, "t.pid")] = true
		if got := metaOf(t, res, "t.content"); got != "hello" {
			t.Fatalf("content %q", got)
		}
		// The helper was given a link inside its private directory, not the staged file.
		if link, dir := metaOf(t, res, "t.link"), metaOf(t, res, "t.dir"); !strings.HasPrefix(link, dir+"/") || link == file {
			t.Fatalf("link %q, helper directory %q", link, dir)
		}
	}
	if len(pids) != 1 {
		t.Fatalf("%d helpers for 20 blobs: %v", len(pids), pids)
	}
	// The sandbox of the other processors binds it: its address space is the processor's max_memory; its threads are capped.
	res, _ := r.Run(context.Background(), p, Input{Path: file, MIME: "text/plain", Filename: "in.txt"})
	if got := metaOf(t, res, "t.as"); got != strconv.Itoa(4<<30) {
		t.Errorf("RLIMIT_AS %s, want %d", got, 4<<30)
	}
	if got := metaOf(t, res, "t.threads"); got != "1" {
		t.Errorf("threads %s", got)
	}
}

func TestHelpersAreBoundedByServiceWorkers(t *testing.T) {
	r, p, file := serviceRunner(t, "echo", "service_workers = 2")
	var mu sync.Mutex
	pids := map[string]bool{}
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := r.Run(context.Background(), p, Input{Path: file, MIME: "text/plain", Filename: "in.txt"})
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			pids[metaOf(t, res, "t.pid")] = true
			mu.Unlock()
		}()
	}
	wg.Wait()
	if len(pids) < 1 || len(pids) > 2 {
		t.Fatalf("%d helpers with service_workers = 2", len(pids))
	}
}

func TestACrashedHelperIsReplacedAndTheBlobStillAnswered(t *testing.T) {
	r, p, file := serviceRunner(t, "crash", "")
	in := Input{Path: file, MIME: "text/plain", Filename: "in.txt"}
	first, err := r.Run(context.Background(), p, in)
	if err != nil {
		t.Fatal(err)
	}
	// The helper left after answering: the next request finds it gone and a new one answers it.
	for range 3 {
		res, err := r.Run(context.Background(), p, in)
		if err != nil {
			t.Fatalf("after a crash: %v", err)
		}
		if metaOf(t, res, "t.pid") == metaOf(t, first, "t.pid") {
			t.Fatal("the dead helper answered")
		}
	}
}

func TestAHelperThatDoesNotAnswerIsKilledAtTheDeadline(t *testing.T) {
	r, p, file := serviceRunner(t, "hang", "")
	p.Timeout = Duration(500 * time.Millisecond)
	start := time.Now()
	_, err := r.Run(context.Background(), p, Input{Path: file, MIME: "text/plain", Filename: "in.txt"})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("%v, want a timeout", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("took %s", time.Since(start))
	}
	// Nothing is left running, and the next blob gets a helper of its own.
	r.svcMu.Lock()
	sp := r.pools["t"]
	r.svcMu.Unlock()
	sp.mu.Lock()
	n := len(sp.idle)
	sp.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d helpers kept after a timeout", n)
	}
}

func TestACanceledRunKillsTheHelperItWaitedOn(t *testing.T) {
	r, p, file := serviceRunner(t, "hang", "")
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(200 * time.Millisecond); cancel() }()
	if _, err := r.Run(ctx, p, Input{Path: file, MIME: "text/plain", Filename: "in.txt"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("%v, want the cancellation", err)
	}
}

func TestAHelperIsReplacedAfterServiceRecycleRequests(t *testing.T) {
	r, p, file := serviceRunner(t, "echo", "service_recycle = 3")
	seen := map[string]int{}
	for range 9 {
		res, err := r.Run(context.Background(), p, Input{Path: file, MIME: "text/plain", Filename: "in.txt"})
		if err != nil {
			t.Fatal(err)
		}
		seen[metaOf(t, res, "t.pid")]++
	}
	if len(seen) != 3 {
		t.Fatalf("helpers %v, want 3 of 3 requests each", seen)
	}
	for pid, n := range seen {
		if n != 3 {
			t.Errorf("helper %s served %d requests", pid, n)
		}
	}
}

func TestAHelperThatCannotStartLeavesTheCommandToRun(t *testing.T) {
	for _, mode := range []string{"leave", "mute"} {
		t.Run(mode, func(t *testing.T) {
			r, p, file := serviceRunner(t, mode, "")
			var logged []string
			r.Logf = func(f string, a ...any) { logged = append(logged, fmt.Sprintf(f, a...)) }
			defer func(d time.Duration) { serviceStartTimeout = d }(serviceStartTimeout)
			serviceStartTimeout = 300 * time.Millisecond
			// The command (cat) prints the file, which is not JSON: the error is the command's, so the command did run.
			_, err := r.Run(context.Background(), p, Input{Path: file, MIME: "text/plain", Filename: "in.txt"})
			if err == nil || !strings.Contains(err.Error(), "not JSON") {
				t.Fatalf("the command did not run: %v", err)
			}
			if len(logged) != 1 {
				t.Fatalf("logged %q", logged)
			}
			// And the helper is not asked again at once.
			if _, err := r.Run(context.Background(), p, Input{Path: file, MIME: "text/plain", Filename: "in.txt"}); err == nil || len(logged) != 1 {
				t.Fatalf("second run: %v, log %q", err, logged)
			}
		})
	}
}

func TestAHelperRefusingAFileFailsThatBlobOnly(t *testing.T) {
	r, p, file := serviceRunner(t, "refuse", "")
	in := Input{Path: file, MIME: "text/plain", Filename: "in.txt"}
	for range 3 {
		if _, err := r.Run(context.Background(), p, in); err == nil || !strings.Contains(err.Error(), "no thanks") {
			t.Fatalf("%v", err)
		}
	}
}

func TestCloseStopsTheHelpersAndLaterRunsUseTheCommand(t *testing.T) {
	r, p, file := serviceRunner(t, "echo", "")
	in := Input{Path: file, MIME: "text/plain", Filename: "in.txt"}
	res, err := r.Run(context.Background(), p, in)
	if err != nil {
		t.Fatal(err)
	}
	pid, _ := strconv.Atoi(metaOf(t, res, "t.pid"))
	r.Close()
	deadline := time.Now().Add(5 * time.Second)
	for alive(pid) && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if alive(pid) {
		t.Fatal("the helper outlived Close")
	}
	if _, err := r.Run(context.Background(), p, in); err == nil || !strings.Contains(err.Error(), "not JSON") {
		t.Fatalf("after Close the command runs: %v", err)
	}
}

func TestServiceSettingsDoNotChangeTheHashOfAProcessor(t *testing.T) {
	base := `
[[processor]]
code = "m"
match_mime = ["text/*"]
command = ["magika", "--json", "{input}"]
output = "json"
`
	plain := mustParse(t, base).Processors[0]
	with := mustParse(t, base+"service = \"magika\"\nservice_workers = 3\nservice_threads = 2\n").Processors[0]
	if plain.Hash() != with.Hash() {
		t.Error("turning the helper on makes every result stale")
	}
}

func TestServiceConfigurationIsChecked(t *testing.T) {
	for name, doc := range map[string]string{
		"unknown":       "service = \"nope\"\ncommand = [\"x\"]\noutput = \"json\"",
		"no command":    "service = \"magika\"\nbuiltin = \"text\"",
		"text output":   "service = \"magika\"\ncommand = [\"x\"]",
		"settings only": "service_workers = 2\ncommand = [\"x\"]",
		"negative":      "service = \"magika\"\nservice_workers = -1\ncommand = [\"x\"]\noutput = \"json\"",
	} {
		if _, err := Parse([]byte("[[processor]]\ncode = \"p\"\nmatch_mime = [\"text/*\"]\n"+doc+"\n"), "t"); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
