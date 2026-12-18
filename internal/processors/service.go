package processors

import (
	"bufio"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// A service is a long-lived helper that answers for a processor whose command pays a
// start-up cost far above the work it does (magika loads a neural network to look at the
// first and last kilobyte of a file). The processor keeps its command, which defines what the
// output is and is what runs when no helper can; the service gives the same document without
// starting a process per blob.
//
// Protocol, one JSON document per line: the server writes {"id":N,"path":P}, the helper
// answers {"id":N,"output":D} (D is what the command prints on stdout) or {"id":N,"error":E},
// after a first line {"ready":true}. A helper serves one request at a time; the server runs
// service_workers of them at most.
//
// A helper runs under the sandbox of the other processors (own process group, resource limits,
// private directory, minimal environment, killed with the server) and is given the path of a
// link, in its private directory, to the one file to read.

//go:embed service_magika.py
var magikaHelper string

type serviceDef struct {
	// argv starts one helper.
	argv func() []string
	// env caps the threads of the libraries the helper uses.
	env func(threads int) []string
}

var services = map[string]serviceDef{
	"magika": {
		argv: func() []string { return []string{"python3", "-I", "-c", magikaHelper} },
		env: func(n int) []string {
			t := strconv.Itoa(n)
			return []string{"CAFI_SERVICE_THREADS=" + t, "OMP_NUM_THREADS=" + t, "OPENBLAS_NUM_THREADS=" + t, "MKL_NUM_THREADS=" + t,
				"PYTHONDONTWRITEBYTECODE=1"}
		},
	},
}

// ServiceNames lists the services a processor may name.
func ServiceNames() []string {
	var out []string
	for n := range services {
		out = append(out, n)
	}
	return out
}

// serviceStartTimeout is how long a helper has to say it is ready (it loads a model).
var serviceStartTimeout = 60 * time.Second

const (
	serviceStopGrace = 2 * time.Second
	// A helper that cannot start (no interpreter, library missing) is not asked again for this long:
	// the command runs meanwhile.
	serviceRetryAfter = 5 * time.Minute
	// serviceMaxLine bounds one answer.
	serviceMaxLine = 16 << 20
)

// servicePool is the helpers of one processor.
type servicePool struct {
	r   *Runner
	p   *Processor
	def serviceDef

	slots chan struct{} // one token per helper that may be running
	seq   atomic.Int64

	mu       sync.Mutex
	idle     []*helper
	closed   bool
	downTill time.Time
}

func (r *Runner) servicePool(p *Processor) *servicePool {
	def, ok := services[p.Service]
	if !ok {
		return nil
	}
	r.svcMu.Lock()
	defer r.svcMu.Unlock()
	if r.pools == nil {
		r.pools = map[string]*servicePool{}
	}
	sp := r.pools[p.Code]
	if sp == nil {
		sp = &servicePool{r: r, p: p, def: def, slots: make(chan struct{}, max(1, p.ServiceWorkers))}
		r.pools[p.Code] = sp
	}
	return sp
}

// Close stops the helpers: they are asked to leave (their input ends) and killed if they do not.
// A processor run after Close uses its command.
func (r *Runner) Close() {
	r.svcMu.Lock()
	pools := r.pools
	r.pools = nil
	r.svcClosed = true
	r.svcMu.Unlock()
	for _, sp := range pools {
		sp.close()
	}
}

func (sp *servicePool) close() {
	sp.mu.Lock()
	sp.closed = true
	idle := sp.idle
	sp.idle = nil
	sp.mu.Unlock()
	var wg sync.WaitGroup
	for _, h := range idle {
		wg.Add(1)
		go func() { defer wg.Done(); h.stop() }()
	}
	wg.Wait()
}

func (sp *servicePool) unavailable() bool {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.closed || time.Now().Before(sp.downTill)
}

// runService answers a run from a helper. handled is false when none can: the caller runs the command.
func (r *Runner) runService(ctx context.Context, p *Processor, in Input) (res *Result, err error, handled bool) {
	r.svcMu.Lock()
	closed := r.svcClosed
	r.svcMu.Unlock()
	if closed {
		return nil, nil, false
	}
	sp := r.servicePool(p)
	if sp == nil || sp.unavailable() {
		return nil, nil, false
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(p.Timeout))
	defer cancel()
	select {
	case sp.slots <- struct{}{}:
		defer func() { <-sp.slots }()
	case <-ctx.Done():
		return nil, ctxError(ctx, p), true
	}
	// A helper that dies on the first request it is given was not worth keeping (it may have been
	// leaving: recycled, or out of memory): one more try with a new one.
	for attempt := 0; ; attempt++ {
		h, err := sp.take()
		if err != nil {
			sp.fail(err)
			return nil, nil, false
		}
		out, stderr, err := h.call(ctx, p, in)
		healthy := err == nil || errors.Is(err, errServiceAnswer)
		sp.put(h, healthy)
		switch {
		case err == nil:
			res, err := r.collect(p, out, "", "")
			return res, err, true
		case errors.Is(err, errServiceAnswer):
			return &Result{Stderr: stderr}, fmt.Errorf("%s: %w", p.Code, err), true
		case errors.Is(err, ErrTimeout), ctx.Err() != nil:
			return &Result{Stderr: stderr}, ctxError(ctx, p), true
		case attempt == 0 && h.served > 0:
			continue
		}
		return &Result{Stderr: stderr}, fmt.Errorf("%s: %w: %s", p.Code, err, stderr), true
	}
}

func ctxError(ctx context.Context, p *Processor) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("%w after %s", ErrTimeout, time.Duration(p.Timeout))
	}
	return ctx.Err()
}

// errServiceAnswer is a helper telling that it could not handle this file (it is fine).
var errServiceAnswer = errors.New("the helper refused the file")

func (sp *servicePool) fail(err error) {
	sp.mu.Lock()
	first := time.Now().After(sp.downTill)
	sp.downTill = time.Now().Add(serviceRetryAfter)
	sp.mu.Unlock()
	if first && sp.r.Logf != nil {
		sp.r.Logf("processor %s: no %s helper (%v): its command runs for every file, and the helper is tried again in %s", sp.p.Code, sp.p.Service, err, serviceRetryAfter)
	}
}

func (sp *servicePool) take() (*helper, error) {
	sp.mu.Lock()
	if n := len(sp.idle); n > 0 {
		h := sp.idle[n-1]
		sp.idle = sp.idle[:n-1]
		sp.mu.Unlock()
		return h, nil
	}
	closed := sp.closed
	sp.mu.Unlock()
	if closed {
		return nil, errors.New("closed")
	}
	return sp.start()
}

func (sp *servicePool) put(h *helper, healthy bool) {
	recycle := sp.p.ServiceRecycle
	if healthy && (recycle > 0 && h.served >= recycle || sp.p.ServiceMaxRSS > 0 && procRSS(h.pid()) > int64(sp.p.ServiceMaxRSS)) {
		healthy = false
	}
	if healthy {
		sp.mu.Lock()
		if !sp.closed {
			sp.idle = append(sp.idle, h)
			sp.mu.Unlock()
			return
		}
		sp.mu.Unlock()
	}
	go h.stop()
}

// helper is one running process.
type helper struct {
	sp     *servicePool
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	lines  chan []byte
	dead   chan struct{} // closed when the process has been waited for
	dir    string
	stderr *tail
	served int
}

func (h *helper) pid() int {
	if h.cmd == nil || h.cmd.Process == nil {
		return 0
	}
	return h.cmd.Process.Pid
}

func (sp *servicePool) start() (*helper, error) {
	r, p := sp.r, sp.p
	argv := sp.def.argv()
	if _, err := exec.LookPath(argv[0]); err != nil {
		return nil, fmt.Errorf("%w: %s", ErrToolMissing, argv[0])
	}
	dir, err := os.MkdirTemp(r.WorkDir, "svc-")
	if err != nil {
		return nil, err
	}
	sb := r.Config.Sandbox
	mem := sb.MaxMemory
	if p.MaxMemory > 0 {
		mem = p.MaxMemory
	}
	exe, args := argv[0], argv[1:]
	if r.SandboxExe != "" {
		// No cpu limit: it counts the life of the process, not a run.
		args = append([]string{"__sandbox", "--as=" + strconv.FormatInt(int64(mem), 10),
			"--fsize=" + strconv.FormatInt(int64(sb.MaxFileSize), 10), "--nofile=1024", "--", exe}, args...)
		exe = r.SandboxExe
	}
	cmd := exec.Command(exe, args...)
	cmd.Dir = dir
	cmd.Env = append(childEnv(dir), sp.def.env(max(1, p.ServiceThreads))...)
	setProcessGroup(cmd)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	h := &helper{sp: sp, cmd: cmd, stdin: stdin, lines: make(chan []byte), dead: make(chan struct{}), dir: dir, stderr: &tail{max: 4096}}
	cmd.Stderr = h.stderr
	cmd.WaitDelay = serviceStopGrace

	// Pdeathsig fires when the thread that started the child exits: a goroutine keeps its thread for as long as the helper lives.
	started := make(chan error, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		if err := cmd.Start(); err != nil {
			started <- err
			close(h.dead)
			return
		}
		started <- nil
		_ = cmd.Wait()
		close(h.dead)
	}()
	if err := <-started; err != nil {
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("starting %s: %w", argv[0], err)
	}
	go h.read(bufio.NewReaderSize(stdout, 64<<10))

	select {
	case line, ok := <-h.lines:
		var hello struct {
			Ready bool `json:"ready"`
		}
		if !ok || json.Unmarshal(line, &hello) != nil || !hello.Ready {
			h.kill()
			return nil, fmt.Errorf("the helper did not say it was ready: %s", strings.TrimSpace(h.stderr.String()))
		}
	case <-h.dead:
		h.kill()
		return nil, fmt.Errorf("the helper left: %s", strings.TrimSpace(h.stderr.String()))
	case <-time.After(serviceStartTimeout):
		h.kill()
		return nil, fmt.Errorf("the helper was not ready after %s", serviceStartTimeout)
	}
	return h, nil
}

// read sends the lines of the helper's output; it ends with the process.
func (h *helper) read(rd *bufio.Reader) {
	defer close(h.lines)
	for {
		line, err := rd.ReadBytes('\n')
		if len(line) > serviceMaxLine {
			return
		}
		if len(line) > 0 {
			select {
			case h.lines <- line:
			case <-h.dead:
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// call asks the helper for the document of one file.
func (h *helper) call(ctx context.Context, p *Processor, in Input) (out []byte, stderr string, err error) {
	id := h.sp.seq.Add(1)
	link := filepath.Join(h.dir, fmt.Sprintf("in-%d%s", id, inputExt(in)))
	if err := os.Symlink(in.Path, link); err != nil {
		return nil, "", err
	}
	defer func() { _ = os.Remove(link) }()
	req, _ := json.Marshal(struct {
		ID   int64  `json:"id"`
		Path string `json:"path"`
	}{id, link})
	if _, err := h.stdin.Write(append(req, '\n')); err != nil {
		return nil, h.stderr.String(), fmt.Errorf("the helper is gone: %w", err)
	}
	select {
	case line, ok := <-h.lines:
		if !ok {
			<-h.dead
			return nil, h.stderr.String(), errors.New("the helper left while answering")
		}
		var ans struct {
			ID     int64           `json:"id"`
			Output json.RawMessage `json:"output"`
			Error  string          `json:"error"`
		}
		if err := json.Unmarshal(line, &ans); err != nil || ans.ID != id {
			h.kill()
			return nil, h.stderr.String(), fmt.Errorf("unreadable answer from the helper (%d bytes)", len(line))
		}
		h.served++
		if ans.Error != "" {
			return nil, h.stderr.String(), fmt.Errorf("%w: %s", errServiceAnswer, ans.Error)
		}
		return ans.Output, "", nil
	case <-h.dead:
		return nil, h.stderr.String(), errors.New("the helper left while answering")
	case <-ctx.Done():
		h.kill()
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, h.stderr.String(), ErrTimeout
		}
		return nil, h.stderr.String(), ctx.Err()
	}
}

// kill ends the helper and whatever it started, now.
func (h *helper) kill() {
	killGroup(h.cmd)
	<-h.dead
	_ = os.RemoveAll(h.dir)
}

// stop asks the helper to leave (its input ends), then kills it.
func (h *helper) stop() {
	_ = h.stdin.Close()
	select {
	case <-h.dead:
	case <-time.After(serviceStopGrace):
	}
	h.kill()
}
