package processors

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Input is the file a processor reads: a path to the original (local source)
// or to the staged copy (remote), opened read-only by the processor.
type Input struct {
	Path     string
	MIME     string
	Blake3   string
	Size     int64
	Filename string
}

// Result is what a processor produced.
type Result struct {
	Blocks   []Block
	Metadata []Meta
	// Raw is the bytes of the output file of RunFile.
	Raw      []byte
	Duration time.Duration
	// Stderr is the tail of the standard error, for the error record.
	Stderr string
}

// Failure kinds, for the error record and for the retry decision.
var (
	ErrTimeout     = errors.New("timed out")
	ErrOutputLimit = errors.New("output limit exceeded")
	ErrToolMissing = errors.New("executable not found")
	ErrNoOutput    = errors.New("no output")
)

// Runner runs processors in a sandbox.
type Runner struct {
	Config *Config
	// WorkDir is where each run gets a private directory (default: os.TempDir()).
	WorkDir string
	// SandboxExe is the executable that applies the resource limits before
	// exec'ing the command (this very binary, see RunSandboxChild). Empty runs
	// the command directly, without rlimits.
	SandboxExe string
	// Logf, when set, is told what the runner decides on its own (a service that could not start).
	Logf func(format string, args ...any)

	svcMu     sync.Mutex
	pools     map[string]*servicePool
	svcClosed bool
}

// Run runs one processor on one input.
func (r *Runner) Run(ctx context.Context, p *Processor, in Input) (*Result, error) {
	start := time.Now()
	var res *Result
	var err error
	handled := false
	if p.Service != "" {
		res, err, handled = r.runService(ctx, p, in)
	}
	switch {
	case handled:
	case p.Builtin != "":
		res, err = r.runBuiltin(p, in)
	default:
		res, err = r.runCommand(ctx, p, in)
	}
	if res != nil {
		res.Duration = time.Since(start)
	}
	return res, err
}

func (r *Runner) runBuiltin(p *Processor, in Input) (*Result, error) {
	text, err := runBuiltin(p, in)
	if err != nil {
		return nil, err
	}
	return &Result{Blocks: SplitBlocks(cleanText([]byte(text)), p.BlockMode, p.BlockKind)}, nil
}

func (r *Runner) expand(p *Processor, in Input, outDir string) []string {
	rep := strings.NewReplacer("{input}", in.Path, "{output_dir}", outDir, "{mime}", mimeBase(in.MIME),
		"{blake3}", in.Blake3, "{size}", strconv.FormatInt(in.Size, 10))
	argv := make([]string, len(p.Command))
	for i, a := range p.Command {
		argv[i] = rep.Replace(a)
	}
	return argv
}

// RunFile runs the command of p on an input and returns the bytes of one file it wrote in {output_dir}
// (or its standard output when outFile is empty): what a tool that makes an image or prints a number
// gives, under the same sandbox, limits and watchdog as an extraction.
func (r *Runner) RunFile(ctx context.Context, p *Processor, in Input, outFile string) ([]byte, error) {
	res, err := r.sandboxed(ctx, p, in, func(stdout []byte, outDir, stderr string) (*Result, error) {
		if outFile == "" {
			return &Result{Stderr: stderr, Raw: stdout}, nil
		}
		b, err := os.ReadFile(filepath.Join(outDir, outFile))
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return &Result{Stderr: stderr}, fmt.Errorf("%s did not write %s: %w", p.Command[0], outFile, ErrNoOutput)
			}
			return nil, err
		}
		return &Result{Stderr: stderr, Raw: b}, nil
	})
	if err != nil {
		return nil, err
	}
	return res.Raw, nil
}

func (r *Runner) runCommand(ctx context.Context, p *Processor, in Input) (*Result, error) {
	return r.sandboxed(ctx, p, in, func(stdout []byte, outDir, stderr string) (*Result, error) {
		return r.collect(p, stdout, outDir, stderr)
	})
}

// sandboxed runs the command of p in a private directory under the resource limits, then lets collect read
// what it produced before the directory is removed.
func (r *Runner) sandboxed(ctx context.Context, p *Processor, in Input, collect func(stdout []byte, outDir, stderr string) (*Result, error)) (*Result, error) {
	if _, err := exec.LookPath(p.Command[0]); err != nil {
		return nil, fmt.Errorf("%w: %s", ErrToolMissing, p.Command[0])
	}
	work, err := os.MkdirTemp(r.WorkDir, "run-")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(work) }()
	outDir := filepath.Join(work, "out")
	if err := os.Mkdir(outDir, 0o700); err != nil {
		return nil, err
	}
	// Tools decide what a file is from its extension (pdf2md, exiftool...), and
	// staged files are named by hash: the processor gets a link, inside its
	// private directory, with a name that says what the file is.
	link := filepath.Join(work, "input"+inputExt(in))
	if err := os.Symlink(in.Path, link); err != nil {
		return nil, err
	}
	in.Path = link
	argv := r.expand(p, in, outDir)

	ctx, cancel := context.WithTimeout(ctx, time.Duration(p.Timeout))
	defer cancel()

	sb := r.Config.Sandbox
	mem := sb.MaxMemory
	if p.MaxMemory > 0 {
		mem = p.MaxMemory
	}
	exe, args := argv[0], argv[1:]
	if r.SandboxExe != "" {
		cpu := int64(time.Duration(p.Timeout).Seconds()) + 5
		args = append([]string{"__sandbox", "--as=" + strconv.FormatInt(int64(mem), 10), "--cpu=" + strconv.FormatInt(cpu, 10),
			"--fsize=" + strconv.FormatInt(int64(sb.MaxFileSize), 10), "--nofile=1024", "--", exe}, args...)
		exe = r.SandboxExe
	}
	cmd := exec.Command(exe, args...)
	cmd.Dir = work
	cmd.Env = childEnv(work)
	setProcessGroup(cmd)

	var stdoutOver atomic.Bool
	stdout := &capped{max: int64(sb.MaxStdout), over: &stdoutOver}
	stderr := &tail{max: 4096}
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmd.WaitDelay = 2 * time.Second

	// Pdeathsig fires when the *thread* that started the child exits: keep this
	// goroutine on its thread until the child is gone.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("starting %s: %w", argv[0], err)
	}
	var killed atomic.Pointer[error]
	kill := func(why error) {
		killed.CompareAndSwap(nil, &why)
		killGroup(cmd)
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { // watchdog: deadline, runaway stdout, runaway output directory
		defer wg.Done()
		tick := time.NewTicker(200 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					kill(fmt.Errorf("%w after %s", ErrTimeout, time.Duration(p.Timeout)))
				} else {
					kill(ctx.Err())
				}
				return
			case <-tick.C:
				if stdoutOver.Load() {
					kill(fmt.Errorf("%w: more than %d bytes on stdout", ErrOutputLimit, sb.MaxStdout))
					return
				}
				if dirSize(outDir) > int64(sb.MaxOutputDir) {
					kill(fmt.Errorf("%w: output directory above %d bytes", ErrOutputLimit, sb.MaxOutputDir))
					return
				}
			}
		}
	}()
	waitErr := cmd.Wait()
	close(done)
	wg.Wait()
	// Whatever the processor left behind in its process group goes too.
	killGroup(cmd)

	if why := killed.Load(); why != nil {
		return &Result{Stderr: stderr.String()}, *why
	}
	if stdoutOver.Load() {
		return &Result{Stderr: stderr.String()}, fmt.Errorf("%w: more than %d bytes on stdout", ErrOutputLimit, sb.MaxStdout)
	}
	var exitErr *exec.ExitError
	if errors.As(waitErr, &exitErr) && slices.Contains(p.SkipExitCodes, exitErr.ExitCode()) {
		return &Result{Stderr: stderr.String()}, fmt.Errorf("%w: %s exited with status %d", ErrNotApplicable, argv[0], exitErr.ExitCode())
	}
	if waitErr != nil {
		return &Result{Stderr: stderr.String()}, fmt.Errorf("%s: %w: %s", argv[0], waitErr, strings.TrimSpace(stderr.String()))
	}
	return collect(stdout.Bytes(), outDir, stderr.String())
}

func (r *Runner) collect(p *Processor, stdout []byte, outDir, stderr string) (*Result, error) {
	out := stdout
	if p.TextFile != "" {
		b, err := os.ReadFile(filepath.Join(outDir, p.TextFile))
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return &Result{Stderr: stderr}, fmt.Errorf("%s did not write %s: %w", p.Command[0], p.TextFile, ErrNoOutput)
			}
			return nil, err
		}
		out = b
	}
	res := &Result{Stderr: stderr}
	switch p.Output {
	case OutputJSON:
		meta, err := ParseMetadata(out, p.JSONPointer, p.MetadataPrefix)
		if err != nil {
			return res, err
		}
		res.Metadata = meta
	default:
		res.Blocks = SplitBlocks(cleanText(out), p.BlockMode, p.BlockKind)
	}
	return res, nil
}

// mimeExt is the extension given to {input} for the types whose tools look at
// it: the MIME type wins over the file name (a PDF saved as notes.txt is a PDF).
var mimeExt = map[string]string{
	"application/pdf": ".pdf", "image/jpeg": ".jpg", "image/png": ".png", "image/gif": ".gif",
	"image/tiff": ".tif", "image/webp": ".webp", "image/bmp": ".bmp",
	"audio/mpeg": ".mp3", "audio/wave": ".wav", "audio/ogg": ".ogg", "audio/aiff": ".aiff",
	"video/mp4": ".mp4", "video/webm": ".webm", "video/mpeg": ".mpg",
}

var safeExt = regexp.MustCompile(`^\.[a-z0-9]{1,8}$`)

func inputExt(in Input) string {
	if e, ok := mimeExt[mimeBase(in.MIME)]; ok {
		return e
	}
	if e := strings.ToLower(filepath.Ext(in.Filename)); safeExt.MatchString(e) {
		return e
	}
	return ""
}

func childEnv(home string) []string {
	env := []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "TMPDIR=" + home, "LANG=C.UTF-8", "LC_ALL=C.UTF-8"}
	for _, k := range []string{"TESSDATA_PREFIX", "LD_LIBRARY_PATH", "OMP_THREAD_LIMIT"} {
		if v, ok := os.LookupEnv(k); ok {
			env = append(env, k+"="+v)
		}
	}
	return env
}

func dirSize(dir string) int64 {
	var n int64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if info, err := d.Info(); err == nil {
				n += info.Size()
			}
		}
		return nil
	})
	return n
}

// capped collects up to max bytes and flags the excess instead of growing.
type capped struct {
	mu   sync.Mutex
	buf  bytes.Buffer
	max  int64
	over *atomic.Bool
}

func (c *capped) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if room := c.max - int64(c.buf.Len()); int64(len(p)) > room {
		c.over.Store(true)
		if room > 0 {
			c.buf.Write(p[:room])
		}
		return len(p), nil
	}
	c.buf.Write(p)
	return len(p), nil
}

func (c *capped) Bytes() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Bytes()
}

// tail keeps the last max bytes written.
type tail struct {
	mu  sync.Mutex
	buf []byte
	max int
}

func (t *tail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if len(t.buf) > t.max {
		t.buf = t.buf[len(t.buf)-t.max:]
	}
	return len(p), nil
}

func (t *tail) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return strings.ToValidUTF8(string(t.buf), "")
}
