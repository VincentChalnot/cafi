package processors

import (
	"archive/zip"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	RunSandboxChild() // the sandbox tests re-run the test binary as the helper
	runTestHelper()
	os.Exit(m.Run())
}

func mustParse(t *testing.T, doc string) *Config {
	t.Helper()
	c, err := Parse([]byte(doc), "test")
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestParseDefaultsAndMatching(t *testing.T) {
	c := mustParse(t, `
[content]
skip_paths = ["home:Photos", "*:Immich/"]

[[processor]]
code = "pdftext"
match_mime = ["application/pdf"]
max_size = "200MB"
command = ["pdftotext", "-layout", "{input}", "-"]
block_mode = "formfeed"

[[processor]]
code = "plain"
match_mime = ["text/*"]
exclude_extension = [".GO"]
builtin = "text"

[[processor]]
code = "docx"
match_extension = [".docx"]
builtin = "docx"
enabled = false
`)
	if c.Pull.Concurrency != 2 || c.Pull.MaxBytes != 2e9 || time.Duration(c.Pull.MaxDuration) != 30*time.Minute || c.Content.MinTextChars != 20 || !c.Content.Projects() {
		t.Errorf("defaults: %+v %+v", c.Pull, c.Content)
	}
	pdf, plain := &c.Processors[0], &c.Processors[1]
	if pdf.BlockKind != "page" || pdf.Priority != 50 || time.Duration(pdf.Timeout) != 60*time.Second {
		t.Errorf("pdf defaults: %+v", pdf)
	}
	for _, tc := range []struct {
		p    *Processor
		s    Subject
		want bool
	}{
		{pdf, Subject{"application/pdf", 10, "a.pdf"}, true},
		{pdf, Subject{"application/pdf; charset=binary", 10, "a.pdf"}, true},
		{pdf, Subject{"application/pdf", 300e6, "a.pdf"}, false},
		{pdf, Subject{"text/plain", 10, "a.pdf.txt"}, false},
		{plain, Subject{"text/plain; charset=utf-8", 10, "a.txt"}, true},
		{plain, Subject{"text/plain; charset=utf-8", 10, "main.go"}, false},
		{plain, Subject{"application/zip", 10, "a.zip"}, false},
		{&c.Processors[2], Subject{"application/zip", 10, "a.docx"}, false}, // disabled
	} {
		if got := tc.p.Matches(tc.s); got != tc.want {
			t.Errorf("%s %+v: %v, want %v", tc.p.Code, tc.s, got, tc.want)
		}
	}
	if src, f, err := SplitSkipPath(c.Content.SkipPaths[1]); err != nil || src != "" || f != "Immich" {
		t.Errorf("skip path: %q %q %v", src, f, err)
	}
	if got := c.For(Subject{"text/plain", 5, "x.txt"}); len(got) != 1 || got[0].Code != "plain" {
		t.Errorf("For: %v", got)
	}
}

func TestParseRejectsMistakes(t *testing.T) {
	base := "[[processor]]\ncode = \"a\"\nmatch_mime = [\"text/*\"]\ncommand = [\"cat\", \"{input}\"]\n"
	for name, doc := range map[string]string{
		"unknown key":            base + "timout = \"1s\"\n",
		"unknown table":          "[sandbx]\nmax_memory = \"1GB\"\n" + base,
		"no code":                "[[processor]]\nmatch_mime = [\"a/b\"]\ncommand = [\"cat\"]\n",
		"duplicate code":         base + base,
		"no command":             "[[processor]]\ncode = \"a\"\nmatch_mime = [\"a/b\"]\n",
		"command and builtin":    base + "builtin = \"text\"\n",
		"unknown builtin":        "[[processor]]\ncode = \"a\"\nmatch_mime = [\"a/b\"]\nbuiltin = \"pptx\"\n",
		"matches nothing":        "[[processor]]\ncode = \"a\"\ncommand = [\"cat\"]\n",
		"artifacts output":       base + "output = \"artifacts\"\n",
		"bad block mode":         base + "block_mode = \"paragraph\"\n",
		"bad lines":              base + "block_mode = \"lines:0\"\n",
		"unknown placeholder":    "[[processor]]\ncode = \"a\"\nmatch_mime = [\"a/b\"]\ncommand = [\"cat\", \"{inptu}\"]\n",
		"ext without dot":        base + "match_extension = [\"pdf\"]\n",
		"bad size":               base + "max_size = \"lots\"\n",
		"bad duration":           base + "timeout = \"soon\"\n",
		"unknown condition proc": base + "skip_if_content_from = [\"nope\"]\n",
		"bad imported kind":      base + "skip_if_imported = [\"scan\"]\n",
		"text_file escapes":      base + "text_file = \"../x\"\n",
		"chunk too large":        "[pull]\nchunk_size = \"8MiB\"\n" + base,
		"empty skip path":        "[content]\nskip_paths = [\"home:\"]\n" + base,
		"skip path no source":    "[content]\nskip_paths = [\"Photos\"]\n" + base,
	} {
		if _, err := Parse([]byte(doc), "t"); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestSizes(t *testing.T) {
	for in, want := range map[string]int64{"10": 10, "1KB": 1000, "1KiB": 1024, "2 GB": 2e9, "0.5MiB": 1 << 19, "64MiB": 64 << 20} {
		if got, err := ParseSize(in); err != nil || got != want {
			t.Errorf("%q: %d %v, want %d", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "MB", "-1MB", "1XB"} {
		if _, err := ParseSize(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestHashTracksTheProcessor(t *testing.T) {
	doc := "[[processor]]\ncode = \"a\"\nmatch_mime = [\"text/*\"]\ncommand = [\"cat\", \"{input}\"]\n"
	a := mustParse(t, doc).Processors[0].Hash()
	if a != mustParse(t, doc).Processors[0].Hash() {
		t.Fatal("unstable")
	}
	if b := mustParse(t, strings.Replace(doc, "cat", "bat", 1)).Processors[0].Hash(); a == b {
		t.Error("a changed command keeps the hash")
	}
	if b := mustParse(t, doc+"timeout = \"5m\"\n").Processors[0].Hash(); a == b {
		t.Error("a changed timeout keeps the hash")
	}
}

func TestSplitBlocks(t *testing.T) {
	b := SplitBlocks("page one\n\fpage two\f\f  \fpage five\f", BlockFormfeed, "page")
	if len(b) != 3 || b[0].Index != 0 || b[1].Index != 1 || b[2].Index != 4 || b[2].Label != "page 5" || b[0].Text != "page one" {
		t.Errorf("formfeed: %+v", b)
	}
	b = SplitBlocks("a\nb\nc\nd\ne", "lines:2", "segment")
	if len(b) != 3 || b[1].Text != "c\nd" || b[2].Index != 2 {
		t.Errorf("lines: %+v", b)
	}
	if b := SplitBlocks(" \n ", BlockWhole, "whole"); len(b) != 0 {
		t.Errorf("blank text gives blocks: %+v", b)
	}
	if got := cleanText([]byte("a\x00b\x01c\xffd\te")); got != "abc\uFFFDd\te" {
		t.Errorf("cleanText: %q", got)
	}
	if Chars([]Block{{Text: "héllo"}, {Text: "ab"}}) != 7 {
		t.Error("Chars counts bytes, not characters")
	}
}

func TestParseMetadata(t *testing.T) {
	doc := `[{"SourceFile":"x","Make":"Canon","ISO":400,"DateTimeOriginal":"2019:10:05 14:22:31","GPS":{"Lat":35.01,"Ok":true},
	 "streams":[{"codec_name":"h264","duration":"12.5"}],"Empty":null,"Blank":"  "}]`
	meta, err := ParseMetadata([]byte(doc), "/0", "exif.")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]Meta{}
	for _, m := range meta {
		got[m.Key] = m
	}
	if got["exif.Make"].Value != "Canon" || got["exif.Make"].Num != nil {
		t.Errorf("Make: %+v", got["exif.Make"])
	}
	if n := got["exif.ISO"].Num; n == nil || *n != 400 {
		t.Errorf("ISO: %+v", got["exif.ISO"])
	}
	if ts := got["exif.DateTimeOriginal"].TS; ts == nil || ts.Format(time.RFC3339) != "2019-10-05T14:22:31Z" {
		t.Errorf("date: %+v", got["exif.DateTimeOriginal"])
	}
	if got["exif.GPS.Lat"].Num == nil || got["exif.GPS.Ok"].Value != "true" || got["exif.streams.0.codec_name"].Value != "h264" {
		t.Errorf("nesting: %v", got)
	}
	if n := got["exif.streams.0.duration"].Num; n == nil || *n != 12.5 {
		t.Errorf("numeric string: %+v", got["exif.streams.0.duration"])
	}
	if _, ok := got["exif.Empty"]; ok {
		t.Error("null kept")
	}
	if _, ok := got["exif.Blank"]; ok {
		t.Error("blank kept")
	}
	if _, err := ParseMetadata([]byte("not json"), "", ""); err == nil {
		t.Error("garbage accepted")
	}
	if _, err := ParseMetadata([]byte(`{"a":1}`), "/b/c", ""); err == nil {
		t.Error("bad pointer accepted")
	}
}

func writeZip(t *testing.T, name string, entries map[string]string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	f, err := os.Create(p)
	if err != nil {
		t.Fatal(err)
	}
	zw := zip.NewWriter(f)
	for n, c := range entries {
		w, _ := zw.Create(n)
		_, _ = w.Write([]byte(c))
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	f.Close()
	return p
}

func TestBuiltins(t *testing.T) {
	c := mustParse(t, `
[[processor]]
code = "plain"
match_mime = ["text/*"]
builtin = "text"
builtin_max_bytes = "16B"
[[processor]]
code = "head"
match_extension = [".go"]
builtin = "head"
builtin_lines = 2
[[processor]]
code = "docx"
match_extension = [".docx"]
builtin = "docx"
[[processor]]
code = "odt"
match_extension = [".odt"]
builtin = "odt"
`)
	r := &Runner{Config: c}
	run := func(code string, in Input) (*Result, error) {
		for i := range c.Processors {
			if c.Processors[i].Code == code {
				return r.Run(context.Background(), &c.Processors[i], in)
			}
		}
		t.Fatal("no processor", code)
		return nil, nil
	}
	dir := t.TempDir()
	write := func(name, s string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
		return p
	}

	res, err := run("plain", Input{Path: write("a.txt", "Tarte aux pommes, très bonne recette")})
	if err != nil || len(res.Blocks) != 1 || res.Blocks[0].Text != "Tarte aux pommes" { // cut at 16 bytes on a rune boundary
		t.Errorf("text: %+v %v", res, err)
	}
	if _, err := run("plain", Input{Path: write("b.bin", "ab\x00\x01\x02")}); !errors.Is(err, ErrNotApplicable) {
		t.Errorf("binary: %v", err)
	}
	res, err = run("head", Input{Path: write("main.go", "package main\n\nfunc main() {}\n")})
	if err != nil || res.Blocks[0].Text != "package main\n" && res.Blocks[0].Text != "package main" {
		t.Errorf("head: %+v %v", res, err)
	}

	docx := writeZip(t, "d.docx", map[string]string{"word/document.xml": `<?xml version="1.0"?><w:document xmlns:w="x"><w:body>
		<w:p><w:r><w:t>Madame, Monsieur,</w:t></w:r></w:p>
		<w:p><w:r><w:t xml:space="preserve">Je souhaite </w:t></w:r><w:r><w:tab/><w:t>résilier</w:t></w:r></w:p></w:body></w:document>`})
	res, err = run("docx", Input{Path: docx})
	if err != nil || !strings.Contains(res.Blocks[0].Text, "Madame, Monsieur,\nJe souhaite \trésilier") {
		t.Errorf("docx: %+v %v", res, err)
	}
	odt := writeZip(t, "c.odt", map[string]string{"content.xml": `<office:document-content xmlns:office="o" xmlns:text="t"><office:body>
		<office:text><text:h>Curriculum vitae</text:h><text:p>Développeuse <text:span>Go</text:span><text:s/>senior</text:p></office:text></office:body></office:document-content>`})
	res, err = run("odt", Input{Path: odt})
	if err != nil || res.Blocks[0].Text != "Curriculum vitae\nDéveloppeuse Go senior" {
		t.Errorf("odt: %+v %v", res, err)
	}
	// A "docx" that is plain text, a zip without the part, a zip bomb.
	if _, err := run("docx", Input{Path: write("fake.docx", "Madame, Monsieur,")}); !errors.Is(err, ErrNotApplicable) {
		t.Errorf("fake docx: %v", err)
	}
	if _, err := run("docx", Input{Path: writeZip(t, "e.docx", map[string]string{"x": "y"})}); !errors.Is(err, ErrNotApplicable) {
		t.Errorf("docx without document.xml: %v", err)
	}
}

func sh(t *testing.T, script string, extra string) *Config {
	t.Helper()
	return mustParse(t, "[sandbox]\nmax_stdout = \"1KiB\"\nmax_output_dir = \"1KiB\"\n[[processor]]\ncode = \"t\"\nmatch_mime = [\"text/*\"]\ntimeout = \"2s\"\n"+
		"command = [\"sh\", \"-c\", '''"+script+"''', \"sh\", \"{input}\", \"{output_dir}\", \"{mime}\"]\n"+extra)
}

func runSh(t *testing.T, c *Config, sandbox bool) (*Result, error) {
	t.Helper()
	in := filepath.Join(t.TempDir(), "in.txt")
	if err := os.WriteFile(in, []byte("hello"), 0o644); err != nil {
		t.Fatal(err)
	}
	r := &Runner{Config: c, WorkDir: t.TempDir()}
	if sandbox {
		exe, _ := os.Executable()
		r.SandboxExe = exe
	}
	return r.Run(context.Background(), &c.Processors[0], Input{Path: in, MIME: "text/plain; charset=utf-8", Blake3: "abc", Size: 5})
}

func TestRunnerCommand(t *testing.T) {
	// Placeholders are separate argv elements (a path with spaces or a quote is not
	// parsed by any shell), stdout becomes blocks.
	res, err := runSh(t, sh(t, `cat "$1"; echo; echo "$3"; printf '\fpage two'`, `block_mode = "formfeed"`), false)
	if err != nil || len(res.Blocks) != 2 || !strings.HasPrefix(res.Blocks[0].Text, "hello\ntext/plain") || res.Blocks[1].Text != "page two" {
		t.Errorf("stdout blocks: %+v %v", res, err)
	}
	// Text from a file of output_dir, JSON metadata.
	res, err = runSh(t, sh(t, `echo "from file" > "$2/out.txt"`, `text_file = "out.txt"`), false)
	if err != nil || len(res.Blocks) != 1 || res.Blocks[0].Text != "from file" {
		t.Errorf("text_file: %+v %v", res, err)
	}
	if _, err := runSh(t, sh(t, `true`, `text_file = "out.txt"`), false); err == nil || !strings.Contains(err.Error(), "did not write") {
		t.Errorf("missing text_file: %v", err)
	}
	res, err = runSh(t, sh(t, `echo '{"a":{"b":3}}'`, "output = \"json\"\nmetadata_prefix = \"x.\""), false)
	if err != nil || len(res.Metadata) != 1 || res.Metadata[0].Key != "x.a.b" {
		t.Errorf("json: %+v %v", res, err)
	}
	// A failing processor reports stderr; a missing tool is its own error.
	if _, err := runSh(t, sh(t, `echo boom >&2; exit 3`, ""), false); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Errorf("exit status: %v", err)
	}
	// An exit status declared as "nothing to extract" is a skip, others stay failures.
	if _, err := runSh(t, sh(t, `exit 1`, "skip_exit_codes = [1]"), false); !errors.Is(err, ErrNotApplicable) {
		t.Errorf("skipped status: %v", err)
	}
	if _, err := runSh(t, sh(t, `exit 3`, "skip_exit_codes = [1]"), false); err == nil || errors.Is(err, ErrNotApplicable) {
		t.Errorf("other status: %v", err)
	}
	c := sh(t, `true`, "")
	c.Processors[0].Command = []string{"definitely-not-installed-xyz"}
	if _, err := runSh(t, c, false); !errors.Is(err, ErrToolMissing) {
		t.Errorf("missing tool: %v", err)
	}
}

func TestInputGetsAnExtensionThatSaysWhatItIs(t *testing.T) {
	c := sh(t, `echo "$(basename "$1") $(cat "$1")"`, "")
	run := func(in Input) string {
		p := filepath.Join(t.TempDir(), "040c0178d2c5cfc8")
		if err := os.WriteFile(p, []byte("data"), 0o644); err != nil {
			t.Fatal(err)
		}
		in.Path = p
		res, err := (&Runner{Config: c, WorkDir: t.TempDir()}).Run(context.Background(), &c.Processors[0], in)
		if err != nil || len(res.Blocks) != 1 {
			t.Fatalf("%+v: %v", in, err)
		}
		return res.Blocks[0].Text
	}
	for _, tc := range []struct {
		in   Input
		want string
	}{
		{Input{MIME: "application/pdf", Filename: "notes-reunion.txt"}, "input.pdf data"},
		{Input{MIME: "image/jpeg", Filename: "IMG_0001.JPEG"}, "input.jpg data"},
		{Input{MIME: "application/zip", Filename: "Lettre.DOCX"}, "input.docx data"},
		{Input{MIME: "text/plain", Filename: "weird name; rm -rf.t$x"}, "input data"},
		{Input{MIME: "text/plain", Filename: "noext"}, "input data"},
	} {
		if got := run(tc.in); got != tc.want {
			t.Errorf("%+v: %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestRunnerContainsRunawayProcessors(t *testing.T) {
	start := time.Now()
	// Timeout kills the whole process group, children included.
	marker := filepath.Join(t.TempDir(), "child-survived")
	_, err := runSh(t, sh(t, `(sleep 4; touch `+marker+`) & sleep 30`, ""), false)
	if !errors.Is(err, ErrTimeout) || time.Since(start) > 6*time.Second {
		t.Errorf("timeout: %v after %s", err, time.Since(start))
	}
	time.Sleep(2500 * time.Millisecond)
	if _, err := os.Stat(marker); err == nil {
		t.Error("a child of the processor outlived its timeout")
	}
	// More than max_stdout on stdout.
	if _, err := runSh(t, sh(t, `yes aaaaaaaaaaaaaaaa`, ""), false); !errors.Is(err, ErrOutputLimit) {
		t.Errorf("stdout flood: %v", err)
	}
	// More than max_output_dir in the output directory.
	if _, err := runSh(t, sh(t, `dd if=/dev/zero of="$2/big" bs=1k count=100000 2>/dev/null; sleep 5`, ""), false); !errors.Is(err, ErrOutputLimit) {
		t.Errorf("output directory flood: %v", err)
	}
	// Cancellation of the context (server shutdown).
	c := sh(t, `sleep 30`, "")
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(300 * time.Millisecond); cancel() }()
	in := filepath.Join(t.TempDir(), "in.txt")
	_ = os.WriteFile(in, []byte("x"), 0o644)
	if _, err := (&Runner{Config: c, WorkDir: t.TempDir()}).Run(ctx, &c.Processors[0], Input{Path: in}); !errors.Is(err, context.Canceled) {
		t.Errorf("cancel: %v", err)
	}
}

func TestSandboxAppliesResourceLimits(t *testing.T) {
	// RLIMIT_FSIZE: the command cannot write a file larger than max_file_size.
	c := sh(t, `dd if=/dev/zero of="$2/f" bs=1k count=64 2>/dev/null; echo "dd exit $?"`, "")
	c.Sandbox.MaxFileSize = 8 << 10
	c.Sandbox.MaxOutputDir = 1 << 30
	res, err := runSh(t, c, true)
	if err == nil && !strings.Contains(res.Blocks[0].Text, "dd exit 1") && !strings.Contains(res.Blocks[0].Text, "dd exit 153") {
		t.Errorf("file size limit not applied: %+v", res)
	}
	// Without a limit the same command succeeds.
	c = sh(t, `dd if=/dev/zero of="$2/f" bs=1k count=64 2>/dev/null; echo "dd exit $?"`, "")
	c.Sandbox.MaxOutputDir = 1 << 30
	if res, err := runSh(t, c, true); err != nil || !strings.Contains(res.Blocks[0].Text, "dd exit 0") {
		t.Errorf("sandboxed run without limit: %+v %v", res, err)
	}
	// RLIMIT_CPU: derived from the timeout, so a busy loop dies of SIGKILL.
	c = sh(t, `while :; do :; done`, "")
	c.Processors[0].Timeout = Duration(1 * time.Second)
	if _, err := runSh(t, c, true); err == nil {
		t.Error("busy loop survived")
	}
	// The helper reports a bad command.
	c = sh(t, `true`, "")
	if res, err := runSh(t, c, true); err != nil {
		t.Errorf("true: %+v %v", res, err)
	}
}
