// Package pdfeval is the generic part of the I8 evaluation (plan §6): does the
// classifier's decision change with the way a PDF is turned into text, and at what
// cost? For a seeded random sample of PDF blobs it produces one extract per method
// (pdftotext on two pages, pdf2md, Docling...), classifies each PDF with each
// extract using the file classifier of C7, and reports only aggregates: pairwise
// agreement, extraction time and failures. Nothing that identifies a file or quotes
// a document ever leaves this package: the people who run it on a real archive see
// rates and durations, not content.
package pdfeval

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/aiconfig"
	"github.com/VincentChalnot/cafi/internal/processors"
)

// Failure kinds of an extraction, as counted in the report.
const (
	FailTimeout = "timeout"
	FailTool    = "tool_error" // the tool or the service answered with an error
	FailOutput  = "output_limit"
	FailOther   = "other"
)

// FailureKind classifies an extraction error for the report (never its message:
// a tool's stderr can quote the document).
func FailureKind(err error) string {
	switch {
	case errors.Is(err, processors.ErrTimeout), errors.Is(err, context.DeadlineExceeded):
		return FailTimeout
	case errors.Is(err, processors.ErrOutputLimit):
		return FailOutput
	case err != nil:
		var ee *exec.ExitError
		if errors.As(err, &ee) || errors.Is(err, errServiceStatus) {
			return FailTool
		}
	}
	return FailOther
}

var errServiceStatus = errors.New("the service answered with an error")

// Extractor turns a PDF into text.
type Extractor interface {
	Name() string
	// Available says whether the method can run here ("" if so, otherwise the
	// reason, which must not contain anything about the data).
	Available(ctx context.Context) string
	// Extract returns the text of the PDF at path.
	Extract(ctx context.Context, path string) (string, error)
}

// Methods builds the extractors of the configuration. The command methods run in
// the processors' sandbox, like the indexer's.
func Methods(cfg aiconfig.PDFEval, runner *processors.Runner, client *http.Client) []Extractor {
	if client == nil {
		client = &http.Client{}
	}
	var out []Extractor
	for _, m := range cfg.Methods {
		switch {
		case len(m.Command) > 0:
			out = append(out, &commandMethod{m: m, runner: runner})
		case m.URL != "":
			out = append(out, &httpMethod{m: m, client: client})
		default:
			out = append(out, notConfigured{name: m.Name})
		}
	}
	return out
}

type notConfigured struct{ name string }

func (n notConfigured) Name() string                     { return n.name }
func (n notConfigured) Available(context.Context) string { return "not configured" }
func (notConfigured) Extract(context.Context, string) (string, error) {
	return "", errors.New("not configured")
}

// commandMethod runs an argv through the processors runner.
type commandMethod struct {
	m      aiconfig.EvalMethod
	runner *processors.Runner
}

func (c *commandMethod) Name() string { return c.m.Name }

func (c *commandMethod) processor() *processors.Processor {
	return &processors.Processor{
		Code: c.m.Name, Command: c.m.Command, Timeout: c.m.Timeout, Output: processors.OutputText,
		BlockMode: processors.BlockWhole, BlockKind: "text", Priority: 50,
	}
}

func (c *commandMethod) Available(context.Context) string {
	if _, err := exec.LookPath(c.m.Command[0]); err != nil {
		return "tool not installed"
	}
	return ""
}

func (c *commandMethod) Extract(ctx context.Context, path string) (string, error) {
	res, err := c.runner.Run(ctx, c.processor(), processors.Input{Path: path, MIME: "application/pdf", Filename: filepath.Base(path)})
	if err != nil {
		return "", err
	}
	var b strings.Builder
	for _, blk := range res.Blocks {
		b.WriteString(blk.Text)
		b.WriteString("\n")
	}
	return b.String(), nil
}

// httpMethod posts the PDF to a conversion service (Docling-serve) and reads the
// text out of its JSON answer.
type httpMethod struct {
	m      aiconfig.EvalMethod
	client *http.Client
}

func (h *httpMethod) Name() string { return h.m.Name }

func (h *httpMethod) Available(ctx context.Context) string {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.m.URL+h.m.Health, nil)
	if err != nil {
		return "invalid url"
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return "service not reachable"
	}
	_ = resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Sprintf("service not ready (HTTP %d)", resp.StatusCode)
	}
	return ""
}

func (h *httpMethod) Extract(ctx context.Context, path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	part, err := mw.CreateFormFile(h.m.Field, "document.pdf")
	if err != nil {
		return "", err
	}
	if _, err := io.Copy(part, f); err != nil {
		return "", err
	}
	for k, v := range h.m.Form {
		if err := mw.WriteField(k, v); err != nil {
			return "", err
		}
	}
	if err := mw.Close(); err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(h.m.Timeout))
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.m.URL+h.m.Path, &body)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := h.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode/100 != 2 {
		return "", fmt.Errorf("%w (HTTP %d)", errServiceStatus, resp.StatusCode)
	}
	var doc any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", fmt.Errorf("%w: not JSON", errServiceStatus)
	}
	for _, key := range strings.Split(h.m.Result, ".") {
		m, ok := doc.(map[string]any)
		if !ok {
			return "", fmt.Errorf("%w: no %s in the answer", errServiceStatus, h.m.Result)
		}
		doc = m[key]
	}
	text, ok := doc.(string)
	if !ok {
		return "", fmt.Errorf("%w: no %s in the answer", errServiceStatus, h.m.Result)
	}
	return text, nil
}
