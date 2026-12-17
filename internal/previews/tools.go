package previews

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/VincentChalnot/cafi/internal/processors"
)

func (s *Service) tool(name string) string {
	if p, ok := s.cfg.Tools[name]; ok {
		return p
	}
	return name
}

func (s *Service) proc(timeout time.Duration, argv ...string) *processors.Processor {
	return &processors.Processor{Code: "preview", Command: argv, Timeout: processors.Duration(timeout), MaxMemory: processors.Size(2 << 30)}
}

// run executes one tool; a tool that is not installed is "unsupported", not a failure.
func (s *Service) run(ctx context.Context, p *processors.Processor, in processors.Input, outFile string) ([]byte, error) {
	if s.cfg.Runner == nil {
		return nil, &UnavailableError{Reason: "unsupported"}
	}
	if _, err := exec.LookPath(p.Command[0]); err != nil {
		return nil, &UnavailableError{Reason: "unsupported"}
	}
	data, err := s.cfg.Runner.RunFile(ctx, p, in, outFile)
	if errors.Is(err, processors.ErrToolMissing) {
		return nil, &UnavailableError{Reason: "unsupported"}
	}
	return data, err
}

// renderPDF renders the first page of a PDF with pdftoppm. An encrypted document is not rendered.
func (s *Service) renderPDF(ctx context.Context, path, b3 string, bi *blobInfo, kind Kind) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if bytes.Contains(data, []byte("/Encrypt")) {
		return nil, &UnavailableError{Reason: "unsupported"}
	}
	edge := kind.edge()
	p := s.proc(s.cfg.Timeout, s.tool("pdftoppm"), "-f", "1", "-l", "1", "-scale-to", strconv.Itoa(edge), "-jpeg", "-singlefile", "{input}", "{output_dir}/page")
	out, err := s.run(ctx, p, processors.Input{Path: path, MIME: "application/pdf", Blake3: b3, Size: bi.size, Filename: "document.pdf"}, "page.jpg")
	if err != nil {
		return nil, err
	}
	return renderImage(newReadSeeker(out), edge, s.cfg.MaxPixels, s.cfg.MaxOutput)
}

// renderVideo takes a frame at about a tenth of the duration with ffmpeg; the file must be local and seekable.
func (s *Service) renderVideo(ctx context.Context, path, b3 string, bi *blobInfo, kind Kind) ([]byte, error) {
	in := processors.Input{Path: path, MIME: "video/mp4", Blake3: b3, Size: bi.size, Filename: "video.mp4"}
	at := 1.0
	if probe, err := s.run(ctx, s.proc(s.cfg.Timeout, s.tool("ffprobe"), "-v", "error", "-show_entries", "format=duration", "-of", "csv=p=0", "{input}"), in, ""); err == nil {
		if d, err := strconv.ParseFloat(strings.TrimSpace(string(probe)), 64); err == nil && d > 0 {
			at = d / 10
		}
	} else if ue := (*UnavailableError)(nil); errors.As(err, &ue) {
		return nil, err
	}
	edge := kind.edge()
	p := s.proc(s.cfg.Timeout, s.tool("ffmpeg"), "-nostdin", "-v", "error", "-ss", fmt.Sprintf("%.3f", at), "-i", "{input}", "-frames:v", "1",
		"-vf", fmt.Sprintf("scale='min(%d,iw)':-2", edge), "-f", "image2", "-c:v", "mjpeg", "{output_dir}/poster.jpg")
	out, err := s.run(ctx, p, in, "poster.jpg")
	if err != nil {
		return nil, err
	}
	return renderImage(newReadSeeker(out), edge, s.cfg.MaxPixels, s.cfg.MaxOutput)
}

func newReadSeeker(b []byte) *bytes.Reader { return bytes.NewReader(b) }
