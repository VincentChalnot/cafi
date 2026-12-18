package processors

import "testing"

// The reference configuration shipped in config/processors.toml must stay valid.
func TestReferenceConfigurationParses(t *testing.T) {
	c, err := Load("../../config/processors.toml")
	if err != nil {
		t.Fatal(err)
	}
	codes := map[string]bool{}
	for _, p := range c.Processors {
		codes[p.Code] = true
	}
	for _, want := range []string{"pdftext", "pdf2md", "ocrmypdf", "tesseract", "docx", "odt", "plaintext", "codehead", "magika", "exiftool", "ffprobe"} {
		if !codes[want] {
			t.Errorf("no processor %s", want)
		}
	}
	// A PDF goes to text extraction, a scan's OCR is conditional, code only to the header processor.
	got := map[string]bool{}
	for _, p := range c.For(Subject{MIME: "application/pdf", Size: 1000, Filename: "a.pdf"}) {
		got[p.Code] = true
	}
	for _, want := range []string{"pdftext", "pdf2md", "ocrmypdf", "magika"} {
		if !got[want] {
			t.Errorf("a PDF does not get %s: %v", want, got)
		}
	}
	for _, p := range c.For(Subject{MIME: "text/plain; charset=utf-8", Size: 100, Filename: "main.go"}) {
		if p.Code == "plaintext" {
			t.Error("source code gets the whole-file processor")
		}
	}
	var ocr *Processor
	for i := range c.Processors {
		if c.Processors[i].Code == "ocrmypdf" {
			ocr = &c.Processors[i]
		}
	}
	if len(ocr.SkipIfContentFrom) == 0 || len(ocr.SkipIfImported) == 0 {
		t.Errorf("OCR must be conditional: %+v", ocr)
	}
}
