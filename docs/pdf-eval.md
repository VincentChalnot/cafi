# Evaluating PDF extraction for classification (I8, generic part)

The question (plan I8): does the classifier's decision on a PDF change with the way
the PDF is turned into text (`pdftotext` on two pages, `pdf2md`, Docling), and what
does each method cost? `cafi-server pdfeval` answers it on a seeded random sample of
the PDFs of the index, and prints **aggregates only**: no path, no file name, no
word of any document ever leaves the command, so it can be run on the real archive
and its output read by someone who must not see the archive.

```sh
cafi-server pdfeval --sample 40 --seed 7               # all configured methods
cafi-server pdfeval --sample 40 --seed 7 --blind-names # the file name cannot carry the topic
cafi-server pdfeval --methods pdftotext-2p,pdf2md --json
```

Needs `[llm]` in `CAFI_AI_FILE` (the model of C7) and the folders of the source
computed. The PDFs must be readable from the machine that runs the command: those
of a source with a path (strategy local) are read in place, and those of any other
source can be read from a mounted directory with `--root CODE=DIR` (repeatable, as in
`duplicates phash`):

```sh
cafi-server pdfeval --root nas=/mnt/nas-export --sample 40 --seed 7
```

A file read through `--root` is used only if its BLAKE3 equals the indexed blob's,
whatever its size and mtime (a mount shows other mtimes, a copy can be corrupt);
otherwise it counts as *unavailable*. PDFs that live only on sources with no way to
be read from here are counted in the header ("only on remote sources") and not
sampled.

## What it does

1. **Samples** PDF blobs, in the order of `md5(seed || blake3)`: the same seed on the
   same data draws the same PDFs whatever the insertion order, and a bigger sample
   contains the smaller one. `--source` restricts to one source.
2. **Extracts** each PDF with every method. A file that moved or changed since it
   was indexed (the hash is checked when size or mtime moved) is *unavailable*, not
   a failure of any method.
3. **Classifies** each PDF with each extract using the **file classifier of C7**
   (the `files` prompt, in the context of the PDF's folder, as if it were a file of a
   mixed folder), recording nothing. The classifier gets the first
   `excerpt_chars` characters of the extract: by default what classification really
   sends (`[classify.summary] excerpt_chars`), so the question asked is the one that
   matters for production. File names are given as in production; `--blind-names`
   hides them, which is what shows what the extract adds when names carry the topic.
4. **Reports**, per method: PDFs attempted / extracted / failed (by kind: `timeout`,
   `tool_error`, `output_limit`, `other`), how many extracts were empty (under
   `min_text_chars`: a scan has no text layer, and these methods do not OCR),
   extraction time (mean and 95th percentile, successful runs), mean length, and
   how many decisions were *to review* or unusable. Per pair of methods, over the
   PDFs both extracted: **agreement on kind and on theme**.

"Kind" of a file decision: a file has no project/block/mixed kind, so what can differ
between two extracts is whether the model gave a verdict it stands behind
(`file`), an unsure one (`review`, confidence under 0.5) or none (`unknown`). Theme
agreement compares the labels the model wrote: the same label once case, accents
and plurals are folded, or two labels of one category of the theme taxonomy.
Empty extracts classify on the name alone (low confidence, usually "Divers"), and
count in both rates: the number of empty extracts is in the table.

A method whose tool is not installed or whose service does not answer is reported
**skipped** with its reason and left out of the pairs.

## Methods (configuration)

`[pdf_eval]` in the AI file (`config/ai.toml`). Without any `[[pdf_eval.method]]`:
`pdftotext-2p` (two pages), `pdf2md`, and `docling`, which is *not configured* until
you give it a `url` or a `command`.

- **`command`**: an argv, `{input}` substituted, text on stdout, run in the
  processors' sandbox (timeout, memory and output limits, private directory).
- **`url`**: an HTTP service. Docling is expected as *docling-serve*: the PDF is
  posted as the multipart field `files` with `to_formats=md` to `path` (default
  `/v1/convert/file`) and the text read at `result` (default `document.md_content`) in
  the JSON answer; `health` (default `/health`) is asked first to know whether it is
  there. All of these are settings, because the endpoint moved between releases of
  docling-serve. For the Docling CLI use a command that prints the Markdown:
  `command = ["sh", "-c", "docling --to md --output \"$1\" \"$2\" >/dev/null && cat \"$1\"/*.md", "sh", "{output_dir}", "{input}"]`.

## Tests

`internal/pdfeval` runs on the fixtures' PDFs with `internal/fakellm` in CI: seeded
sampling, agreement, times, failures by kind, skipped methods, the real command and
HTTP extractors (a fake Docling service, a command that exits, times out or does not
exist), bounded excerpts and blind names, unreadable PDFs, and that the report
contains no file name, folder name, hash or word of a document. With `pdftotext`
installed it also checks the real tool on the fixtures; with
`CAFI_EVAL_LLM_URL` set it runs the real tools and a real model end to end.
