# Content indexation and processors

Milestone C4 (spec: [04-content-indexation](specs/04-content-indexation.md);
choices: `decisions.md` D34–D45). Only the server extracts content, with
commands the administrator declares. Off until `CAFI_PROCESSORS_FILE` is set.

## How a blob becomes text

```
 sync session ──► blobs + file_paths ──► index_queue (pending | skipped:no_processor)
                                              │
                      ┌───────────────────────┴───────────────────────┐
              local source                                      remote source
        a worker claims the row                      the client's session claims it
        reads the file in place                      after EndOfQueue and pulls it over gRPC,
        (symlinks resolved, kept                     verified, into staging  ─► status staged
        inside the root, hash                                     │
        checked if mtime/size moved)                  a worker claims the staged row
                      └───────────────────────┬───────────────────────┘
                                   processors run, in priority order,
                          each stores blob_content / blob_metadata (+ processor_runs)
                                   staged copy deleted ─► done | failed
```

- **Policy**: files only inside a detected project, and subtrees listed in
  `skip_paths` (the Immich library), are not indexed; a file that also exists
  elsewhere is. See the `[content]` table.
- **Order**: priority (documents < images < audio/video), then smaller first,
  then older.
- **Budget**: a session pulls at most `[pull] max_transfers` / `max_bytes` /
  `max_duration` (1000, 2 GB, 30 min by default), then `Stop`. Indexation of a
  large remote source converges over many runs.
- **A client that cannot be reached** leaves its rows `awaiting_source`; they
  are woken when a client holding the blob connects.
- **Crash safety**: the staging directory is emptied at startup and every
  in-flight row goes back to `pending`; leases are renewed while a job runs and
  reclaimed when stale. One server process per database.

## The processors file

`config/processors.toml` is the reference (also in the image, at
`/usr/share/cafi/processors.toml`). Copy it, adapt it, mount it, set
`CAFI_PROCESSORS_FILE`. Tables:

| Table | What |
|---|---|
| `[content]` | `skip_projects` (project content and dependency directories), `skip_paths = ["<source>:<folder>"]` (`*` for any source), `min_text_chars` (a text layer shorter than this is none). |
| `[pull]` | `concurrency`, `max_transfers`, `max_bytes`, `max_duration`, `chunk_size` (only for clients that do not speak chunked transfers; see `CAFI_TRANSFER_GROUP`), `stall_timeout`. |
| `[sandbox]` | `max_memory` (RLIMIT_AS), `max_file_size`, `max_output_dir`, `max_stdout`. |
| `[[processor]]` | See below. |

Sizes: `KB`/`MB`/`GB` are decimal, `KiB`/`MiB`/`GiB` binary. Unknown keys are
errors.

A processor:

| Key | Meaning |
|---|---|
| `code` | Stable id, stored with its results; never reuse a code for another meaning. |
| `match_mime`, `match_extension`, `exclude_extension`, `max_size` | What it applies to (MIME exact or `image/*`, or an extension; the client reports `text/plain` for all text and `application/zip` for a docx, hence extensions). |
| `command` | argv, **never a shell string**. `{input}` (a link named `input.<ext>`, the extension says what the file is), `{output_dir}`, `{mime}`, `{blake3}`, `{size}` are substituted inside elements. |
| `builtin` | Instead of `command`: `text`, `head` (first `builtin_lines`), `docx`, `odt`. |
| `output` | `text` (stdout, or `text_file` of `{output_dir}`) or `json` (flattened to metadata: `streams.0.codec_name`; `json_pointer` selects a part, `metadata_prefix` is prepended). |
| `block_mode`, `block_kind` | `whole`, `formfeed` (a block per page) or `lines:<n>`; stored kind: `page`, `markdown`, … |
| `timeout`, `priority`, `enabled`, `max_memory` | Wall clock (default 60 s), order within a blob (lower first, default 50), switch, memory override. |
| `skip_if_content_from` | Skip when these processors (`"*"`: any) already stored `min_text_chars` characters. |
| `skip_if_imported` | Skip when text of these kinds (`text`, `ocr`) was imported by another tool (C3). |
| `skip_if_metadata` | Skip when metadata with one of these key prefixes exists (a client probe, an importer). |
| `skip_exit_codes` | Exit statuses meaning "nothing to extract" (ffprobe's 1 on a non-media file): skipped, not failed. |
| `service`, `service_workers`, `service_threads`, `service_recycle`, `service_max_rss` | A long-lived helper instead of one process per blob (below). |

**A helper for a tool that is slow to start.** `magika` loads a neural network before it looks at the first
and last kilobyte of a file: as a command it cost 190 ms of CPU per blob (D252). `service = "magika"` gives the
processor a long-lived helper (`python3` and the `magika` package, which `pip install magika` brings with the
command) that answers with the document the command prints, so `json_pointer`, `metadata_prefix` and the stored
metadata are the same, the score included (a test compares them on the fixture tree). The command stays: it
defines the output, and it runs when no helper can (no Python, no package, a helper that does not start: logged
once, tried again after five minutes). The helper runs under the sandbox of the other processors (own process
group, `max_memory` as RLIMIT_AS, `max_file_size`, no more than 1024 files, a private directory and minimal
environment, killed with the server) and is given the path of a link to the one file to read, inside its own
directory. It serves one request at a time; `service_workers` (default 1) helpers at most, each with the threads of
its libraries capped to `service_threads` (default 1) so that workers do not oversubscribe the CPU. A helper is
killed at the processor's `timeout`, replaced when it dies (the blob is asked again once), after
`service_recycle` requests (default 20000) and when it holds more than `service_max_rss` (default 1GiB) after a
request; `Close` (server shutdown) ends its input and kills it after two seconds. The service settings are not
part of the processor's hash: turning the helper on does not make the stored results stale.

**OCR only when needed** is nothing more than these conditions on `ocrmypdf` and
`tesseract` (see the reference file): text from `pdftext`/`pdf2md`, or imported
text/OCR, and they do not run.

Change a processor and its earlier results are stale. The server counts them at
startup; `cafi-server reindex --processor CODE [--stale] [--dry-run]` queues
them again. It is explicit because for a remote source it means pulling every
matching blob again.

## Sandbox and deployment

Each run: no shell, its own process group (killed on timeout, cancellation or
excess, children included), a private working directory (`HOME`, `TMPDIR`), a
fresh `{output_dir}` whose size is capped, stdout capped, `RLIMIT_AS`/`CPU`
(from the timeout)/`FSIZE`/`NOFILE`, no core dump, a minimal environment, the
input read through a link. The limits are applied by the server binary
re-executed as a helper (`cafi-server __sandbox …`), Linux only.

**What the sandbox is not.** It limits time, memory, file size and descriptors and gives each run a private
directory. It does **not** isolate the network, the filesystem namespace or the user: a processor still
has whatever the container gives the server process. Those three are deployment prerequisites, checked by
the operator, not by Cafi.

Deployment requirements (processors parse untrusted files with parsers that have
a history of memory bugs):

- run the server as an **unprivileged user**. The `cafi-server` image does it itself: `USER 10001:10001`
  with `HOME=/home/cafi` and `/var/lib/cafi` owned by that numeric id, and **no named account**, so an image
  built on it may create its own (the reference toolchain image keeps the numeric user). A directory mounted
  writable (`CAFI_STAGING_DIR`) must be owned by `10001:10001` (or run with `--user` of the volume's
  owner) and not writable by others: the server refuses it otherwise. A downstream image that needs `apt` switches to `USER root` and back to the numeric id;
- give its container **no network egress** (a namespace without a route), Go
  cannot drop the network of a child. Verify it from inside the container (a connection attempt must fail),
  the image cannot guarantee it;
- mount the sources **read-only**; the staging directory is the only place the
  server writes bytes of user files (`CAFI_STAGING_DIR`, capped by
  `CAFI_STAGING_MAX_BYTES`). It must be a dedicated, absolute directory owned exclusively by one server
  process (a lock), never shared between instances; the server's own leftovers are removed at startup. Files of local sources are read through private
  snapshots inside it, bounded by the same cap (D203);
- keep the development database (`compose.yaml`, published credentials `cafi`/`cafi`) on loopback
  (`127.0.0.1:5434`); publish it elsewhere only on purpose, with other credentials.

## Commands

```
cafi-server processors list            # processors, tool installed?, hashes, policy (no database)
cafi-server processors test FILE       # run the matching processors on a file, show the result (no database)
cafi-server index status               # queue rows by status
cafi-server index run                  # process local and staged blobs once, in this command
cafi-server reindex --processor CODE [--stale] [--dry-run]
```

| Variable | Default | |
|---|---|---|
| `CAFI_PROCESSORS_FILE` | *(unset: off)* | Processors file. |
| `CAFI_STAGING_DIR` | `/var/lib/cafi/staging` | Pulled bytes wait here. |
| `CAFI_STAGING_MAX_BYTES` | `10GiB` | Cap; a session waits when it is reached. |
| `CAFI_MAX_BLOB_SIZE` | `2GiB` | Never pulled above. |
| `CAFI_INDEX_WORKERS` | `2` | Blobs processed at once. |

Client: `cafi-client scan --max-pulls N` (default 2; 0 = never send contents)
and `--max-blob-size BYTES`. The client serves a pull only for files inside a
registered source.

## The toolchain

`images/toolchain/Dockerfile` is the reference image: poppler, Tesseract (fra,
eng), OCRmyPDF, exiftool, ffmpeg, magika, pdf2md at a pinned commit.
`mise run test-toolchain` builds it and runs the acceptance tests of C4 inside it
against the real tools. Without the tools the tests skip what they miss: CI
installs the same packages.

## Imported text (C3)

`indexer.DBImported` answers "was text/OCR already extracted by Sist2 or
Immich?" from the importers' tables: a blob has imported content when a
`matched` imported file points at it and carries a non-empty text of one of the
requested kinds (`stale` and `orphan` records say nothing about the current
bytes). `cafi-server serve` and `index run` use it, so `ocrmypdf` and
`tesseract` (`skip_if_imported`) do not run on files an import already covers.
Run the importers before the extraction, and again after a scan.
