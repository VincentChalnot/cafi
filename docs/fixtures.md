# Fixtures and the oracle manifest

`internal/fixtures` generates a deterministic directory tree that looks like a
messy personal home directory, plus a **manifest** of the labels a correct
indexer is expected to produce for it. Later milestones use the manifest as
their test oracle: folder tree and statistics, project detection, duplicates,
content extraction, classification.

```bash
mise run fixtures -- --out /tmp/home --seed 42
# writes /tmp/home/ (the tree) and /tmp/home.manifest.json (outside the tree)
```

In Go tests: `m, err := fixtures.Generate(dir, 42)` returns the manifest.

Bigger corpora and damaged files are options of the same generator:

```bash
mise run fixtures -- --out /tmp/home --seed 42 --profile medium   # small (default), medium, large, huge
mise run fixtures -- --out /tmp/home --seed 42 --broken           # the small tree plus the damaged files
```

In Go: `fixtures.GenerateWith(dir, fixtures.Options{Seed: 42, Profile: fixtures.ProfileLarge})`.

## Determinism

The tree and the manifest are a pure function of the seed. Every file's
content and modification time derive from the seed and the file's *path*, so
adding a file never changes the others. Two runs with the same seed and the
same Go toolchain are byte-identical. A different seed changes content (picture
scenes, amounts, dates), never the labelled structure.

Hashes and sizes of encoded images, PDFs and archives depend on the Go
encoders (`image/jpeg`, `compress/zlib`…): do not commit a manifest as a golden
file, regenerate it.

## What the tree contains

| Area | Content |
|---|---|
| `Projets/` | Code projects of many ecosystems: Go, Node (monorepo with nested Node and Go packages), Hugo, Python, PHP, Java, Rust, .NET, Ruby; a git monorepo with Go/Node/Python sub-projects; Unity, Godot, KiCad; **weak markers** (`Makefile` only, `requirements.txt` only); a project **without any marker**; **dependency directories**: a PHP app whose `vendor/` holds packages with their own `composer.json`, a node project with `bower_components/`, a .NET solution with NuGet's `packages/`, and an **orphan `vendor/`** (no manifest above it: a low-confidence candidate flagged for review). |
| `Créations/` | Creative projects: Premiere, DaVinci Resolve, Kdenlive, Blender (with textures), Lightroom catalogue, Ableton, Reaper, FL Studio. |
| `Documents/` | Thematic folders without any marker: electricity invoices (year sub-folders), taxes (text PDFs and scans), recipes, a maths course, housing papers in a folder named `Nouveau dossier`, health, a job application whose lone `.tex` is **not** a project, and thematic folders that carry the name of a dependency directory (`Voyages/packages`, `Budget/deps`, `Achats/Vendor`) and hold documents: **not** dependency directories. A LaTeX thesis (`.tex` + `.bib`) is a project. |
| `Notes/` | An Obsidian vault (project) and a loose note. |
| `Photos/` | A protected library with near-duplicate variants of the same pictures. |
| `Téléchargements/` | A messy mix: installers, archives, exact copies of files kept elsewhere, a messaging-app resize of a photo, scans, **misleading extensions**. |
| Generic names | `Nouveau dossier`, `Nouveau dossier (2)`, `tmp`, `Divers`, `Sans titre`, `Backup 2018` (a stale duplicate of the recipes). |
| Excluded | `.git`, `node_modules`, `target`, `__pycache__`, `@eaDir`, `#recycle`: removed by the default exclusion rules. |

Pictures are procedurally drawn scenes (no external assets). A picture
"family" is an original plus derived variants: resized 50 %, recompressed at
quality 35, brightness +10, PNG re-encode, messaging-app 480×360 q60, and exact
copies. With a 64-bit DCT perceptual hash (`internal/phash`, the implementation the server uses), variants of one picture are at most
2 bits apart and different pictures at least 20 bits apart (`TestDuplicates`
logs it and asserts the safer bounds of 6 and 14).

PDFs are written by the generator itself (valid xref). *Text-layer* PDFs use
Helvetica text; *scans* contain only a 300 dpi raster of the text, rendered
with a 5×7 bitmap font (upper case, no accents): they have no text layer and
need OCR. Tesseract (`fra`) reads them with a few character errors, so compare
`expected_words` with a tolerance (edit distance, or a share of the words).

## Profiles

`small` is the tree above, exactly: other tests and acceptance suites are written against it, and it stays the
default. `medium` and `large` generate that tree **plus a bulk** (`internal/fixtures/bulk.go`) of the same kinds of
material, to stress navigation, pagination, duplicate review and classification. The bulk is a function of the seed and
of the profile's scale table (`profile.go`); the manifest labels all of it (kind and theme of every directory, groups,
PDF words), so every oracle test still applies, and its top-level `profile` field names the profile.

| Area of the bulk | What it adds |
|---|---|
| `Photos/<year>/<event>` | Years of events (trips, week-ends, hikes, birthdays, weddings, Christmas) around the historical 2019-2021: protected thematic blocks, each with its theme. About a quarter of the pictures have a variant beside them (resized, recompressed, brightened, PNG, messaging resize): near duplicates. |
| `Téléchargements/Reçues par messagerie` | Exact copies and messaging resizes of event pictures: duplicates that live far from their original. |
| `Photos/Import téléphone` | A flat folder of thousands of small pictures, with the copies (`… (1).jpg`) and small versions an import tool leaves. |
| `Téléchargements/Anciens téléchargements`, `Documents/Scans vrac` | Flat folders of thousands of mixed files (text, CSV, PDF with text layer, pictures, zip, installers, audio), with exact repeats. |
| `Documents/Administratif/<supplier>/<year>` | Invoices and statements (telephony, internet, insurance, bank, health, tax, transport) as PDFs with a text layer, plus a few scans that need OCR. |
| `Documents/Dossiers clients` | One folder per customer: thousands of sub-folders of one folder. |
| `Projets/…`, `Créations/…` | Many code projects of eight ecosystems (some grouped by client, some large) and creative projects. Every project has the same `LICENSE`: one large exact-duplicate group. |
| `Sauvegardes/Ancien PC n/…` | Chains of generic folders 14 (medium) or 26 (large) levels deep. |
| `Documents/Correspondance internationale`, `Documents/Noms très longs`, `Divers/Sans extension` | Names in Japanese, Russian, Arabic, Greek and Korean, an emoji, names of up to 228 bytes, and files without an extension. |
| `Archives/` | Zip archives of notes. |

The scale of each profile is in `profile.go`; the measured cost of generating, scanning and processing them, and why
those sizes, are in D276 of [decisions.md](decisions.md). They are a few percent of a real archive: a profile is for
exercising an interface, not for benchmarking an index at a million files.

Distinct pictures are random scenes, and among thousands of them a few unrelated pairs come closer than the 20 bits of
the small tree (12 bits at the closest in `medium`): never within the default grouping threshold of 6 bits, which the tests
check with a margin (8 bits).

## The huge profile

`--profile huge` writes about a million **tiny** files (`internal/fixtures/huge.go`), to see what the browser, the search, the
duplicate and triage screens do at the size of a real archive (the brief's instance has about 1.2 M files, 735 k unique contents and
142 k folders: figures from the brief, not measurements of this tool). It is not a labelled corpus: a manifest entry per file does
not fit in memory at this size, and real pictures or PDFs would cost days and tens of GB. Instead:

- **Shape** (design parameters, not a model of any real tree): photo events by year (copied whole to `Sauvegardes/` one time in
  twelve); 44,000 customer folders (one per directory, one flat folder); flat dumps of 15,000 to 80,000 direct children (mail export,
  phone camera, scans, downloads, logs); suppliers by year and month; 1,500 code projects sharing one `LICENSE` and one `.gitignore`;
  1,500 chains of generic folders from 6 to 32 levels deep. About 3% of the file names are in other scripts (Japanese, Cyrillic, Greek,
  Arabic, Hebrew, Chinese, Korean, Thai, Turkish, Polish), about 0.2% are longer than 200 bytes, and about 1% of the files are empty (one
  content: one large cluster). Many contents are exact copies (backups, copies of downloads, templates).
- **Content**: every file is a few dozen bytes to a few KiB of text derived from its content number; no picture, no PDF. Metadata
  only: run the server **without `CAFI_PROCESSORS_FILE`** (content indexation off), so nothing waits for an extraction, embedding or
  classification queue; duplicates are built from the hashes (`cafi-server duplicates build`), with no perceptual hashing.
- **Determinism**: a pure function of `(--seed, --scale)`; the planner is single-threaded and the writers only differ in the order they
  finish. `--scale 0.01` is about 10,000 files (tests, a quick look); `--dry-run` plans and counts without writing.
- **Output**: no `*.manifest.json` of labels but a summary (`<out>.manifest.json`, see `HugeSummary`): files, empty files, directories,
  bytes, distinct contents, duplicate clusters and the files in them, the largest directories, the depth, the names in other
  scripts. The measured sizes, times and the scan are in D288.

## Broken files

`--broken` (and the medium and large profiles, always) adds `Téléchargements/Interrompus/`: files that processors and
decoders must survive. Each carries `broken` in the manifest with the way it is damaged: `truncated_pdf`, `garbage_pdf`,
`empty_file`, `encrypted_pdf`, `truncated_image`, `corrupt_image`, `corrupt_archive`, `garbage_video`, `invalid_text`. They
are expected to fail extraction or previews, or to yield nothing, without stopping anything else; this is how an instance
built from fixtures shows processing errors from real backend behaviour. They count in statistics and in exact groups
like any file, and carry no picture or PDF label.

With the reference processors and toolchain (`config/processors.toml`, `images/toolchain`), five of the nine end in `failed` in
the content queue, with the tool's message: the garbage, truncated and encrypted PDFs (`pdftotext` and `pdf2md`: "Couldn't
find trailer dictionary", "Incorrect password"…), the truncated JPEG ("Premature end of JPEG file") and the corrupt PNG
(`tesseract`). The empty file, the corrupt archive, the garbage video and the Latin-1 text do not fail: they are skipped or
yield nothing, which is also what a processor must be able to do. (Observed on `large`, one run.)

## Manifest format

`<out>.manifest.json`, version 1:

```json
{
  "version": 1,
  "seed": 42,
  "profile": "medium",           // absent for the small tree
  "dirs":   [ DirLabel, ... ],   // every directory, sorted by path; the root is ""
  "files":  [ FileLabel, ... ],  // every regular file, sorted by path
  "groups": [ Group, ... ]       // duplicate groups
}
```

All paths are relative to the tree root, slash-separated, without leading or
trailing slash.

### DirLabel

| Field | Meaning |
|---|---|
| `path` | Directory path (`""` for the root). |
| `kind` | `project`, `thematic_block` or `mixed`. **Absent** for directories inside a project (the project is classified as a whole), for nested project roots and for excluded directories. |
| `theme` | Expected theme, in French. Absent for `mixed`. |
| `theme_aliases` | Acceptable synonyms. Compare themes against `theme` + `theme_aliases`. |
| `generic_name` | The directory name carries no information (`Nouveau dossier`, `tmp`, `Téléchargements`…). |
| `protected` | Cafi must never rearrange it (`Photos/`). |
| `excluded` | Removed by the default exclusion rules; ignored by statistics, as is everything below it. |
| `inside_project` | Path of the topmost enclosing project root, for any directory strictly below one. |
| `dependency_dir` | Name of the dependency directory (`vendor`, `bower_components`, `packages`) the directory is or is below. No project is detected in it, its files are not indexed, it is not classified. |
| `project` | On a project root (`kind == project`): see ProjectLabel. |
| `subproject` | On a nested project root: see ProjectLabel. The topmost project wins the classification; nested roots are only noted. |
| `direct_file_count` | Non-excluded files directly in the directory. |
| `file_count` | Non-excluded files below the directory, recursively. |
| `total_size` | Sum of the sizes of those files, in bytes. |

Conventions: a directory holding several projects (`Projets/`, `Créations/`) is
`mixed`: the "all children are blocks of one theme, so the parent is a block"
propagation applies to thematic blocks, not to containers of projects. Year
and similar sub-folders of a thematic block are blocks of the same theme.

### ProjectLabel

| Field | Meaning |
|---|---|
| `type` | `go`, `node`, `rust`, `python`, `php`, `java`, `dotnet`, `ruby`, `hugo`, `git`, `unity`, `godot`, `kicad`, `make`, `python-requirements`, `premiere`, `davinci`, `kdenlive`, `blender`, `lightroom`, `ableton`, `reaper`, `flstudio`, `latex`, `obsidian`. |
| `category` | `code`, `creative` or `other`. |
| `markers` | Files, or directories (trailing `/`), relative to the project root, that identify it. Empty when there is none. |
| `marker_detectable` | `false` for the project no marker can detect (only a reader of the content can tell). A marker-based detector must find every project with `marker_detectable: true` and none of the thematic blocks. |
| `confidence` | `high`; `low` for a weak marker alone (expected to go to review); `none` without marker. |
| `review_reason` | `dependency dir without manifest` on a low-confidence project known only by its `vendor/`; its `markers` are that directory. |
| `subprojects` | Nested project roots (full paths). Only on the topmost project. |

### FileLabel

| Field | Meaning |
|---|---|
| `path`, `size`, `mtime` | Unix seconds, exactly what is on disk. |
| `blake3` | Lowercase hex BLAKE3 of the content. |
| `mime_sniffed` | What `net/http.DetectContentType` returns on the first 512 bytes, i.e. what the client reports today. |
| `excluded` | Below an excluded directory. |
| `misleading_extension`, `true_type` | The extension lies; `true_type` is `png`, `text`, `pdf` or `gzip`. |
| `image_id` | Identity of the underlying picture. Same `image_id` ⇒ same picture (copy, resize, recompression…); different ⇒ must never be grouped. Set on every picture. |
| `variant` | How the file derives from the original picture. |
| `exact_group`, `near_group` | References to `groups`. |
| `pdf` | On PDFs: `pages`, `text_layer`, and `expected_words` (lowercase words the text layer, or OCR for a scan, must yield). |
| `broken` | On a deliberately damaged file: how (see Broken files). |

### Group

`{"id", "kind", "members"}`. `exact-NNN` groups hold every set of non-excluded
files with identical content (BLAKE3); `near-NNN` groups hold every file of
one `image_id` (an exact copy of a picture is in both an exact and a near
group).

## Tests

`internal/fixtures` verifies that the manifest matches the disk (size, mtime,
BLAKE3, sniffed MIME type, every directory labelled), determinism, project
markers and nesting, statistics, duplicate groups against a perceptual hash,
PDF text layers (and the xref table), misleading extensions. `profiles_test.go` checks that the small profile is the
historical tree byte for byte, that every kind of damage is really damaged (the JPEG does not decode, the archive does not
open…), and, for `medium` (and `large` outside `-short`), that the manifest matches the disk, generation is deterministic,
and the shapes a profile exists for are there: folders with thousands of direct children, depth, long and foreign names,
files without extension, large exact groups, and near-duplicate pictures far from unrelated ones. `cmd/cafi-client`
runs the real client over the tree and compares what it sends with the
manifest.
