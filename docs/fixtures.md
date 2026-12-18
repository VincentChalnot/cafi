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

## Manifest format

`<out>.manifest.json`, version 1:

```json
{
  "version": 1,
  "seed": 42,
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

### Group

`{"id", "kind", "members"}`. `exact-NNN` groups hold every set of non-excluded
files with identical content (BLAKE3); `near-NNN` groups hold every file of
one `image_id` (an exact copy of a picture is in both an exact and a near
group).

## Tests

`internal/fixtures` verifies that the manifest matches the disk (size, mtime,
BLAKE3, sniffed MIME type, every directory labelled), determinism, project
markers and nesting, statistics, duplicate groups against a perceptual hash,
PDF text layers (and the xref table), misleading extensions. `cmd/cafi-client`
runs the real client over the tree and compares what it sends with the
manifest.
