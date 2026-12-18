# Project detection

Cafi recognises *projects*: folders that are the root of a piece of work (a Go
module, a Premiere project, a Blender scene, an Obsidian vault…). Detection is
**structural**: it looks at names only (file names, extensions, directory names),
never at file contents, and runs on the folders of a source
(`internal/markers`, `db.RebuildFolders`). It is the cheap first pass; what it
cannot settle is flagged for the LLM (milestone C3).

## Markers

A marker is a file name, a file extension, a directory name or a directory
extension (macOS packages such as `.logicx`). The default table is
[`internal/markers/default.yaml`](../internal/markers/default.yaml), embedded in
the binary:

- **Code**: 33 language ecosystems (Go, Rust, Node, Deno, Python, PHP, Java,
  Gradle, Scala, .NET, Ruby, Elixir, Erlang, Dart, Swift, Xcode, CMake, Meson,
  Autotools, Haskell, Clojure, OCaml, Zig, Nim, Crystal, Julia, R, Perl, Lua,
  Gleam, Elm, V, Terraform, Nix, Bazel), version control (`.git`, `.hg`, `.svn`)
  and static sites and documents (Hugo, Jekyll, Astro, MkDocs, LaTeX).
- **Creative tools**: Premiere, DaVinci Resolve, Kdenlive, After Effects, Final
  Cut Pro, Blender, Lightroom, Ableton, Reaper, FL Studio, Logic, Cubase,
  Audacity.
- **Other**: Unity, Unreal, Godot, KiCad, Obsidian, Calibre.
- **Weak markers**: `Makefile`, `requirements.txt`, `Dockerfile` and compose
  files. On their own they say little.

Each rule has an `id`, a `type` (what the API reports), a `category` (`code`,
`creative`, `other`), a `priority`, matchers (`names`, `exts`, `dirs`,
`dir_exts`, case-insensitive), `weak`, and optionally `requires`:

- `requires: { exts: [.bib, .cls] }` on LaTeX: a `.tex` file only counts with a
  `.bib` or `.cls` next to it (a lone letter in `.tex` is not a project);
- `requires: { any_subdir: true }` on Blender and Calibre: a `.blend` only counts
  with assets next to it, `metadata.db` only with a library below.

The folder's **type** is the strong marker type with the highest priority: a
Hugo site (70) beats its `package.json` (50), which beats a `.git` directory (20),
which beats a `Dockerfile` (15). A strong marker always beats a weak one.

### Extending the table

Point `CAFI_MARKERS_FILE` at a YAML file in the same format
(`version: 1`). It extends the defaults:

```yaml
version: 1
skip_dirs: [Sauvegardes]        # never searched for projects, with what is below
disable: [make, pyreqs]         # drop default rules by id
markers:
  - { id: mytool, type: mytool, category: creative, priority: 60, exts: [.mtp] }
  - { id: go, type: golang, category: code, priority: 50, names: [go.mod, go.work] }  # same id: replaces
```

Unknown fields, unknown ids in `disable`, a rule that matches nothing, a bad
category or an extension without its dot make the server refuse to start. A
changed table is picked up at startup: the folders of every source are
recomputed with it (the table's fingerprint is stored with each source).

## Rules

1. **The project root is the folder that carries the marker.**
2. **With nesting, the topmost project wins.** Strong projects below it are
   *sub-projects*: noted (`subproject_count`, `role: subproject`) but not
   classified on their own. Folders in between are `inside`.
3. **A weak marker alone** (a lone `Makefile`) gives a project of **low
   confidence**, flagged `needs_review`, for the LLM to settle. A weak-only
   folder is not a project when a strong project lies below it (a `Makefile` at
   the top of a monorepo does not swallow it), nor when it is inside one.
4. The **source root** is never a project, and folders under a **skipped
   directory** (`node_modules`, `.git` internals, `target`, `__pycache__`, `.venv`,
   `@eaDir`, `#recycle`, caches…) neither are nor contain any.
5. A project nobody can detect by name (a Python prototype of four scripts) has
   no verdict: it is the LLM's to find.

## Git directories are visible through `.git/HEAD`

The client stores files, not directories, so a `.git` directory is visible only
if a file inside it is indexed. The ignore file of an instance should keep
`.git/HEAD` and nothing else of `.git`:

```
**/.git/*
!**/.git/HEAD
```

(the fixtures use exactly this, see `fixtures.ExclusionPatterns`). Without it
`.git` directories are invisible to detection.

## Where the verdict lives

`folders.project_*` (migration 00004), computed by `db.RebuildFolders` along
with the statistics: `project_role` (`root`, `subproject`, `inside`, NULL),
`project_type`, `project_category`, `project_confidence` (`high` / `low`),
`project_markers` (what supports it), `project_root_id` (the topmost root, for
sub-projects and inside folders), `subproject_count`, `needs_review`. The API
exposes it as the `project` object of every folder and through
`GET /api/v1/projects` ([api.md](api.md)); the web UI shows it as badges.
