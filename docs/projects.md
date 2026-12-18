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
   directory** (`.git` internals, `target`, `__pycache__`, `@eaDir`, `#recycle`,
   caches…) neither are nor contain any.
5. **Dependency directories** (`vendor`, `node_modules`…, below) hold other people's
   code: a marker at or below one makes neither a root nor a subproject.
6. A project nobody can detect by name (a Python prototype of four scripts) has
   no verdict: it is the LLM's to find.

## Dependency directories

`vendor/` of a PHP application holds hundreds of packages, each with its own
`composer.json`: with the rules above every one of them would be a sub-project, and
without an application manifest above them, a project of its own. On a real
instance 76 % of the project roots lay under a `vendor/`. The table therefore lists
**dependency directories** (`dependency_dirs` in
[`default.yaml`](../internal/markers/default.yaml)):

| name | counts | why |
|---|---|---|
| `node_modules`, `bower_components`, `jspm_packages` | always | npm, Bower, jspm: generated names nobody gives to their own folders |
| `site-packages`, `dist-packages`, `.venv`, `venv` | always | Python installs and virtualenvs |
| `Carthage` | always | Carthage checkouts and builds |
| `vendor` | next to a `php`, `go`, `ruby` or `rust` project, or with a project marker below | Composer, Go, Bundler, `cargo vendor`; but also a folder of supplier invoices |
| `Pods` | with a project marker below | CocoaPods (its `Pods.xcodeproj`); but also podcasts |
| `third_party` | with a project marker below | vendored C/C++ and Bazel dependencies |
| `_deps` | with a project marker below | CMake `FetchContent` |
| `deps` | next to an `elixir` or `erlang` project | Mix and rebar3; any folder called "deps" is otherwise someone's own |
| `packages` | next to a `dotnet` project | NuGet's legacy restore folder; a JavaScript monorepo's `packages/` holds its own projects |

A name people also give to their own folders counts only under a condition
(`next_to`: the parent folder is a project of one of these types;
`contains_projects`: a strong marker lies below; any one suffices), so a thematic
folder named `packages`, `deps` or `Vendor` that holds documents is never taken for
one. What it means, for a folder `D` that is a dependency directory:

- **a marker at or below `D` makes no project**: no root, no subproject (the
  weak-marker rule ignores the strong markers in it too), and the tree shows no
  marker badge in it;
- **`D` is `inside` the project that encloses it**, as any folder below a root is;
- **with no project around**, the parent folder becomes a **low-confidence project
  candidate** flagged `needs_review`, with `review_reason` `dependency dir without
  manifest` and `D/` as its marker: a `vendor/` almost always means its parent was a
  project whose manifest is missing or elsewhere. Its type is the most frequent one
  among the packages below (`php` for Composer packages), else what the directory
  suggests (`node` for `node_modules`). Not when a strong project lies elsewhere
  below that parent (that is the real project), nor for a `D` at the root of the
  source (no parent folder to propose);
- the folders of `D` carry `dependency_dir` (its name) in the API, **their files are
  not indexed** (same `skip_projects` policy as project content) and **they are
  never classified**; the summary of a folder that has some mentions them by name,
  number of directories and files, and takes them out of its figures.

Extend it in `CAFI_MARKERS_FILE`:

```yaml
version: 1
dependency_dirs:
  - ext-libs                                   # a bare name always counts
  - { name: lib, next_to: [go], type: go }     # a conditional one
disable_dependency_dirs: [venv]                # drop a default by name
```

A changed table is picked up like any other change (the fingerprint covers it), and
a rescan then queues what its detection changed: the folder above a vendor tree gets
its verdict, the packages stop counting, with no new scan.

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
sub-projects and inside folders), `subproject_count`, `needs_review`, and, with
migration 00010, `project_review_reason` and `dependency_dir`. The API
exposes it as the `project` object of every folder and through
`GET /api/v1/projects` ([api.md](api.md)); the web UI shows it as badges.

## The catalogue

The projects list is also where a person says what each project is (spec 10 §C). `PUT /api/v1/projects/{id}/state`
with `{"state": "active|archived|abandoned|unsure", "note": "…"}` records it; it needs the `decide` permission on the
project. Every statement is kept (`project_states` is append-only, the latest one wins), with who and when. Only
project roots and subprojects have a state.

Each project of `GET /api/v1/projects` carries a `catalogue` entry:

| Field | Meaning |
|---|---|
| `state`, `note`, `state_by`, `state_at` | What a person said; `state` is null when nobody did. |
| `idle_months` | Whole 30-day months since the last change of any file in it (null when no file has a date). |
| `suggest_archive` | A badge, never a state: idle for `archive_after` (the tidy layout, 18 months by default) and nobody settled it (no state, or `unsure`). |
| `no_manifest` | Known only by a dependency directory (`vendor/`…), with no manifest of its own. |

`state=`, `idle_for=` and `order=review|idle` filter and sort the list: the flagged candidates first, then the idlest.

**Archiving.** Marking a project `archived` proposes an `archive_project` operation (target `Archives/Projets/<year>/<name>`
by the default layout) whatever the project's age: in the caller's open plan that covers it, else in their manual "Archive"
plan, as `proposed` with `marked_archived` in its rationale. It is reviewed and approved like any other operation, and nothing
is moved by it. That needs the `plan` permission; without it the state is recorded and the answer says `no_plan_permission`.
A project the proposer cannot move (mixed or missing verdict, protected, no rule…) records the state and says why in
`archive.reason`. Any other state rejects the operation that is still open; marking it archived again proposes it again. A
plan generated or refreshed later takes the archived projects into account the same way. The success measures (share of
roots with a state other than `unsure`, bytes in archived projects) are in `GET /api/v1/triage/stats`, under `projects`.
