# Tidy plan — from verdicts to a proposed target tree

Status: specification, nothing here is implemented. Milestones are numbered `T1`…`T7`;
`T1`–`T4` are **v1** (they read and propose, never touch a file), `T5`–`T7` are **v2**
(execution, behind a separate approval). Decisions D134–D136 in `docs/decisions.md`.
The inbox workflow (a new file on a laptop, suggested a place on the NAS, reviewed, much later copied by an opt-in executor) and its
`transfer_file` operation, crash-safe copy and differential transfer are specified in [spec 12](12-inbox-filing-and-transfer.md) (D260–D262).

The plan of the project says: classify first, *then propose a tidying to be validated
step by step*. The classification (C7/C8), the projects (C2, C13) and the duplicates (C5)
now exist. This spec is the missing layer: a **plan** is a set of **operations**
proposed from those verdicts, reviewed by people, versioned against the index, and —
much later, as a separate module with its own approval — exported to be executed by the
client.

## 0. Invariants

These hold for every milestone, and a test per invariant is part of its acceptance.

| # | Invariant |
|---|---|
| I1 | **The server never modifies a file.** It has no code path that writes under a source. Execution (v2) runs in `cafi-client`, which has the files. |
| I2 | **A plan is data.** Creating, editing, accepting or exporting a plan changes only Cafi's database (and a file the user downloads). |
| I3 | **Nothing is ever deleted.** The only "delete" is *move to a quarantine directory* of the same volume; purging a quarantine is a separate explicit command after a retention delay. |
| I4 | **`Photos/` (any subtree Immich manages, i.e. every `skip_paths` entry of the content policy and every Immich-imported path) is never the source nor the target of an operation.** The proposer refuses it, the API refuses it, the exporter refuses it. Tidying photos goes through Immich. |
| I5 | **Content is checked, not assumed.** An operation names the BLAKE3 (files) or the signature (folders) it was proposed for; the executor verifies it before and after. |
| I6 | **Approval is explicit, per revision, per scope, by a person allowed to approve** (spec 11). Accepting operations is not approving execution. |
| I7 | **Stale operations cannot be exported.** An operation proposed for an index that has since changed is flagged and must be refreshed. |
| I8 | **A project is never split and nothing is moved *into* a project**: a project root moves as a block, with its dependency directories (`vendor/`…) inside it. |
| I9 | **A human decision is never overridden by the proposer.** An operation built on a human decision says so; one built on a model verdict below `min_confidence` is not proposed (the node goes to triage, spec 10). |

## 1. What a plan is made of

```
index (folders, file_paths)          verdicts (current_decisions: kind, theme, confidence, source)
projects (role, type, category)      taxonomy (validated theme categories)
duplicate clusters (exact/near)      rules (target layout, §3)
              \                          |                        /
               +------------------- proposer (pure function) -----+
                                         |
                          tidy_plans  ──  tidy_ops  ──  tidy_op_events
                                         |
              review (spec 10 §E)  ──  approval  ──  revision (immutable export)
                                                          |
                                              v2: cafi-client tidy apply
```

**The proposer is deterministic**: the same index snapshot, decisions, taxonomy and rules
give the same operations with the same keys (§4.2). Running it again never duplicates
work and never resets a person's choice.

### 1.1 Which verdicts become which operations

| verdict (effective decision of a folder) | proposed operation |
|---|---|
| `thematic_block`, confidence ≥ `min_confidence`, theme in a validated category, folder not already under the target | `move_folder` to the layout's target for that theme |
| `project`, root of a project (`project_role = 'root'`), not under `Projets/`-like target | `move_folder` (as a block, dependency directories inside it) |
| project, no activity for `archive_after` (default 18 months, `max_mtime`) and **a person marked it archived** (spec 10 §C) | `archive_project` |
| `mixed` | nothing: a mixed folder is a container, left where it is; its children are proposed on their own verdicts |
| `file` decisions inside a mixed folder (C7 file batches) | `move_file`, **v2** (T6): v1 reports them but proposes nothing, because moving single files out of a folder breaks the "folders move as blocks" model that makes plans reviewable |
| a duplicate cluster a person resolved (spec 10 §B) | `delete_copy` (quarantine) for each path that is not kept |
| two folders a person said are the same subject | `merge_folders` (§2.4) |
| `unknown`, below `min_confidence`, `needs_review` | nothing; the node is a triage card |

A plan can be restricted to a subtree and a verdict kind at creation (`scope`), so a first plan
can be "`Documents/` thematic blocks only".

## 2. Operations

Common fields (table `tidy_ops`, §6): `kind`, `state`, source side (`src_source_id`, `src_path`),
destination side (`dst_source_id`, `dst_path`), `node_type` (`folder` | `file`), the
**basis** (what the operation was proposed for), `rationale`, `impact`, `conflicts`,
`depends_on`, `group_id`. Paths are relative to the source root, as everywhere in Cafi.

### 2.1 `move_folder`

Move a folder, **whole**, to a new parent/name.

- *Precondition (basis)*: the folder's signature at proposal: `folders.direct_sig`,
  `file_count`, `total_size`, `max_mtime`, plus the id of the decision it rests on.
- *Effect*: the folder and everything below it appears at `dst_path`; the old path is empty
  (an empty parent left behind is not removed: I3's spirit, and a rescan reports it).
- *Reversible*: yes (the inverse move).
- *Validity*: `dst_path` is not inside `src_path`; the parent of `dst_path` may not exist yet
  (created by the executor, journaled); `dst_path` does not exist (else a name conflict, §5).

### 2.2 `move_file` (v2, T6)

Same, for one file, with the file's BLAKE3, size and mtime as basis. Only generated from `file`
decisions of mixed folders and by the manual "pull this file out" action of the review.

### 2.3 `archive_project`

A `move_folder` of a project root to the archive target of the layout
(`Archives/Projets/{year}/{name}`), carrying `rationale.archived_by` and the last-activity date.
Separate kind because it is reviewed in its own list (spec 10 §C) and because the project
catalogue state (`archived`) is set when it is applied.

### 2.4 `merge_folders`

Move the **children** of folder A into existing folder B (both whole, A is left empty). Needed
when the layout's target of A already exists. Carries a per-child collision policy chosen at
review: `suffix` (`name (2)`), `skip` (leave in A, reported), `ask` (blocks the operation). An
exact-duplicate child (same signature) is a `delete_copy` of the A side, proposed as a *separate
dependent operation*, never implied.

### 2.5 `delete_copy` (dedup)

*Not a deletion*: **quarantine** one path of a duplicate. Fields: `src_path` (the copy),
`kept_path` (the path that stays, recorded in `rationale` and in the basis), the BLAKE3.

- Exact clusters: one operation per path other than the kept one. At least one live path of the
  blob always remains outside the operation set (invariant checked at generation **and** by the
  executor against the real filesystem).
- Near clusters (re-encodes): only on an explicit choice of the member to keep; the others'
  paths are quarantined. Never proposed automatically.
- Visual clusters (Immich) and anything in a protected subtree: never (I4).
- The destination is not a tree path: it is the quarantine location computed by the executor
  (`dst_path` is null; the journal records it).

### 2.6 Removed: `copy_to_paperless`

There is no copy-to-Paperless operation (D249): a copy to another index is a second source of truth. Operation numbering is kept.

### 2.7 What is not an operation

Rename in place, tag, metadata edit, split a folder by file type, convert a file: not planned.
`rename` may come as a sugar for `move_folder` (same parent, new name) in the UI without a new kind.

## 3. The target tree

### 3.1 Layout rules

A **layout** is an ordered list of rules, from a YAML file like the marker table
(`config/tidy.yaml`, embedded default, extended by `CAFI_TIDY_FILE`; the fingerprint of the
layout is part of every operation's basis, so a change makes operations stale, §7).

```yaml
version: 1
min_confidence: 0.7          # below: no proposal, a triage card
archive_after: 18m           # last activity, for archive suggestions
protected:                   # never source nor target, in addition to the Immich subtrees
  - "home:Photos"
rules:
  - id: admin-documents
    match: { kind: thematic_block, category: administratif }   # taxonomy category canonical names
    target: "Documents/Administratif/{theme}"
  - id: documents
    match: { kind: thematic_block }
    target: "Documents/{theme}"
  - id: projects-code
    match: { kind: project, project_category: code }
    target: "Projets/{project_type}/{name}"
  - id: projects-creative
    match: { kind: project, project_category: creative }
    target: "Créations/{project_type}/{name}"
  - id: archive
    match: { op: archive_project }
    target: "Archives/Projets/{year}/{name}"
on_collision: suffix         # suffix | merge | ask (§5)
```

`match` keys: `kind`, `theme`/`category` (canonical taxonomy name or its category), `project_type`,
`project_category`, `min_confidence`, `path_prefix`, `source`. First match wins. Template variables:
`{theme}` and `{category}` (the **canonical** taxonomy name, so synonyms never fork a folder),
`{name}` (current folder name), `{year}` (year of `max_mtime`), `{project_type}`, `{source}`.
Names are sanitised by one function (`/`, NUL, control characters, trailing dot/space, reserved
names; case-folded and NFC-normalised for collision detection, kept as written for display), and a
path above `max_path_length` (default 240) is a conflict, not a truncation.

The default layout is deliberately **conservative**: it only moves a folder when the target is a
*different, better* place (not already under a folder of that theme). A tree that is already tidy
produces an empty plan.

### 3.2 Theme to folder

Only **validated** taxonomy categories name a folder (`theme_categories.status = 'validated'`). A
verdict whose theme is a pending label gets no proposal until the taxonomy is consolidated (C7
curator), and the plan's summary lists "N folders wait for a validated theme". This is the link
between the theme work and the tidying: consolidating themes is what unlocks proposals.

### 3.3 Multiple sources

> The cross-source case that matters first (a new file from a laptop inbox to the NAS, both sources of one owner, two clients) is specified in [spec 12](12-inbox-filing-and-transfer.md).

A plan lives in one **org** (spec 11) and may involve several sources, but an operation's source
and destination are in the **same source** in v1. A cross-source move (`src_source_id ≠
dst_source_id`) is a copy to another machine/volume followed by a quarantine: allowed only when both
sources are executed by the *same* client mounting both read-write (rare), otherwise not proposed.
It is **v2** (T6) and flagged `cross_source` in the model from day one so the schema needs no change.

## 4. Generation, identity and idempotence

### 4.1 Algorithm

```
for each source in scope:
    snapshot = (sources.index_changed_at, folders_built_at, layout fingerprint, taxonomy version)
    for each eligible node (folder, file_count > 0, not in a dependency directory,
                            not under a protected prefix, not inside a project):
        d = effective decision
        r = first layout rule matching (d, project info, folder)
        if no rule or d below min_confidence or theme not validated: skip (counted, with the reason)
        target = expand(r.target); if target == current path: skip
        emit op(kind, src, target, basis, rationale)
    detect conflicts (§5); order by dependency (parents' moves before children's re-targets don't
    exist: children of a moved block are inside it and not separate ops)
```

A node **covered** by an ancestor's operation produces none: the topmost proposal wins, as the
topmost project does in detection.

### 4.2 Operation identity

`op_key = (plan_id, kind, src_source_id, src_path)` is unique among non-rejected operations. Regenerating
the plan updates operations in place by key:

| situation | result |
|---|---|
| same key, same basis and target | untouched (state, edits kept) |
| same key, same basis, other target (rule change) | `proposed` again if it was `proposed`/`accepted`; `edited` keeps the user's `dst_path` and records `rule_target` |
| same key, basis changed | **stale** (§7), kept for the person to re-validate |
| key no longer proposed (the folder moved, the verdict became unknown…) | `stale` with reason `no_longer_proposed`; removed from exports; deleted from the plan only by the user or when `rejected` |
| new key | `proposed` |

Rejected operations are kept and **stay rejected** for the same basis (the user said no once); a
changed basis re-proposes them with a note.

### 4.3 Ordering and dependencies

Operations carry `seq` (the order the executor applies them) and `depends_on` (ids). Rules: a
`move_folder` to a parent created by an earlier `mkdir` (implicit, recorded in the journal); a
`merge_folders` after the moves that make its target exist; `delete_copy` operations never depend on
a move of their kept path *unless* that path is itself being moved (then the executor's check of
"the kept path still exists after the plan" uses the post-move path, computed at generation).

## 5. Conflicts

A conflict is a coded fact attached to an operation (`tidy_ops.conflicts` JSONB `[{code, severity,
detail}]`). **Blocking** conflicts stop the operation from being accepted (the review shows why and
the ways out); **warnings** are shown and accepted knowingly.

| code | severity | meaning | ways out |
|---|---|---|---|
| `dst_exists` | blocking | the target path exists in the index (file or folder) | `suffix`, `merge` (if both folders), edit the target, reject |
| `dst_taken_by_op` | blocking | another operation of the plan targets the same path | edit one, merge |
| `dst_case_collision` | blocking | target differs from an existing/other target only by case or Unicode form (NAS volumes are case-insensitive over SMB) | edit |
| `dst_inside_src` | blocking | a folder moved into itself | edit |
| `dst_in_project` | blocking | target is inside a detected project (I8) | edit |
| `src_in_project` | blocking | source is inside a project (only roots move) | none (the proposer does not emit it; the API refuses it on edit) |
| `protected` | blocking | source or target under a protected/Immich subtree (I4) | none |
| `cross_source` | blocking in v1 | source and target in different sources (§3.3) | none until T6 |
| `path_too_long` | blocking | target path or a path below it exceeds the limit | edit |
| `decision_conflict` | blocking | the verdict the operation rests on is disputed between two people (spec 11 §6) | resolve the decision |
| `kept_is_moved` | warning | `delete_copy` whose kept path is moved by another operation | recomputed automatically |
| `kept_is_last_live` | blocking | a `delete_copy` would remove the last live path of the blob outside the plan | none |
| `stale_volume` | warning | a source offline or not scanned for more than N days | rescan |
| `unreadable_below` | warning | the folder holds paths the client could not read at the last scan (C0 unreadable shield) | accept knowingly |
| `case_only_rename` | warning | source and target differ only by case on an insensitive volume | executor uses a two-step rename |

`on_collision` of the layout sets the default way out for `dst_exists`; it is applied *as a proposed
edit* (the operation arrives `proposed` with the suffixed target and the conflict recorded as
`resolved_by: layout`), never silently accepted.

## 6. States and the review

### 6.1 States

```
                 edit target
        ┌────────────────────────┐
        v                        │
 proposed ──accept──> accepted ──┴─edit──> edited ──accept──> accepted
    │  ^                  │
    │  └──reopen──────────┤
    └─reject──> rejected  └─(v2 export, execute)──> applied | failed ──undo──> undone
```

| state | meaning |
|---|---|
| `proposed` | made by the proposer, nobody looked at it |
| `accepted` | a person with the `plan` permission said yes to the operation as shown |
| `edited` | accepted **after the person changed the target** (or the collision policy); the proposal is kept in `proposed_dst_path` so the rule can learn from it |
| `rejected` | a person said no; stays rejected for the same basis (§4.2) |
| `applied` | (v2) executed and verified by the client, reported back |
| `failed` | (v2) the executor refused or failed it; the report says why; can be reopened |
| `undone` | (v2) reversed by the undo script and reported |

`stale` is **not a state** but a flag (`stale_at`, `stale_reason`) on any non-terminal operation, so a
person's `accepted` survives until the index disagrees; `accepted` + `stale` shows as "to re-check".
A transition is recorded in `tidy_op_events` (append-only: who, when, from, to, patch).

### 6.2 Review unit: the subtree

A plan is reviewed **by subtree**, never as one flat list: the review screen (spec 10 §E) shows the
tree of *targets* (the future tree) next to the tree of *sources*, with counts per node
(`proposed / accepted / rejected / blocked / stale`) and bytes. Bulk actions apply to a subtree
and to a filter: *accept all non-blocked under `Documents/Impôts` with confidence ≥ 0.9*;
*reject all `archive_project`*; *apply the suffix policy to the collisions under X*. A bulk action
creates one `batch_id` that can be undone as a whole (same mechanism as triage batches).

### 6.3 Approval and revisions (the bridge to execution)

Review ends with **approval of a scope**: `POST /plans/{id}/approve {scope: "Documents/Impôts", ...}`
(permission `approve`, spec 11). It creates an immutable **revision** (`tidy_revisions`): the exact
list of `accepted`/`edited` non-stale operations under the scope, their bases, the layout fingerprint
and a hash of the whole (`sha256`), with `approved_by`, `approved_at`. Only a revision can be
exported. Later changes to the plan never alter a revision; a new approval makes a new one. An
operation can be in several revisions only if the earlier ones did not apply it.

**v1 stops here**: a revision can be downloaded (JSON and a human-readable Markdown rendering) and its
dry-run is a rendering of what the executor would do. Nothing executes.

## 7. Versioning and staleness

Each operation stores its **basis**:

```json
{ "folder_sig": "…", "file_count": 412, "total_size": 91234567, "max_mtime": 1700000000,
  "decision_id": 8812, "decision_source": "llm", "confidence": 0.84,
  "layout": "…fingerprint…", "taxonomy": "…version…", "index_changed_at": "…" }
```

Triggers (all server-side, no client involved):

| trigger | what is re-evaluated | typical staleness |
|---|---|---|
| a rescan (C9) rebuilt the folders of a source | operations whose `src` folder's `direct_sig`/`file_count`/`total_size` differ, or that vanished | `src_changed`, `src_gone` |
| a new decision (human or model) on the node or an ancestor | operations with that `decision_id` | `decision_changed` |
| the marker table changed (C13) | folders whose detection changed (the folder rebuild already marks them) | `detection_changed` |
| the layout file or the taxonomy changed | all operations of the plan | `rule_changed`, `taxonomy_changed` |
| a conflict appeared or vanished (another op, another file at the target) | the operation | `dst_conflict` |

A stale operation keeps its state and is excluded from approval/export until **refreshed**: refresh
recomputes the proposal from the current index; if the result equals the stored operation it is
revalidated silently (`stale` cleared, an event `revalidated` recorded), otherwise the operation
returns to `proposed` with the new content and the person re-decides. The plan has a `generation`
counter bumped at each regeneration and each staleness sweep, so a client of the API can tell that
what it displays has moved (the UI shows "3 operations became stale since you opened this plan").
A rescan's `rescan_log` row gets a `tidy_stale` count.

An approved **revision is immutable and does not go stale in the database**: the executor does its
own checks against the real files (§8.3) and refuses what changed. The plan's later staleness is
informational for revisions not yet executed ("the index changed under 12 of the 340 operations of this
revision since approval").

## 8. Execution (v2): a separate module, run by the client

Everything above reads and proposes. Execution is a **separate milestone family (T5–T7)** with its
own acceptance criteria, shipped only after the review has been used on real plans, and requires an
**explicit approval of each revision**. Why the client: it has the files (sources are mounted on the
machine that runs `cafi-client`; the server may see nothing), it already hashes with BLAKE3 and reads
without trusting names, and keeping writes out of the server keeps I1 true by construction.

> **Transfers across sources.** `transfer_file` (a copy between two sources of one owner served by two different clients, spec 12) extends this
> executor: the destination client writes and signs a receipt, the source client serves the file, and the server relays the bytes
> through a bounded transient window. Their temporary files (`.cafi-xfer-*.part`, named in the journal) are the only files an executor may
> remove other than through `quarantine purge`: the T5 grep for `unlink`/`Remove` accepts exactly that cleanup (spec 12 §7). Revisions that
> contain a transfer use `scope.format` 3 (spec 12 §5).

### 8.1 Pieces

| piece | where | role |
|---|---|---|
| `GET /api/v1/plans/{id}/revisions/{rev}/export` | server | the signed revision (JSON): operations, bases, `approval {revision, approved_by, approved_at, scope, sha256, signature}` |
| `cafi-client tidy plan <file>` | client | **dry-run** (the default and only mode without `--execute`): verifies, prints exactly what would run, writes nothing |
| `cafi-client tidy apply <file> --execute --revision <sha256>` | client | runs it, journaled |
| `cafi-client tidy undo <journal>` | client | reverses a journal, in reverse order, verified |
| `cafi-client tidy quarantine {list,restore,purge}` | client | the only place anything is ever permanently removed, after the retention delay |
| `POST /api/v1/plans/{id}/revisions/{rev}/results` | server | the executor reports per-operation results; the server marks `applied`/`failed` and re-keys what moved (§8.5) |

### 8.2 Approval, twice

1. **Server side** (§6.3): a person with `approve` approves a revision of a scope. The server signs it
   (Ed25519, key in `CAFI_SIGNING_KEY`, public key delivered to clients at `connect` and pinned).
2. **Client side**: `tidy apply --execute` refuses unless **(a)** the signature verifies against the
   pinned key, **(b)** `--revision` equals the file's `sha256` (a human typed or pasted it: no
   `--yes` shortcut), **(c)** the printed summary (operation counts per kind, files and bytes moved,
   bytes quarantined, the first and last five paths) is confirmed interactively (a TTY prompt
   `type the number of operations to confirm:`; non-interactive runs need `--confirm-count N`), and
   **(d)** the dry-run of the same file was run on this machine within `dry_run_max_age` (default 24 h)
   and nothing it reported changed.

### 8.3 Per-operation protocol

For each operation, in `seq` order, **journal first**:

```
1. journal  "intent"  {op, path, expected blake3/signature}
2. verify source:  stat; for a file BLAKE3(source) == expected (streaming, bounded memory);
                   for a folder: same entry list (names, sizes, mtimes) as the basis signature,
                   plus BLAKE3 of every file with `--verify full` (default for folders < 10 GB or
                   500 files; `--verify stat` allowed above, recorded in the journal)
3. check target:   does not exist (else refuse, never overwrite); parent created (journaled mkdir)
4. act:            same filesystem: rename(2) (atomic; case-only renames in two steps)
                   other filesystem: copy into a temporary name in the target directory, fsync,
                   verify BLAKE3(copy) == expected, rename into place, then move the *original* to
                   quarantine (never unlink)
5. verify after:   target present; for a file BLAKE3(target) == expected; mtime and size preserved
6. journal  "done" {op, result, elapsed} (fsync)
```

- **Stop on first failure** by default; `--keep-going` continues with operations that do not depend
  on the failed one. A failure writes `failed` with the reason and leaves the filesystem as it was
  (steps 1–3 change nothing; a failure in 4–5 is rolled back by the undo of that one operation, which
  is itself journaled).
- **Quarantine** is `<volume root>/.cafi-quarantine/<plan>-r<rev>/<original relative path>`, on the
  **same volume** as the file (so the move is a rename and nothing is copied), with a `MANIFEST.json`
  (original path, BLAKE3, size, mtime, op id, time). `.cafi-quarantine` is excluded by the client's
  default ignore rules and is a `skip_dirs` entry of the marker table (a quarantine is never indexed,
  never classified). `tidy quarantine purge --older-than 30d` is the only deletion in the whole system.
- **TOCTOU**: the executor holds a lock file (`.cafi-tidy.lock`) in the source root, refuses to start
  when a scan is running (shared lock with `cafi-client scan`), and re-stats right before step 4;
  an mtime/size change between verify and act aborts that operation.
- **Preservation**: renames keep everything; cross-filesystem copies preserve mode, mtime (second
  precision as Cafi uses it), and extended attributes best-effort; ownership only when run as root.
  Cafi's change detection is `(size, mtime)`, so moved files keep their mtime and a rescan sees pure
  path changes (same blobs), not content changes.
- **Case/Unicode**: target comparison for conflicts used the normalised form; the executor re-checks
  against the real directory listing.
- **Limits**: `--max-ops`, `--max-bytes` per run (a plan can be run in slices, the journal makes it
  resumable), a `--bwlimit` for copies.

### 8.4 Journal and undo

The **journal** is an append-only JSON Lines file (`~/.local/share/cafi/tidy/<plan>-r<rev>/journal.jsonl`,
one `intent` and one `done` per operation, fsynced) and is the source of truth for undo and for the
report. Alongside, `undo.sh` is generated from it at the end of each run (and `tidy undo` reads the
journal directly): a readable list of `mv`/`cp` commands in reverse order, each preceded by a
`b3sum`-style check, so a person can audit or run it without Cafi. Undo refuses an operation whose
target changed since (hash mismatch) and reports it instead of forcing.

`tidy apply --resume` continues a journal with an `intent` and no `done` by *verifying the state
first* (it may have completed): the journal never lies about what it did not finish.

### 8.5 After execution

The client posts the results; the server marks operations `applied`/`failed`, and **re-keys what
moved** so nothing is reclassified for nothing: folder rows, `decisions` of the moved folders (an
append-only table: a new decision row at the new path referencing the old one, same verdict, source
`carry_over`), `classify_state`, `review_flags`, project state, duplicate members' paths follow the
next scan since they derive from `file_paths`. The next client scan then sees the old paths vanish and
the new ones appear with unchanged BLAKE3: no re-hash of content (size+mtime preserved), no re-extraction
(content is keyed by blob). The `delete_copy` quarantine appears as deletions of the copy paths.
The deletions that the C11 scoped-scan guard would refuse (a whole subtree vanishing) are
expected here: the executor's report lists the prefixes, and the server tells the client the
`--only`/`--allow-empty` flags to use for the reconciling scan, **never `--allow-empty` implicitly**.

### 8.6 Not in the executor

No network access except the server's results endpoint; no shelling out except `mv`-equivalents in
the generated `undo.sh`; no interpretation of file contents; no automatic retry of a failed operation;
no scheduling (a person starts each run).

## 9. Data model (proposed migration `00040_tidy_plan.sql`)

```sql
CREATE TABLE tidy_plans (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org_id        INT NOT NULL REFERENCES orgs(id),            -- spec 11
    name          TEXT NOT NULL,
    scope         JSONB NOT NULL,         -- {"sources":["home"], "path_prefix":"Documents", "kinds":["thematic_block"]}
    layout_hash   TEXT NOT NULL,
    taxonomy_ver  TEXT NOT NULL,
    generation    INT  NOT NULL DEFAULT 1,
    status        TEXT NOT NULL DEFAULT 'draft' CHECK (status IN ('draft','reviewing','archived')),
    created_by    INT NOT NULL REFERENCES users(id),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE tidy_ops (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    plan_id       BIGINT NOT NULL REFERENCES tidy_plans(id) ON DELETE CASCADE,
    seq           INT NOT NULL,
    kind          TEXT NOT NULL CHECK (kind IN ('move_folder','move_file','merge_folders','archive_project','delete_copy')),
    state         TEXT NOT NULL DEFAULT 'proposed' CHECK (state IN ('proposed','accepted','edited','rejected','applied','failed','undone')),
    node_type     TEXT NOT NULL CHECK (node_type IN ('folder','file')),
    src_source_id INT NOT NULL REFERENCES sources(id),
    src_path      TEXT NOT NULL,
    dst_source_id INT REFERENCES sources(id),
    dst_path      TEXT,                       -- NULL for delete_copy; the user's value when edited
    proposed_dst_path TEXT,                   -- what the rule proposed, when edited
    blake3        TEXT,                       -- files: the content this op is for
    basis         JSONB NOT NULL,             -- §7
    rationale     JSONB NOT NULL,             -- decision id, theme, confidence, rule id, kept_path, archived_by…
    impact_bytes  BIGINT NOT NULL DEFAULT 0,
    impact_files  INT    NOT NULL DEFAULT 0,
    uncertainty   REAL   NOT NULL DEFAULT 0,  -- 1 - confidence (spec 10 §A)
    conflicts     JSONB  NOT NULL DEFAULT '[]',
    depends_on    BIGINT[] NOT NULL DEFAULT '{}',
    group_id      BIGINT,                     -- bulk/sibling groups
    batch_id      BIGINT,                     -- last bulk action, for undo
    stale_at      TIMESTAMPTZ,
    stale_reason  TEXT,
    state_by      INT REFERENCES users(id),
    state_at      TIMESTAMPTZ,
    note          TEXT NOT NULL DEFAULT ''
);
-- identity of an operation (§4.2): one live op per (plan, kind, source path)
CREATE UNIQUE INDEX tidy_ops_key ON tidy_ops (plan_id, kind, src_source_id, src_path) WHERE state <> 'rejected';
CREATE INDEX tidy_ops_review ON tidy_ops (plan_id, state, impact_bytes DESC);
CREATE INDEX tidy_ops_dst ON tidy_ops (plan_id, dst_source_id, dst_path) WHERE dst_path IS NOT NULL;

CREATE TABLE tidy_op_events (      -- append-only, trigger forbids UPDATE/DELETE like decisions
    id        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    op_id     BIGINT NOT NULL REFERENCES tidy_ops(id) ON DELETE CASCADE,
    at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    user_id   INT REFERENCES users(id),     -- NULL: the proposer
    event     TEXT NOT NULL,                -- proposed, accepted, edited, rejected, reopened, stale, revalidated, approved, applied, failed, undone
    from_state TEXT, to_state TEXT,
    patch     JSONB NOT NULL DEFAULT '{}',
    batch_id  BIGINT
);

CREATE TABLE tidy_revisions (       -- immutable once inserted
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    plan_id     BIGINT NOT NULL REFERENCES tidy_plans(id),
    rev         INT NOT NULL,
    scope       JSONB NOT NULL,
    ops         JSONB NOT NULL,         -- the exact operations (copies of the rows, bases included)
    sha256      TEXT NOT NULL,
    signature   TEXT NOT NULL,          -- Ed25519 over sha256 (v2: NULL until signing is enabled)
    approved_by INT NOT NULL REFERENCES users(id),
    approved_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (plan_id, rev)
);

CREATE TABLE tidy_results (         -- v2 (T5): what the executor reported
    revision_id BIGINT NOT NULL REFERENCES tidy_revisions(id),
    op_id       BIGINT NOT NULL,
    result      TEXT NOT NULL CHECK (result IN ('applied','failed','undone','skipped')),
    detail      JSONB NOT NULL DEFAULT '{}',
    reported_by INT NOT NULL REFERENCES users(id),     -- the identity behind the client token
    reported_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (revision_id, op_id, reported_at)
);
```

Also: `rescan_log.tidy_stale INT`, and (spec 10) `dedup_reviews`, `project_states`, `triage_batches`.

## 10. API (proposed, `capability: tidy`)

All of the owner's own plans, through the credential's scope (spec 11, D248): reading needs `browse`, editing operations `plan`,
approval `approve`. JSON conventions of `docs/api.md`.

| endpoint | content |
|---|---|
| `POST /api/v1/plans` | create from `{name, scope, layout?}`; runs the proposer; returns the plan with its summary |
| `GET /api/v1/plans`, `GET /api/v1/plans/{id}` | list; summary: operations per kind/state, bytes to move, bytes to quarantine, blocked, stale, themes waiting for validation, skipped-with-reason counts |
| `POST /api/v1/plans/{id}/regenerate` | rerun the proposer (§4.2) and a staleness sweep; returns what changed |
| `GET /api/v1/plans/{id}/ops` | `state`, `kind`, `path` (prefix, on source or target side), `conflict`, `stale`, `min_confidence`, `order` (`-impact`, `path`, `confidence`), `limit`, `offset` |
| `GET /api/v1/plans/{id}/tree?side=target\|source&path=` | the tree of targets (or sources) with per-node counts and bytes, lazy, one level at a time |
| `GET /api/v1/plans/{id}/ops/{op}` | the operation, its basis, rationale, conflicts and events |
| `PATCH /api/v1/plans/{id}/ops/{op}` | `{state: accepted\|rejected\|proposed, dst_path?, collision?}`; an edit re-runs the conflict check and returns it |
| `POST /api/v1/plans/{id}/bulk` | `{filter, action, params}`; returns `batch_id` and the count; `POST …/bulk/{batch}/undo` |
| `POST /api/v1/plans/{id}/refresh` | revalidate stale operations (§7) |
| `POST /api/v1/plans/{id}/approve` | `{scope, note}`; creates a revision (`approve`) |
| `GET /api/v1/plans/{id}/revisions`, `…/revisions/{rev}` | the immutable revision; `?format=md` gives the readable rendering and the dry-run listing |
| `GET /api/v1/plans/{id}/revisions/{rev}/export` | (T4: unsigned JSON; T5: signed) |
| `POST …/revisions/{rev}/results` | (v2) executor report |
| `GET /api/v1/plans/{id}/events` | the audit trail of the plan |

CLI: `cafi-server tidy plan create|list|show|regenerate|export`, with counts only in its output.

## 11. Milestones and acceptance criteria

Each milestone: branch + PR, migrations ≥ 00040, decisions after D136, CI green, docs and tests.

### T1 — Layout, proposer, read-only plan (v1)
- `config/tidy.yaml` (embedded default, `CAFI_TIDY_FILE`), parser with the strictness of the marker table, fingerprint.
- Migration `00040` (`tidy_plans`, `tidy_ops`, `tidy_op_events`); `cafi-server tidy plan create/show`.
- **Accept**: on the fixtures after a classification with the fake model, the plan proposes exactly the
  moves the oracle manifest implies (each thematic block / project whose parent is not already its target)
  and **none** for `Photos/`, mixed folders, dependency directories, projects' insides, nor below `min_confidence`;
  generating twice gives identical operations (same keys, same order); a tidy tree gives an empty plan; every
  skip has a counted reason.
- Invariants I1, I4, I8, I9 have tests (a property test over generated trees: no operation has a source or
  target in a protected prefix or inside a project).

### T2 — Conflicts and the state machine (v1)
- The conflict codes of §5, `PATCH`/`bulk`, events, `GET …/tree`.
- **Accept**: each conflict code has a fixture that produces it (name collisions with case and NFC variants,
  two operations to one target, target inside source, long paths); blocking conflicts refuse `accepted`;
  an edit re-checks and returns the conflict list; every transition is an event; bulk undo restores states exactly.

### T3 — Staleness and versioning (v1)
- The basis, sweep on every folder rebuild/rescan, `refresh`, `generation`, `rescan_log.tidy_stale`.
- **Accept**: a scripted change of the index (file added in a source folder, decision corrected, marker table
  changed, layout edited) marks exactly the operations that depend on it; refresh revalidates the unchanged
  ones silently and returns the others to `proposed`; a rejected operation stays rejected for the same basis and
  returns with a note for a changed one; stale operations are absent from approvals.

### T4 — Dedup operations, approval, revision, dry-run rendering (v1)
- `delete_copy` from resolved clusters (spec 10 §B), `approve`, `tidy_revisions`, the Markdown/JSON rendering.
- **Accept**: a resolved exact cluster yields one `delete_copy` per non-kept path and never removes the last
  live path; near clusters only on an explicit kept member; a revision lists only accepted, non-stale operations
  of its scope, is immutable (a later edit does not change it), has a stable hash, and the rendering is
  byte-identical on re-request; a user without `approve` cannot create one.

### T5 — Executor (v2)
- `cafi-client tidy plan|apply|undo|quarantine`, journal, undo script, signature check, results endpoint, volume
  quarantine, lock with scan.
- **Accept** (on temporary trees, including a second filesystem and a case-insensitive one): dry-run writes
  nothing (checksummed tree before/after); apply moves exactly the revision's operations; every file's BLAKE3 equal
  before/after; `kill -9` at every step of §8.3 then `--resume` ends in the same final tree as an uninterrupted
  run; `undo` restores the original tree byte for byte (mtimes included); a changed source file or an existing
  target aborts its operation and nothing else; nothing is unlinked (a test greps the executor for `unlink`/`Remove`
  outside `quarantine purge`); a tampered file or a wrong `--revision` is refused.

### T6 — Carry-over, files, cross-source (v2)
- The inbox → NAS copy (two clients, relayed), its approval, receipts and differential transfer are milestones F3–F4 of [spec 12](12-inbox-filing-and-transfer.md); this milestone keeps carry-over and same-client moves.
- Re-keying after results (§8.5), `move_file` from file decisions, cross-source moves on a shared client.
- **Accept**: after apply + scan, no moved folder is reclassified and no moved blob re-extracted (request and
  processor-run counters unchanged); decisions follow with `carry_over`.

### T7 — removed (D249)
The Paperless copy no longer exists; the milestone number is kept.

## 12. Open questions

1. Layout granularity: one layout per org, or per source (the NAS home and a work share tidy differently)?
   Proposed: per org with per-rule `source` match (§3.1).
2. Should `merge_folders` be proposed at all in v1, or only created by hand from the review? Proposed: by hand.
3. Which verification default for large folder moves (`full` vs `stat`) on a NAS over NFS, where hashing 100 GB is slow:
   to be measured at T5 with the real mount.
4. Quarantine retention default (30 days) and whether the client may purge it on a schedule (proposed: no).
