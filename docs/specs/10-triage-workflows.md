# Triage workflows — decisions per minute, volume freed

Status: specification, nothing here is implemented. Decisions D137–D138 in `docs/decisions.md`.
Depends on spec 09 (tidy plan: the operations these workflows produce) and spec 11 (identity,
permissions: `browse`, `content`, `decide`, `plan`, `approve`).

Cafi has verdicts (C7), a review UI (C8), projects (C2, C13), duplicate clusters (C5, C12 view). What
it lacks is the **workflow** that turns them into a tidy archive fast enough that two people actually
do it: the review lists are filters, not a way of working. This spec is written **jobs first**.

## 0. The jobs

| job | who says it | what "done" looks like |
|---|---|---|
| **A. Triage** | "Tell me which folders I must look at first, and let me settle them quickly." | the bytes of the archive covered by a human decision or a confident verdict grow every session; the queue's top is always the most valuable question |
| **B. Dedup** | "Free the space the copies take, without losing the good one." | clusters resolved, GB planned then freed; nobody ever lost the last copy |
| **C. Project catalogue** | "What projects do I have, which are alive, which can go to the archive?" | every project root is `active` / `archived` / `abandoned`; archived ones have a move proposed |
| **D. Admin documents → Paperless** | "My invoices, taxes, contracts belong in Paperless, not on the NAS." | admin documents selected, copied once, never twice |
| **E. Plan review** | "Show me what the tidy would do, by area, and let me approve it area by area." | a revision approved for a subtree, every operation looked at or bulk-accepted knowingly |

Common principles:

1. **Keyboard first, mouse possible.** Every card action has one key; a person who has learned the map
   never leaves the home row. A visible `?` overlay lists the map of the current screen.
2. **One question at a time, with the evidence on the card.** No navigation needed to decide the common
   case; "open in tree" is one key away for the rest.
3. **The default action is the system's suggestion**: pressing `a` accepts it. Correcting is a second,
   deliberate step.
4. **Every action is undoable** (`z`), in the session and after (batches, §A.5).
5. **Bulk where siblings look alike**, always with a visible list the person can trim before applying.
6. **Nothing here executes anything.** Dedup and archive decisions create *proposed or accepted
   operations in a tidy plan* (spec 09); they move nothing.
7. **Measured**: each workflow has a success metric and the instrumentation to compute it (§F).

## A. Triage queue

### A.1 What is queued

A **card** is a folder worth a human verdict: eligible (C7: `file_count > 0`, not inside a project, not a
dependency directory, not under Immich-managed paths) and **not covered**: a folder below an ancestor that
a human decided as `thematic_block` or `project` is covered (the ancestor's verdict is the answer for
what is inside), so it is not asked.

```
uncertainty = 1 − confidence                 (unclassified: 1.0; human: excluded)
            + 0.2 if needs_review            (cap at 1.0)
            + 0.2 if disagreement (score vs model)
            ; a human decision flagged content_changed counts 0.5
bytes       = total_size − bytes under dependency directories − bytes under covered sub-folders
impact      = bytes × uncertainty            (ties: file_count, then path)
```

The queue is ordered by `impact` descending. Reasoning: a 40 GB folder the model is 55 % sure about is a
better question than a 2 MB folder it is 5 % sure about. `bytes` is *not* log-scaled: the point is
volume addressed per minute; a `min_bytes` filter hides the long tail on demand. Deciding a parent removes
its children from the queue (covered), which is why the order is top-down by impact, not bottom-up as the
classification itself runs.

Scope filters: source, path prefix, kind, "only what a person said" (re-checks), and
**who** (my queue / unassigned, spec 11: in a household, the partner's private folders are simply not
in your queue).

### A.2 The card

```
┌───────────────────────────────────────────────────────────────────────────────────────┐
│ home:/Téléchargements/Divers 2021        ▸ 38.2 GB · 4 120 files · 2019-03 → 2021-11  │
│ ───────────────────────────────────────────────────────────────────────────────────── │
│ Verdict   thematic_block · « Vacances » · 61 %  (llm folder.4)   ⚠ disagrees with score │
│ Why       "most files are photos named IMG_… from the same weeks…"                      │
│ Types     ████████ image/jpeg 71 %  ██ video/mp4 18 %  █ application/pdf 6 %           │
│ Samples   IMG_2041.jpg  IMG_2042.jpg  Crète 2021.mp4  billets.pdf  …(12)               │
│ Preview   [▣][▣][▣][▣]  (thumbnails, §G)                                               │
│ Context   siblings: 6 decided (4 « Vacances »)  ·  parent: Téléchargements (mixed)       │
│ Proposed  → Documents/Voyages/Vacances            (tidy rule: documents)                │
│ ───────────────────────────────────────────────────────────────────────────────────── │
│ [a] accept   [c] correct theme   [p] project  [b] block  [m] mixed   [s] skip   [?]    │
└───────────────────────────────────────────────────────────────────────────────────────┘
```

Content of a card (`GET /api/v1/triage/cards/{folder_id}`): path (source + breadcrumb), size/files/dates (without
dependency directories, with a note when there are any), verdict (kind, theme, confidence, source, reasons,
prompt version, disagreement, review reasons), MIME bars, up to 12 sample names (the C7 sampler), up to 6 previews
(spec §G, when the viewer has `content`), siblings' decisions (counts by theme), the parent's verdict, the
proposed tidy destination if a plan is active, the suggested alternatives (the 3 nearest validated themes by
embedding of the folder signature, with their cosine), `similar_count` (§A.4), and the **previous human
decision on this node and by whom** when there is one (re-checks).

### A.3 Keyboard map (queue screen)

| key | action | notes |
|---|---|---|
| `j` / `k` | next / previous card (does not decide) | the queue is a list; `Enter` opens the focused card full-screen |
| `a` | **accept** the suggested verdict | records a human decision equal to the shown verdict (kind, theme); next card |
| `c` | **correct**: open the theme chooser | typeahead over validated categories (`↑↓`, `Enter`), `Tab` cycles kind, `Esc` cancels |
| `1`…`9` | pick the *n*-th suggested alternative | shown on the card with their number |
| `p` / `b` / `m` / `u` | set the kind to project / thematic block / mixed / unknown | keeps the theme; `u` also clears it |
| `s` | skip: put the card back at the end of **my** queue (per-user, not a decision) | `S` skip for the session |
| `x` | toggle the card in the **selection** (for bulk) | `Shift+j/k` extends |
| `A` | **apply this verdict to the similar siblings** (§A.4) | opens the sibling list, `Enter` applies |
| `z` | undo the last action (stack of the session) | also `Ctrl+z`; `Z` redo |
| `Space` | toggle the preview gallery full-size | `←→` browse previews, `Esc` |
| `o` | open in the tree (new view, back with `Backspace`) | |
| `n` | add a note to the decision | free text, kept with the decision |
| `/` | search the queue (path substring) | |
| `g` then `q`/`d`/`p`/`a`/`r` | go to queue / dedup / projects / admin-docs / plan review | two-key navigation |
| `?` | help overlay | |

### A.4 Bulk-apply to similar siblings

*Similar* is computed on the server for a card (`GET /api/v1/triage/cards/{id}/similar`), never in the browser:
folders that are (1) **siblings** (same parent), (2) not yet human-decided, (3) at least one of: same
suggested theme and kind; embedding cosine of folder signatures ≥ `similar_threshold` (default 0.85, the
`decision_signatures`/`blob_embeddings` machinery of C7); name pattern shared after normalisation (`IMG_`
dates, `Nouveau dossier (n)`, a numeric suffix). Capped at 50. **Never across a protected/Immich path, never into
a project.**

`A` opens the list with a checkbox per sibling, their own current verdict and confidence, and a diff line
"« Divers » (49 %) → « Vacances »". Unchecked items are untouched. Confirming creates **one batch** (below)
of human decisions with the same verdict, each with `note: "bulk from <card path>"`. A sibling the person
did not tick is not decided.

### A.5 Decisions, batches, attribution

`POST /api/v1/triage/decisions`:

```json
{ "actions": [
    { "folder_id": 812, "action": "accept" },
    { "folder_id": 813, "action": "correct", "kind": "thematic_block", "theme": "Vacances", "note": "" },
    { "folder_id": 820, "action": "correct", "kind": "project" } ],
  "apply_to_similar_of": 812,          // optional: also these folder ids, as shown by /similar
  "apply_to": [814, 815] }
```

Returns `{batch_id, decisions: [...], covered: N}` (N = folders that left the queue because a parent was
decided). One human `decisions` row per folder (C7's append-only table, `source='human'`) with
`decided_by` and `batch_id` (spec 11 §6). `POST /api/v1/triage/batches/{id}/undo` appends the previous
effective decision of each node as a new human row **by the same user** with `note: "undo of batch"`
(append-only is kept; there is no deletion of history), or, if the node had no previous human decision,
a decision of source `marker`/`llm` is simply made effective again by recording an `undone` row that
`current_decisions` ignores (spec 11 §6.3). An undo is refused for nodes decided again since by someone else.

### A.6 API needs

| endpoint | purpose |
|---|---|
| `GET /api/v1/triage/queue?source&path&kind&min_bytes&who&limit&cursor` | ranked cards, light form (id, path, bytes, files, kind, theme, confidence, impact, flags); cursor = `(impact, id)` so a decided card never reappears and the list is stable while deciding |
| `GET /api/v1/triage/cards/{folder_id}` | the full card |
| `GET /api/v1/triage/cards/{id}/similar` | the sibling list of §A.4 |
| `POST /api/v1/triage/decisions` | §A.5 |
| `POST /api/v1/triage/batches/{id}/undo` | §A.5 |
| `GET /api/v1/triage/stats?source&since&by=user` | §F metrics |
| `POST /api/v1/triage/skips` `{folder_id}` / `DELETE` | per-user skip list |

All are scoped by the caller's grants (spec 11); `decide` is required for the POSTs; the queue and cards need
`browse`, previews on a card need `content`. Capability `triage`.

### A.7 Screens

1. **Queue** (default): the focused card large, the next 5 as one-line rows below; progress strip ("coverage
   34 % → 41 % of bytes decided in this session"); the `?` map.
2. **Card full-screen**: previews, full reasons, history of decisions on the node, full sample list.
3. **Bulk list** (§A.4).
4. **Stats** (§F).

## B. Dedup

Today's view (C12) lists clusters and members. The workflow adds **a decision per cluster**:

- Ordered by recoverable volume (`reclaimable_bytes`), `kind` tabs, unresolved by default; resolved and
  "not duplicates" hidden but reachable.
- **Card per cluster**: members side by side (size, resolution, EXIF count, path(s), date, score breakdown, the
  *likely original* badge, previews), the recoverable volume, the paths each member would lose.
- Keyboard:

| key | action |
|---|---|
| `K` | **keep the likely original**: every other path of the cluster becomes a `delete_copy` operation (quarantine) in the active plan, state `accepted`; the cluster is resolved |
| `1`…`9` | keep member *n* instead (same effect) |
| `Shift+1`…`9` | keep member *n* **and** the likely original (resolves the cluster with no operation, marked `keep_all`) |
| `d` | open the diff view of two members (side by side, metadata diff: resolution, EXIF fields, size) |
| `N` | **not duplicates**: remember it so a rebuild never resurfaces this exact set |
| `s`, `j`/`k`, `z`, `?` | as in triage |

- Exact clusters have one member per path of one blob: `K` keeps the oldest-shallowest path; other keys pick the
  path to keep. At least one live path stays outside the quarantine set (spec 09 §2.5, enforced twice).
- Near clusters: members are different blobs; `K` quarantines the paths of the others. Because they are *different
  files*, `K` on a near cluster asks for confirmation the first time per session (`Enter` to confirm, with the
  sizes freed), and a cluster whose members live in a protected/Immich subtree is read-only ("handled by Immich").
- A cluster decision is stored in `dedup_reviews` and **survives rebuilds**: the key of a cluster is the sorted
  set of its BLAKE3s (near/visual) or the blob (exact), so a rebuild with a moved threshold that yields the same
  set finds the decision; a changed set is a new cluster.
- API: `POST /api/v1/duplicates/clusters/{id}/decision` `{action: keep|keep_all|not_duplicates, keep: [blake3|path…],
  plan_id?}` — the plan defaults to the user's active plan, created on demand. `GET /api/v1/duplicates/reviews`.
  Capability `duplicates.decide`. Needs `decide` (the review) and `plan` (the operations).
- **Success**: GB planned (operations accepted) and GB applied (v2), clusters resolved per minute, share of recoverable
  bytes resolved, **zero** cases of a cluster left with no live copy.

## C. Project catalogue

The projects list (C2/C13) becomes a catalogue with a **state**:

```
project_states(source_id, path, state: active | archived | abandoned | unsure, note,
               decided_by, decided_at)        -- append-only history like decisions; latest wins
```

- The list adds, per project: last activity (`max_mtime`), size, type, "no change for N months" (the tidy rule's
  `archive_after`), the state, and the flag "no manifest" for the C13 dependency-dir candidates.
- **Suggestions**: a project idle for `archive_after` is suggested `archived` (a badge, never an automatic state);
  `needs_review` candidates go first.
- Keyboard: `j/k`, `a` set **active**, `r` **archived** (retired), `x` **abandoned** (candidate for archive *and*
  size review), `u` unsure; `Space` preview of the README/first page if any; `o` open; bulk with `x` selection
  (`Shift+j/k`), then the state key applies to all selected.
- Setting `archived` creates (or updates) an `archive_project` operation in the active plan (`proposed`, with
  `archived_by`); undoing the state withdraws a not-yet-approved operation.
- API: `GET /api/v1/projects?state=&idle_for=` (extends the existing list), `PUT /api/v1/projects/{folder_id}/state`.
- **Success**: share of project roots with a non-`unsure` state; bytes sitting in archived projects.

## D. Administrative documents → Paperless

Goal: find the documents that belong in a document manager, select them, and **copy** them (never move) to
Paperless. Cafi does not run Paperless; it prepares and, v2, copies into its consume directory (spec 09 §2.6).

- **Candidates**: files (PDF, images, `docx/odt`) in folders whose verdict falls in a taxonomy category flagged
  `paperless: true` (a boolean on `theme_categories`, set in the taxonomy screen: *Impôts*, *Factures*, *Santé*,
  *Contrats*, *Banque*…), plus any file a person adds. Exclusions: already in Paperless (below), inside projects,
  Photos, duplicates beyond the kept path (a cluster of identical invoices sends **one** file).
- **Already in Paperless**: an optional read-only integration (`[paperless] url, token_env`) that lists document
  checksums; Paperless stores a content hash of the original (SHA-256/MD5 depending on version), Cafi stores
  BLAKE3. So the comparison needs Cafi to also compute that hash for candidates (a processor, only for candidates:
  cheap), **open question 1**. Until then, "sent" is tracked in Cafi (`paperless_sent`).
- **Queue**: card = the document's first page preview (§G), extracted text excerpt, suggested type/title/tags from
  the folder verdict and the text (informational), the folder context.
- Keyboard: `p` **send** (adds a `copy_to_paperless` operation, `accepted`), `n` **not an admin document** (remember,
  per file), `P` send the **whole folder** (every candidate in it, after a count confirmation), `t` edit title/tags,
  `z`, `j/k`, `?`.
- API: `GET /api/v1/paperless/candidates?source&path&limit&cursor`, `POST /api/v1/paperless/decisions`
  `{blake3s|folder_id, action: send|not_admin}`. Needs `content` (to see previews/excerpts) and `plan`.
- **Success**: documents selected per minute; share of candidate documents settled; duplicates sent = 0.

## E. Plan review

Screens over a tidy plan (spec 09): this is where proposed operations from A (via verdicts), B and C are
reviewed together **by subtree**, then approved.

1. **Overview**: counts per kind and state, bytes to move, bytes to quarantine, blocked, stale, "N folders wait
   for a validated theme" (link to the taxonomy), per top-level target folder.
2. **Before/after trees**, side by side, one level at a time: source tree with what leaves each node; target tree
   with what arrives; counts and bytes per node; click selects the operations of the node.
3. **Operation list** of the selected subtree: filter (state, kind, conflict, confidence), each row =
   `from → to`, kind badge, impact, confidence, why (rule + verdict), conflicts.
4. **Conflicts panel**: blocking first, with the ways out as buttons (`suffix`, `merge`, `edit target`, `reject`).
5. **Approval dialog**: scope = the selected subtree, shows exactly what the revision will contain (counts, bytes,
   the list), refuses with stale/blocked/proposed operations in scope unless they are excluded, and asks for the note.

| key | action |
|---|---|
| `j/k` | next/previous operation |
| `a` / `r` | accept / reject the operation (`proposed` → `accepted` / `rejected`) |
| `e` | edit the target (inline path editor with completion from the target tree) |
| `A` / `R` | accept / reject **all non-blocked operations of the subtree matching the current filter** (count confirmation) |
| `f` | refresh stale operations of the subtree |
| `Enter` / `Backspace` | descend into / go up a node of the tree |
| `Tab` | switch focus tree ↔ list ↔ conflicts |
| `Shift+A` | open the approval dialog for the subtree (needs `approve`) |
| `z`, `?` | undo last action (bulk or single), help |

- Success: operations decided per minute (single and bulk), share of operations accepted that were never
  edited, time from plan creation to first approved revision, stale rate (operations that went stale before
  approval).

## F. Metrics and instrumentation

Computed from existing append-only data plus `triage_batches`, `tidy_op_events`, `dedup_reviews`; exposed by
`GET /api/v1/triage/stats` (and per workflow) and shown on the stats screen and the dashboard.

| workflow | metric | definition |
|---|---|---|
| A triage | **decisions/minute** | human decisions ÷ active minutes (a minute is active if it has an action; idle > 60 s ends a minute), per user and per session; bulk counts each folder and also reports *cards/minute* |
|  | **coverage** | bytes under a human decision, or a verdict ≥ 0.9 not disputed ÷ total bytes (dependency directories and protected paths excluded) |
|  | **correction rate** | corrections ÷ (corrections + accepts): how good the model is on the part people look at |
|  | **undo rate** | undone ÷ decisions |
| B dedup | **volume freed** | `reclaimable_bytes` of resolved clusters: *planned* (operations accepted), *approved*, *applied* (v2) |
|  | clusters/minute, share of recoverable bytes resolved, last-copy refusals (must stay 0 *by construction*: a test, not a hope) | |
| C catalogue | projects with a state ÷ projects; bytes in `archived` | |
| D Paperless | documents settled/minute; sent; "not admin" rate | |
| E plan review | operations/minute; first-approval latency; stale-before-approval rate; bulk share | |

Targets to be **validated on real use**, not promised: triage ≥ 4 decisions/minute single, ≥ 20 folders/minute with
bulk on similar siblings; coverage from the current state to ≥ 80 % of bytes within a few sessions;
dedup ≥ 10 clusters/minute on exact clusters. The first sessions' numbers replace these hypotheses in a
decision record.

Privacy: metrics are aggregates per user/session, no paths, no names (a household partner sees each other's
counts only if the setting allows).

## G. Previews (requirement for A, B, C, D)

Cards need something to look at. The duplicates view (C12) records that **the API serves no image content**;
this requirement lifts that restriction with a bounded, safe route. Capability `previews`.

### G.1 Kinds

| kind | for | produced by (server-side, in the processor sandbox of C4) |
|---|---|---|
| `thumb` | images outside Photos/: 256 px (long edge) | an image tool (libvips `vipsthumbnail`/ImageMagick with policy limits) or Go decoders for JPEG/PNG/WebP; **EXIF/GPS stripped**, auto-oriented, output WebP/JPEG |
| `page` | PDF: first page, 768 px | `pdftoppm -f 1 -l 1` (poppler, already in the toolchain image) |
| `poster` | video: one frame at ~10 % of the duration, 512 px | `ffmpeg -ss … -frames:v 1` with `-t`/`-fs` limits |
| `preview` | larger variant (1024 px) of the three | same |
| `immich` | photos in Photos/ | **proxied** from Immich's `GET /api/assets/{id}/thumbnail?size=thumbnail\|preview` with the C3 API key; the asset id comes from the importer's tables |

Never generated: SVG/HTML/anything that executes in a browser, encrypted or password-protected PDFs, formats not
on an allow-list (JPEG, PNG, GIF first frame, WebP, HEIC if the decoder is present, TIFF, BMP, PDF, MP4/MKV/MOV/WebM).
Documents other than PDF (docx/odt) show their **text excerpt** (already extracted), not a render.

### G.2 Route

`GET /api/v1/blobs/{blake3}/preview?kind=thumb|page|poster|preview` → the image bytes (`image/webp` or
`image/jpeg`, never the original's type), or a JSON error:

| code | status | meaning |
|---|---|---|
| `preview_forbidden` | 403 | no `content` grant on any live path of the blob, or only paths in denied subtrees (spec 11) |
| `preview_unavailable` | 404 | no readable bytes: a `remote` source whose content was never pulled; a pull is queued at low priority (`reason: queued`) and `Retry-After` says to come back; or the format is not supported (`reason: unsupported`) |
| `preview_too_large` | 413 | input over `max_input_bytes` (default 512 MB; PDFs 200 MB; video 8 GB since only a frame is read, but the file must be *seekable locally*) |
| `preview_failed` | 422 | the tool refused or timed out (recorded, not retried before `retry_after`); the card shows a generic icon |

Browsers cannot send `Authorization` on `<img>`, so responses that include previews carry **signed URLs**:
`preview_url: "/api/v1/blobs/{b3}/preview?kind=thumb&u=<user>&exp=<unix>&sig=<hmac>"`, HMAC-SHA256 over
`blake3|kind|user|exp` with a server key, **5-minute** expiry, bound to the user (revocation of the user or of a
grant still applies at serve time: the signature only replaces the bearer, the ACL check runs on every request).
Direct bearer access works too (CLI, tests).

### G.3 Safety bounds

- **ACL per blob**: allowed if at least one *live* path of the blob lies in a source and subtree on which the
  caller has `content`. The response never reveals which path allowed it. A blob only reachable through paths the
  caller cannot see is `403`/`404` indistinguishably.
- **Bounds**: output max 1024 px and 512 KB (re-encoded at lower quality above), input limits above, a decode
  pixel budget (`max_pixels`, default 100 MP, against decompression bombs), CPU time 20 s, memory via the sandbox
  `RLIMIT_AS`, one generation per blob/kind at a time (singleflight), a global concurrency (default 2).
- **Where it runs**: the same `Runner` and sandbox as the content processors (private directory, resource
  limits; the network is denied by the deployment, not by the sandbox: `docs/processors.md`). Bytes come from a
  `local` source file copied to a private snapshot **verified against the BLAKE3** and the only thing read afterwards
  (like the duplicates provider: a file changed since the scan is `changed`, never previewed
  as the blob it used to be) or from the staging store; for photos from Immich, nothing is read from the NAS.
- **Cache**: a derived-artifact store keyed `(blake3, kind, generator_version)` on disk with an LRU bound
  (`previews.cache_size`, default 2 GB) and negative caching of failures. Safe to delete at any time.
  `ETag` is the key; `Cache-Control: private, max-age=31536000, immutable` (content-addressed).
- **Headers**: `Content-Type` forced from our output, `X-Content-Type-Options: nosniff`,
  `Content-Security-Policy: sandbox; default-src 'none'`, `Content-Disposition: inline`.
- **Privacy**: GPS and EXIF removed from every preview; **nothing about content, names or paths is logged**
  (counts only, as the duplicates and pdfeval commands); every serve is auditable by blob hash prefix at
  `audit` level, not by path.
- **Not a download route**: there is no route that returns the original bytes. (A download needs its own
  decision, `content` grant, rate limit and audit; not planned.)
- Rate limits: per user (default 120/min), and a daily generation budget for cache misses.

### G.4 Acceptance

Generates each kind on the fixtures (JPEG, PNG, PDF, MP4, scan PDF) with the expected dimensions; refuses SVG, a
decompression bomb, an over-limit input, a file changed since the scan; a user without `content` gets 403 for a blob
visible to others; EXIF/GPS absent from output (parse the bytes); a signed URL expires, is bound to its user, and
stops working when the grant is removed; Photos/ blobs are served by proxy and **no** call reads the file from the
NAS; cache hit does not re-run the tool; no log line contains a path or a name.

## H. Milestones

| id | content | accept |
|---|---|---|
| **V1 previews** | spec 10 §G (routes, sandbox, cache, signed URLs, Immich proxy) | §G.4 |
| **V2 triage queue** | queue, card, decisions with batches and undo, similar siblings, stats, keyboard UI | impact order verified on the fixtures; a decided parent removes children; batch undo restores effective decisions; a second user's decision on the same node follows spec 11 §6; keyboard map tested (component tests on the key handler) |
| **V3 dedup decisions** | `dedup_reviews`, cluster decision, operations into the plan | spec 09 T4 criteria; resolved clusters survive a rebuild; "not duplicates" survives |
| **V4 project catalogue** | `project_states`, suggestions, archive operation | states append-only; archive proposal created and withdrawn; idle suggestion deterministic |
| **V5 admin documents → Paperless** | candidates, `paperless` flag on categories, decisions; execution is spec 09 T7 | candidates exclude projects/Photos/duplicates; decisions idempotent |
| **V6 plan review UI** | spec 09 T2–T4 screens | the keyboard map; approval dialog refuses stale/blocked |

V1 can start now (nothing depends on it). V2 and V6 need spec 11's permission and attribution layers (I2, I3) at
least in their "single household" form.

## I. Open questions

1. The hash Paperless uses for already-present documents (§D): compute it for candidates, or call Paperless's
   upload dedup and accept a rejected duplicate?
2. Should triage ever auto-accept (≥ 0.95 and "similar siblings all human-confirmed")? Proposed: **no** in v1; a
   configured threshold for a later "auto-confirm and show me the sample" mode.
3. Thumbnails of videos from `remote` sources need the file pulled: acceptable at low priority, or restrict
   video posters to local sources?
