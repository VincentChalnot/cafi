# Classification

Cafi decides what each folder of a source *is*, so that the owner can later
reorganise a whole tree by theme (plan decisions 7, 8, 9, 13, 14):

- **`project`**: one unit of work that stays together (a repository, a video
  project, a thesis). Detected by markers first (`docs/projects.md`), by the
  model when there is no marker.
- **`thematic_block`**: everything below belongs to one theme (invoices, holiday
  photos, a course).
- **`mixed`**: several themes, or a container. The files directly in it are then
  classified one by one, in batches, with the context of the folder.

The model is a chat model behind an OpenAI-compatible endpoint (llama.cpp's
`llama-server` on the desktop GPU, vLLM, OpenAI), with output constrained by a
JSON schema. It is configured in the AI file (`CAFI_AI_FILE`, `[llm]` and
`[classify]`, reference in `config/ai.toml`).

## Running it

```sh
cafi-server classify enqueue --source home            # queue every folder worth a verdict
cafi-server classify run                              # work the queue, bottom-up; waits for an absent endpoint
cafi-server classify status
cafi-server classify summary --source home --path Factures/2021   # what the model would see
```

`serve` works the queue itself when `[classify] run = true`. Enqueueing is always
explicit. Folders inside a project (and nested project roots) are not queued:
a project is classified as a whole, from its root.

Order is **bottom-up**: a folder is taken only when no folder below it is still
waiting, so the decisions on its children are in its summary. `classify
prioritize --source home --path Photos` puts a subtree ahead of the rest.

## The endpoint comes and goes

The model lives on a machine that is not always on. The client treats an absent
endpoint, a connection refused, a request cut in the middle of the answer, a
timeout, a model still loading (503), 429 and 5xx all the same way: the folder
goes back to the queue **untouched** (no attempt counted), the worker asks the
endpoint every `poll_interval` (60 s) with no time limit, and resumes when it
answers. Nothing is failed because of the endpoint. Processing is idempotent
(below), so a cut request is simply made again.

Requests are serialised (`concurrency = 1`). A request over `timeout` is cut
and requeued.

An answer that arrives but cannot be used (invalid JSON, a value outside the
schema, a truncated answer, a block without a theme) is asked **once more** with
the reason; if it fails again the folder gets a decision of kind `unknown`
marked *to review* (not guessed, not failed), and `classify enqueue --force` tries
again later. A request the server rejects (4xx) is counted as an attempt and the
folder fails after `max_attempts`.

## Decisions

`decisions` is append-only (a trigger refuses updates). Each row: node (folder
or a file of a mixed folder), kind (`project`, `thematic_block`, `mixed`, `file`,
`unknown`), theme (French), confidence, reasons, **source** (`marker`, `llm`,
`human`), prompt version, model, input hash, summary version, *needs review*,
date. The view `current_decisions` gives the effective one: **a human decision
beats everything**, otherwise the latest.
The effective decision of every *folder* is also stored, in `folder_current_decisions`
(one row per folder: the id of the decision that wins). It is derived, never edited: triggers
recompute a folder's row in the transaction that writes a decision or an undo (and a source's rows when its
decision policy changes or it is retired), so the lists that read many folders at once do not
recompute it. `cafi-server classify rebuild-current [--source S]` recomputes it from the history
(`--check` only counts the folders where it differs). D301.

- `marker`: the baseline verdict on a detected project root (theme from the tool:
  "Montage vidéo", "Développement logiciel"...), recorded before the model runs.
  A weak marker (a lone Makefile) is *to review*. The model then judges the root
  too (it gives the theme); if it disagrees with strong markers the decision is
  flagged.
- `llm`: needs review when confidence is under 0.5.
- `human`: `classify correct --source home --path P --kind thematic_block --theme "Factures"`.
  A human folder is never sent to the model again, and its signature (path, types,
  a few names) is embedded: the nearest corrections to a folder become its
  **few-shot examples** (fallback without an embedder: the corrections nearest in the
  tree, then the most recent).

**Idempotence.** The model is not asked again for a node when a verdict exists
with the same input hash (the summary text), prompt version and model. The same
key is a unique index, so even a race adds nothing.

## What the model sees

A bounded JSON summary, versioned (`summary_version`), at most `max_chars`
(12 000) whatever the folder holds (`classify summary` prints it):

- the path with every segment marked **informative or generic**. Generic names
  ("Nouveau dossier (2)", "tmp", "Divers", "Téléchargements", `IMG_2041`, hashes,
  bare numbers...) come from a built-in list plus heuristics, extensible with
  `generic_names` / `generic_patterns`;
- the figures: counts, size, top MIME types, oldest and newest file;
- a **representative sample of names** (shares per extension, spread evenly over
  the sorted names);
- short **excerpts** of the text of a few files (one per extension);
- the **decisions already taken on the child folders**;
- the **project detection** result (type, markers, confidence, and the review
  reason of a candidate known only by its dependency directory);
- the **dependency directories** below the folder (`vendor`, `node_modules`…) by name,
  number of directories and files only: their files are out of the figures, the
  names and the excerpts, and the sub-folder entry is flagged `dependency_dir`
  (they are never classified: [projects.md](projects.md#dependency-directories));
- the validated theme vocabulary, and the few-shot examples.

If it is too long, the least valuable parts go first (excerpts, names,
children, examples). The coherence score is *not* shown to the model, so that
disagreeing with it means something.

## Prompts

English, in `internal/classify/prompts/` (`folder.md`, `files.md`), first line
`version: folder.4`. **Editing a prompt means bumping its version** (a test pins
the text of each version). An instance overrides them with files of the same
name in `[llm] prompts_dir`; the version of an override is its own version line
plus a hash of its text (`folder.2+local.1a2b3c4d`), so a local edit never
passes for the version it came from. `classify prompts` shows what is in use.

## Reclassifying with a new prompt, and comparing

```sh
cafi-server classify reclassify --source home --path Projets --prompts-dir ./my-prompts
cafi-server classify compare --source home --path Projets --a folder.4 --b folder.9+local.1a2b3c4d
```

Old and new verdicts both stay on record (the new one is the effective one);
`compare` lines them up per folder: same kind, same theme (same label or same
category), the confusion between the two versions, mean confidence, how many are
*to review*, and the folders that differ.

## Coherence

Computed without the model, stored in `coherence` next to the verdict:

- **theme share**: the weight (files) of the dominant theme among the children,
  theme labels grouped by the meaning of their embeddings (`theme_similarity`;
  exact label without an embedder); a mixed or undecided child weighs against;
- **date range**: `exp(-span / date_scale_days)`;
- **name prefixes**: the share of names starting with the same two words
  (ignoring generic starts such as `IMG_`).

Their weighted mean is the score; at or above `threshold` the folder is a
**candidate `thematic_block`**. A parent whose children (at least two) are all
blocks (or projects) of the same theme is a candidate too (`same_theme_children`).
When the verdict and the score disagree (`candidate_vs_llm`: candidate but the
model says mixed; `low_vs_block`: score under `low_threshold` but the model says
block) **both are kept** and the disagreement is flagged: it is a review list,
not a decision.

## Rescan

The nightly rescan of the plan (decision 17), end to end:

1. **The client rescans on a schedule**: `cafi-client scan --schedule 03:00` (every
   night, local time) or `--schedule 6h`; it stays running, a failed scan is tried
   again after `--retry` (15 min), and `--run-now` also scans at startup. Only the
   files whose size or mtime moved are read again and synced.
2. **The server recomputes the folders** of the source (as after any session). Each
   folder now has a signature of what it holds directly (names, contents,
   mtimes).
3. **What changed is found** by comparing it with the baseline taken when each
   folder was classified: the folders whose own files changed, the new folders
   with no verdict, and the parents of folders that vanished.
4. **Those folders and all their ancestors go back in the queue**, nothing else
   (bottom-up as ever). The model is still not asked again for an input it already
   answered: a file edited in place changes the signature but nothing the model
   sees, so it costs no request.
5. **Human decisions are never overwritten.** A folder a human decided is not sent
   to the model; if it changed by at least `[classify.rescan] human_change`
   (default 0.3: the biggest of the share of files added or removed, the share of
   names that differ, the change of size), the decision is **flagged to review**:
   the folder shows `needs review` (reason `content_changed`) in the tree, the
   Review list and the export, the decision itself stands, and *Validate* confirms
   it again (or *Correct* replaces it), which closes the flag.

A change of the marker table (an upgrade, `CAFI_MARKERS_FILE`) is a change too: the
folder rebuild compares each folder's project detection with the previous one and
marks the snapshot of those that differ, so they and their ancestors are queued
(that is how the folder above a `vendor/` tree gets its verdict after an upgrade),
and the decisions of folders that are no longer worth one (inside a project or a
dependency directory now) stay on record but no longer count in the theme usage.

A source that was never classified is left alone: a rescan is not a way to start
classifying. `cafi-server classify rescan --source home` does steps 2–4 by hand
(and reports what changed); `[classify.rescan] enabled = false` turns the
automatic requeue off. Folders classified before this existed take their
present state as the baseline at their first rescan.

## Themes

Theme labels are free text. `classify taxonomy consolidate` groups the labels of
the effective decisions by the meaning of their embeddings into **categories**
(canonical name + synonyms), all *pending*. `taxonomy list`, `validate`,
`rename`, `merge`, `reject`: only validated categories are offered to the model
as the vocabulary to reuse. A merge pins its labels.

### Whose themes (D245, D246)

**D245. The taxonomy belongs to one owner.** A source belongs to one user and
each user organises their own archive: categories, labels and label embeddings
carry `owner_id` (migration 00083) and are unique per owner, so two owners can
both have a "Factures". Everything that reads the taxonomy is keyed by the owner
of the source it works on, and filtered in SQL before any aggregate:

- the classification worker takes the owner with the folder it claims
  (`ClassifyClaim.OwnerID`): the vocabulary offered to the model, the label
  embeddings behind the coherence score, and the few-shot examples (human
  decisions of the *same owner's* sources only) never cross owners;
- consolidation, `taxonomy list/validate/reject/rename/merge`, label moves and
  the label counts of the taxonomy view act on the caller's taxonomy; an id from
  another owner is "not found", also at the SQL level (`WHERE owner_id = …`);
- the tidy proposer reads folders and taxonomy for the plan's owner
  (`TidyNodes`, `TidyTaxonomy`); the review lists, counts and dashboard are
  compiled from the caller's scope, which since owner-only authority holds the
  caller's own sources (and the theme counts add the owner filter anyway);
- spaces shared with a user are search-read-only: they add nothing to their
  taxonomy and are never classified for them;
- consolidation reports counts over the whole taxonomy, so a credential narrowed
  to part of the archive cannot run it; it can still read and edit what it sees.

Operator commands take `taxonomy --owner USERNAME`; with one source owner it is
inferred. `classify eval` and `pdfeval` use the taxonomy of each source's owner.

**D246. The state of the model endpoint is kept per owner.** `llm_state` has one
row per owner (migration 00084), written by the worker while it works on that
owner's folders, so a dashboard shows what was seen for the caller's own queue.

*Upgrade.* On an installation with a single owner of sources (additional login
accounts do not count) the existing categories, labels, embeddings and endpoint
state become that owner's. With several owners the legacy taxonomy cannot be
attributed: its rows stay without owner (invisible to everyone, kept for an
operator), the label embeddings (a cache) are dropped, and the endpoint state is
dropped; owners rebuild theirs with `taxonomy consolidate`. Down refuses to merge
several owners' taxonomies.

## Evaluating

`cafi-server classify eval --source S --manifest manifest.json` scores the
effective decisions of a source holding the **fixtures tree**
(`docs/fixtures.md`) against its manifest: confusion matrix on `kind`, theme
agreement (same label, a manifest alias, or the same category), how the
coherence candidates compare with the expected blocks, the list of misses.

- **CI** runs it against `internal/fakellm` with an oracle that answers from the
  manifest: it proves that nothing is lost between the index and the decision
  (summary, queue order, storage), and that a model wrong on purpose shows up in the report.
- **On demand, with a real model**: `CAFI_EVAL_LLM_URL=http://desktop:8080 go test
  -v -run RealEndpoint ./internal/classify` loads the fixtures tree in a test
  database, classifies it with your endpoint and prints the report
  (`CAFI_EVAL_MIN_KIND`, `CAFI_EVAL_PROMPTS_DIR`). Or, on a real instance: scan the
  fixtures with the client, `classify enqueue` + `run`, then `classify eval`.

### Results on a real model

Run on the fixtures tree with `qwen3.6-35b` (llama.cpp): kind 57/59 (97 %), theme
agreement 37/46 (80 %), no unusable answer, about 850 folders/hour. The runs, what
they changed in the prompt and the limits of this evidence are in `decisions.md`
D89–D90. For a reasoning model set `[llm.extra_body.chat_template_kwargs]
enable_thinking = false` (see `config/ai.toml`).
