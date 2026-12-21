# Tidy plans

A **tidy plan** proposes how to move folders to a better place, lets people review the proposal
and approves an immutable revision of it. **Nothing executes**: Cafi never moves, renames or
deletes a file (a plan is data; the design is [spec 09](specs/09-tidy-plan.md), the executor is a
later milestone; copying a new laptop file to the NAS is specified in [spec 12](specs/12-inbox-filing-and-transfer.md)). What exists today is the proposer, the review, the staleness checks, the
approval and the dry-run listing.

## What a plan is made of

- An **operation** is one thing to do to one folder (or one file): `move_folder`, `merge_folders`,
  `archive_project`, `delete_copy` (a duplicate goes to quarantine, never a deletion). It has a
  source path, a target path, the **basis** it was proposed for, the **rationale** (the rule, the
  verdict and its confidence), its conflicts and its history.
- Its **state** is `proposed`, `accepted`, `edited` (a person changed the target) or `rejected`.
  **Stale** is a flag next to the state, not a state: the person's yes survives until the facts it
  was given for change.
- A **revision** is the accepted, current, unblocked operations of a subtree frozen under a
  SHA-256. It cannot be changed; approving again makes revision 2. Since format 2 the hashed payload holds
  the verification **basis** of each operation (D223); a revision approved before is `review_only`: readable, verifiable,
  not exportable. Edits, their conflict recomputation and approval all run under the plan's lock (D222).

## How it is proposed

The proposer reads the index, the verdicts and the **layout**; it is a pure function of them, so
the same input gives the same plan in the same order. For each folder that holds files it asks, in
this order, and counts every folder it leaves alone under one reason (visible in the plan's
summary):

| reason | the folder is left alone because |
|---|---|
| `source_root`, `empty`, `dependency_dir` | it is not something to move |
| `protected` | it is under `protected` in the layout, or Immich manages it (the `skip_paths` of the processors file, and every folder Immich imported from) |
| `covered_by_an_ancestor` | its parent already moves: only the topmost folder is an operation |
| `inside_project` | it lives in a detected project: projects move as a block |
| `project_verdict_without_project_root` | its verdict says *project* but detection finds no project root there (it is not in a project, nor a subproject of one: for instance the markers are gone since the verdict, or a person called it a project): a project moves as a block from its detected root, so there is nothing to move until the root is detected again or the verdict is corrected |
| `no_decision`, `unknown`, `mixed` | there is no placeable verdict |
| `needs_review` | a person flagged it |
| `low_confidence` | a model verdict is under `min_confidence` (a human verdict never is) |
| `kind_not_in_scope` | the plan was created with a `scope.kinds` that does not include the kind of its verdict (`project`, `thematic_block`) |
| `theme_not_validated` | its theme is not in a validated taxonomy category yet: consolidating the themes unlocks the proposal |
| `no_rule`, `empty_target` | no rule of the layout places it, or a variable of the target is empty |
| `already_placed` | it is the target or below it: a tidy tree gives an empty plan |

A human decision is never overridden. A project move needs the folder to be a detected project
root (`project_verdict_without_project_root` counts the folders with a project verdict that are not).

### The layout

`config/tidy.yaml` (also embedded in the binary) lists rules, first match wins:

```yaml
rules:
  - id: documents
    match: { kind: thematic_block }
    target: "Documents/{theme}"
```

`{theme}` and `{category}` are the **canonical** name of the validated category, so synonyms never
fork a folder. `{name}`, `{year}`, `{project_type}`, `{source}` are the others. Names are sanitised
(no separator, control character, trailing dot, reserved name) and compared case-folded and
NFC-normalised, because the volumes behind a NAS often are. Point `CAFI_TIDY_FILE` at a file to extend
it: its `rules` are tried first (an `id` of the default replaces it in place), `disable` removes
rules, `protected` adds entries, and `min_confidence`, `archive_after`, `max_path_length`,
`on_collision` replace the defaults. A mistake fails at startup. The layout's fingerprint is part of
every operation's basis: editing it makes operations stale.

## Conflicts

Each active operation carries coded conflicts, blocking or warnings, recomputed whenever the plan or
the index moves: `dst_exists`, `dst_taken_by_op`, `dst_case_collision`, `dst_inside_src`,
`dst_in_project`, `src_in_project`, `protected`, `cross_source`, `path_too_long`,
`decision_conflict` (two people decided the folder differently), `kept_is_moved`,
`kept_is_last_live`, and the warnings `stale_volume` and `case_only_rename`. A blocked operation
cannot be accepted. A collision says which way out the layout proposes (`on_collision`): `suffix`
picks a free name (`Impôts (2)`), `merge` turns the move into a merge onto the existing folder.
The conflict `unreadable_below` exists in the vocabulary and is produced by nothing yet.

## Staying true to the index

An operation is proposed for a basis: the folder's signature, size, count and last modification, the
verdict that placed it, the layout and the taxonomy. When any of them changes the operation becomes
**stale** (`src_changed`, `src_gone`, `decision_changed`, `detection_changed`, `rule_changed`,
`taxonomy_changed`, `dst_conflict`, `no_longer_proposed`), it cannot be accepted or approved, and
`POST /plans/{id}/refresh` re-bases it: silently when the proposer still wants the same thing,
otherwise back to `proposed` with the new basis (a person's edit stays in the history). The check
is one SQL statement, run when a plan is read, after a source's folders are rebuilt (the number is noted in the
rescan log as `tidy_stale`) and every ten minutes. `regenerate` reruns the proposer and matches
operations by (kind, source path): untouched ones stay, a person's target stays, a rejected folder
stays rejected until its basis changes.

## Duplicates

Deciding a duplicate cluster (`POST /duplicates/clusters/{id}/decision`) is where `delete_copy`
operations come from. `keep` puts every path that does not stay in a plan as an **accepted**
operation: an exact cluster keeps the oldest, shallowest path unless the request names others; a
near cluster needs an explicit choice; visual clusters belong to Immich. Paths under protected
folders, paths the person may not plan on and paths they cannot see are never put in the plan. At
least one live path of the kept content always stays: it is checked when the operations are made and
again with every other conflict, and an operation that would leave none is blocked. The decision is
stored by the cluster's content (the sorted BLAKE3s), so it survives a rebuild.

## Who may do what

Reading a plan needs `browse` on an operation's source; **an operation the reader cannot browse does not
exist for them**: not in lists, trees, counts, conflicts (which name no hidden operation or path),
events or revisions. Editing, bulk actions, refresh and regenerate need `plan` on the folder;
approving needs `approve`, on each operation; a revision shows the reader only the operations they may
browse (`partial`) and cannot be exported by someone who does not see all of it. The skip counts
of the proposer are given only to someone who sees the whole scope. Plans belong to the household
(organisation): anyone with access to an operation may review it, and every event names who did it.

## Commands

```
cafi-server tidy plan create --user NAME --name TITLE [--source CODE]... [--path PREFIX] [--kind KIND]
cafi-server tidy plan list|show|regenerate ... --user NAME
cafi-server tidy plan export <id> --rev N --user NAME [--md]
```

The user's grants apply. `create`, `list`, `show` and `regenerate` print counts, never paths;
`export` writes an approved revision to stdout, in JSON or as the Markdown dry-run.

## The API

[docs/api.md](api.md#tidy-plans-t1t4) and `api/openapi.yaml`; capabilities `tidy` and
`duplicates.decide`.
