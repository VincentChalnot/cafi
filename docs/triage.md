# Triage queue

Cafi has verdicts; the triage queue is how two people settle them fast. It answers "which folders must I look
at first" and lets you decide them with a key. The design is [spec 10 §A](specs/10-triage-workflows.md);
nothing here moves a file.

## The queue

A **card** is a folder worth a person's verdict: it holds files, is not inside a project, is not a dependency
directory, is not under a path another tool manages (`skip_paths` of the processors file, every folder Immich
imported from) and is **not covered**: a folder below one that a person decided as a thematic block or a
project is answered by that decision. A folder a person decided is not asked again, unless it changed a lot
since (`content_changed`): that is a re-check, at half uncertainty.

```
uncertainty = 1 − confidence            (no verdict: 1)   + 0.2 if flagged for review   + 0.2 if the model and the score disagree   (at most 1)
bytes       = size − dependency directories − subtrees a person already decided − what you cannot see
impact      = bytes × uncertainty
```

The queue is ordered by `impact`, then file count, then path. A 40 GB folder the model is 55 % sure about is a
better question than a 2 MB one it is 5 % sure about; deciding a parent removes its children. `skip` puts a card
behind the others **in your own queue** (nobody else's, and not a decision). The cursor names the last card
seen: a decided card never reappears and the list does not shift under you.

`GET /api/v1/triage/queue?source=&path=&kind=&min_bytes=&recheck=&who=me|all&limit=&cursor=`.

## The card

`GET /api/v1/triage/cards/{folder_id}`: the verdict with its reasons and prompt version, the type
distribution, up to 12 sample names, up to 6 files whose previews illustrate it (only for someone with
`content`; the route that serves them is the previews one), the decisions of the siblings and the parent's
verdict, the destination a tidy plan proposes, up to 3 validated themes close to the folder by meaning (from
the corrections people made on similar folders: only when an embedding service is configured), the number of
similar siblings, and who decided this node before.

## Deciding

`POST /api/v1/triage/decisions`: `accept` records the verdict the person reviewed as a human decision; `correct` changes
the kind and/or the theme (what is not given is kept from the reviewed verdict); `apply_to_similar_of` and `apply_to` give the same verdict
to siblings. The reviewed verdict is named by `expected_decision_id`, the `verdict.decision_id` of the card (required by `accept` and by a
partial `correct`); when it is no longer the decision in force the answer is 409 `stale_card` and nothing is recorded (D220).
A batch is one transaction taken after locking its folders, so overlapping submissions record one decision and a failed request
leaves nothing to undo (D221). Every decision carries its author and the batch id; `covered` says how many cards left the queue
because a parent was decided.
`POST /api/v1/triage/batches/{id}/undo` undoes the batch's decisions that are still the effective ones, one by
one, leaving alone a node decided again since.

**Similar siblings** (`GET /cards/{id}/similar`): same parent, not decided by a person, never under a managed
path, never into a project, and one of: the same verdict, a folder signature close by meaning (cosine over
0.85, only with an embedding service), a shared name pattern (`IMG_2041`/`IMG_2042`, `Nouveau dossier (2)`).
At most 50, the biggest first. The server recomputes the list on every decision: an id that is not in it is
refused.

## Measures

`GET /api/v1/triage/stats`: decisions per minute (a minute counts if you did something in it), cards per
minute, correction rate (corrections over corrections and accepts), undo rate, the share of bytes whose place
is settled (a human decision, or a verdict at 0.9 or above nobody disputes), the figures of dedup and plan
review, and the project catalogue (roots with a state other than `unsure`, bytes in archived projects: [projects.md](projects.md#the-catalogue)). Aggregates only: no path, name or content. You see your own counts; an administrator sees everyone's.

## In the web UI

`#/triage` shows the focused card with `j`/`k`, `a`, `c` (type a theme), `1`…`9` (alternatives), `p`/`b`/`m`, `A`
(tick the similar siblings, then press the verdict key), `s`, `z`, `?`. The dedicated front end is a later
phase.
