# Inbox filing and transfer — from a laptop folder to a reviewed place on the NAS

Status: specification, **nothing here is implemented, and nothing here changes the NAS or any file today**.
Milestones are numbered `F1`…`F4`: `F1`–`F2` are **v1** (they read, propose and let a person review; they never write
a byte under a source), `F3`–`F4` are **v2** (an opt-in executor in `cafi-client`, behind the explicit approval of spec 09 §8).
Decisions D253–D255 in [`docs/decisions.md`](../decisions.md). Spec 09 ([tidy plan](09-tidy-plan.md)) defines plans,
operations, revisions, approval and the executor; spec 10 ([triage](10-triage-workflows.md)) the review surface; spec 11
([identity](11-identity-and-multi-user.md), superseded in part by [spaces](../spaces.md)) who a person is. This spec adds one
workflow on top of them, and the one operation they lack: moving a *new* file from where it landed to where it belongs, across
two sources of one owner.

## 0. The workflow in one page

A person works on a laptop. New files land in one folder of the laptop's source, the **inbox** (downloads, scans, exports).
Cafi, which already scans, indexes and classifies the laptop like any source, **suggests where each one belongs on the NAS**;
the person reviews the suggestions; much later, and only if they opted in, the client on the laptop copies the approved files
to the NAS, verifies them and reports.

```
 laptop (source A, owner O)                      server (no bytes of the files, ever)                 NAS (source B, owner O)
 ┌────────────────────┐   scan (metadata)        ┌────────────────────────────────────────┐
 │ Inbox/ new files   │ ───────────────────────► │ file_paths, blobs, index_queue         │
 │                    │ ◄─────────────────────── │ pull the bytes of a blob to index it   │
 │ cafi-client daemon │   gRPC pull (transient   │ (staging, deleted after processing)    │
 │                    │   staging, spec 04)      │ extraction, classification, duplicates │
 └────────┬───────────┘                          │ proposer → `transfer_file` operations  │
          │                                      │ review (owner only) → approved revision│
          │      signed revision (JSON) ◄─────── │ (a plan is data, spec 09 I2)           │
          │                                      └────────────────────────────────────────┘
          │  v2, opt-in: dry-run, confirm, then   copy → fsync → verify BLAKE3 → receipt → (optional) quarantine
          └───────────────────────────────────────────────────────────────────────────────────────────────►  new file at the target
                      the bytes go from the laptop to the NAS volume, never through the server
```

What stays true, and is tested (§9): the **server never writes** under a source and never keeps an original (it holds rows,
a transient staging area for extraction, and a transient relay snapshot for a download); a transfer is run by the client that
has the file, to a destination that client can reach, for a plan the **owner** approved; nothing is ever deleted (the only
"removal" of a source file is a move to a same-volume quarantine, optional, after the destination is proven); nobody but the
owner can see, approve or receive a transfer, space members included.

## 1. Scope and non-goals

In scope: the inbox, discovery, suggestion, review, offline behaviour, isolation (v1); the contract of the executor, its
approval, its target restrictions, its crash safety and its differential transfer (v2).

Not in scope, and not planned here: mirroring or synchronizing folders (a transfer is one reviewed file, once); the server
copying or storing originals; moving a file *between owners* (that is a space, [spaces.md](../spaces.md)); writing to a source
Immich manages (spec 09 I4); a new transport (the bytes use the filesystem the client sees: a mounted NAS share, or a local
disk); any change to the NAS, its shares, its snapshots or its users now.

## 2. Vocabulary

| Term | Meaning |
|---|---|
| **inbox** | a folder (prefix) of a source, declared by its owner as a place where new files arrive. Data, not code: a row per owner, source and folder (proposed table `filing_inboxes`, migration number allocated when F1 is implemented). An inbox is never inside a project, a dependency directory or a protected subtree (spec 09 I4, I8). |
| **target root** | a folder of another source of the *same owner* that the client's configuration names as writable for transfers (§6.1). |
| **transfer** | `transfer_file`: copy one file, identified by BLAKE3 and size, from a source path to a target path, then optionally quarantine the source. |
| **receipt** | the client's signed record that a transfer reached its destination durably and verified (§7.4). |
| **holder** | the client attached for a source (spec 05 §4, [download-relay.md](../download-relay.md)). |

## 3. v1: discovery, suggestion and review (F1, F2)

### 3.1 Discovery uses what exists

A new file in an inbox is found by the ordinary machinery, with no new protocol:

1. **Scan.** `cafi-client scan` (or the daemon's schedule, [download-relay.md](../download-relay.md)) walks the laptop source
   and sends metadata: path, size, mtime, BLAKE3, MIME. Scoped scans (`cafi-client scan --only Inbox`, milestone C11) make an inbox rescan
   cheap and decide deletions inside the scope only. The BLAKE3 is the identity of the file (architecture invariant 4).
2. **Queue.** The blob gets an `index_queue` row. A blob whose every live path is in an inbox is enqueued with a **higher
   priority** than the background backlog (the queue's `priority` column, D250: lower is first), so a file dropped now is
   readable in minutes, not behind 200 000 older rows.
3. **Pull.** The laptop is a `remote` source: the server asks the client for the bytes over the existing `Indexer` stream
   (`PullRequest`, spec 04 §2), verifies size and BLAKE3, puts them in the **transient staging area**, runs the processors
   (text, metadata, magika, previews), stores only derived data, and deletes the bytes (architecture invariant 5).
4. **Classify.** The classification worker gives the file a kind and a theme from the owner's taxonomy (milestone C7).

This is why the laptop must be **online** to be understood the first time: a file whose bytes were never pulled has a name
and a hash but no content, and the proposal says so (§3.3).

### 3.2 The proposal

A new proposer rule, `inbox`, runs after classification and produces, per inbox file (or per group of siblings that arrived
together), one operation:

| field | content |
|---|---|
| `kind` | `transfer_file` (new operation kind of spec 09 §2; states, staleness, revisions and conflicts as for every operation) |
| source | `{source, path, blake3, size, mtime}` of the inbox path (the **basis**, spec 09 I5) |
| target | `{source, path}`: a folder of the NAS and the file name (the name is kept unless the layout renames it; spec 09 §3.1) |
| `rationale` | the rule that chose the folder, in order of strength: (1) **a decided sibling**: files of the same kind and theme the owner already filed, or a folder the owner decided for this theme (a human decision, spec 09 I9); (2) **the layout**: the theme's target folder (spec 09 §3.2); (3) **a near neighbour**: the folder holding the files most similar by content (the embedding service, spec 06) or by duplicate cluster (spec 08); (4) **nothing**: no suggestion, the file waits in the inbox card for a manual destination |
| `confidence` | the verdict's confidence and the agreement of the rules; below `min_confidence` the file is not proposed (spec 09 I9) and goes to triage (spec 10) |
| `source_disposition` | `keep` (default) or `quarantine`, a proposal like any other, changed by the reviewer (§7.5) |
| `on_exists` | the conflict policy for the target (§6.3), default `refuse` |

A file that is already on the NAS (same BLAKE3 live in another path of the owner's sources) is **not** a transfer: it is a
duplicate, proposed as `delete_copy` of the inbox copy under spec 08/09 §2.5, with the NAS copy as the kept one. Two files in
the inbox with the same hash are one operation.

### 3.3 Review

The review is the triage surface of spec 10 with an **Inbox** card: the file (preview, extracted text, metadata), the
suggested folder with *why* (the rationale above, the three nearest siblings already there), the conflicts of spec 09 §5
(`dst_exists`, `dst_case_collision`, `dst_in_project`, `protected`, `path_too_long`, `stale_volume`), and one more,
`dst_shared_by_space` (warning): *this folder is, or is under, a selection of the space "X": a file filed here becomes
visible to its members*. Keys: accept, edit the folder (the same folder picker as plan edits), reject (the file stays; it is
not proposed again until it changes), skip. Accepting an operation is **not** approving execution (spec 09 I6); with no
executor installed (F1–F2) an accepted operation is a reviewed list the person acts on themselves, which is still useful.

Staleness (spec 09 §7) applies as for every operation, with the facts of a transfer: the source path's hash changed or the
file vanished (the person already filed it by hand), the target folder was removed or became a project, the taxonomy or layout
version changed. A stale operation cannot be exported.

### 3.4 Offline and partial worlds

| Situation | Behaviour |
|---|---|
| Laptop offline, never scanned the new file | nothing is known; no operation. The next scan finds it. |
| Laptop offline after the scan, bytes not yet pulled | the row is `awaiting_source`; the proposal is made from the name, size, MIME and siblings only, flagged *content not read*, with lower confidence. The pull happens at the next session of the holder (`WakeAwaiting`). |
| Laptop offline when the person reviews | allowed: review is data. The operations stay `accepted`; execution (v2) needs the laptop. |
| Laptop offline at execution | the executor *is* the laptop client: there is no execution to do. The approved revision waits; nothing on the server retries or pushes. |
| NAS (target) offline or not mounted when the client runs | the target check fails closed (§6.2): the operation is `blocked: target_unavailable`, nothing is created, a later run resumes. A source offline for more than N days is the `stale_volume` warning of spec 09. |
| Server unreachable at execution | the client has the signed revision file: it can run, journal and keep receipts locally, and posts them when the server is back (§7.4). It never needs the server to be safe. |
| Two laptops with the same inbox hash | two paths of one blob; one operation per blob and target (above); the executor transfers from the holder it runs on. |

### 3.5 Isolation

- An inbox, its files, their proposals and every operation belong to **one owner**; the proposer, the API and the executor
  refuse an operation whose source and target sources are not both owned by the approving user (spec 09 §3.3, D241, D247–D248).
  A blob is per owner (D240): a digest that exists in another person's inventory is invisible and authorizes nothing.
- **Space members are read-only and outside this workflow.** They cannot see an inbox (it is not part of a space unless the
  owner selected that folder, and the review then warns about it), cannot propose, review, approve or receive a transfer, and
  cannot make a destination of theirs: a transfer never writes into a member's own organization, a received space is not a
  target, and a space is not a source of a transfer.
- A transfer changes what a space shows only in the one way a move already does: a dynamic folder selection includes the new
  file. That is why `dst_shared_by_space` exists. A pinned file selection never follows a transfer (a different path is a
  different version, [spaces.md](../spaces.md)).
- A web token narrowed to some sources reaches no plan operation on the others (D245); an agent token is read-only.

### 3.6 What the server does and does not do

The server writes **rows**: inbox declarations, operations, revisions, receipts (§7.4). It writes no file under a source, it
stores no original and no copy of one (staging and relay snapshots are transient, private, size-capped and unlinked at
creation or after use), it receives the bytes of an inbox file only to index them, and nothing in v2 changes that: the
transfer bytes go from the file's volume to the target volume through the client.

## 4. v2: the executor in outline

The executor is **spec 09 §8 with one new operation**, not a second system: `cafi-client tidy apply` runs a signed,
approved revision; `transfer_file` joins `move_folder` and the others. Everything that spec 09 §8.1–8.6 says holds (journal
first, dry-run by default, `--revision`, typed count, lock with scans, stop on first failure, undo from the journal, results
posted to the server) unless this spec says otherwise. It is **opt-in in three ways**: the client binary is built with the
executor (a build tag, off in the default image), the machine's configuration enables it and lists its allowed targets (§6.1),
and each revision is approved by the owner and confirmed on the machine (spec 09 §8.2).

Two differences from a rename are the point of the rest of this spec: a transfer crosses volumes, so it **copies** and must
be crash-safe and verifiable (§7), and the destination may already hold an earlier version of the file, in which case copying
everything again may be wasteful (§8).

## 5. The approved revision of a transfer

Spec 09 §6.3 and D223 make a revision hash the verification basis of every operation. A revision containing a
`transfer_file` has **`scope.format = 3`** and each such operation carries, inside the hashed payload:

```json
{ "kind": "transfer_file", "schema": "transfer/1",
  "source": {"source": "laptop", "path": "Inbox/facture-edf.pdf", "blake3": "…", "size": 284719, "mtime": 1766000000},
  "target": {"source": "nas",    "path": "Documents/Factures EDF/2026/facture-edf.pdf",
             "parent_must_exist": true},
  "policy": {"on_exists": "refuse", "source_disposition": "keep", "methods": ["whole"]},
  "approval": {"revision": 7, "approved_by": "vincent", "approved_at": "…"} }
```

- **Exact source**: path, BLAKE3, size, mtime. The executor refuses a file whose hash is not the one approved, whatever its name.
- **Exact target**: source code and normalized path (spec 09 §3.1 rules); the executor never rewrites a target, and a
  folder that does not exist is created only if the revision says so (a journaled `mkdir`, spec 09 §4.3), never implicitly.
- **Conflict policy** (§6.3), **source disposition** (§7.5) and **allowed methods** (`whole`, `ranges`, `cdc`: §8) are part of
  the approval, so changing any of them is a new revision.
- **Versioning.** `schema` is `transfer/<n>`. A client refuses a revision whose `scope.format` or `schema` it does not know
  and says which version it supports. Format 2 revisions stay valid for the operations they hold; they cannot contain a
  transfer. The server never edits a revision (spec 09 §6.3).

## 6. Where a transfer may write

### 6.1 Allowed targets

The machine's configuration (not the server, not the plan) lists where the executor may create files. Everything else is
refused, whatever a signed revision says:

```toml
[transfer]
enabled = true                       # default false; the binary may not even contain the executor
[[transfer.target]]
source = "nas"                       # the Cafi source code, owned by the same person as the source of the file
root   = "/mnt/nas"                  # the mount point on this machine
allow  = ["Documents", "Archives"]   # prefixes under the source root; a target outside them is refused
```

A target is allowed only if **all** hold, checked at every run and again for each operation:

1. its source and the file's source belong to the same owner, and that owner approved the revision (§3.5);
2. the path is under an `allow` prefix, normalized (`internal/paths`), no `..`, no symlink component (resolved with
   `openat`/`O_NOFOLLOW` per component, never `realpath` then use), not under a dot-directory, not under `.cafi-quarantine`,
   not under a spec 09 I4 protected subtree (every `skip_paths` entry, every Immich-imported path), not inside a detected project;
3. **the mount is the right one.** The root holds a marker file `.cafi-target` written once by the owner with
   `cafi-client transfer init-target`, containing the source code and a random identifier that the server also knows (read
   through the revision's scope). The executor checks the marker and that the root is a mount point on another device than
   `/` (an unmounted NAS share is an *empty directory on the laptop*: without this check the "transfer" would fill the laptop's
   disk and report success);
4. the volume has room for the file plus 5 % and the temporary file (`statfs`), else `blocked: no_space`;
5. a **capability probe** (§6.2) has run on the volume in this run.

### 6.2 Capability probe

Before the first operation on a target, in the target root's private directory `.cafi-xfer/` (created by `init-target`, mode
0700 where the filesystem has modes), the executor creates, fsyncs and removes **its own** probe files to learn, and write into
the journal: atomic no-replace rename available (`renameat2(RENAME_NOREPLACE)` on Linux, `renamex_np(RENAME_EXCL)` on macOS,
`MoveFileEx` without `REPLACE_EXISTING` on Windows) or not; `fsync` honoured on file and directory; copy-on-write clone or
server-side copy available (`FICLONE`, `copy_file_range` on a filesystem that offloads it, SMB3 `FSCTL_SRV_COPYCHUNK`, NFS 4.2
`COPY`); case sensitivity; the longest path accepted. A probe that fails leaves nothing behind that it did not itself remove.
No probe, no transfer. A capability that is absent turns the matching feature off (§7.2, §8), never into a guess.

### 6.3 Conflict policy

Part of the approval, one value per operation; the default and the only one the proposer emits is `refuse`:

| `on_exists` | When the target path exists at execution | Result |
|---|---|---|
| `refuse` | whatever it holds | the operation fails `target_exists`, nothing is written |
| `skip_identical` | a file with the same size and BLAKE3 | success `already_present`, no copy, a receipt with `method: none`; any other file → `refuse` |
| `suffix` | anything | `name (2).ext`, `name (3).ext`… chosen at execution, journaled, never one that exists |
| `new_version` | a *different* file (same path, changed hash) | the old file is **moved to the target volume's quarantine** (`.cafi-quarantine/<plan>-r<rev>/…`, same rename semantics as spec 09 §8.3) **after** the new one is durable and verified, then the new one takes its name; if the swap cannot be made atomically the old file stays and the new one is delivered beside it as `suffix` and reported |

No policy ever overwrites, truncates or unlinks an existing file. `new_version` is the "same path, changed hash" case of §8.

## 7. Crash safety of one transfer

The unit is one `transfer_file`; spec 09 §8.3's journal-first discipline applies, with these steps. Every line is a journal
record (JSON Lines, fsynced) *before* the step is taken, and the journal names every temporary file the executor owns, so that
removing one of **its own journaled temporaries** is the only unlink the executor ever performs (spec 09 I3 and the T5
acceptance grep are amended accordingly: no `unlink`/`Remove` outside `quarantine purge` **and** the journaled-temporary
cleanup of §7.3).

### 7.1 Steps

```
 1. intent      {op, revision sha256, source{path,blake3,size,mtime}, target, policy, method}
 2. check       source: stat; open O_RDONLY|O_NOFOLLOW; size and mtime equal the approved ones (else abort `source_changed`)
                target: allowed (§6.1), parent exists, name free per policy; marker and probe still valid
 3. reserve     create `<target dir>/.cafi-xfer-<opid>-<nonce>.part` with O_CREAT|O_EXCL, mode of the source; journal its
                name and dev/inode. It is created in the *target directory*: same filesystem as the final name (rename is atomic)
 4. copy        stream source → .part, computing BLAKE3 of the bytes read; every R MiB (default 8) fsync the .part and journal
                `{offset, blake3-of-prefix}` (the resume point); honour --bwlimit; re-stat the source at the end: size, mtime,
                and the hash of the bytes read must equal the approved ones (else abort `source_changed`, §7.3)
 5. seal        fsync(.part); close; set mtime to the source's (second precision, spec 09 §8.3); fsync(parent directory)
 6. verify      re-open the .part *fresh* and read it back whole: BLAKE3 == approved blake3 and size equal. On a network mount
                the read-back bypasses the client page cache where the platform allows (O_DIRECT, `POSIX_FADV_DONTNEED`, or a
                new SMB/NFS handle after close); where it cannot, the receipt says `verify: "cached"` and the policy
                `[transfer] require_uncached_verify` (default true) turns that into a failure
 7. publish     rename .part → final name with the no-replace primitive (§6.2); `new_version` first moves the old file to
                quarantine, as §6.3; fsync(parent directory); journal `published`
 8. confirm     stat + (re-hash if the first verify was `cached`) the final path: BLAKE3 equal, mtime and size preserved
 9. receipt     write the receipt (§7.4) to the journal and to `receipts/<opid>.json`, fsync both; only now…
10. quarantine  …and only if `source_disposition = quarantine`: move the source to the source volume's quarantine (same-volume
                rename + MANIFEST entry, spec 09 §8.3); re-check that its BLAKE3 equals the receipt's first; journal `source_quarantined`
11. done        journal `done {op, result, bytes_sent, elapsed}`; post the result to the server when reachable (§7.4)
```

Stopping rules: a failure before step 7 leaves the final path **untouched**: the only residue is the journaled `.part`, removed
by §7.3. After step 7 the file exists, complete and verified; a failure in 8–11 never removes it (undo is a separate, journaled,
hash-checked action, §7.6).

The destination is **durable and verified before the receipt**, and **the receipt is durable before the source moves**: there
is no instant at which the only copy of the bytes is the one that is about to be moved, and none at which Cafi claims a
success it did not read back.

### 7.2 No partial file at the final name, ever

The final path appears only by the atomic rename of step 7, of a file already complete and verified. A reader of the target
(the NAS's users, Cafi's own scans, a space member's download) sees either nothing or the whole file, never a prefix. `.cafi-xfer-*.part`
files are excluded by the client's default ignore rules and by the marker table, exactly like `.cafi-quarantine` (never scanned, indexed
or classified). Where the platform offers no atomic no-replace rename (the probe says so), only `on_exists = refuse` with the
**target directory lock** is allowed: `.cafi-xfer-lock` created with `O_EXCL` in the directory for the duration of steps 2–7, the
existence re-checked under it, and the weaker guarantee recorded in the journal and the receipt (`noreplace: "locked"`); a
concurrent writer that ignores the lock can still race, which is why `[transfer] accept_locked_noreplace` is off by default.

### 7.3 Interrupted, killed, and resumed

`tidy apply --resume` continues a journal by **verifying state before acting** (spec 09 §8.4). For a transfer, by the last
journal record:

| last record | state found | resume |
|---|---|---|
| `intent`, no `.part` named | nothing written | start at step 2 |
| `reserve`, `.part` exists | partial or empty copy | re-check the source (unchanged); verify the journaled prefix: re-hash the first `offset` bytes of the `.part` against `blake3-of-prefix` **and** against the source's same prefix; equal → append from `offset` (**resume**); different, short, or the inode changed → discard (§below) and restart at step 3 |
| `reserve`, `.part` missing | removed or never created | restart at step 3 |
| `seal`/`verify` | complete `.part` | redo step 6 (a read is idempotent) |
| `publish` | final path may or may not exist | if the final path exists with the approved hash → continue at 8; if it does not and the `.part` exists → redo 7; if something else is there → `target_exists`, stop, report |
| `receipt` | receipt durable | do step 10 if asked and not done, else `done` |
| `source_quarantined` | source moved | `done`; if the source is back or the quarantine entry is missing, stop and report |

**Cleanup of an abandoned `.part`**: the executor removes a `.part` **only if** its name, directory and inode are in the journal
as its own and the operation is not `done`; it never matches by pattern and never removes a file it did not create. A source that
changed during the copy gives `source_changed`: the `.part` is removed (journaled) and the operation fails with the new facts
reported (hash, mtime), so the proposer can propose again after the next scan. `kill -9` at **any** instruction is an
accepted case (§9).

Races, in order of the steps: *source edited during the copy* (step 4's final re-stat and the hash of the bytes read: caught,
never published); *source replaced by a link* (`O_NOFOLLOW`, and the opened descriptor, not the path, is what is read);
*target created by someone else between check and publish* (no-replace rename: it fails, nothing is overwritten, `target_exists`);
*target directory removed or the share unmounted mid-copy* (an I/O error or a failed marker check on the next step: `blocked:
target_unavailable`, the `.part` stays for the resume); *disk full* (`ENOSPC` at any write or fsync fails the operation and the
`.part` is removed); *two executors at once* (the lock file of spec 09 §8.3 on the source root, plus the per-directory lock above);
*a scan running* (shared lock: the executor refuses to start, spec 09 §8.3).

### 7.4 The receipt

```json
{ "schema": "receipt/1", "op": 4121, "revision": "sha256…", "client": "laptop-3f2a", "at": "…",
  "source": {"source": "laptop", "path": "Inbox/facture-edf.pdf", "blake3": "…", "size": 284719},
  "target": {"source": "nas", "path": "Documents/Factures EDF/2026/facture-edf.pdf", "blake3": "…", "size": 284719, "mtime": 1766000000},
  "method": "whole", "bytes_read_source": 284719, "bytes_sent": 284719, "bytes_reused": 0,
  "verify": "uncached", "noreplace": "atomic", "fsync": {"file": true, "dir": true},
  "source_disposition": "keep", "journal_sha256": "…", "signature": "ed25519:…" }
```

Signed by a per-client key registered at `connect` (like the machine token, never shared). The server stores it with the
operation; it checks the revision sha256, that the BLAKE3 of the target equals the approved one, and that the client's source
and target belong to the approving owner; it **does not** accept a receipt as proof of anything about the NAS beyond "this
machine says so". The server then marks the operation `applied` and re-keys what moved (spec 09 §8.5: `carry_over`). The next scan
sees the new path with the same BLAKE3: **no re-hash of content on the NAS side beyond the scan's own, no re-extraction** (the
blob already exists), and the inbox path vanishes (or stays, if `keep`; then it is a duplicate, spec 08, and is proposed for
`delete_copy` of the inbox copy).

Receipts are queued in `receipts/` and posted when the server is reachable; the server's answer is an acknowledgement, not a
precondition of anything the client does next.

### 7.5 Optional source quarantine

`source_disposition = keep` (default): the inbox copy stays. `quarantine`: after step 9, the source is renamed into
`<source volume root>/.cafi-quarantine/<plan>-r<rev>/<relative path>` with a manifest entry (spec 09 §8.3). It is a rename on the
source volume (no copy), so it can fail only if the source changed or vanished, and then nothing is lost: the destination
already holds the verified bytes. It is never an unlink; `tidy quarantine purge --older-than` remains the only deletion in the
system (spec 09 I3). A source that cannot be quarantined (read-only volume, different volume than the quarantine root) stays
where it is and the receipt says `source_disposition: keep (quarantine refused: …)`.

### 7.6 Rollback

`tidy undo <journal>` reverses a transfer in reverse order, each step hash-checked, never forced: the source is renamed back
from the source quarantine if it was moved (refusing if something now sits at its path); the **target copy is moved to the
target volume's quarantine** (not deleted), only if its BLAKE3 still equals the receipt's (someone may have edited it on the
NAS since; then undo reports and stops). Undo of `new_version` restores the old file from quarantine only if the new one is the
one the receipt describes. A transfer that failed before step 7 has nothing to undo.

## 8. Differential transfer

Copying a 4 GiB file whose previous version already sits at the target is wasteful when only a few megabytes changed. This
section says exactly when a differential transfer pays, how it is built, and how it stays as safe as §7. It is **an
optimization of step 4**, never a different safety model: the same `.part`, the same whole-file BLAKE3 at step 6, the same
publish, the same receipt.

### 8.1 When the destination has previous bytes

Only these cases have anything to reuse:

1. **Same path, changed hash** (`on_exists = new_version`): the target holds the previous version of this very file (a document
   re-exported, a VM disk, a mailbox, a database, a log). The proposer recognizes it when the NAS path of the previous blob
   is the target path and the inbox file has the same name and a different hash.
2. **A near duplicate elsewhere** on the target volume, found by the duplicate machinery (spec 08 near clusters): a different path.
   Reuse is allowed only as a *source of chunks*, never as the target.

Everything else (a new file, nothing alike on the NAS) is a **whole** copy: there is nothing to compare and the differential
machinery must not run.

### 8.2 What a saving actually requires

Two facts decide it, and a transfer that lacks either is a whole copy:

- **The old chunk map must be known without reading the old bytes over the same link.** If the executor must read the whole
  old file from the share to learn what it contains, it moves `O` bytes in to save at most `R ≤ min(N, O)` bytes out: no gain
  (full-duplex links aside). The map comes from a **manifest** the executor wrote in the receipt of the previous transfer of that
  target (`manifest_sha256`, the manifest itself in the client's `receipts/` directory), or from a helper running on the NAS side (a
  `cafi-client` attached for the NAS source, future, not specified here).
- **The destination must be able to build the new file from its own old bytes without them crossing the link**: a copy-on-write
  clone or a server-side copy of the old file into the `.part` (probe, §6.2), after which only the *changed* ranges are written. A
  share with neither gets a whole copy: writing the new file from scratch costs `N` regardless.

Plus **the old file is the one the manifest describes**: the executor `stat`s the target and compares `(size, mtime, file id)`
with the receipt's record. A mismatch (someone edited the NAS copy) disables the differential for this operation; verifying
by reading the old file is an explicit `--verify-dest-by-reading` choice, with its cost reported.

### 8.3 The decision rule

The executor computes the **new** file's manifest locally (a local read at disk speed, parallel BLAKE3), intersects it with the
old manifest, and knows `R` (bytes reusable) **before sending anything**. It uses the differential only if all of:

- the approval allows a method other than `whole` (§5) and the probe found a clone/server-side copy (§6.2);
- the old manifest is valid (§8.2);
- `N ≥ 8 MiB` (below that the manifests cost more than the copy);
- `R ≥ max(4 MiB, 25 % of N)` — the bytes it will not send must be worth the clone and the bookkeeping;
- the estimated time with the differential is under the whole copy's (`bytes_to_send / measured_bw + clone_time(N) < N / measured_bw`, with
  `measured_bw` from the first MiB written and `clone_time` from the probe).

Otherwise `method: whole`, and the journal records which condition failed. The decision is **recorded in the receipt** (`method`,
`bytes_sent`, `bytes_reused`, `manifest_sha256`).

### 8.4 Two ways to cut, and which to use

| | **fixed verified ranges** (`ranges`) | **content-defined chunks** (`cdc`) |
|---|---|---|
| Cut | every 1 MiB at an aligned offset; each has a BLAKE3 | FastCDC with gear hash `cdc/1` (min 256 KiB, average 1 MiB, max 4 MiB, normalization 2, fixed table, versioned) cut at content; each chunk has a BLAKE3 |
| Manifest | `N/1 MiB` entries | about `N/1 MiB` entries (variable length) |
| **Overwrite in place**, same length (a changed block of a disk image, a database page) | resends only the changed ranges; precise and predictable | resends the changed chunk(s), up to 4 MiB each |
| **Append** | reuses everything before the end | same |
| **Insertion or deletion** of `k` bytes at offset `p` | everything after `p` is shifted by `k`; the ranges after `p` no longer match unless `k` is a multiple of 1 MiB: **reuses about `p`, resends about `N − p`** | the cuts after `p` re-synchronize within about two chunks: **resends about `k + 2×average` (≈ `k` + 2 MiB), reuses the rest** |
| CPU | one BLAKE3 pass | one gear pass (≈ 1–2 GB/s single core) plus BLAKE3: small next to any network |
| Predictability | trivial to reason about and to test | depends on content (a long run of equal bytes gives max-size chunks) |

Rule: **same size** (an overwrite, an append of nothing) → `ranges`; **size differs** (an insertion, a deletion, an edit that
shifted bytes) → `cdc`; the approval can force one or forbid both. This is the decision of D255, to be **re-checked by the
benchmark of §9 (F4)** before the default is set: if `cdc` does not beat `ranges` by at least 2× bytes sent on the
insertion cases of the acceptance set, `ranges` becomes the only differential method, and the spec is amended.

### 8.5 How the differential build is verified

The `.part` is made as: clone (or server-side copy) of the old target into `.part`, then for each range or chunk of the **new**
file that the old manifest does not hold, write the new bytes at its position, then truncate or extend to `N`, fsync. Reused
pieces never cross the link, so the executor **must not trust them by their manifest**: step 6 re-reads the whole `.part` and
checks `BLAKE3 == approved blake3`, exactly as for a whole copy. A single wrong byte anywhere (a stale manifest, a clone that
raced an editor of the old file, a share that lies about copy offload) fails the check.

Fallback, in this order and journaled: (1) any error in the clone, a short copy offload, a probe that stops passing, or a step 6 mismatch
→ remove the journaled `.part`, run **one** whole copy (§7) in the same operation, mark `method: whole, fallback: <reason>`;
(2) a mismatch again → `failed: verify_mismatch`, the target untouched, nothing retried (spec 09 §8.6). The differential
can make a transfer faster, never less safe or less verified.

The old file is not modified by any of it: it is only the source of a clone, and is replaced (renamed aside to quarantine, §6.3
`new_version`) only after the new file is complete and verified.

### 8.6 Interruption

A differential interrupted in step 4 resumes like §7.3: the journal holds, every R MiB, the offset and the BLAKE3 of the prefix of the
`.part`; the clone already in place counts as written content and is verified by the same prefix hash against the *expected new content*
(the new file's manifest says what the first `offset` bytes must be). A resume that cannot establish the prefix restarts with a whole
copy. The manifest of the previous receipt is only replaced when the new receipt is durable (a crash between the two leaves the
older, still-true manifest for the *old* file and the new target not yet published).

## 9. Milestones and acceptance criteria

Each criterion is a test that fails without the feature. Tests run on temporary trees, including a second filesystem and a
case-insensitive one, and never against a real source.

### F1 — Inbox, discovery, proposer (v1)
- `filing_inboxes`, the `inbox` proposer rule, `transfer_file` in plans (read-only), higher queue priority for inbox blobs,
  `dst_shared_by_space`, API and export refusal of `transfer_file` while the executor is not installed.
- **Accept**: a file dropped in the inbox of a fixture laptop source appears in the index after a scoped scan, is pulled (bytes
  verified, staged, processed, **deleted**), classified, and yields exactly one `transfer_file` with the rationale of the
  expected rule on the fixture tree; the same file with the laptop offline after the scan yields a *content not read* proposal; a
  file whose hash exists elsewhere yields a `delete_copy`, not a transfer; nothing is written under any source (the checksummed
  trees before and after are equal) and the server holds no file bytes after processing (staging empty, a grep of the server for any
  write under a source root).
- **Isolation**: a second owner with a source of the same code and a file of the same hash sees nothing and cannot approve; a space
  member with `content` access cannot read the inbox, the proposals or the plan, receives `404`, and a receipt posted with a
  member's token is refused; a narrowed token reaches no operation.

### F2 — Review (v1)
- The Inbox card, edits, `reject`, staleness of a transfer's facts.
- **Accept**: accepting, editing and rejecting update only Cafi's database; a source hash change makes the operation stale and
  blocks export; the destination warning appears for a folder selected by a space and the space's membership list is not shown to
  other users; keyboard-only flow of spec 10 works on a batch of 20 files.

### F3 — Executor, whole-file transfer (v2, opt-in)
- `transfer_file` in `tidy plan|apply|undo`, §6 and §7, receipts and their posting, `init-target`, capability probe.
- **Accept — dry run and approval**: the dry run writes nothing (tree checksums equal before and after); a tampered revision, a wrong
  `--revision`, an unknown `schema`, an unconfirmed count, and a dry run older than `dry_run_max_age` are refused; a source whose hash differs from the
  approved one is refused.
- **Accept — targets**: a target outside every `allow` prefix, under a protected subtree, through a symlink component, in a dot directory,
  on an unmounted share (marker missing, same device as `/`), on a volume without room, or whose source belongs to another owner, is refused and
  nothing is created.
- **Accept — conflict**: for each `on_exists` value on an existing target of the same content, different content, and none: the
  documented result; no existing file is ever overwritten, truncated or unlinked (a test greps the executor for `unlink`/`Remove`/`O_TRUNC` outside
  `quarantine purge` and the journaled-temporary cleanup).
- **Accept — verified and durable before the receipt**: a fault-injecting filesystem that drops unsynced writes and a share that returns
  stale cached data show that a copy whose bytes are wrong on the device is **not** published (step 6 fails), that the receipt is absent
  until step 9, and that the source quarantine is never attempted before the receipt is on disk.
- **Accept — interrupted transfer**: for a 256 MiB random file, `kill -9` is injected at **every journal record of §7.1 and at 20
  random byte offsets inside step 4**; after each kill `--resume` ends with the final tree **identical** to an uninterrupted run (same
  bytes, same mtime), exactly one receipt, no `.part`, no `.cafi-xfer-lock`, and **at no moment a file at the final name with fewer
  bytes than the source** (a watcher polling the target directory every millisecond records none); an interrupted copy resumed from a
  journaled prefix re-sends at most `R` bytes (8 MiB) more than it had written; a `.part` whose prefix hash no longer matches is
  discarded and the copy restarts; a `.part` the journal does not name is never removed.
- **Accept — races**: the source modified between step 2 and step 4's end, or replaced by a link, is never published and fails `source_changed`;
  a target created between check and publish keeps its content and the operation fails `target_exists`; the share unmounted mid-copy gives
  `blocked: target_unavailable` and a later run completes; disk full at the target removes the `.part` and fails cleanly; a scan running or a second
  executor refuses to start.
- **Accept — quarantine and undo**: with `quarantine`, the source is renamed on its own volume only after the receipt; a failure at that step keeps the verified
  destination; `undo` after the NAS copy was edited reports and stops, and otherwise restores byte for byte (mtimes included) with nothing unlinked.
- **Accept — after execution**: after the results are posted and a scan, the new path exists with the approved BLAKE3, the blob is not re-extracted
  (request and processor-run counters unchanged), the decisions carry over, and an executor run with the **server offline** completes, queues its
  receipts and posts them later.

### F4 — Differential transfer (v2, opt-in)
- Manifests in receipts, `ranges` and `cdc/1`, clone/server-side copy, the decision rule of §8.3, the fallback of §8.5.
- **Accept — it pays only when it should**: for a 256 MiB random file already at the target with a valid manifest and a cloning target:
  (a) 4 KiB overwritten at 100 MiB → `ranges` sends ≤ 1 MiB (+ manifest), `cdc` ≤ 4 MiB; (b) 1 byte inserted at 100 MiB → `cdc` sends ≤ 6 MiB, `ranges` ≥ 150 MiB (and is
  therefore not chosen for a size change), (c) 10 MiB appended → both send ≤ 11 MiB; (d) an unrelated file of the same size, a target with no clone capability, a target edited
  since the receipt (`mtime` changed), a file under 8 MiB, or `R` under 25 %: **`whole`**, `bytes_sent = N`, with the failing condition in the journal;
  (e) no manifest in any receipt: `whole`.
- **Accept — still verified**: in every case the published file's BLAKE3 equals the approved one; a manifest corrupted on purpose, a clone that returns a different byte, a
  share that lies about offload, and a reused chunk altered on the old copy after the manifest was made are each caught by step 6, produce one logged fallback to a whole
  copy, and never a published wrong file; a second mismatch fails without retry and leaves the target untouched.
- **Accept — interrupted**: the F3 interruption matrix repeated on (a) and (b), plus a `kill -9` right after the clone and right after the first range, ends identical to an
  uninterrupted run; a crash between the new receipt and the old manifest's replacement leaves a valid manifest.
- **Accept — CDC against ranges** (the benchmark that fixes the default, §8.4): on the cases (a)–(c) above and on 20 random documents with a few insertions each,
  the bytes sent, the CPU time and the wall time of both methods are recorded in `docs/testing.md`; `cdc` becomes the default for size-changing edits only if it sends at
  most half the bytes of `ranges` on the insertion cases without raising total time on the overwrite cases.

## 10. Open questions

1. **Several files that belong together** (a scan batch, an invoice and its attachment): one operation per file, reviewed together as a group in the card? Proposed:
   operations stay per file; the card groups by arrival time and by the same proposed folder.
2. **A NAS-side helper** (a `cafi-client` attached for the NAS source) would give the destination's chunk map without receipts and local verification, at the price of a
   second channel between clients. Not specified: this spec is complete without it, and the receipt manifest covers the common case.
3. **Windows and macOS semantics** (no-replace rename, `fsync` honesty on SMB): the probe (§6.2) reports and the executor degrades, but the supported-platform list for F3 is
   to be fixed with the first real runs; Linux with a mounted NFS/SMB share is the reference.
4. **Inbox naming rules** (strip browser suffixes, normalize names): a layout rule (spec 09 §3.1), not an executor feature; out of scope here.
5. **Retention of receipts and journals** on the client (default: keep, until `tidy journal prune --older-than`).
