# Inbox filing and transfer — from a laptop folder to a reviewed place on the NAS

Status: specification, **nothing here is implemented, and nothing here changes the NAS or any file today**.
Milestones `F1`…`F4`: `F1`–`F2` are **v1** (they read, propose and let a person review; no byte is written under a source),
`F3`–`F4` are **v2** (an opt-in executor in `cafi-client`, behind the approval of spec 09 §8). Decisions D260–D262 in
[`docs/decisions.md`](../decisions.md). Spec 09 ([tidy plan](09-tidy-plan.md)) defines plans, operations, revisions, approval and
the executor; spec 10 ([triage](10-triage-workflows.md)) the review surface; [identity](../identity.md) and
[spaces](../spaces.md) who a person is and what sharing is. This spec adds one workflow and the one operation they lack: moving a
*new* file from where it landed to where it belongs, across two sources **of one owner** that are served by two different clients.

## 0. The workflow in one page

New files land in one folder of the laptop's source, the **inbox**. Cafi already scans, indexes and classifies the laptop like any
source; it **suggests where each file belongs on the NAS**; the owner reviews; much later, only if opted in, the file is copied.

```
 laptop client L                     server                                      NAS client N
 (source A, owner O)                 (rows; transient bytes only, §3.6)          (source B, owner O)
 scan: metadata ───────────────────► file_paths, blobs, index_queue
 ◄────────────── pull request ─────  index: staging (transient) → derived data
 proposer → `transfer_file` → review (owner) → approved, signed revision (data)
                                     v2 only, per approved operation:
 serves the exact file ◄── session ──┤  bounded relay between two OUTBOUND connections ├── session ──► writes, reads back,
 (hash while reading)    ──── data ──┤  (a window in memory, nothing stored, §4.2)       ├── data ──────► verifies, signs receipt
 quarantines its copy ◄── receipt ───┤  ◄──────────────── signed receipt ───────────────┤   (its own allowlist, its own disk)
```

Both clients only **dial out** to the server; neither the laptop, the NAS nor the server mounts anything of the others, and no NFS or SMB share
is required anywhere. The NAS client runs where the NAS disk is local to it (on the NAS, or on a host with the volume attached) and is the only
process that writes there. What stays true (tested, §9): the server writes no file under a source and keeps no original; a transfer runs only
for a revision the **owner** approved; nothing is deleted (the only removal of a source file is a move to a same-volume quarantine, after the
destination's signed receipt); nobody but the owner can see, approve or receive a transfer, space members included.

## 1. Scope and non-goals

In scope: the inbox, discovery, suggestion, review, offline behaviour and isolation (v1); the contract of the executors, their approval, the
destination's allowed targets, crash safety, resumption and differential transfer (v2).

Not in scope: mirroring or synchronizing folders (a transfer is one reviewed file, once); any storage of originals on the server; a direct
client-to-client channel; a transfer **between owners** — a space is *read-only sharing* ([spaces.md](../spaces.md)) and not a way to move or
copy a file to someone, and no such move is specified here; writing to a subtree Immich manages (spec 09 I4); any change to the NAS, its shares,
snapshots or users now.

## 2. Vocabulary

| Term | Meaning |
|---|---|
| **inbox** | a folder (prefix) of a source, declared by its owner as where new files arrive: data, not code (proposed table `filing_inboxes`, migration number allocated at implementation). Never inside a project, a dependency directory or a protected subtree (spec 09 I4, I8). |
| **source device**, **destination device** | the `cafi-client` attached for the file's source (L), and the one attached for the target's source (N). Each has its own machine token, bound to its own sources, and its own device key (§4.1). |
| **transfer session** | one attempt, opened by the server, to move the bytes of one approved operation between exactly these two devices (§4.3). Resumable: an operation may have several sessions. |
| **receipt** | the destination device's signed record that the file is durably at the target and verified (§7.4). |
| **local mode** | optional: one client that sees both roots runs the transfer by itself (§4.4). |

## 3. v1: discovery, suggestion and review (F1, F2)

### 3.1 Discovery uses what exists

1. **Scan.** `cafi-client scan` (or the daemon's schedule, [download-relay.md](../download-relay.md)) sends the laptop's metadata: path, size, mtime,
   BLAKE3, MIME. A scoped scan (`--only Inbox`, milestone C11) makes an inbox rescan cheap. The BLAKE3 is the identity of the file.
2. **Queue.** The blob gets an `index_queue` row. A blob whose every live path is in an inbox gets a **higher priority** than the backlog (the queue's
   `priority`, D250: lower first).
3. **Pull.** The laptop is a `remote` source: the server asks its client for the bytes over the existing stream (`PullRequest`, spec 04 §2), verifies
   size and BLAKE3, stages them **transiently**, runs the processors, stores only derived data and deletes the bytes (architecture invariant 5).
4. **Classify.** The classification worker gives a kind and a theme from the owner's taxonomy (milestone C7).

A file whose bytes were never pulled has a name and a hash but no content; the proposal says so (§3.4).

### 3.2 The proposal

A proposer rule `inbox` runs after classification and yields one operation per inbox blob (siblings that arrived together are grouped in review):

| field | content |
|---|---|
| `kind` | `transfer_file` (a new operation kind of spec 09 §2; states, staleness, revisions and conflicts as for every operation) |
| source | `{source, path, blake3, size, mtime}`: the **basis** (spec 09 I5) |
| target | `{source, path}`: a folder of the NAS source and a file name (kept unless the layout renames it, spec 09 §3.1) |
| `rationale` | the rule that chose the folder, strongest first: (1) a **decided sibling** (files of this kind and theme the owner already filed, a human decision, spec 09 I9); (2) the **layout** target of the theme (spec 09 §3.2); (3) a **near neighbour** by content (spec 06) or duplicate cluster (spec 08); (4) **nothing**: no suggestion, the card asks for a destination |
| `confidence` | below `min_confidence` the file is not proposed and goes to triage (spec 09 I9) |
| `source_disposition`, `on_exists` | `keep` and `refuse` by default; changed only by the reviewer (§6.3, §7.5) |

A file whose BLAKE3 is already live elsewhere in the owner's sources is **not** a transfer: it is a duplicate, proposed as `delete_copy` of the inbox
copy (spec 08, spec 09 §2.5). Two inbox files with one hash are one operation.

### 3.3 Review

The review is the triage surface of spec 10 with an **Inbox** card: the file (preview, text, metadata), the suggested folder with *why* and its three
nearest siblings there, the conflicts of spec 09 §5, and one more, `dst_shared_by_space` (warning): *this folder is, or is under, a selection of the
space "X": the file becomes visible to its members*. Actions: accept, edit the folder, reject (not proposed again until the file changes), skip. Accepting
is **not** approving execution (spec 09 I6); with no executor (F1–F2) an accepted operation is a reviewed list the person acts on by hand. Staleness
(spec 09 §7) applies: the source hash changed or the file vanished, the target folder disappeared or became a project, the taxonomy or layout changed;
a stale operation cannot be exported.

### 3.4 Offline and partial worlds

| Situation | Behaviour |
|---|---|
| Laptop offline before the scan | nothing is known; the next scan finds the file. |
| Laptop offline after the scan, bytes not pulled | row `awaiting_source`; a proposal from name, size, MIME and siblings only, flagged *content not read*, lower confidence; the pull happens at the laptop's next session. |
| Anyone offline during review | allowed: review is data. |
| **Execution (v2)** | needs **three parties up at the same time**: the server, the laptop client (the bytes) and the NAS client (the destination). No party can finish the transfer without the others: there is no direct client-to-client path and the server writes nothing. When one is missing the operation is `waiting: <party>`, nothing is created at the target, and the work resumes where it stopped when the party returns (§7.3). |
| Server unreachable during a session | both clients keep their journals; no success is reported; the NAS client may only finish the local steps that follow the last byte it already holds (§7.3). |
| Two laptops with the same inbox hash | one operation per blob and target; the session uses the holder of the approved path. |

### 3.5 Isolation

- An inbox, its proposals, its operations and its transfers belong to **one owner**; the server, the proposer and both executors refuse an operation
  whose source and target sources are not both owned by the approving user (D240–D248). Blobs are per owner: a digest in another inventory is invisible
  and authorizes nothing.
- **Space members are read-only and outside this workflow**: they cannot see an inbox (unless the owner selected that folder, and the review then
  warns), propose, review, approve, serve or receive a transfer; a received space is neither a source nor a target. A transfer changes what a space
  shows only as a move does (a dynamic folder selection includes the new path; a pinned file never follows it, [spaces.md](../spaces.md)).
- A web token narrowed to some sources reaches no operation on the others (D245); an agent token is read-only.
- **Per device** (v2, §4.1): each client has its own token, bound to its own sources, and its own key. The laptop's credentials cannot make it the
  destination of a NAS write, a NAS device cannot read the laptop's inbox, a device of another owner cannot join a session, and revoking one device
  ends only its role.

### 3.6 What the server holds

The server writes **rows**: inbox declarations, operations, revisions, sessions, receipts. It writes no file under a source and stores **no original**.
Bytes of user files pass through it only transiently and in three bounded, private places, none of them a store: the **staging area** while a blob is
indexed (spec 04 §7, deleted after processing); the **download relay snapshot**, unlinked at creation (spec 05 §4, [download-relay.md](../download-relay.md));
and, in v2, the **transfer relay window** in memory (§4.2). Nothing persists once they end.

## 4. v2: topology, roles and the relay

The executor is **spec 09 §8 with one new operation**, not a second system: journal first, dry-run by default, `--revision`, typed count, results
posted to the server, undo from the journal, no automatic retry. It is opt-in in three ways: the binary is built with it (a build tag, off in the default
image), the machine's configuration enables a role and lists its allowed paths (§6.1), and each revision is approved by the owner (spec 09 §8.2).

### 4.1 Two devices, two roles, two identities

- **Destination device (N)** owns the write. It holds the allowlist (§6.1), creates the `.part`, writes, fsyncs, reads back, verifies, publishes,
  signs the receipt. The person starts a run on this device: `cafi-client tidy apply --execute --revision <sha>` after the dry run, with the typed
  count of spec 09 §8.2 (so the human sees what will be written *where it is written*).
- **Source device (L)** only reads the one approved file and, after a verified receipt, may quarantine its own copy. Its configuration lists the inbox
  prefixes it may serve for transfers (`[[transfer.source]] source, allow = ["Inbox"], allow_quarantine = false`); anything else is refused, and
  quarantine needs `allow_quarantine = true` **and** a revision that says `quarantine` (§7.5). It needs no typed confirmation: serving a file the
  owner approved changes nothing on it.
- **Tokens.** Each client has its own machine token, bound by `token_sources` to its own sources (identity.md): L cannot attach for the NAS source, N cannot
  for the laptop's. A transfer session is opened **only by the server** for an approved operation and names exactly one source device and one destination
  device; a frame on a session the server did not open, from a device not named in it, or after its revocation, is dropped.
- **Device keys.** Each client has an Ed25519 key generated at `connect`; the server stores the public key with the device. The approved revision names the
  **destination device's key id** (§5), and the revision is signed by the server (spec 09 §8.2): the laptop verifies a receipt against that key id, so a
  receipt cannot come from any other device, including a compromised laptop or a replaying server.

### 4.2 The relay

The server connects the two outbound streams of a session. It is a **bounded, transient relay like spec 05's**, with one difference: the download relay is store-and-forward
(it verifies before releasing), while a transfer streams, because **the verifier is the destination**, which hashes what it wrote and compares it with the approved BLAKE3 before
publishing.

- Credit-based flow control: N grants the source a window of `W` chunks (default 4 × 512 KiB); the source sends a chunk only against a credit; the server forwards and keeps
  **at most the window in memory per session**, never on disk, never after the session ends.
- Limits: `CAFI_TRANSFER_MAX_SESSIONS` (default 2 per server, 1 per device), a stall timeout (60 s) and a total timeout (hours, per `size`), per-session byte cap =
  the approved size + manifest overhead; a session that exceeds any is ended and the operation waits.
- The server authorizes at open (owner, both sources, both devices attached and named, revision current and not superseded or revoked, not stale) and re-checks at every
  resume; it does not read the bytes beyond counting them.
- Logs carry the operation id, the session id, counts and codes; no path of the file appears in a server error (as in the download relay).

### 4.3 The session

| step | from → to (through the relay) | content |
|---|---|---|
| open | server → L, N | session id, operation, revision sha256, the exact `source` and `target` of the approval |
| hello | N → L | `resume = {offset, blake3 of the .part prefix}` (zero when new), the method wanted (§8) |
| check | L → N | L re-stats the file (size, mtime equal the approved ones), computes the BLAKE3 of **its own** first `offset` bytes and answers `ok` or `mismatch` (then N restarts at 0) |
| data | L → N | chunks `(offset, bytes)` against N's credits; L hashes what it reads |
| end | L → N | `{bytes_read, blake3 of the bytes read, final stat}`: a changed file is reported here and fails the operation |
| result | N → server → L | the receipt, or the failure (§7) |

The transfer survives the loss of the relay at any point (§7.3): it is a sequence of idempotent, verifiable steps, not a long-lived connection.

### 4.4 Optional local mode

A client that has **both** roots on its own disks (a machine with the NAS volume attached) may run a transfer entirely by itself from the signed revision file, with no
session and no relay, applying the destination rules of §6–§7 to a local copy; it posts its receipt when the server is reachable. It is an option for such a host,
not the topology of this spec, and it adds no requirement to any other setup.

## 5. The approved revision of a transfer

A revision containing a `transfer_file` has **`scope.format = 3`**; each such operation carries, inside the hashed payload (spec 09 §6.3, D223):

```json
{ "kind": "transfer_file", "schema": "transfer/1",
  "source": {"source": "laptop", "path": "Inbox/facture-edf.pdf", "blake3": "…", "size": 284719, "mtime": 1766000000, "device": "ed25519:L…"},
  "target": {"source": "nas", "path": "Documents/Factures EDF/2026/facture-edf.pdf", "device": "ed25519:N…"},
  "policy": {"on_exists": "refuse", "source_disposition": "keep", "methods": ["whole"]},
  "approval": {"revision": 7, "approved_by": "vincent", "approved_at": "…"} }
```

- **Exact source**: path, BLAKE3, size, mtime; **exact target**: source code and normalized path (spec 09 §3.1). A missing folder is created only if the revision says so (a
  journaled `mkdir`, spec 09 §4.3).
- **Exact devices**: the key ids of the source and destination devices. A transfer cannot be served or written by another device, and the receipt can be checked by key.
- **Conflict policy** (§6.3), **source disposition** (§7.5) and **allowed methods** (`whole`, `ranges`, `cdc`: §8) are part of the approval: changing one is a new revision.
- **Versioning.** `schema` is `transfer/<n>`; a client refuses a `scope.format` or `schema` it does not know and says which it supports. Format 2 revisions stay valid for their operations and contain no transfer.

## 6. The destination: where it may write

### 6.1 Allowed targets

The destination device's configuration, not the server and not the plan, says where it may create files. Everything else is refused, whatever a signed revision says:

```toml
[transfer]
enabled = true                       # default false; the binary may not even contain the executor
[[transfer.target]]
source = "nas"                       # the Cafi source code of this device, owned by the approving user
root   = "/srv/nas"                  # a LOCAL path on this machine
allow  = ["Documents", "Archives"]   # prefixes under the source root
```

A write is allowed only if **all** hold, at every run and again per operation: (1) the source belongs to the approving owner, who approved this revision, and the device's key id is the
one in the approval; (2) the normalized path is under an `allow` prefix, has no `..` and no symlink component (resolved per component with `openat`/`O_NOFOLLOW`, never `realpath` then
use), is not under a dot-directory, `.cafi-quarantine` or `.cafi-xfer`, not under a spec 09 I4 protected subtree, not inside a detected project; (3) the root holds the marker `.cafi-target`
written by `cafi-client transfer init-target` (source code and a random id the server also knows), which proves the volume is the right one (a volume that is not mounted is an empty directory:
without the marker a "transfer" would fill the host's system disk); (4) `statfs` shows room for the file plus the `.part` plus 5 %, else `waiting: no_space`; (5) the probe of §6.2 has passed in this run.

### 6.2 Capability probe

Before the first operation on a target the device creates, fsyncs and removes **its own** probe files in the target root's private `.cafi-xfer/` and journals what it learned: atomic
no-replace rename (`renameat2(RENAME_NOREPLACE)` on Linux, `renamex_np(RENAME_EXCL)` on macOS, `MoveFileEx` without replacement on Windows); `fsync` of file and directory honoured; a local
copy-on-write clone or `copy_file_range` (§8); case sensitivity; longest path. No probe, no write. A missing capability turns the matching feature off (§7.2, §8), never into a guess.

### 6.3 Conflict policy

Part of the approval; the proposer emits `refuse`. No policy ever overwrites, truncates or unlinks an existing file.

| `on_exists` | The target path exists at execution | Result |
|---|---|---|
| `refuse` | anything | the operation fails `target_exists`; nothing written |
| `skip_identical` | same size and BLAKE3 | success `already_present`, no data moved, receipt `method: none`; anything else → `refuse` |
| `suffix` | anything | `name (2).ext`… chosen at execution, journaled, never one that exists |
| `new_version` | a **different** file at the path (same path, changed hash) | the old file is moved to the **target volume's quarantine** only **after** the new one is durable and verified, then the new one takes the name; if that swap cannot be atomic the old file stays and the new one is delivered as a `suffix` and reported |

## 7. Crash safety of one transfer

Spec 09 §8.3's journal-first discipline applies on each device, with its own fsynced JSON Lines journal. The destination's journal names every temporary file it owns; removing one of **its own
journaled temporaries** is the only unlink an executor ever performs (spec 09 I3 and the T5 grep are amended accordingly: no `unlink`/`Remove` outside `quarantine purge` and §7.3's cleanup).

### 7.1 The destination's steps

```
 1. intent     {op, revision, source{…}, target, policy, method, session}
 2. check      target allowed (§6.1), parent exists, name free per policy, marker and probe valid, room
 3. reserve    create `<target dir>/.cafi-xfer-<opid>-<nonce>.part` (O_CREAT|O_EXCL), journal its name and inode; same directory as the final name: rename stays atomic
 4. receive    session §4.3: append chunks at their offsets, hashing what is written; every 8 MiB fsync and journal {offset, blake3 of prefix}; honour --bwlimit
 5. seal       on `end` with a matching hash: fsync, close, set mtime to the source's (second precision), fsync the directory
 6. verify     re-open the .part fresh and read it back whole: size and BLAKE3 equal the approved ones (local disk: O_DIRECT or POSIX_FADV_DONTNEED so the page cache cannot answer for the device)
 7. publish    no-replace rename .part → final name (`new_version`: quarantine the old file first, §6.3); fsync the directory; journal `published`
 8. confirm    stat the final path: size, mtime, and (re-hash if step 6 was cached) BLAKE3
 9. receipt    sign (§7.4), write to the journal and to `receipts/<op>.json`, fsync both; only then send it through the session
10. done       journal `done {bytes_received, bytes_reused, elapsed}`
```

The source device's steps are: check the approved file (path allowed, size and mtime equal), serve it by the opened descriptor with `O_NOFOLLOW`, answer the prefix check, send `end`,
and **on a verified receipt only** journal it, then (if approved) quarantine (§7.5). A failure before step 7 leaves the final path untouched. The destination is durable and verified before
its receipt, and the receipt is durable on the destination and verified and journaled on the source before the source moves: at no instant is the only copy the one about to be moved.

### 7.2 No partial file at the final name

The final path appears only by the atomic rename of step 7, of a complete verified file; a reader of the NAS (its users, Cafi's scans, a space member's download) sees nothing or the whole file.
`.cafi-xfer-*.part` and `.cafi-xfer-lock` are excluded by the client's default ignore rules and by the marker table, like `.cafi-quarantine`. Without an atomic no-replace rename (the probe says
so), only `on_exists = refuse` under a directory lock (`O_EXCL` file, steps 2–7) is allowed, journaled as `noreplace: "locked"`, and `[transfer] accept_locked_noreplace` is off by default.

### 7.3 Interruption and resume

**Resume verifies before it acts** (spec 09 §8.4). `tidy apply --resume` on the destination, and the next session for the operation, continue by the last journal record:

| last record | found | resume |
|---|---|---|
| `intent`, no `.part` | nothing | step 2 |
| `reserve` / receiving | a `.part` of some length | the journaled prefix is re-hashed on N; N sends `{offset, hash}` in `hello`; L hashes its own prefix; equal → append from `offset` (at most 8 MiB re-sent); anything else (short, hash differs, inode changed) → journaled discard and restart at step 3 |
| `reserve`, `.part` missing | removed | step 3 |
| `seal` / `verify` | a complete `.part` | redo step 6 (a read) — no session needed |
| `publish` | final path may or may not exist | exists with the approved hash → step 8; absent and `.part` present → redo 7; something else there → `target_exists`, stop, report |
| `receipt` | receipt durable | send it again until the server has stored it; the source acts on the verified receipt |

Interruptions by party:

- **Server down or restarted mid-session**: both clients see the stream end. L stops reading; N keeps `.part` and journal and records `waiting: server`. Sessions are rows; when both reattach, the
  server opens a new session for the same operation and the resume above applies. If the last byte had already been received, N may finish steps 5–9 locally; the operation is reported `applied`
  **only when the server has stored the receipt**. No remote transfer is ever reported successful without a stored destination receipt, and none moves a byte without the server.
- **Laptop offline or asleep**: the session ends; N waits (`waiting: source`); nothing at the target changes. The operation resumes at the laptop's next attachment.
- **NAS client offline**: L never starts reading (no session opens without both devices attached).
- **Revision superseded, approval revoked, operation stale or a device revoked**: the server refuses to open sessions and tells a reattaching destination `revoked`; N removes its **journaled** `.part`
  and records `cancelled`; a published file is never removed (undo is explicit, §7.6).
- **A destination that never returns**: the `.part` remains (it is excluded from scans); `tidy transfer abort <op>` removes it when it is journaled as the device's own.

Races, in step order: the *source edited during the transfer* (L's re-stat at `end` and the hash of the bytes read: never published, `source_changed`, the `.part` removed); *source replaced by a link*
(`O_NOFOLLOW`, the descriptor is what is read); *target created by someone else between check and publish* (no-replace rename fails: `target_exists`, nothing overwritten); *volume unavailable mid-write*
(`waiting: target_unavailable`, the `.part` stays for the resume); *disk full* (the `.part` is removed, the operation fails); *two executors* (the lock file of spec 09 §8.3 and the directory lock); *a scan running on
the destination* (shared lock: the executor refuses to start, spec 09 §8.3).

### 7.4 The receipt

```json
{ "schema": "receipt/1", "op": 4121, "session": "…", "revision": "sha256…", "at": "…",
  "device": "ed25519:N…",
  "source": {"source": "laptop", "path": "Inbox/facture-edf.pdf", "blake3": "…", "size": 284719},
  "target": {"source": "nas", "path": "Documents/Factures EDF/2026/facture-edf.pdf", "blake3": "…", "size": 284719, "mtime": 1766000000},
  "method": "whole", "bytes_received": 284719, "bytes_reused": 0, "verify": "uncached", "noreplace": "atomic",
  "fsync": {"file": true, "dir": true}, "journal_sha256": "…", "signature": "ed25519:…" }
```

Signed by the destination device key named in the approval. The server stores it with the operation after checking the signature, that the revision and operation match, that the target BLAKE3 equals the
approved one and that both sources belong to the approving owner; it then marks the operation `applied` and re-keys what moved (spec 09 §8.5: `carry_over`). A receipt proves only what that device
says about its own disk. The next scan finds the new path with the same BLAKE3, with **no re-extraction** (the blob exists). The server passes the receipt to L, which verifies the signature against the key id in the
signed revision and the fields against its own operation before it does anything to its file. Receipts wait in `receipts/` on N and in the server's rows until delivered.

### 7.5 Optional source quarantine

`keep` (default): the inbox copy stays (it is then a duplicate, spec 08, and is proposed for `delete_copy`). `quarantine`: on a **verified receipt that L has durably journaled**, L renames its file into
`<its volume root>/.cafi-quarantine/<plan>-r<rev>/<relative path>` with a manifest entry (spec 09 §8.3), after re-checking that its BLAKE3 still equals the receipt's. A rename on the source volume: it cannot
lose data, and never unlinks; a source that cannot be quarantined stays and the operation reports `source_pending`. Waiting for L does not delay `applied` (the destination's receipt does). Purging remains
the one deletion (`tidy quarantine purge`, spec 09 I3).

### 7.6 Rollback

`tidy undo` reverses, hash-checked and never forced, from each device's journal: L renames its source back from quarantine (refusing if something now sits at the path); N moves the **target copy to the target volume's quarantine**
(never deletes it) only if its BLAKE3 still equals the receipt's (an edited copy is reported and left). Undo of `new_version` restores the old file from quarantine only if the new one is what the receipt describes. A transfer that
failed before step 7 has nothing to undo.

## 8. Differential transfer: reuse what the destination already has

When the target already holds an earlier version of the file, resending every byte over the link is waste. The destination holds the old bytes **locally**, so it can reuse them without any bytes crossing the
link: this section is an optimization of steps 4–5 and changes nothing in §7's safety (same `.part`, same whole-file verify, same publish, same receipt).

### 8.1 When there is something to reuse

1. **Same path, changed hash** (`new_version`): the target holds the previous version of this file (a re-exported document, a disk image, a mailbox, a log).
2. **A near duplicate elsewhere under an allowed root** of the same owner (spec 08 near clusters), used only as a source of pieces, never as the target.

Everything else is `whole`: with nothing alike on the destination the machinery does not run.

### 8.2 The exchange

1. N decides eligibility from local facts (an old file readable under its allowlist, `N ≥ 8 MiB` from the approval, the approval allows a method other than `whole`) and says in `hello` which method it wants.
2. L computes the **manifest** of the new file locally (a disk-speed read, parallel BLAKE3): for `ranges`, `(offset, blake3)` per 1 MiB; for `cdc`, `(offset, length, blake3)` per chunk (§8.3). About 40 bytes per MiB of file crosses the relay.
3. N computes the same kind of manifest of the **old** file from its own disk, intersects them, and knows `R`, the reusable bytes, **before anything else is sent**.
4. N applies the rule below. If it pays, N builds the `.part` by copying the reusable pieces from the old file **locally** (a clone or `copy_file_range` where the probe found it, otherwise an ordinary local copy: local I/O only), then sends L the list of **missing** ranges; L sends only those. Otherwise N asks for `whole`.

The rule — all of: `N ≥ 8 MiB`; `R ≥ max(4 MiB, 25 % of N)`; and the estimate beats a whole transfer: `t_hash(old) + t_local_copy(R) + (N − R)/bw + t_manifest < N/bw`, with `bw` measured by N on the manifest
exchange and the first chunks of the session (unknown `bw`: the size conditions alone). The decision and the failing condition are journaled and in the receipt (`method`, `bytes_received`, `bytes_reused`).
The server relays the manifest and the missing ranges only, under the same window; it needs no knowledge of the method.

### 8.3 Two ways to cut, and which

| | **fixed verified ranges** (`ranges`) | **content-defined chunks** (`cdc`) |
|---|---|---|
| Cut | aligned 1 MiB, each with a BLAKE3 | FastCDC, gear hash `cdc/1` (min 256 KiB, average 1 MiB, max 4 MiB, normalization 2, fixed versioned table), each chunk with a BLAKE3 |
| Overwrite in place, same length (a changed block of an image, a database page) | resends only the changed ranges; precise | resends the changed chunk(s), up to 4 MiB each |
| Append | reuses everything before the end | same |
| **Insertion or deletion** of `k` bytes at offset `p` | everything after `p` is shifted by `k`: **reuses about `p`, resends about `N − p`** (unless `k` is a multiple of 1 MiB) | cuts re-synchronize within about two chunks: **resends about `k` + 2 MiB, reuses the rest** |
| CPU | one BLAKE3 pass | one gear pass (≈ 1–2 GB/s) plus BLAKE3: small next to a network |

Rule: **same size** → `ranges`; **size differs** → `cdc`; the approval may force one or forbid both. This is D262, to be re-checked by the F4 benchmark: if `cdc` does not send at most half the bytes of `ranges` on the
insertion cases, `ranges` becomes the only method and this section is amended.

### 8.4 Verification and fallback

Reused pieces never cross the link, so they are **not trusted by their manifest**: step 6 reads the whole `.part` back and requires `BLAKE3 == approved`. A stale or wrong piece, a clone racing an editor of the old file, any error
fails that check. Fallback, journaled: any error in the local build, a missing piece, or a step 6 mismatch → remove the journaled `.part` and run **one** whole transfer in the same operation (`method: whole, fallback: <reason>`);
a second mismatch fails `verify_mismatch`, the target untouched, no retry (spec 09 §8.6). The old file is never modified by the build; it is replaced (to quarantine, §6.3) only after the new file is verified.
An interrupted differential resumes as §7.3: the journaled prefix hash is compared with the new file's manifest on both sides; one that cannot be established restarts as `whole`.

## 9. Milestones and acceptance criteria

Each criterion is a test that fails without the feature, on temporary trees (including a second filesystem and a case-insensitive one) and with real clients and a real server, never a real source.

### F1 — Inbox, discovery, proposer (v1)
- `filing_inboxes`, the `inbox` rule, `transfer_file` in plans (read-only), higher priority for inbox blobs, `dst_shared_by_space`, and API/export refusal of `transfer_file` while no executor is installed.
- **Accept**: a file dropped in a fixture laptop inbox appears after a scoped scan, is pulled (bytes verified, staged, processed, **deleted**), classified, and yields one `transfer_file` with the expected rationale; with the laptop
  offline after the scan, a *content not read* proposal; a file whose hash exists elsewhere yields `delete_copy`; the checksummed trees before and after are equal and the staging area is empty.
- **Isolation**: another owner with a same-code source and a same-hash file sees nothing and cannot approve; a space member (content access) gets `404` on the inbox, proposals and plan; a narrowed token reaches no operation.

### F2 — Review (v1)
- **Accept**: accept, edit, reject touch only Cafi's database; a changed source hash makes the operation stale and blocks export; the space warning appears and the member list stays private; the keyboard flow of spec 10 handles a batch of 20.

### F3 — Executors and relay, whole-file transfer (v2, opt-in)
- `transfer_file` in `tidy plan|apply|undo`, the source and destination roles, the transfer relay, device keys, receipts, `init-target`, the probe, `format 3`.
- **Topology**: with two real `cafi-client` daemons (source L, destination N) and a real server, **no mount of either disk exists on any other host**, both only dial out, and a 256 MiB file goes from L to N byte for byte.
  The server's memory for the session never exceeds the window (+ constant) and **no file or data store exists on the server afterwards** (the staging and download directories are empty).
- **Approval and tokens**: a dry run writes nothing; a tampered revision, wrong `--revision`, unknown `schema`, unconfirmed count, or old dry run is refused by N; an approved source hash that differs from L's file is refused by L;
  L's token cannot attach as the NAS source, cannot receive, cannot open a session; N's token cannot read the laptop's inbox; a device of another owner and a revoked device cannot join; a frame on a session the server did not open is dropped.
- **Targets**: a path outside `allow`, under a protected subtree, through a symlink, in a dot directory, on a volume without its marker, without room, or with another owner's source is refused by N and nothing is created.
- **Conflict**: each `on_exists` on existing same content, different content and none gives the documented result; no file is overwritten, truncated or unlinked (a test greps the executor for `unlink`/`Remove`/`O_TRUNC`
  outside `quarantine purge` and journaled-temporary cleanup).
- **Verified and durable before the receipt**: a fault-injecting filesystem that drops unsynced writes and reads stale data shows that a wrong copy is not published (step 6 fails), no receipt exists before step 9, and L never moves
  its source before it holds, verified and journaled, a receipt signed by the key named in the approval (a receipt signed by any other key, or for another operation, is refused).
- **Interrupted transfer**: for a 256 MiB random file, `kill -9` of N at **every journal record of §7.1 and at 20 random byte offsets**, and of L at 20 random offsets, then restart and resume, always ends with a final tree identical to an
  uninterrupted run (bytes and mtime), one receipt, no `.part`, no lock, and **at no moment a file at the final name shorter than the source** (a watcher polls the target every millisecond); a resume re-sends at most 8 MiB more than was written; a `.part`
  whose prefix hash no longer matches is discarded and restarted; a `.part` the journal does not name is never removed.
- **Server and network interruption**: restarting the server mid-session, cutting its connection to N, to L, or to both, and a laptop that goes offline, never yield `applied` without a stored receipt, create no file at the final name,
  and complete after reconnection; with the server stopped **no remote transfer moves a byte or is reported as succeeded**; a revoked approval cancels the session and N removes its journaled `.part` and nothing published.
- **Races**: a source modified or replaced by a link during the transfer is never published (`source_changed`); a target created between check and publish keeps its content (`target_exists`); the volume vanishing gives
  `waiting: target_unavailable` and a later completion; disk full removes the `.part`; a scan running or a second executor refuses to start.
- **Quarantine and undo**: with `quarantine`, L renames after the receipt only; a failure keeps the verified destination (`source_pending`); `undo` after the NAS copy was edited reports and stops, otherwise restores byte for byte (mtimes) with nothing unlinked.
- **After execution**: after a scan the new path exists with the approved BLAKE3 and the blob is not re-extracted (request and processor-run counters unchanged); decisions carry over. **Local mode** (§4.4), when enabled, passes the destination-side cases with no session.

### F4 — Differential transfer (v2, opt-in)
- Manifests, `ranges` and `cdc/1`, local reuse by the destination, the rule of §8.2, the fallback of §8.4.
- **It pays only when it should**, for a 256 MiB random file already at the target: (a) 4 KiB overwritten at 100 MiB → `ranges` receives ≤ 1 MiB (+ manifest), `cdc` ≤ 4 MiB; (b) 1 byte inserted at 100 MiB → `cdc` receives ≤ 6 MiB,
  `ranges` ≥ 150 MiB (so `cdc` is chosen for a size change); (c) 10 MiB appended → both ≤ 11 MiB; (d) an unrelated file, a file under 8 MiB, `R` under 25 %, or no old file → **`whole`**, `bytes_received = N`, with the failing condition journaled.
  In (a)–(c) **no byte of the reused part leaves the laptop or crosses the server** (counted at the relay).
- **Still verified**: the published file's BLAKE3 equals the approved one in every case; a manifest corrupted on purpose, a clone returning a different byte, and a reused piece altered on the old file after the manifest are each caught at step 6,
  logged as one fallback to a whole transfer, never published wrong; a second mismatch fails with the target untouched.
- **Interrupted**: the F3 matrix repeated on (a) and (b), plus `kill -9` right after the local build and right after the first missing range, ends identical to an uninterrupted run.
- **CDC against ranges** (the benchmark that fixes the default, §8.3): on (a)–(c) and 20 random documents with a few insertions each, bytes received, CPU and wall time of both methods are recorded in `docs/testing.md`; `cdc` becomes the default for
  size-changing edits only if it receives at most half the bytes of `ranges` on the insertion cases without raising total time on the overwrite cases.

## 10. Open questions

1. **Files that belong together** (a scan and its attachment): per-file operations grouped in the card by arrival time and proposed folder.
2. **Windows and macOS destinations** (no-replace rename, `fsync` honesty): the probe reports and the executor degrades; the supported list for F3 is fixed with the first real runs; Linux is the reference.
3. **Inbox naming rules** (strip browser suffixes): a layout rule (spec 09 §3.1), out of scope here.
4. **Retention of journals and receipts** on the devices: keep until `tidy journal prune --older-than`.
5. **A destination that wants unattended runs**: spec 09 §8.2 requires a person to start each run on the device; a standing, scoped approval would be a new decision.
