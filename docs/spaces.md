# Personal organization and spaces

Cafi is multi-user but **not collaborative**: each source has one owner, and everything built on a source (taxonomy,
decisions, duplicates, plans, previews, audit) belongs to that owner ([identity.md](identity.md)). People share by giving
others a **space**, never by giving them a part of their organization.

## Model

- A **space** is a named selection of its owner's files with individual **members**. A member has one access per space:
  - `metadata`: file names, sizes, types, dates and the space's own folder structure;
  - `content`: also search inside the files (extracted text and snippets), previews, and the original through download.
- A **selection** is either one **file pinned to the version** that was live when it was added (`file_id` is the version
  identifier; replacing, moving or deleting the file makes the pin inactive, a replacement never inherits it), or a **folder**
  and everything that will ever be under it (dynamic inclusion).
- Only the owner creates, renames, shares, selects and deletes. A member cannot re-share, change or delete anything, and cannot
  select a received file into a space of their own. Revoking a membership, removing a selection or deleting the space takes
  effect on the next request, including for a download in progress that has not started streaming.
- A received space is **separate** from the member's organization: it never appears in their folders, taxonomy, duplicates,
  statistics or personal search results unless the search says `scope: all` (then it is listed after their own files, with
  `owner`, `space_id` and `access`).
- Spaces are managed with an unrestricted credential of the `admin` scope. A narrowed token reaches no space.

A space is read-only sharing, not a way to move or copy a file to someone. A member is also outside the filing workflow ([spec 12](specs/12-inbox-filing-and-transfer.md)):
inboxes, suggested destinations and transfers are the owner's alone, and a received space is never a source or a target of a transfer.

## What a member never receives

The owner's source names and paths, the hash of a file, extracted metadata, GPS, classification, previews of files shared
as metadata, and the existence of anything not selected. The space shows folders under the *name of the selected folder*
(an explicitly selected file sits at the root), with the real path hidden. A file reachable through several spaces
is as open as the most generous one, and appears once in search.

## Authorization

A request names a file by `file_id`; it is resolved again for every use: first among the caller's own live files (their own
scope, narrowing and permissions), then, for an unrestricted credential, among `space_files` for the caller (live file, source
not retired, owner not disabled, membership present, the file inside a selection). For content (search snippets, previews,
download) the access must be `content`; otherwise `403 content_forbidden`. **A hash never authorizes anything**: blobs belong
to one owner (migration 00080) and every blob lookup carries the owner. The same digest in two inventories is two blobs;
nothing derived from an inventory claim is served to another owner (the previews cache of on-demand renditions is partitioned
by owner; a rendition verified from the bytes may be reused, and is still only served after the check above).

## Search

`POST /api/v1/search` with `scope`:

| scope | searches |
|---|---|
| `all` (default) | the caller's own files, then the received ones |
| `personal` | the caller's own files only |
| `received` | files of every space shared with the caller |
| a space id | that space (owned or received) |

Source (`sources`, `source_ids`), path and `has_content` filters speak of the caller's own inventory: with one of them only
personal files are searched. Received files take part in the filename arm (every received file, names only), and in the content arm
(files received with content access only, lexical; semantic search stays on the caller's own files, vectors belong to their
owner). Results of a scope `all` list personal hits first; paging and `total` add both parts.

## Originals

`GET /files/{file_id}/availability` and `/download` authorize the exact live tuple (source, path, digest, size) and hand it to the
transport (`internal/download.Service`), which re-checks it against the machine that holds it and never falls back to another
holder. The server then re-checks the caller's access before the bytes leave (a fetch can be long), and answers with
`Content-Disposition: attachment`, `Cache-Control: private, no-store`, `nosniff` and a sandboxing CSP. Downloads are audited on
the owner's source with the downloader's name (`file_downloaded`). `cafi-server serve` wires the relay to both sides: the gRPC `Attach`
stream of the owner's `cafi-client daemon` and these two routes; without an attached client a download is `503 source_offline`.

## Upgrade

See [identity.md](identity.md) ("Upgrading a shared installation"). Migration 00081 adds `spaces`, `space_members`, `space_items`
and the views `space_access` and `space_files` that every read goes through. Down drops them.
