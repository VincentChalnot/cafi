# Web interface: sign-in, spaces and search

The Svelte app in `web/` is a static bundle; every screen asks the server what it supports
(`GET /api/v1/session` → `server.capabilities`) and shows only that.

## Signing in and out

- When `GET /api/v1/auth/config` lists `oidc`, the first screen offers **Sign in**, which goes to
  the server's `/auth/login`. No token is pasted: the browser keeps the `HttpOnly` session cookie and
  the app sends the CSRF token the server gave with the session on every state-changing request.
  The access-token form stays available as a fallback only when the server also lists `web_token`.
- **Sign out** locks every private view first, then ends the session on the server
  (`POST /auth/logout`) and follows the provider's logout URL when there is one. A sign-out that
  failed is retried before anything private is shown again, in every tab and after a reload.
- Any 401 clears the credential and everything fetched with it.
- Every error shown to the user carries the server message and, when the server gave one, its request ID
  as a reference (`… (ref. <id>)`) to quote when reporting a problem.

## Navigation

Sources are addressed by their numeric ID (`#/tree?source_id=7&path=photos`), never by code, so two
owners can both have a source `nas`. Organization screens (tree classification, projects, review,
duplicates, triage) appear only for the caller's own sources.

## Triage

A card keeps the ID of the verdict it displays (`verdict.decision_id`). Accepting, or correcting only
the kind or the theme, sends it back (`expected_decision_id`); if the verdict changed meanwhile the
server answers 409 `stale_card` and the card is reloaded rather than recording a decision the user
never saw. The UI sends one decision at a time (a held key cannot overlap writes) and the server
serializes them per folder. A batch is atomic: any error means nothing was recorded, and only a
successful batch has an undo.

## Spaces

A space is a named, read-only collection an owner builds from their own sources: whole folders
(including future files) or single files. Members are users, with **metadata** access (names, sizes,
dates) or **content** access (also text search, previews, downloads). Only a session that is not
narrowed (`can_manage_spaces`) creates, renames, shares or deletes; revoking takes effect on the next
request. Members never see the parents of what was shared with them: a space is browsed one level at a
time (`GET /spaces/{id}/files`) under the space's own paths, rooted at the name of each shared folder.

## Search

One bar covers file names, text content and meaning (as far as `search.content`, `search.semantic`
and `search.hybrid` are advertised). The scope is mine, shared with me, both, or one space. The
source and folder filters apply to personal files only. Results are shown the way the server grants
them: a metadata-only hit shows no snippet, preview or download whatever the response contains, and
snippets are plain text with only the matched terms highlighted.

Previews and originals are fetched with the credential and never stored in the browser's HTTP cache
(`cache: 'no-store'`), shown from object URLs revoked when the view goes away. The Download button appears only when the server advertises `download`. Before a download the
app asks `GET /files/{file_id}/availability`; an offline original gives a message instead of a wait.
