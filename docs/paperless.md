# Administrative documents for Paperless

Spec 10 §D. Cafi does not run Paperless: it finds the documents that belong in a document manager, lets a person select them and
**plans a copy** of each (never a move). The copy itself is a later milestone (the executor, spec 09 T7); what is done here is the
decision, kept as an accepted `copy_to_paperless` operation in a plan, reviewed and approved like any other.

## Candidates

Flag a category as `paperless` in the taxonomy (`PATCH /api/v1/taxonomy/categories/{id}` with `{"paperless": true}`: *Impôts*, *Factures*,
*Santé*, *Contrats*, *Banque*…). A **candidate** is a file of a type Paperless takes (PDF, pictures, `docx`, `odt`, `doc`) in a folder, or below a
folder, whose effective verdict is a thematic block whose theme falls in a validated flagged category. Excluded:

- what is inside a project, or a dependency directory;
- Photos, the other protected subtrees of the tidy layout and Immich's: they are never the source of an operation;
- a copy that an accepted or proposed `delete_copy` operation quarantines;
- a document somebody already settled.

**One card per content.** A cluster of identical invoices is a single candidate (`copies` says how many paths); the path that represents
it is the oldest, then the shallowest. The decision is on the content, so a duplicate can never be sent twice.

`GET /api/v1/paperless/candidates` returns cards ordered by path with the first page's preview (`preview_url`, a signed link, for PDFs and pictures
when previews are on), an excerpt of the extracted text, and an informational title and tags (the file name, the category): nothing Paperless interprets.
`settled` counts what was already sent or declared not administrative in your view and `share` the settled part of all documents: the success measure.

## Deciding

`POST /api/v1/paperless/decisions`:

- `{"action": "send", "blake3s": [...]}`: for each document (at most 200), an accepted `copy_to_paperless` operation on the representing path in
  your manual **"Paperless"** plan (created on demand). It needs the `plan` permission on a path of the document; without it the document is reported
  skipped (`no_plan_permission`).
- `{"action": "not_admin", "blake3s": [...]}`: remembered per content; withdraws an operation not yet executed.
- `{"action": ..., "folder_id": n, "expected": k}`: every candidate in the folder and below, after the person confirmed the count `k`
  (`409` if it changed meanwhile, `422` without it).

Documents named by content may be **any** visible document, whatever their folder's verdict ("any file a person adds"), but never one under a protected
subtree (`protected`), and only of a type Paperless takes (else `not_found`). Saying the same thing twice changes nothing; the latest word on a content wins, so a
sent document declared not administrative loses its operation, and sending it again makes a new one. Every statement is kept (`paperless_decisions`,
append-only).

## What is not here

- **"Already in Paperless"** (the optional read-only integration comparing hashes) is the spec's open question 1: Paperless stores another hash of the
  original than BLAKE3. Until then "sent" is what Cafi decided (`send`), not what Paperless holds.
- The copy to the consume directory (T7: journaled, verified, undone while present).
- The keyboard front (`p`, `n`, `P`, `t`) is P3; title and tags are suggestions only, not editable.
