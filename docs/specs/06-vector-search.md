# Phase 5 — Embeddings, Vector Search and Hybrid Ranking

> **Implementation status (C6).** Built as specified, with these differences,
> recorded in `docs/decisions.md` D70–D77 and described in
> `docs/semantic-search.md`: the embedder has its own file (`CAFI_AI_FILE`), the
> `halfvec` column has no fixed dimension and HNSW indexes are per model
> (§2), prefixes (e5) are configuration, the embedder shapes are `openai`, `tei`
> and `ollama`, the embed queue is blob-level, and the `content` arm is also a
> search mode of its own.

Semantic retrieval alongside BM25, fused into one ranked list. Depends on
Phase 3, because embeddings are computed from `blob_content` blocks — the
page-level structure established there is exactly what makes this tractable.

## 1. What gets embedded

`blob_content` rows, not blobs. A row is already a semantically coherent unit
(a page, a sheet, a slide, or a whole short document) because the processor
emitted it that way.

Two levels of subdivision:

1. **Block** — produced by the processor. A PDF page, a spreadsheet sheet, a
   presentation slide, or the whole file for short text.
2. **Chunk** — produced by the embedder when a block exceeds the model's useful
   context. Chunks never cross block boundaries, so a "page 7" hit stays
   attributable to page 7.

For short blocks, one block is one chunk and the distinction costs nothing.

Filenames are **not** embedded. Semantic similarity over filenames produces
noise, and filename matching is already well served by BM25.

## 2. Schema

```sql
CREATE TABLE embedding_models (
    id         INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code       TEXT NOT NULL UNIQUE,   -- "nomic-embed-text-v1.5"
    dimension  INT  NOT NULL,
    normalized BOOL NOT NULL DEFAULT true,
    active     BOOL NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE blob_embeddings (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    content_id  BIGINT NOT NULL REFERENCES blob_content(id) ON DELETE CASCADE,
    model_id    INT    NOT NULL REFERENCES embedding_models(id) ON DELETE CASCADE,
    chunk_index INT    NOT NULL DEFAULT 0,
    char_start  INT    NOT NULL,
    char_end    INT    NOT NULL,
    embedding   halfvec(768) NOT NULL,
    UNIQUE (content_id, model_id, chunk_index)
);

CREATE INDEX blob_embeddings_hnsw_idx ON blob_embeddings
USING hnsw (embedding halfvec_cosine_ops)
WITH (m = 16, ef_construction = 64);
```

Notes:

- The `ON DELETE CASCADE` chain is `blobs → blob_content → blob_embeddings`, so
  deleting a blob cleans up everything with no application-level bookkeeping.
- `char_start`/`char_end` let the UI highlight the matching span inside the
  block without re-chunking at query time.
- The vector column has a **fixed dimension at DDL time**. Supporting two models
  simultaneously therefore means either a second table or a second column.
  Recommendation: one active model at a time; changing models is a schema
  migration plus a full re-embed, which is honest about the actual cost.
  `embedding_models` exists so rows record which model produced them and a
  re-embed can be done incrementally rather than as a big-bang truncate.
- `halfvec` rather than `vector` — see §6.

## 3. Embedding backend

**Open question, with a recommendation.**

The processor framework runs one subprocess per blob, which is exactly wrong for
embeddings: models are 10–100× faster when a batch of 32–64 texts is submitted
together, and process startup would dominate.

**Recommendation: an HTTP embedding service**, configured separately from
processors:

```toml
[embedder]
enabled     = true
endpoint    = "http://ollama:11434/api/embed"
api         = "ollama"          # ollama | openai | tei
model       = "nomic-embed-text:v1.5"
dimension   = 768
batch_size  = 32
concurrency = 2
timeout     = "60s"

[embedder.chunking]
max_chars    = 2000
overlap      = 200
split_blocks = true             # never merge across blocks
```

Three API shapes cover essentially everything self-hostable: Ollama's `/api/embed`,
the OpenAI-compatible `/v1/embeddings`, and HuggingFace TEI. A thin adapter per
shape is a few dozen lines each.

This keeps the model outside the cafi container (it wants a GPU, or at least a
lot of RAM, and its own lifecycle), and it means `compose.yaml` gains an
embedding service alongside ParadeDB.

Alternative — a `command`-based embedder emitting JSON vectors on stdout — stays
possible via the same interface and is worth keeping as an escape hatch, but
should not be the default.

## 4. Pipeline integration

Embedding is a stage after extraction, not a processor:

1. Processors write `blob_content` blocks.
2. The embed stage chunks each new block, batches chunks across blobs up to
   `batch_size`, calls the embedder, writes `blob_embeddings`.
3. Failures are retried with backoff and recorded; a blob with extracted content
   but no embeddings is still fully searchable by BM25, so this stage degrades
   gracefully.

Because embedding runs off `blob_content` rather than off file bytes, it does
**not** require the staged original or an online client. Embeddings can be
backfilled over an already-extracted corpus at any time, at CPU/GPU cost only —
a genuinely important property, and the reason to get `blob_content` right in
Phase 3.

Backfill: `cafi-server embed [--model <code>] [--limit N] [--dry-run]`.

## 5. Query

### 5.1 Retrieval arms

| Arm | Source | Index |
|---|---|---|
| `filename` | `file_paths.filename`, `.folder` | BM25 |
| `content` | `blob_content.content` | BM25 |
| `semantic` | `blob_embeddings.embedding` | HNSW cosine |

Each arm runs independently with the same filters applied, each returning its
own top-*K* (default 200).

Filtering plus HNSW is the classic pitfall: pgvector applies the filter *after*
the index scan, so a highly selective filter can return far fewer than *K*
results. Mitigation is to raise `hnsw.ef_search` when filters are present, and
to fall back to exact scan when the filtered candidate set is small enough
(measurable via the planner's estimate). Expect to tune this; it is the main
source of "why did semantic search miss the obvious document" reports.

### 5.2 Fusion

Reciprocal Rank Fusion, which needs no score calibration between arms —
important because BM25 scores and cosine distances are not comparable, and
normalising them is a well-known source of silent ranking bugs.

```
score(d) = Σ_arms  w_arm / (k + rank_arm(d))        k = 60
```

Default weights: `filename` 1.0, `content` 1.0, `semantic` 1.0. Exposed in
configuration, not in the API — the UI should not be a ranking console. If
tuning proves necessary per query, add it as an explicit `weights` object in the
search request later, gated behind a capability.

### 5.3 Aggregation to blobs

Arms return path rows (filename) or content rows (content, semantic). Both
aggregate to blob level:

- Blob score = max fused score across its rows.
- Best three matching blocks retained as highlights, each carrying
  `block_kind`, `block_index`, `char_start`, `char_end`.

## 6. Capacity

This is the constraint that shapes the phase.

Assume ~700k blobs, ~40% with extracted text, averaging ~8 blocks → **≈2.3M
chunks**.

| Configuration | Bytes/vector | Raw data | With HNSW (~2×) |
|---|---|---|---|
| 1536-dim `vector` (float32) | 6,144 | 14.1 GB | ~28 GB |
| 768-dim `vector` (float32) | 3,072 | 7.1 GB | ~14 GB |
| 768-dim `halfvec` | 1,536 | 3.5 GB | ~7 GB |
| 384-dim `halfvec` | 768 | 1.8 GB | ~3.5 GB |

HNSW recall is best when the index fits in memory. On a machine with 16–32 GB,
768-dim `halfvec` (~7 GB) is comfortable; 1536-dim float32 is not.

Recommendations:

- **Use `halfvec`.** Recall loss from half precision is negligible for retrieval
  at this scale, and it halves both storage and the memory needed for a
  fully-cached index. Requires pgvector 0.7+; confirm the pinned ParadeDB image
  ships it.
- **Prefer a 768-dim model** over 1536-dim. `nomic-embed-text` and
  `bge-base` class models are strong at 768 and half the cost of the large
  OpenAI-shaped ones.
- **Index build needs `maintenance_work_mem`.** If the build cannot fit in
  memory pgvector falls back to a much slower on-disk build. Raise it
  substantially for the initial build (several GB) and consider building the
  index after backfill rather than incrementally.
- Note pgvector's dimension limits differ by type — `vector` indexes cap at
  2000 dimensions, `halfvec` higher. Another reason 768 is a comfortable choice.

## 7. Per-user configuration

You mentioned wanting block-level embedding configurable per user. The UI is
single-user admin-only for now, so the configuration is global — but the schema
should not have to change when that stops being true.

What is already future-proof:

- `blob_embeddings.model_id` records which model produced each vector.
- `blob_content.block_kind` / `block_index` record the block structure
  independently of any embedding decision.

What would need to change for real per-user configuration: chunking parameters
are currently implicit in the stored `char_start`/`char_end` rather than
attributed to a named configuration. Adding a `chunk_config_id` column later is
a cheap migration, and the alternative — designing a multi-tenant embedding
configuration now — would be speculative work against a single-user product.
Recommendation: note it, do not build it.

The deeper point is that per-user chunking implies per-user *vectors*, i.e. N×
the storage above. That is a significant product decision, not a configuration
toggle, and worth revisiting explicitly if multi-user ever arrives.

## 8. API surface

`POST /api/v1/search` gains working `mode` values `semantic` and `hybrid`, and
`auto` starts resolving to `hybrid` when the capability is present.

Results gain, per highlight:

```json
{
  "processor_code": "pdftext",
  "block_kind": "page",
  "block_index": 6,
  "char_start": 1204,
  "char_end": 1389,
  "snippet": "...the <mark>indemnity clause</mark> shall survive...",
  "arm": "semantic"
}
```

`arm` tells the UI (and you, when debugging) which retrieval path surfaced a
result. This is worth exposing: "why is this in my results" is the single most
common question of a hybrid search system, and answering it in the payload is
cheaper than answering it in a debugging session.

Server capabilities added: `search.semantic`, `search.hybrid`.

## 9. Acceptance criteria

- A conceptual query with no shared vocabulary with the document
  ("company car policy" → a document titled "vehicle allowance guidelines")
  returns it via the semantic arm.
- A filename query still ranks the exact filename match first in `hybrid` mode —
  semantic recall must not displace exact matches, which is the standard failure
  of naive hybrid search. "Exact" is the whole file name equal to the query,
  ignoring case; it is an explicit signal, not a consequence of the fusion scores.
- Semantic search with a highly selective filter (one source, one MIME type)
  returns a full page of results rather than a truncated set.
- Re-embedding the whole corpus requires no client to be online and no original
  file to be re-pulled.
- p95 hybrid query latency under 500 ms at 2M vectors.
