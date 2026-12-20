# Embeddings and semantic search

Milestone C6 (spec: [06-vector-search](specs/06-vector-search.md); choices:
`decisions.md` D70–D76). Vectors of the extracted content, of theme labels and of
queries come from an HTTP embedding service; search fuses BM25 and vector
retrieval.

## What is embedded

`blob_content` blocks (a page, a whole short document), cut in chunks of at most
`max_chars` that never cross a block. Filenames are not embedded (BM25 serves
them). Embedding runs **off `blob_content`**: it needs neither the original file
nor an online client, so the corpus can be re-embedded at any time, with another
model, from the database alone.

```
processors store blob_content ─► embed_queue ─► workers: chunk, batch, call the service
                                                 ─► blob_embeddings (halfvec, one row per chunk, char range)
backfill / model change ─────────────────────────┘
```

## Configuration

`CAFI_AI_FILE` → `config/ai.toml` (reference, commented). The instance runs
`intfloat/multilingual-e5-small` on TEI (384 dimensions):

```toml
[embedder]
endpoint = "http://embeddings:80"     # CAFI_EMBEDDER_URL overrides, CAFI_EMBEDDER_API_KEY = bearer token
api = "openai"                        # openai (/v1/embeddings) | tei (/embed) | ollama (/api/embed)
model = "intfloat/multilingual-e5-small"
dimension = 384                       # <= 768
query_prefix = "query: "              # e5 needs these; empty for models that do not
passage_prefix = "passage: "
label_prefix = "query: "
```

Changing the model means a new `model` code (and `dimension`): the server
records it, makes it the active one, and re-embeds the corpus in the
background; vectors of the old model stay until you delete them. A model code's
dimension never changes.

## Search

`POST /api/v1/search` with `mode`: `content`, `semantic`, `hybrid` (and `auto`,
which is `hybrid` when an embedder is configured). Arms run with the same
filters, each returning its top 200; rankings are fused with reciprocal rank
fusion (weights in `[embedder.search]`, not in the API), an exact filename match
keeps its place, and results carry `matched_on` and highlights saying which arm
found what ([api.md](api.md)). An unreachable embedder makes `hybrid` degrade
(`degraded: ["semantic"]`) and `semantic` answer 503.

Filters with HNSW: pgvector filters after the index scan, so a selective filter
could starve the result. The semantic arm uses iterative index scans, and scans
exactly when the filter leaves at most 20 000 candidate chunks.

## Operations

```
cafi-server embed [--limit N] [--dry-run]   # queue content without vectors and embed it now
cafi-server embed status                    # queue, vectors of the active model, HNSW index?
cafi-server embed index                     # build the HNSW index (slow on millions: raise maintenance_work_mem)
cafi-server embed retry                     # queue the failed blobs again
```

The server does the same in the background; the HNSW index is built at startup
up to `index_max_rows` vectors, beyond that by `embed index`, run after the
backfill. An unreachable service is polled every `poll_interval`; nothing fails
because of it. Only an answer about the input itself (HTTP 400, 413, 422) marks
a text as refused (the batch is halved to find it, its blob fails); every other
error, including 401, 403 and 404 from a wrong key or route, counts as an
unavailable service (`decisions.md` D274).

A worker stores a blob as soon as all its chunks are embedded (the `done` count
moves while a batch runs), and renews the leases of its batch every third of the
lease (15 minutes) while it works, so a batch with many chunks is not reclaimed
under a live worker; a worker that died stops renewing and its rows go back to
pending after the lease (`decisions.md` D273).

## Capacity

2.3 M chunks of 384 dimensions: 1.8 GB of `halfvec`, ~3.5 GB with HNSW (768
dimensions: 3.5 / 7 GB). The index wants to fit in memory.

See `decisions.md` D77 for the measurements of search latency.
