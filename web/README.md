# Cafi web UI

Static bundle (TypeScript, Svelte 5, Vite): no server-side rendering, no coupling
to the backend beyond [`api/openapi.yaml`](../api/openapi.yaml). Spec:
[docs/specs/03-web-ui.md](../docs/specs/03-web-ui.md).

```sh
npm ci
npm run generate   # src/api/schema.d.ts from ../api/openapi.yaml (committed; CI checks it)
npm run check      # svelte-check
npm test           # vitest
npm run build      # dist/
npm run dev        # dev server (no CSP)
```

No Node on the host: `docker run --rm -u $(id -u):$(id -g) -e HOME=/tmp -v "$PWD/..:/repo:z" -w /repo/web node:24 npm ci`
(the repository root is mounted because `generate` reads `../api`).

## Deploying

Copy `dist/` behind the reverse proxy that serves the API, or to any static host.
Edit `config.json` next to `index.html`:

```json
{ "api_base_url": "https://cafi.example.com" }
```

Empty or missing: the API is on the origin serving the bundle. `/api/v1` at the
end is accepted. For a different origin, set `HTTP_CORS_ORIGINS` on the server.

Sign in with a token from `cafi-server webtoken create <user>`; it is kept in
`localStorage` and a 401 from the server clears it.

## Review screens

Besides the tree and the project list (spec 03): **Review** (lists by filter:
unclassified, low confidence, score vs model, to review, block candidates, with
counts, validate in place), **Themes** (the taxonomy: consolidate, validate,
reject, rename, merge, move a label) and **Progress** (inventoried, extracted,
embedded, classified, the queues, the state of the model endpoint; refreshed every
5 s). In the tree every folder has a marker coloured by kind and fainter when the
verdict is less sure (✓ yours, `!` to review), and the detail panel shows the
reasons and the coherence score and offers *Validate*, *Correct…*, *Prioritise
subtree* and *Export Markdown*. Actions need a token with the `admin` scope
(`cafi-server webtoken create <user> --scope admin`); a `read` token sees
everything and can change nothing.
