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
