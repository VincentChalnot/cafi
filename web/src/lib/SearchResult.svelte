<script lang="ts">
  import { onDestroy } from 'svelte';
  import type { SearchResponse } from './api';
  import { unwrap } from './api';
  import AddToSpace from './AddToSpace.svelte';
  import PrivateImage from './PrivateImage.svelte';
  import { formatDate, formatSize } from './format';
  import { buildHash } from './query';
  import { canReadContent, previewVariant, snippetParts } from './search';
  import { app, messageOf } from './state.svelte';

  type Hit = SearchResponse['results'][number];
  let { hit }: { hit: Hit } = $props();

  const ctrl = new AbortController();
  onDestroy(() => ctrl.abort());

  const best = $derived(hit.paths[0]);
  const readable = $derived(hit.paths.find((p) => canReadContent(p.access)));
  const variant = $derived(previewVariant(hit.mime_type));
  // Names, sizes and dates are metadata. Anything derived from the content (snippets,
  // the content match, the preview) is shown only when a path grants it.
  const highlights = $derived(readable ? hit.highlights : []);
  const matched = $derived(readable ? hit.matched_on : hit.matched_on.filter((m) => m === 'filename'));
  let preview = $state(false);
  let busy = $state(false);
  let notice = $state('');
  let failed = $state('');

  async function download() {
    if (!readable || busy) return;
    busy = true;
    notice = failed = '';
    try {
      const id = encodeURIComponent(readable.file_id);
      const { available } = unwrap(await app.api.GET('/api/v1/files/{file_id}/availability', {
        params: { path: { file_id: readable.file_id } }, cache: 'no-store', signal: ctrl.signal,
      }));
      if (!available) {
        notice = 'The original is offline right now: the machine that holds it is not reachable. Try again later.';
        return;
      }
      const blob = await (await app.fetchPrivate(`/api/v1/files/${id}/download`, ctrl.signal)).blob();
      if (ctrl.signal.aborted) return;
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = readable.filename;
      a.click();
      setTimeout(() => URL.revokeObjectURL(url), 30_000);
    } catch (e) {
      failed = messageOf(e);
    } finally {
      busy = false;
    }
  }
</script>

<li class="hit">
  <div class="head">
    <strong>{best?.filename ?? 'Unnamed file'}</strong>
    <span class="stats">{formatSize(hit.size)} · {hit.mime_type ?? 'unknown type'} · {formatDate(best?.mtime)}</span>
    {#if !readable}<span class="badge" title="Names, sizes and dates only">Metadata only</span>{/if}
    {#each matched as m (m)}<span class="badge">{m}</span>{/each}
  </div>
  <ul class="plain paths">
    {#each hit.paths as p (p.file_id)}
      <li>
        {#if p.access === 'owner' && p.source_id}
          <a href={buildHash('tree', { source_id: p.source_id, path: p.folder })}>{p.source}:/{p.path}</a>
        {:else}
          <span>{p.path}</span>
          {#if p.space_id}
            {@const space = [...(app.spaces?.owned ?? []), ...(app.spaces?.received ?? [])].find((s) => s.id === p.space_id)}
            <span class="note">· {space?.name ?? 'shared space'} · {p.owner}</span>
          {/if}
        {/if}
      </li>
    {/each}
    {#if hit.path_count > hit.paths.length}<li class="note">and {hit.path_count - hit.paths.length} more locations</li>{/if}
  </ul>
  {#each highlights as h, i (i)}
    <p class="snippet">
      {#each snippetParts(h.snippet) as part, j (j)}{#if part.mark}<mark>{part.text}</mark>{:else}{part.text}{/if}{/each}
    </p>
  {/each}
  {#if readable}
    <div class="inline actions">
      {#if variant}
        <button aria-expanded={preview} onclick={() => (preview = !preview)}>{preview ? 'Hide preview' : 'Preview'}</button>
      {/if}
      <button disabled={busy} onclick={download}>{busy ? 'Downloading…' : 'Download original'}</button>
      {#if readable.access === 'owner' && app.canShare}<AddToSpace item={{ file_id: readable.file_id }} />{/if}
    </div>
    {#if preview && variant}
      <p><PrivateImage src={`/api/v1/files/${encodeURIComponent(readable.file_id)}/previews/${variant}`} alt="Preview of {readable.filename}" /></p>
    {/if}
    {#if notice}<p class="note" role="status">{notice}</p>{/if}
    {#if failed}<p class="error" role="alert">{failed}</p>{/if}
  {/if}
</li>

<style>
  .hit { padding: 0.7rem 0; border-bottom: 1px solid var(--line); list-style: none; }
  .head { display: flex; flex-wrap: wrap; gap: 0.2rem 0.6rem; align-items: baseline; }
  .paths { font-size: 0.9em; word-break: break-all; }
  .snippet { margin: 0.3rem 0; color: var(--muted); }
  mark { background: color-mix(in srgb, var(--accent) 30%, transparent); color: inherit; }
  .actions { flex-wrap: wrap; margin-top: 0.4rem; }
  :global(.hit img) { max-width: min(100%, 32rem); max-height: 24rem; border-radius: 4px; }
</style>
