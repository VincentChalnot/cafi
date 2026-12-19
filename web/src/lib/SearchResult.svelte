<script lang="ts">
  import type { SearchResponse } from './api';
  import AddToSpace from './AddToSpace.svelte';
  import FileActions from './FileActions.svelte';
  import { formatDate, formatSize } from './format';
  import { buildHash } from './query';
  import { canReadContent, snippetParts } from './search';
  import { app } from './state.svelte';

  type Hit = SearchResponse['results'][number];
  let { hit }: { hit: Hit } = $props();

  const best = $derived(hit.paths[0]);
  const readable = $derived(hit.paths.find((p) => canReadContent(p.access)));
  // Names, sizes and dates are metadata. Anything derived from the content (snippets,
  // the content match, the preview) is shown only when a path grants it.
  const highlights = $derived(readable ? hit.highlights : []);
  const matched = $derived(readable ? hit.matched_on : hit.matched_on.filter((m) => m === 'filename'));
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
    <FileActions file_id={readable.file_id} filename={readable.filename} mime_type={hit.mime_type} />
    {#if readable.access === 'owner' && app.canShare}<AddToSpace item={{ file_id: readable.file_id }} />{/if}
  {/if}
</li>

<style>
  .hit { padding: 0.7rem 0; border-bottom: 1px solid var(--line); list-style: none; }
  .head { display: flex; flex-wrap: wrap; gap: 0.2rem 0.6rem; align-items: baseline; }
  .paths { font-size: 0.9em; word-break: break-all; }
  .snippet { margin: 0.3rem 0; color: var(--muted); }
  mark { background: color-mix(in srgb, var(--accent) 30%, transparent); color: inherit; }
</style>
