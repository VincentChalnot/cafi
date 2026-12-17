<script lang="ts">
  import { unwrap, type Space, type SpaceFolder } from './api';
  import FileActions from './FileActions.svelte';
  import { formatDate, formatSize } from './format';
  import { buildHash } from './query';
  import { canReadContent } from './search';
  import { app, messageOf } from './state.svelte';

  const PAGE = 100;
  let { space, folder }: { space: Space; folder: string } = $props();

  let level = $state<SpaceFolder | null>(null);
  let error = $state('');
  let page = $state(0);

  // One level at a time, always by the space's own paths: the owner's folders above it are never named.
  $effect(() => {
    const ctrl = new AbortController();
    const [id, path, offset] = [space.id, folder, page * PAGE];
    level = null;
    error = '';
    (async () => {
      try {
        const res = unwrap(await app.api.GET('/api/v1/spaces/{id}/files', {
          params: { path: { id }, query: { folder: path, limit: PAGE, offset } }, cache: 'no-store', signal: ctrl.signal,
        }));
        if (!ctrl.signal.aborted && app.session) level = res;
      } catch (e) {
        if (!ctrl.signal.aborted) error = messageOf(e);
      }
    })();
    return () => ctrl.abort();
  });

  const crumbs = $derived(folder.split('/').filter(Boolean).map((name, i, all) => ({ name, path: all.slice(0, i + 1).join('/') })));
  const here = (path: string) => buildHash('spaces', { browse: space.id, folder: path });
  const child = (name: string) => (folder ? `${folder}/${name}` : name);
  const pages = $derived(level ? Math.ceil(level.total / PAGE) : 0);
</script>

<nav class="crumbs" aria-label="Location in the space">
  <a href={here('')}>{space.name}</a>
  {#each crumbs as c (c.path)} / <a href={here(c.path)}>{c.name}</a>{/each}
</nav>
<p class="note">
  {space.owner === app.session?.user.username ? 'Your space' : `Shared by ${space.owner}`} ·
  {space.access === 'metadata' ? 'names, sizes and dates only' : 'content and downloads'} · read-only
</p>
{#if error}<p class="error" role="alert">{error}</p>{/if}
{#if level}
  <ul class="plain">
    {#each level.folders as name (name)}
      <li class="row"><a href={here(child(name))}>📁 {name}</a></li>
    {/each}
    {#each level.files as f (f.file_id)}
      <li class="row">
        <div class="inline">
          <strong>{f.filename}</strong>
          <span class="stats">{formatSize(f.size)} · {f.mime_type ?? 'unknown type'} · {formatDate(f.mtime)}</span>
        </div>
        {#if canReadContent(f.access)}<FileActions file_id={f.file_id} filename={f.filename} mime_type={f.mime_type} />{/if}
      </li>
    {/each}
    {#if !level.folders.length && !level.files.length}<li class="note">Nothing here.</li>{/if}
  </ul>
  {#if pages > 1}
    <p class="pager">
      {#if page > 0}<button onclick={() => page--}>Previous</button>{/if}
      <span>Page {page + 1} of {pages}</span>
      {#if page + 1 < pages}<button onclick={() => page++}>Next</button>{/if}
    </p>
  {/if}
{:else if !error}
  <p>Loading…</p>
{/if}

<style>
  .row { padding: 0.5rem 0; border-bottom: 1px solid var(--line); }
</style>
