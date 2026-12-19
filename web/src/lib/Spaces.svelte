<script lang="ts">
  import { onDestroy } from 'svelte';
  import { unwrap } from './api';
  import { buildHash } from './query';
  import { app, messageOf } from './state.svelte';
  import SpaceEditor from './SpaceEditor.svelte';
  import SpaceBrowser from './SpaceBrowser.svelte';

  const selected = $derived(app.route.params.get('id'));
  const browse = $derived(app.route.params.get('browse'));
  const browsed = $derived([...(app.spaces?.owned ?? []), ...(app.spaces?.received ?? [])].find((s) => s.id === browse));
  const owned = $derived(app.spaces?.owned ?? []);
  const received = $derived(app.spaces?.received ?? []);
  const ctrl = new AbortController();
  onDestroy(() => ctrl.abort());
  let name = $state('');
  let busy = $state(false);
  let error = $state('');

  async function create(e: SubmitEvent) {
    e.preventDefault();
    if (busy || !name.trim()) return;
    busy = true;
    error = '';
    try {
      const space = unwrap(await app.api.POST('/api/v1/spaces', { body: { name: name.trim() }, signal: ctrl.signal }));
      if (ctrl.signal.aborted || !app.spaces) return;
      app.spaces.owned.push(space);
      app.navigate('spaces', { id: space.id });
      name = '';
    } catch (e) {
      error = messageOf(e);
    } finally {
      busy = false;
    }
  }
</script>

<section class="library">
  <h1>Spaces</h1>
  <p>Share a collection without moving files or exposing its parent folders. Members can look, never organize.</p>
  <div class="workspace">
    <aside>
      <h2>My spaces</h2>
      {#if app.canShare}
        <form class="inline" onsubmit={create}>
          <input aria-label="New space name" placeholder="Space name" required bind:value={name} disabled={busy} />
          <button class="primary" disabled={busy || !name.trim()}>Create</button>
        </form>
        {#if error}<p class="error" role="alert">{error}</p>{/if}
      {:else}
        <p class="note">Managing spaces requires an unrestricted owner session.</p>
      {/if}
      <ul class="plain">
        {#each owned as space (space.id)}
          <li><a class="space-link" aria-current={selected === space.id ? 'page' : undefined} href={buildHash('spaces', { id: space.id })}>{space.name}</a></li>
        {:else}
          <li class="note">No spaces yet.</li>
        {/each}
      </ul>
      <h2>Shared with me</h2>
      <ul class="plain">
        {#each received as space (space.id)}
          <li>
            <a class="space-link" aria-current={browse === space.id ? 'page' : undefined} href={buildHash('spaces', { browse: space.id })}>
              <strong>{space.name}</strong> · {space.owner}
              <small>{space.access === 'metadata' ? 'Metadata only' : 'Content & downloads'} · read-only</small>
            </a>
          </li>
        {:else}
          <li class="note">Nothing shared with you yet.</li>
        {/each}
      </ul>
    </aside>
    <div class="panel">
      {#if browse}
        {#if browsed}
          {#key `${browse}:${app.route.params.get('folder') ?? ''}`}
            <SpaceBrowser space={browsed} folder={app.route.params.get('folder') ?? ''} />
          {/key}
          <p><a href={buildHash('search', { scope: browse })}>Search in this space</a></p>
        {:else}
          <p role="alert" class="error">This space is unavailable.</p>
        {/if}
      {:else if selected}
        {#if owned.some((s) => s.id === selected)}
          {#key selected}<SpaceEditor id={selected} />{/key}
        {:else}
          <p role="alert" class="error">This space is unavailable.</p>
        {/if}
      {:else}
        <h2>Choose a space</h2>
        <p>Open a shared space to browse its files, or <a href="#/search?scope=received">search everything shared with you</a>.</p>
        {#if app.canShare}
          <p>Create a space, add a folder from the <a href="#/tree">tree</a> or a file from <a href="#/search?scope=personal">your search results</a>, then invite a member by username.</p>
          <p>Folder contents update automatically. Sharing a single file does not share its siblings.</p>
        {/if}
      {/if}
    </div>
  </div>
</section>

<style>
  .space-link { display: block; padding: 0.6rem; border-radius: 0.4rem; text-decoration: none; }
  .space-link[aria-current], .space-link:hover { background: color-mix(in srgb, var(--accent) 10%, transparent); }
  small { display: block; color: var(--muted); }
</style>
