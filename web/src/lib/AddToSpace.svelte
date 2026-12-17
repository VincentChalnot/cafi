<script lang="ts">
  import { onDestroy } from 'svelte';
  import { unwrap } from './api';
  import { app, messageOf } from './state.svelte';
  import { buildHash } from './query';

  let { item }: { item: { folder_id: number } | { file_id: string } } = $props();
  const ctrl = new AbortController();
  onDestroy(() => ctrl.abort());
  let id = $state('');
  let busy = $state(false);
  let error = $state('');
  let added = $state('');
  const label = $derived('folder_id' in item ? 'folder' : 'file');

  async function add(e: SubmitEvent) {
    e.preventDefault();
    if (!id || busy) return;
    busy = true;
    error = '';
    try {
      const space = unwrap(await app.api.POST('/api/v1/spaces/{id}/items', {
        params: { path: { id } }, body: item, signal: ctrl.signal,
      }));
      added = space.name;
    } catch (e) {
      error = messageOf(e);
    } finally {
      busy = false;
    }
  }
</script>

{#if app.canShare && app.spaces}
  {#if app.spaces.owned.length}
    <form class="inline" onsubmit={add}>
      <select aria-label="Space for this {label}" disabled={busy} bind:value={id} onchange={() => { added = ''; error = ''; }}>
        <option value="" disabled>Choose a space</option>
        {#each app.spaces.owned as space (space.id)}<option value={space.id}>{space.name}</option>{/each}
      </select>
      <button disabled={!id || busy || !!added}>Add {label} to space</button>
    </form>
    {#if label === 'folder'}<p class="note">Includes subfolders and future files.</p>{/if}
    {#if added}<p role="status">Added to <a href={buildHash('spaces', { id })}>{added}</a>.</p>{/if}
    {#if error}<p role="alert" class="error">{error}</p>{/if}
  {:else}
    <a href="#/spaces">Create a space to share this {label}</a>
  {/if}
{/if}
