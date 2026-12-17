<script lang="ts">
  import { onMount } from 'svelte';
  import { ApiError, unwrap, unwrapEmpty, type Space } from './api';
  import { buildHash } from './query';
  import { app, messageOf } from './state.svelte';

  let { id }: { id: string } = $props();
  const ctrl = new AbortController();
  const signal = ctrl.signal;
  let space = $state<Space | null>(null);
  const editable = $derived(app.canShare && space?.access === 'owner');
  let name = $state('');
  let username = $state('');
  let access = $state<'metadata' | 'content'>('metadata');
  let error = $state('');
  let busy = $state(false);

  async function update(request: () => Promise<Space | null>) {
    if (busy) return;
    busy = true;
    error = '';
    try {
      const next = await request();
      if (signal.aborted || !app.spaces) return;
      space = next;
      if (space) {
        name = space.name;
        app.spaces.owned = app.spaces.owned.map((s) => s.id === id ? space! : s);
      } else {
        app.spaces.owned = app.spaces.owned.filter((s) => s.id !== id);
        app.navigate('spaces', {});
      }
    } catch (e) {
      if (e instanceof ApiError && (e.status === 403 || e.status === 404)) space = null;
      error = messageOf(e);
    } finally {
      busy = false;
    }
  }

  function load() {
    return update(async () => unwrap(await app.api.GET('/api/v1/spaces/{id}', { params: { path: { id } }, signal, cache: 'no-store' })));
  }
  onMount(() => {
    void load();
    return () => ctrl.abort();
  });

  function rename(e: SubmitEvent) {
    e.preventDefault();
    return update(async () => unwrap(await app.api.PATCH('/api/v1/spaces/{id}', {
      params: { path: { id } }, body: { name: name.trim() }, signal,
    })));
  }

  function remove() {
    if (!confirm(`Delete “${space?.name}” and revoke all its members? Source files will not be deleted.`)) return;
    return update(async () => {
      unwrapEmpty(await app.api.DELETE('/api/v1/spaces/{id}', { params: { path: { id } }, signal }));
      return null;
    });
  }

  function grant(user: string, level: 'metadata' | 'content') {
    return update(async () => {
      const result = unwrap(await app.api.PUT('/api/v1/spaces/{id}/members', {
        params: { path: { id } }, body: { username: user, access: level }, signal,
      }));
      username = '';
      access = 'metadata';
      return result;
    });
  }

  function revoke(user_id: number) {
    return update(async () => unwrap(await app.api.DELETE('/api/v1/spaces/{id}/members/{user_id}', {
      params: { path: { id, user_id } }, signal,
    })));
  }

  function removeItem(item_id: string) {
    return update(async () => unwrap(await app.api.DELETE('/api/v1/spaces/{id}/items/{item_id}', {
      params: { path: { id, item_id } }, signal,
    })));
  }
</script>

{#if error}<p role="alert" class="error">{error} <button onclick={load}>Reload space</button></p>{/if}
{#if space}
  <div class="inline">
    <h2>{space.name}</h2>
    <a href={buildHash('spaces', { browse: id })}>Browse files</a>
  </div>
  {#if editable}
    <form class="inline" onsubmit={rename}>
      <input aria-label="Rename space" required bind:value={name} disabled={busy} />
      <button disabled={busy || !name.trim() || name.trim() === space.name}>Rename</button>
    </form>
    <h3>Shared folders & files</h3>
    <p>Include a folder and its future contents from the <a href="#/tree">tree</a>, or a single file from <a href="#/search?scope=personal">search</a>.</p>
    <ul class="plain">
      {#each space.items ?? [] as item (item.id)}
        <li class="inline">
          <span class="badge">{item.kind}</span>
          {#if item.kind === 'folder'}
            <a href={buildHash('tree', { source_id: item.source_id, path: item.path })}>{item.source}:/{item.path}</a>
          {:else}
            <span>{item.source}:/{item.path}</span>
          {/if}
          {#if !item.active}<span class="badge review">Unavailable</span>{/if}
          <button disabled={busy} onclick={() => removeItem(item.id)}>Remove</button>
        </li>
      {:else}<li class="note">No files or folders included yet.</li>{/each}
    </ul>
    <h3>Members</h3>
    <p>Metadata shows names, sizes and dates. Content also allows text search, previews and original downloads. Both are read-only.</p>
    <form class="inline" onsubmit={(e) => { e.preventDefault(); void grant(username.trim(), access); }}>
      <input aria-label="Username" placeholder="Username" required bind:value={username} disabled={busy} />
      <select aria-label="Access" bind:value={access} disabled={busy}>
        <option value="metadata">Metadata only</option>
        <option value="content">Content & downloads</option>
      </select>
      <button class="primary" disabled={busy || !username.trim()}>Share</button>
    </form>
    <ul class="plain">
      {#each space.members ?? [] as member (member.user_id)}
        <li class="inline">
          <strong>{member.username}</strong> <span class="badge">{member.access}</span>
          <button disabled={busy} onclick={() => grant(member.username, member.access === 'content' ? 'metadata' : 'content')}>
            {member.access === 'content' ? 'Limit to metadata' : 'Allow content & downloads'}
          </button>
          <button disabled={busy} onclick={() => revoke(member.user_id)}>Revoke</button>
        </li>
      {:else}<li class="note">Private. Nobody else has access.</li>{/each}
    </ul>
    <hr />
    <button class="error" disabled={busy} onclick={remove}>Delete space</button>
  {/if}
{:else if busy}
  <p>Loading space…</p>
{/if}

<style>
  li { border-top: 1px solid var(--line); padding-block: 0.6rem; }
  form { margin-bottom: 1rem; }
  hr { border: 0; border-top: 1px solid var(--line); margin-block: 1.5rem; }
</style>
