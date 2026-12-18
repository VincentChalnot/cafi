<script lang="ts">
  import { onMount } from 'svelte';
  import { app } from './lib/state.svelte';
  import Setup from './lib/Setup.svelte';
  import Tree from './lib/Tree.svelte';
  import Projects from './lib/Projects.svelte';

  onMount(() => app.init());

  const source = $derived(app.route.params.get('source') ?? app.sources[0]?.code ?? '');
  const path = $derived(app.route.params.get('path') ?? '');
  const projectsEnabled = $derived(app.has('projects'));
</script>

{#if !app.ready}
  <p class="loading">Loading…</p>
{:else if !app.token || !app.session}
  <Setup />
{:else}
  <header>
    <strong>Cafi</strong>
    <nav>
      <a href="#/tree?source={encodeURIComponent(source)}" class:active={app.route.view === 'tree'}>Tree</a>
      {#if projectsEnabled}
        <a href="#/projects" class:active={app.route.view === 'projects'}>Projects</a>
      {/if}
    </nav>
    {#if app.route.view === 'tree'}
      <label>Source
        <select value={source} onchange={(e) => app.navigate('tree', { source: e.currentTarget.value })}>
          {#each app.sources as s (s.code)}
            <option value={s.code}>{s.code}{s.online ? '' : ' (offline)'}</option>
          {/each}
        </select>
      </label>
    {/if}
    <span class="spacer"></span>
    <span class="user">{app.session.user.username} · server {app.session.server.version}</span>
    <button onclick={() => app.signOut()}>Sign out</button>
  </header>
  <main>
    {#if app.sources.length === 0}
      <p>No source yet: run a scan first.</p>
    {:else if app.route.view === 'projects' && projectsEnabled}
      <Projects />
    {:else}
      <Tree {source} {path} />
    {/if}
  </main>
{/if}
