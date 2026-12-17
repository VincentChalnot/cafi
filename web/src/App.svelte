<script lang="ts">
  import { onMount } from 'svelte';
  import { app } from './lib/state.svelte';
  import Setup from './lib/Setup.svelte';
  import Tree from './lib/Tree.svelte';
  import Projects from './lib/Projects.svelte';
  import Review from './lib/Review.svelte';
  import Taxonomy from './lib/Taxonomy.svelte';
  import Dashboard from './lib/Dashboard.svelte';
  import Duplicates from './lib/Duplicates.svelte';
  import Triage from './lib/Triage.svelte';

  onMount(() => app.init());

  const source = $derived(app.route.params.get('source') ?? app.sources[0]?.code ?? '');
  const path = $derived(app.route.params.get('path') ?? '');
  const projectsEnabled = $derived(app.has('projects'));
  const classification = $derived(app.has('classification'));
  const duplicates = $derived(app.has('duplicates'));
  const triage = $derived(app.has('triage'));
</script>

{#if !app.ready}
  <p class="loading">Loading…</p>
{:else if app.logout}
  <main class="setup">
    <h1>Cafi</h1>
    {#if app.logout === 'pending'}
      <p role="status">Signing out…</p>
    {:else}
      <p class="error" role="alert">Sign-out could not be confirmed. Your browser session may still be active.</p>
      <button onclick={() => app.signOut()}>Retry sign-out</button>
    {/if}
  </main>
{:else if !app.session}
  <Setup />
{:else}
  <header>
    <strong>Cafi</strong>
    <nav>
      <a href="#/tree?source={encodeURIComponent(source)}" class:active={app.route.view === 'tree'}>Tree</a>
      {#if projectsEnabled}
        <a href="#/projects" class:active={app.route.view === 'projects'}>Projects</a>
      {/if}
      {#if classification}
        <a href="#/review" class:active={app.route.view === 'review'}>Review</a>
        <a href="#/taxonomy" class:active={app.route.view === 'taxonomy'}>Themes</a>
        <a href="#/dashboard" class:active={app.route.view === 'dashboard'}>Progress</a>
      {/if}
      {#if triage}
        <a href="#/triage" class:active={app.route.view === 'triage'}>Triage</a>
      {/if}
      {#if duplicates}
        <a href="#/duplicates" class:active={app.route.view === 'duplicates'}>Duplicates</a>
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
    {:else if app.route.view === 'review' && classification}
      <Review />
    {:else if app.route.view === 'taxonomy' && classification}
      <Taxonomy />
    {:else if app.route.view === 'dashboard' && classification}
      <Dashboard />
    {:else if app.route.view === 'duplicates' && duplicates}
      <Duplicates />
    {:else if app.route.view === 'triage' && triage}
      <Triage />
    {:else}
      <Tree {source} {path} />
    {/if}
  </main>
{/if}
