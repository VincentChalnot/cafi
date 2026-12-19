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
  import Search from './lib/Search.svelte';
  import Spaces from './lib/Spaces.svelte';

  onMount(() => app.init());

  const sourceID = $derived(app.route.params.get('source_id'));
  const source = $derived(sourceID === null ? app.sources[0] : app.sources.find((s) => String(s.id) === sourceID));
  const path = $derived(app.route.params.get('path') ?? '');
  const personal = $derived(app.personalSources.length > 0);
  const projectsEnabled = $derived(personal && app.has('projects'));
  const classification = $derived(personal && app.has('classification'));
  const duplicates = $derived(personal && app.has('duplicates'));
  const triage = $derived(personal && app.has('triage'));
  const spaces = $derived(app.has('spaces'));
  const search = $derived(app.has('search.filename'));
  const view = $derived(app.route.view === 'tree' && !app.sources.length && search ? 'search' : app.route.view);
  let refresh = $state(0);

  $effect(() => {
    refresh;
    if (!spaces || !(view === 'search' || view === 'spaces' || (view === 'tree' && app.canShare))) return;
    const ctrl = new AbortController();
    void app.loadSpaces(ctrl.signal);
    return () => ctrl.abort();
  });
</script>

<svelte:window onpageshow={(e) => { if (e.persisted) location.reload(); }} />
<svelte:document onvisibilitychange={() => {
  if (!document.hidden && view === 'search' && spaces) refresh++;
}} />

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
      {#if search}<a href="#/search" class:active={view === 'search'}>Search</a>{/if}
      {#if spaces}<a href="#/spaces" class:active={view === 'spaces'}>Spaces</a>{/if}
      {#if app.sources.length}
        <a href={source ? `#/tree?source_id=${source.id}` : '#/tree'} class:active={app.route.view === 'tree'}>Tree</a>
      {/if}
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
    {#if app.route.view === 'tree' && app.sources.length}
      <label>Source
        <select value={String(source?.id ?? '')} onchange={(e) => app.navigate('tree', { source_id: e.currentTarget.value })}>
          {#if !source}<option value="" disabled>Choose a source</option>{/if}
          {#each app.sources as s (s.id)}
            <option value={String(s.id)}>{s.owner} / {s.code}{s.online ? '' : ' (offline)'}</option>
          {/each}
        </select>
      </label>
    {/if}
    <span class="spacer"></span>
    <span class="user">{app.session.user.username} · server {app.session.server.version}</span>
    <button onclick={() => app.signOut()}>Sign out</button>
  </header>
  <main>
    {#if app.spacesError && spaces && (view === 'spaces' || view === 'search' || view === 'tree')}
      <p class="error" role="alert">Could not load spaces. {app.spacesError} <button onclick={() => refresh++}>Retry</button></p>
    {/if}
    {#if view === 'search' && search}
      {#if !spaces || app.spaces}
        <Search />
      {:else if !app.spacesError}
        <p>Loading spaces…</p>
      {/if}
    {:else if view === 'spaces' && spaces}
      {#if app.spaces}
        <Spaces />
      {:else if !app.spacesError}
        <p>Loading spaces…</p>
      {/if}
    {:else if app.sources.length === 0}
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
    {:else if source}
      {#key source.id}
        <Tree {source} {path} />
      {/key}
    {:else}
      <p class="error" role="alert">This source is unavailable. Choose a different source.</p>
    {/if}
  </main>
{/if}
