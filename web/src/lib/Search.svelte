<script lang="ts">
  import { unwrap, type SearchResponse } from './api';
  import { formatCount } from './format';
  import { PAGE_SIZE, parseSearch, searchHash, searchRequest, type Mode, type SearchParams } from './search';
  import SearchResult from './SearchResult.svelte';
  import { app, messageOf } from './state.svelte';

  const params = $derived(parseSearch(app.route.params));
  const hasSpaces = $derived(app.has('spaces'));
  const modes = $derived<{ value: Mode; label: string }[]>([
    { value: 'auto', label: 'Automatic' },
    { value: 'filename', label: 'File names' },
    ...(app.has('search.content') ? [{ value: 'content' as const, label: 'Text content' }] : []),
    ...(app.has('search.semantic') ? [{ value: 'semantic' as const, label: 'Meaning' }] : []),
    ...(app.has('search.hybrid') ? [{ value: 'hybrid' as const, label: 'Everything' }] : []),
  ]);
  const MIMES = [
    ['', 'Any type'], ['image/', 'Images'], ['video/', 'Videos'], ['audio/', 'Audio'],
    ['application/pdf', 'PDF'], ['text/', 'Text'],
  ];

  let form = $state<SearchParams>(parseSearch(new URLSearchParams()));
  $effect(() => {
    form = { ...params };
  });
  const needsQuery = $derived(form.mode === 'content' || form.mode === 'semantic' || form.mode === 'hybrid');
  const personalScope = $derived(!hasSpaces || form.scope === 'personal');

  let data = $state<SearchResponse | null>(null);
  let error = $state('');
  let loading = $state(false);

  // Each request supersedes the previous one; a response that arrives late is dropped.
  $effect(() => {
    const sp = params;
    const ctrl = new AbortController();
    data = null;
    error = '';
    if ((sp.mode === 'content' || sp.mode === 'semantic' || sp.mode === 'hybrid') && !sp.q.trim()) return;
    loading = true;
    (async () => {
      try {
        const res = unwrap(await app.api.POST('/api/v1/search', {
          body: searchRequest(sp, hasSpaces), cache: 'no-store', signal: ctrl.signal,
        }));
        if (!ctrl.signal.aborted && app.session) data = res;
      } catch (e) {
        if (!ctrl.signal.aborted) error = messageOf(e);
      } finally {
        if (!ctrl.signal.aborted) loading = false;
      }
    })();
    return () => ctrl.abort();
  });

  function submit(e: SubmitEvent) {
    e.preventDefault();
    location.hash = searchHash({ ...form, page: 0 });
  }

  function scopeChanged() {
    if (form.scope !== 'personal') {
      form.sourceId = null;
      form.path = '';
    }
  }

  const pages = $derived(data ? Math.ceil(data.total / PAGE_SIZE) : 0);
  const mimeFacet = $derived(data?.facets?.mime_type ?? []);
  const note = $derived(
    params.scope === 'received' ? 'Shared with you: read-only.' : params.scope === 'personal' ? 'Your own files.' : '',
  );
</script>

<section class="search">
  <h1>Search</h1>
  <form class="filters" onsubmit={submit} role="search">
    <label class="grow">Search
      <input type="search" bind:value={form.q} placeholder={needsQuery ? 'Words to look for' : 'File name, folder, or leave empty to browse'} />
    </label>
    <label>Look in
      <select bind:value={form.mode}>
        {#each modes as m (m.value)}<option value={m.value}>{m.label}</option>{/each}
      </select>
    </label>
    {#if hasSpaces}
      <label>Where
        <select bind:value={form.scope} onchange={scopeChanged}>
          <option value="all">Mine and shared with me</option>
          <option value="personal">Only my files</option>
          <option value="received">Only shared with me</option>
          {#if app.spaces?.owned.length}
            <optgroup label="My spaces">
              {#each app.spaces.owned as s (s.id)}<option value={s.id}>{s.name}</option>{/each}
            </optgroup>
          {/if}
          {#if app.spaces?.received.length}
            <optgroup label="Shared spaces">
              {#each app.spaces.received as s (s.id)}<option value={s.id}>{s.name} · {s.owner}</option>{/each}
            </optgroup>
          {/if}
        </select>
      </label>
    {/if}
    {#if personalScope && app.personalSources.length}
      <label>Source
        <select bind:value={form.sourceId} onchange={() => (form.path = '')}>
          <option value={null}>All sources</option>
          {#each app.personalSources as s (s.id)}<option value={s.id}>{s.code}</option>{/each}
        </select>
      </label>
      {#if form.sourceId !== null}
        <label>Folder
          <input bind:value={form.path} placeholder="Folder path, e.g. photos/2024" />
        </label>
      {/if}
    {/if}
    <label>Type
      <select bind:value={form.mime}>
        {#each MIMES as [value, label] (value)}<option {value}>{label}</option>{/each}
      </select>
    </label>
    <button class="primary" disabled={needsQuery && !form.q.trim()}>Search</button>
  </form>

  {#if note}<p class="note">{note}</p>{/if}
  {#if needsQuery && !params.q.trim() && (params.mode === form.mode)}
    <p class="note">This kind of search needs words to look for.</p>
  {/if}
  {#if error}<p class="error" role="alert">{error}</p>{/if}
  {#if loading}<p role="status">Searching…</p>{/if}
  {#if data}
    <p class="stats" role="status">
      {data.total_is_estimate ? 'At least ' : ''}{formatCount(data.total)} {data.total === 1 ? 'file' : 'files'}
      · {data.mode_used === 'browse' ? 'newest first' : `by ${data.mode_used}`} · {data.took_ms} ms
    </p>
    {#if data.fuzzy}<p class="note">No exact match: showing close matches.</p>{/if}
    {#if data.degraded.length}<p class="note" role="status">Search by meaning is unavailable right now; these results come from the other methods.</p>{/if}
    {#if mimeFacet.length > 1}
      <p class="tabs" aria-label="Types found">
        {#each mimeFacet.slice(0, 8) as f (f.value)}
          <a class="badge" href={searchHash({ ...params, mime: f.value, page: 0 })}>{f.value} {formatCount(f.count)}</a>
        {/each}
      </p>
    {/if}
    <ul class="plain">
      {#each data.results as hit, i (`${params.page}:${i}`)}
        <SearchResult {hit} />
      {:else}
        <li>Nothing found. Try fewer words or another place to look.</li>
      {/each}
    </ul>
    {#if pages > 1}
      <p class="pager">
        {#if params.page > 0}<a href={searchHash({ ...params, page: params.page - 1 })}>Previous</a>{/if}
        <span>Page {params.page + 1} of {formatCount(pages)}</span>
        {#if params.page + 1 < pages && params.page + 1 < 10000 / PAGE_SIZE}<a href={searchHash({ ...params, page: params.page + 1 })}>Next</a>{/if}
      </p>
    {/if}
  {/if}
</section>

<style>
  .grow { flex: 1 1 18rem; }
  .grow input { width: 100%; box-sizing: border-box; }
  .tabs { margin: 0.25rem 0; }
</style>
