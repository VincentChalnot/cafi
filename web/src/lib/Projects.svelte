<script lang="ts">
  import { unwrap, type ProjectList } from './api';
  import { app, messageOf } from './state.svelte';
  import { isProjectOrder, type ProjectOrder } from './query';
  import { formatCount, formatDate, formatSize } from './format';
  import Badges from './Badges.svelte';

  const PAGE = 50;

  // All of the screen's state is in the URL.
  const p = $derived(app.route.params);
  const sourceID = $derived(p.get('source_id') ?? '');
  const source = $derived(app.personalSources.find((s) => String(s.id) === sourceID));
  const q = $derived(p.get('q') ?? '');
  const type = $derived(p.get('type') ?? '');
  const category = $derived(p.get('category') ?? '');
  const confidence = $derived(p.get('confidence') ?? '');
  const review = $derived(p.get('review') === 'true');
  const withSub = $derived(p.get('role') === 'any');
  const order = $derived<ProjectOrder>(isProjectOrder(p.get('order')) ? (p.get('order') as ProjectOrder) : 'path');
  const offset = $derived(Math.max(0, Number(p.get('offset') ?? '0') || 0));

  let list = $state<ProjectList | null>(null);
  let error = $state('');
  let loading = $state(false);

  function set(changes: Record<string, string | number | boolean | null>) {
    const next: Record<string, string | number | boolean | null> = {};
    for (const [k, v] of p.entries()) next[k] = v;
    // Any filter change goes back to the first page.
    if (!('offset' in changes)) next['offset'] = null;
    app.navigate('projects', { ...next, ...changes });
  }

  $effect(() => {
    const ctrl = new AbortController();
    list = null;
    if (sourceID && !source) {
      error = 'This source is unavailable.';
      loading = false;
      return;
    }
    loading = true;
    error = '';
    app.api
      .GET('/api/v1/projects', {
        params: {
          query: {
            source: source?.code,
            q: q || undefined,
            type: type || undefined,
            category: (category || undefined) as 'code' | 'creative' | 'other' | undefined,
            confidence: (confidence || undefined) as 'high' | 'low' | undefined,
            review: review ? 'true' : undefined,
            role: withSub ? 'any' : 'root',
            order,
            limit: PAGE,
            offset,
          },
        },
        signal: ctrl.signal,
      })
      .then((res) => {
        list = unwrap(res);
        loading = false;
      })
      .catch((e) => {
        const m = messageOf(e);
        if (m) {
          error = m;
          loading = false;
        }
      });
    return () => ctrl.abort();
  });

  // A column header sorts on the server; the endpoint documents which orders exist.
  const columns: { label: string; order: ProjectOrder | null }[] = [
    { label: 'Path', order: 'path' },
    { label: 'Type', order: 'type' },
    { label: 'Detected from', order: null },
    { label: 'Files', order: '-file_count' },
    { label: 'Size', order: '-size' },
    { label: 'Modified', order: '-mtime' },
    { label: 'Sub-projects', order: '-subprojects' },
  ];

  const total = $derived(list?.total ?? 0);
</script>

<section class="projects">
  <form class="filters" onsubmit={(e) => e.preventDefault()}>
    <label>Source
      <select value={sourceID} onchange={(e) => set({ source_id: e.currentTarget.value })}>
        <option value="">all</option>
        {#each app.personalSources as s (s.id)}<option value={String(s.id)}>{s.owner} / {s.code}</option>{/each}
      </select>
    </label>
    <label>Path contains
      <input type="search" value={q} onchange={(e) => set({ q: e.currentTarget.value })} />
    </label>
    <label>Type
      <select value={type} onchange={(e) => set({ type: e.currentTarget.value })}>
        <option value="">any</option>
        {#each list?.facets.type ?? [] as t (t.value)}<option value={t.value}>{t.value} ({t.count})</option>{/each}
      </select>
    </label>
    <label>Category
      <select value={category} onchange={(e) => set({ category: e.currentTarget.value })}>
        <option value="">any</option>
        <option value="code">code</option>
        <option value="creative">creative</option>
        <option value="other">other</option>
      </select>
    </label>
    <label>Confidence
      <select value={confidence} onchange={(e) => set({ confidence: e.currentTarget.value })}>
        <option value="">any</option>
        <option value="high">high</option>
        <option value="low">low</option>
      </select>
    </label>
    <label class="check"><input type="checkbox" checked={review} onchange={(e) => set({ review: e.currentTarget.checked })} />
      Needs review{#if list} ({list.facets.needs_review}){/if}</label>
    <label class="check"><input type="checkbox" checked={withSub} onchange={(e) => set({ role: e.currentTarget.checked ? 'any' : null })} />
      Include sub-projects</label>
  </form>

  {#if error}<p class="error" role="alert">{error}</p>{/if}

  <table aria-busy={loading}>
    <thead>
      <tr>
        {#each columns as c (c.label)}
          <th aria-sort={c.order && c.order === order ? 'descending' : undefined}>
            {#if c.order}
              <button class="sort" class:active={c.order === order} onclick={() => set({ order: c.order })}>{c.label}</button>
            {:else}{c.label}{/if}
          </th>
        {/each}
      </tr>
    </thead>
    <tbody>
      {#each list?.projects ?? [] as f (f.id)}
        <tr>
          <td>
            <a href={app.folderHref(f.source, f.path)}>{f.source}:{f.path}</a>
          </td>
          <td><Badges folder={f} compact /></td>
          <td>{f.project?.markers.join(', ')}</td>
          <td class="num">{formatCount(f.file_count)}</td>
          <td class="num">{formatSize(f.total_size)}</td>
          <td>{formatDate(f.max_mtime)}</td>
          <td class="num">{f.project?.subproject_count ?? 0}</td>
        </tr>
      {:else}
        <tr><td colspan="7">{loading ? 'Loading…' : 'No project matches.'}</td></tr>
      {/each}
    </tbody>
  </table>

  <nav class="pager">
    <button disabled={offset === 0} onclick={() => set({ offset: Math.max(0, offset - PAGE) })}>Previous</button>
    <span>{total === 0 ? 0 : offset + 1}–{Math.min(offset + PAGE, total)} of {formatCount(total)}</span>
    <button disabled={offset + PAGE >= total} onclick={() => set({ offset: offset + PAGE })}>Next</button>
  </nav>
</section>
