<script lang="ts">
  import { unwrap, type ReviewList } from './api';
  import { app, messageOf } from './state.svelte';
  import { KIND_LABEL, REVIEW_FILTERS, isReviewFilter, markerClass, markerTitle, percent } from './classification';
  import { formatCount, formatDate } from './format';

  const PAGE = 50;

  // The state of the screen is in the URL, like the other lists.
  const p = $derived(app.route.params);
  const sourceID = $derived(p.get('source_id') ?? '');
  const source = $derived(app.personalSources.find((s) => String(s.id) === sourceID));
  const path = $derived(p.get('path') ?? '');
  const filter = $derived(isReviewFilter(p.get('filter')) ? (p.get('filter') as (typeof REVIEW_FILTERS)[number]['key']) : 'unclassified');
  const kind = $derived(p.get('kind') ?? '');
  const maxConfidence = $derived(Number(p.get('max_confidence') ?? '0.6') || 0.6);
  const offset = $derived(Math.max(0, Number(p.get('offset') ?? '0') || 0));
  const canEdit = $derived(app.session?.scope === 'admin' && app.has('classification.edit'));

  let list = $state<ReviewList | null>(null);
  let error = $state('');
  let loading = $state(false);
  let busy = $state<number | null>(null);
  let reload = $state(0);

  function set(changes: Record<string, string | number | boolean | null>) {
    const next: Record<string, string | number | boolean | null> = {};
    for (const [k, v] of p.entries()) next[k] = v;
    if (!('offset' in changes)) next['offset'] = null;
    app.navigate('review', { ...next, ...changes });
  }

  $effect(() => {
    const ctrl = new AbortController();
    reload; // a validation refetches the page
    list = null;
    if (sourceID && !source) {
      error = 'This source is unavailable.';
      loading = false;
      return;
    }
    loading = true;
    error = '';
    app.api
      .GET('/api/v1/classification/review', {
        params: {
          query: {
            source: source?.code,
            path: path || undefined,
            filter,
            kind: (kind || undefined) as 'project' | undefined,
            max_confidence: filter === 'low_confidence' ? maxConfidence : undefined,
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

  async function validate(id: number) {
    busy = id;
    error = '';
    try {
      unwrap(await app.api.POST('/api/v1/folders/{id}/classification/validate', { params: { path: { id } }, body: {} }));
      reload++;
    } catch (e) {
      error = messageOf(e);
    } finally {
      busy = null;
    }
  }

  const total = $derived(list?.total ?? 0);
</script>

<section class="review">
  <h2>Review</h2>
  <form class="filters" onsubmit={(e) => e.preventDefault()}>
    <label>Source
      <select value={sourceID} onchange={(e) => set({ source_id: e.currentTarget.value })}>
        <option value="">all</option>
        {#each app.personalSources as s (s.id)}<option value={String(s.id)}>{s.owner} / {s.code}</option>{/each}
      </select>
    </label>
    <label>Under
      <input type="search" value={path} placeholder="folder path" onchange={(e) => set({ path: e.currentTarget.value.trim().replace(/^\/+|\/+$/g, '') })} />
    </label>
    <label>Kind
      <select value={kind} onchange={(e) => set({ kind: e.currentTarget.value })}>
        <option value="">any</option>
        {#each ['project', 'thematic_block', 'mixed', 'unknown'] as k (k)}<option value={k}>{KIND_LABEL[k]}</option>{/each}
      </select>
    </label>
    {#if filter === 'low_confidence'}
      <label>Under confidence
        <input type="number" min="0.05" max="1" step="0.05" value={maxConfidence} onchange={(e) => set({ max_confidence: e.currentTarget.value })} />
      </label>
    {/if}
  </form>

  <nav class="tabs" aria-label="Review lists">
    {#each REVIEW_FILTERS as f (f.key)}
      <button class:active={filter === f.key} title={f.help} onclick={() => set({ filter: f.key })}>
        {f.label}{#if list} <span class="count">{formatCount(list.counts[f.key] ?? 0)}</span>{/if}
      </button>
    {/each}
  </nav>

  {#if error}<p class="error" role="alert">{error}</p>{/if}

  <table aria-busy={loading}>
    <thead>
      <tr><th></th><th>Folder</th><th>Verdict</th><th>Theme</th><th>Confidence</th><th>Score</th><th class="num">Files</th><th>Modified</th><th></th></tr>
    </thead>
    <tbody>
      {#each list?.folders ?? [] as f (f.id)}
        {@const c = f.classification}
        <tr>
          <td><span class={markerClass(c)} title={markerTitle(c)}></span></td>
          <td><a href={app.folderHref(f.source, f.path)}>{f.source}:{f.path || '/'}</a></td>
          <td>
            {#if c}{KIND_LABEL[c.kind] ?? c.kind}
              {#if c.review_reason === 'content_changed'}<span class="badge review" title="Your decision stands; its folder changed a lot since">changed since you decided</span>
              {:else if c.needs_review && c.source !== 'human'}<span class="badge review">to review</span>{/if}
              {#if c.disagreement && c.source !== 'human'}<span class="badge review" title="The coherence score and the model disagree">≠ score</span>{/if}
            {:else}<span class="stats">not classified</span>{/if}
          </td>
          <td>{c?.theme ?? ''}</td>
          <td>{c ? `${percent(c.confidence)} (${c.source})` : '–'}</td>
          <td>{percent(c?.score)}{c?.candidate ? ' ★' : ''}</td>
          <td class="num">{formatCount(f.file_count)}</td>
          <td>{formatDate(f.max_mtime)}</td>
          <td>
            {#if canEdit && c && c.kind !== 'unknown' && (c.source !== 'human' || c.review_reason === 'content_changed')}
              <button disabled={busy === f.id} title="Confirm this verdict as your decision" onclick={() => validate(f.id)}>Validate</button>
            {/if}
          </td>
        </tr>
      {:else}
        <tr><td colspan="9">{loading ? 'Loading…' : 'Nothing here.'}</td></tr>
      {/each}
    </tbody>
  </table>

  <nav class="pager">
    <button disabled={offset === 0} onclick={() => set({ offset: Math.max(0, offset - PAGE) })}>Previous</button>
    <span>{total === 0 ? 0 : offset + 1}–{Math.min(offset + PAGE, total)} of {formatCount(total)}</span>
    <button disabled={offset + PAGE >= total} onclick={() => set({ offset: offset + PAGE })}>Next</button>
  </nav>
  <p class="stats">★ the coherence score says one theme. Open a folder in the tree to correct it, prioritise it or export it.</p>
</section>
