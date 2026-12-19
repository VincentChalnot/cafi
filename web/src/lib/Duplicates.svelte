<script lang="ts">
  import { unwrap, type DuplicateClusterList, type DuplicateSummary } from './api';
  import { app, messageOf } from './state.svelte';
  import { KINDS, KIND_INFO, ORDERS, isDuplicateKind, isDuplicateOrder, memberNoun, shortHash } from './duplicates';
  import { formatCount, formatDate, formatSize } from './format';
  import { buildHash } from './query';
  import DuplicateCluster from './DuplicateCluster.svelte';

  const PAGE = 50;

  // The state of the screen is in the URL, like the other lists.
  const p = $derived(app.route.params);
  const sourceID = $derived(p.get('source_id') ?? '');
  const source = $derived(app.personalSources.find((s) => String(s.id) === sourceID));
  const kind = $derived(isDuplicateKind(p.get('kind')) ? (p.get('kind') as (typeof KINDS)[number]) : '');
  const order = $derived(isDuplicateOrder(p.get('order')) ? (p.get('order') as (typeof ORDERS)[number]['key']) : 'reclaimable');
  const offset = $derived(Math.max(0, Number(p.get('offset') ?? '0') || 0));
  const clusterId = $derived(Number(p.get('cluster') ?? '') || 0);

  let summary = $state<DuplicateSummary | null>(null);
  let list = $state<DuplicateClusterList | null>(null);
  let error = $state('');
  let loading = $state(false);

  function set(changes: Record<string, string | number | boolean | null>) {
    const next: Record<string, string | number | boolean | null> = {};
    for (const [k, v] of p.entries()) next[k] = v;
    if (!('offset' in changes)) next['offset'] = null;
    app.navigate('duplicates', { ...next, ...changes });
  }

  /** The list link of a cluster keeps the filters, so that "back" returns to the same page. */
  function openHref(id: number): string {
    const next: Record<string, string> = {};
    for (const [k, v] of p.entries()) next[k] = v;
    return buildHash('duplicates', { ...next, cluster: id });
  }
  const backHref = $derived.by(() => {
    const next: Record<string, string> = {};
    for (const [k, v] of p.entries()) if (k !== 'cluster') next[k] = v;
    return buildHash('duplicates', next);
  });

  $effect(() => {
    const ctrl = new AbortController();
    summary = null;
    if (sourceID && !source) return;
    app.api
      .GET('/api/v1/duplicates', { params: { query: { source: source?.code } }, signal: ctrl.signal })
      .then((res) => (summary = unwrap(res)))
      .catch((e) => {
        const m = messageOf(e);
        if (m) error = m;
      });
    return () => ctrl.abort();
  });

  $effect(() => {
    if (clusterId) return;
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
      .GET('/api/v1/duplicates/clusters', {
        params: { query: { kind: kind || undefined, source: source?.code, order, limit: PAGE, offset } },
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

  const total = $derived(list?.total ?? 0);
  const built = $derived(summary?.built_at ? formatDate(summary.built_at) : '');
  const nothingBuilt = $derived(summary !== null && !summary.built_at);
</script>

<section class="duplicates">
  <h2>Duplicates</h2>

  {#if clusterId}
    <DuplicateCluster id={clusterId} {backHref} />
  {:else}
    <form class="filters" onsubmit={(e) => e.preventDefault()}>
      <label>Source
        <select value={sourceID} onchange={(e) => set({ source_id: e.currentTarget.value })}>
          <option value="">all</option>
          {#each app.personalSources as s (s.id)}<option value={String(s.id)}>{s.owner} / {s.code}</option>{/each}
        </select>
      </label>
      <label>Sort by
        <select value={order} onchange={(e) => set({ order: e.currentTarget.value === 'reclaimable' ? null : e.currentTarget.value })}>
          {#each ORDERS as o (o.key)}<option value={o.key}>{o.label}</option>{/each}
        </select>
      </label>
      {#if built}<span class="stats">last build {built}</span>{/if}
    </form>

    <nav class="tabs" aria-label="Kinds of duplicates">
      <button class:active={kind === ''} onclick={() => set({ kind: null })}>All</button>
      {#each KINDS as k (k)}
        {@const s = summary?.kinds[k]}
        <button class:active={kind === k} title={KIND_INFO[k].help} onclick={() => set({ kind: k })}>
          {KIND_INFO[k].label}{#if s} <span class="count">{formatCount(s.clusters)} · {formatSize(s.reclaimable_bytes)}</span>{/if}
        </button>
      {/each}
    </nav>

    {#if error}<p class="error" role="alert">{error}</p>{/if}
    {#if nothingBuilt}
      <p class="stats">No duplicate build yet: run <code>cafi-server duplicates phash</code> then <code>cafi-server duplicates build</code>.</p>
    {/if}

    <table aria-busy={loading}>
      <thead>
        <tr><th>Kind</th><th>Members</th><th class="num">Recoverable</th><th class="num">Distance</th><th>Likely original</th><th></th></tr>
      </thead>
      <tbody>
        {#each list?.clusters ?? [] as c (c.id)}
          <tr>
            <td><span class="badge kind-{c.kind}" title={KIND_INFO[c.kind].help}>{KIND_INFO[c.kind].label}</span></td>
            <td>{memberNoun(c.kind, c.member_count)}</td>
            <td class="num">{formatSize(c.reclaimable_bytes)}</td>
            <td class="num" title="Largest pairwise perceptual-hash distance in the cluster">{c.max_distance ?? '–'}</td>
            <td>{#if c.original}<code>{shortHash(c.original.blake3)}</code> <span class="stats">{c.original.mime_type ?? ''} · {formatSize(c.original.size)}</span>{:else}–{/if}</td>
            <td><a href={openHref(c.id)}>Open</a></td>
          </tr>
        {:else}
          <tr><td colspan="6">{loading ? 'Loading…' : 'Nothing here.'}</td></tr>
        {/each}
      </tbody>
    </table>

    <nav class="pager">
      <button disabled={offset === 0} onclick={() => set({ offset: Math.max(0, offset - PAGE) })}>Previous</button>
      <span>{total === 0 ? 0 : offset + 1}–{Math.min(offset + PAGE, total)} of {formatCount(total)}</span>
      <button disabled={offset + PAGE >= total} onclick={() => set({ offset: offset + PAGE })}>Next</button>
    </nav>
    <p class="stats">Consultation only: nothing here moves or deletes a file. "Recoverable" is what would be freed by keeping only the likely original of each cluster.</p>
  {/if}
</section>
