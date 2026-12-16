<script lang="ts">
  import { onMount } from 'svelte';
  import { unwrap, type Dashboard } from './api';
  import { app, messageOf } from './state.svelte';
  import { KIND_LABEL, share } from './classification';
  import { formatCount, formatSize } from './format';

  const source = $derived(app.route.params.get('source') ?? '');
  let d = $state<Dashboard | null>(null);
  let error = $state('');
  let updated = $state('');

  async function refresh() {
    try {
      d = unwrap(await app.api.GET('/api/v1/dashboard', { params: { query: { source: source || undefined } } }));
      updated = new Date().toLocaleTimeString();
      error = '';
    } catch (e) {
      error = messageOf(e);
    }
  }

  // Counters move while the workers run: refresh every few seconds, and when the source changes.
  $effect(() => {
    source;
    refresh();
  });
  onMount(() => {
    const t = setInterval(refresh, 5000);
    return () => clearInterval(t);
  });

  const queueText = (q: Record<string, number> | undefined) =>
    Object.entries(q ?? {})
      .filter(([, n]) => n > 0)
      .map(([k, n]) => `${formatCount(n)} ${k}`)
      .join(' · ') || 'empty';

  const llmWords: Record<string, string> = { up: 'reachable', down: 'unreachable, asked again every minute', unknown: 'not seen yet' };
</script>

<section class="dashboard">
  <h2>Progress</h2>
  <form class="filters" onsubmit={(e) => e.preventDefault()}>
    <label>Source
      <select value={source} onchange={(e) => app.navigate('dashboard', { source: e.currentTarget.value })}>
        <option value="">all</option>
        {#each app.sources as s (s.code)}<option value={s.code}>{s.code}</option>{/each}
      </select>
    </label>
    <span class="stats">refreshed {updated}</span>
  </form>
  {#if error}<p class="error" role="alert">{error}</p>{/if}

  {#if d}
    <div class="grid">
      <article>
        <h3>Inventoried</h3>
        <p class="big">{formatCount(d.inventory.paths)} files</p>
        <p class="stats">{formatSize(d.inventory.total_bytes)} · {formatCount(d.inventory.blobs)} distinct contents · {formatCount(d.inventory.folders)} folders</p>
        {#if d.inventory.folders_stale_sources > 0}<p class="note">{d.inventory.folders_stale_sources} source(s): folder statistics being refreshed.</p>{/if}
      </article>

      <article>
        <h3>Extracted</h3>
        <progress max="1" value={share(d.extraction.blobs_with_content, d.extraction.blobs)}></progress>
        <p class="big">{formatCount(d.extraction.blobs_with_content)} / {formatCount(d.extraction.blobs)}</p>
        <p class="stats">queue: {queueText(d.extraction.queue)}</p>
      </article>

      <article>
        <h3>Embedded</h3>
        {#if d.embedding.enabled}
          <p class="big">{formatCount(d.embedding.vectors ?? 0)} vectors</p>
          <p class="stats">{d.embedding.model} · queue: {queueText(d.embedding.queue)}</p>
        {:else}
          <p class="stats">No embedding service: semantic search is off.</p>
        {/if}
      </article>

      <article>
        <h3>Classified</h3>
        <progress max="1" value={share(d.classification.decided, d.classification.eligible)}></progress>
        <p class="big">{formatCount(d.classification.decided)} / {formatCount(d.classification.eligible)} folders</p>
        <p class="stats">queue: {queueText(d.classification.queue)}</p>
        <ul class="plain">
          {#each Object.entries(d.classification.by_kind) as [k, n] (k)}<li>{KIND_LABEL[k] ?? k}: {formatCount(n)}</li>{/each}
        </ul>
        <p class="stats">
          by {Object.entries(d.classification.by_source).map(([k, n]) => `${k} ${formatCount(n)}`).join(', ') || 'nobody yet'}
          · {formatCount(d.classification.file_decisions)} files classified one by one
        </p>
        <p>
          <a href="#/review?filter=unclassified&source={encodeURIComponent(source)}">{formatCount(d.classification.unclassified)} unclassified</a> ·
          <a href="#/review?filter=needs_review&source={encodeURIComponent(source)}">{formatCount(d.classification.needs_review)} to review</a> ·
          <a href="#/review?filter=disagreement&source={encodeURIComponent(source)}">{formatCount(d.classification.disagreements)} score vs model</a> ·
          <a href="#/review?filter=candidates&source={encodeURIComponent(source)}">{formatCount(d.classification.candidates)} candidates</a>
        </p>
        {#if Object.keys(d.classification.prompts).length}
          <p class="stats">prompts: {Object.entries(d.classification.prompts).map(([v, n]) => `${v} (${formatCount(n)})`).join(', ')}</p>
        {/if}
      </article>

      <article>
        <h3>Last rescan</h3>
        {#if d.rescan}
          <p class="big">{d.rescan.at.replace('T', ' ').slice(0, 16)} UTC</p>
          <p class="stats">{d.rescan.changed} folder(s) changed · {d.rescan.requeued} queued (with their ancestors)</p>
          <p class="stats">
            {#if d.rescan.flagged > 0}{d.rescan.flagged} of your decision(s) flagged: <a href="#/review?filter=needs_review&source={encodeURIComponent(source)}">review them</a>{:else}none of your decisions touched{/if}
          </p>
        {:else}
          <p class="stats">No rescan since classification started.</p>
        {/if}
      </article>

      <article>
        <h3>Model endpoint</h3>
        {#if !d.llm.configured && d.llm.state === 'unknown'}
          <p class="stats">No LLM configured: classification does not run.</p>
        {:else}
          <p class="big"><span class="dot {d.llm.state}"></span> {llmWords[d.llm.state] ?? d.llm.state}</p>
          <p class="stats">
            {d.llm.model ?? ''} {d.llm.endpoint ?? ''}
            {#if d.llm.since}· since {d.llm.since.replace('T', ' ').slice(0, 16)}{/if}
          </p>
          {#if d.llm.last_error && d.llm.state === 'down'}<p class="note">{d.llm.last_error}</p>{/if}
          {#if d.llm.seen_at}<p class="stats">last seen by a worker {d.llm.seen_at.replace('T', ' ').slice(0, 19)} UTC</p>{/if}
        {/if}
      </article>
    </div>
  {:else if !error}
    <p>Loading…</p>
  {/if}
</section>
