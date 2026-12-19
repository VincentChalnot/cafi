<script lang="ts">
  import { onMount } from 'svelte';
  import { ApiError, unwrap, type TriageCard, type TriageQueue, type TriageSibling } from './api';
  import { app, messageOf } from './state.svelte';
  import { formatCount, formatSize } from './format';
  import PrivateImage from './PrivateImage.svelte';
  import { KEY_HELP, decisionBody, keyAction, type TriageAction } from './triage';

  let queue = $state<TriageQueue | null>(null);
  let index = $state(0);
  let card = $state<TriageCard | null>(null);
  let similar = $state<TriageSibling[]>([]);
  let showSimilar = $state(false);
  let ticked = $state<number[]>([]);
  let typing = $state(false);
  let theme = $state('');
  let help = $state(false);
  let error = $state('');
  let message = $state('');
  let lastBatch = $state(0);
  let busy = $state(false);
  const writable = $derived(app.session?.scope === 'admin');

  const current = $derived(queue?.items[index] ?? null);

  async function load() {
    error = '';
    queue = null;
    try {
      queue = unwrap(await app.api.GET('/api/v1/triage/queue', { params: { query: { limit: 50 } } }));
      index = Math.min(index, Math.max(0, queue.items.length - 1));
    } catch (e) {
      error = messageOf(e);
    }
  }

  $effect(() => {
    const id = current?.folder_id;
    card = null;
    similar = [];
    showSimilar = false;
    ticked = [];
    typing = false;
    theme = '';
    if (!id) return;
    const ctrl = new AbortController();
    app.api
      .GET('/api/v1/triage/cards/{id}', { params: { path: { id } }, signal: ctrl.signal })
      .then((res) => {
        if (!ctrl.signal.aborted) card = unwrap(res);
      })
      .catch((e) => {
        if (!ctrl.signal.aborted) error = messageOf(e);
      });
    return () => ctrl.abort();
  });

  async function act(a: TriageAction, submit = false) {
    if (busy) return;
    if (a.type === 'next' || a.type === 'previous') {
      index = Math.max(0, Math.min(index + (a.type === 'next' ? 1 : -1), (queue?.items.length ?? 1) - 1));
      return;
    }
    if (a.type === 'help') {
      help = !help;
      return;
    }
    if (!writable) return;

    busy = true;
    try {
      if (a.type === 'undo') {
        if (!lastBatch) return;
        const r = unwrap(await app.api.POST('/api/v1/triage/batches/{id}/undo', { params: { path: { id: lastBatch } } }));
        message = `${r.undone} decision(s) undone${r.refused.length ? `, ${r.refused.length} left alone (decided since)` : ''}.`;
        lastBatch = 0;
      } else {
        if (!card || card.folder_id !== current?.folder_id) return;
        if (a.type === 'correct' && !submit) {
          typing = true;
          return;
        }
        if (a.type === 'similar') {
          similar = unwrap(await app.api.GET('/api/v1/triage/cards/{id}/similar', { params: { path: { id: card.folder_id } } })).similar;
          ticked = similar.map((s) => s.folder_id);
          showSimilar = similar.length > 0;
          message = similar.length ? 'Choose a key to apply it to the ticked siblings too.' : 'No similar sibling.';
          return;
        }
        if (a.type === 'skip') {
          unwrap(await app.api.POST('/api/v1/triage/skips', { body: { folder_id: card.folder_id } }));
          message = 'Card skipped.';
        } else {
          const body = decisionBody(card, a, theme, showSimilar ? ticked : []);
          if (!body) return;
          const res = unwrap(await app.api.POST('/api/v1/triage/decisions', { body }));
          lastBatch = res.batch_id;
          message = `${res.decisions.length} decision(s) recorded${res.covered ? `, ${res.covered} card(s) covered` : ''}. z undoes them.`;
        }
      }
      await load();
    } catch (e) {
      message = '';
      if (e instanceof ApiError && e.status === 409 && e.code === 'stale_card') {
        message = 'The verdict changed since you opened this card. Nothing was recorded. Review the refreshed card.';
        await load();
      } else if (e instanceof ApiError && e.status === 409 && e.code === 'nothing_to_validate') {
        message = 'This card has no verdict to accept (or a person already decided it). Nothing was recorded.';
        await load();
      } else {
        // A batch is atomic: any failure means nothing was recorded.
        error = `${messageOf(e)} Nothing was recorded.`;
      }
    } finally {
      busy = false;
    }
  }

  function onKey(e: KeyboardEvent) {
    if (e.repeat && e.key === 'Enter') e.preventDefault();
    if (e.repeat || e.isComposing || busy) return;
    const el = e.target as HTMLElement | null;
    const inField = !!el && (el.tagName === 'INPUT' || el.tagName === 'TEXTAREA' || el.tagName === 'SELECT');
    if (el instanceof HTMLInputElement && el.type === 'text' && e.key === 'Enter' && typing) {
      e.preventDefault();
      void act({ type: 'correct' }, true);
      return;
    }
    if (inField && e.key === 'Escape') {
      typing = false;
      return;
    }
    const a = keyAction({ key: e.key, ctrlKey: e.ctrlKey, metaKey: e.metaKey, altKey: e.altKey, typing: inField });
    if (a) {
      e.preventDefault();
      void act(a);
    }
  }

  onMount(() => {
    void load();
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  });
</script>

<section class="triage">
  <h2>Triage</h2>
  {#if error}<p class="error" role="alert">{error} <button disabled={busy} onclick={load}>Reload queue</button></p>{/if}
  {#if message}<p class="note" role="status">{message}</p>{/if}
  {#if lastBatch}<button disabled={busy} onclick={() => act({ type: 'undo' })}>Undo last batch</button>{/if}
  {#if !queue}
    {#if !error}<p>Loading…</p>{/if}
  {:else if queue.items.length === 0}
    <p>Nothing left to decide.</p>
  {:else}
    <p class="progress">{formatCount(queue.total)} cards in the queue. <button onclick={() => (help = !help)}>?</button></p>
    {#if help}
      <dl class="keys">
        {#each KEY_HELP as [k, what] (k)}<dt><kbd>{k}</kbd></dt><dd>{what}</dd>{/each}
      </dl>
    {/if}
    {#if current}
      <article class="card">
        <h3>{current.source}:/{current.path}</h3>
        <p>{formatSize(current.bytes)} · {formatCount(current.files)} files · impact {formatSize(Math.round(current.impact))}</p>
        <p>
          {#if !card}
            {error ? 'Card unavailable.' : 'Loading verdict…'}
          {:else if card.verdict}
            Verdict <strong>{card.verdict.kind}</strong> · « {card.verdict.theme} » · {Math.round(card.verdict.confidence * 100)} %
            {#each current.flags as f (f)}<span class="badge">{f}</span>{/each}
          {:else}
            <em>No verdict yet</em>
          {/if}
        </p>
        {#if card}
          {#if card.verdict && card.verdict.reasons.length}<p class="why">{card.verdict.reasons[0]}</p>{/if}
          <p class="types">{card.types.map((t) => `${t.type} ${Math.round(t.share * 100)} %`).join(' · ')}</p>
          <p class="samples">{card.samples.join('  ')}</p>
          {#if card.previews.some((x) => x.preview_url)}
            <p class="previews">
              {#each card.previews as pv (pv.blake3)}
                {#if pv.preview_url}<PrivateImage src={pv.preview_url} height={96} />{/if}
              {/each}
            </p>
          {/if}
          {#if card.proposed}<p>Proposed → {card.proposed.dst_path}</p>{/if}
          {#if card.alternatives.length}
            <p>Alternatives: {#each card.alternatives as a, i (a.theme)}<kbd>{i + 1}</kbd> {a.theme} ({a.cosine}) {/each}</p>
          {/if}
          {#if card.previous_decision}<p>Decided before by {card.previous_decision.by}: {card.previous_decision.theme}</p>{/if}
          <p>{card.similar_count} similar sibling(s)</p>
          {#if writable}
            <button disabled={busy || !card.verdict} onclick={() => act({ type: 'accept' })}>Accept</button>
            <button disabled={busy} onclick={() => act({ type: 'correct' })}>Correct</button>
            <button disabled={busy} onclick={() => act({ type: 'skip' })}>Skip</button>
          {/if}
        {/if}
        {#if typing}
          <label>Theme <input disabled={busy} bind:value={theme} placeholder="theme, Enter to record" /></label>
          <button disabled={busy || !theme.trim()} onclick={() => act({ type: 'correct' }, true)}>Save correction</button>
        {/if}
        {#if showSimilar}
          <ul class="similar">
            {#each similar as s (s.folder_id)}
              <li>
                <label>
                  <input type="checkbox" checked={ticked.includes(s.folder_id)} onchange={(e) => (ticked = e.currentTarget.checked ? [...ticked, s.folder_id] : ticked.filter((x) => x !== s.folder_id))} />
                  {s.name} <small>{s.theme ?? 'no verdict'} {s.confidence !== null ? `(${Math.round((s.confidence ?? 0) * 100)} %)` : ''} · {s.why.join(', ')}</small>
                </label>
              </li>
            {/each}
          </ul>
        {/if}
      </article>
      <ol class="next">
        {#each queue.items.slice(index + 1, index + 6) as it (it.folder_id)}
          <li>{it.path} <small>{formatSize(it.bytes)}</small></li>
        {/each}
      </ol>
    {/if}
  {/if}
</section>

<style>
  .card { border: 1px solid var(--border, #ccc); border-radius: 6px; padding: 0.75rem 1rem; margin: 0.5rem 0; }
  .badge { margin-left: 0.4rem; font-size: 0.8em; opacity: 0.8; }
  .keys { display: grid; grid-template-columns: max-content 1fr; gap: 0.2rem 1rem; }
  .error { color: #b00020; }
  .note { opacity: 0.8; }
  .next { opacity: 0.7; }
  .previews :global(img) { height: 96px; margin-right: 0.3rem; border-radius: 3px; }
</style>
