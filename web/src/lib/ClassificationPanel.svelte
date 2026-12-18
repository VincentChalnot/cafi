<script lang="ts">
  import { unwrap, type ClassificationDetail, type Decision } from './api';
  import { app, messageOf } from './state.svelte';
  import type { TreeNode } from './tree.svelte';
  import { KINDS, KIND_HELP, KIND_LABEL, markerClass, markerTitle, percent } from './classification';
  import { formatDate } from './format';
  import { downloadExport } from './export';

  let { node }: { node: TreeNode } = $props();
  const f = $derived(node.folder);

  let detail = $state<ClassificationDetail | null>(null);
  let vocabulary = $state<string[]>([]);
  let error = $state('');
  let busy = $state(false);
  let notice = $state('');
  let correcting = $state(false);
  let kind = $state('thematic_block');
  let theme = $state('');
  let note = $state('');
  let depth = $state(4);

  const canEdit = $derived(app.session?.scope === 'admin' && app.has('classification.edit'));
  const cur = $derived(detail?.current ?? null);
  const changed = $derived(f.classification?.review_reason === 'content_changed');
  const canValidate = $derived(!!cur && cur.kind !== 'unknown' && (cur.source !== 'human' || changed));

  async function load(id: number, signal?: AbortSignal) {
    try {
      detail = unwrap(await app.api.GET('/api/v1/folders/{id}/classification', { params: { path: { id } }, signal }));
      error = '';
    } catch (e) {
      if (!signal?.aborted) error = messageOf(e);
    }
  }

  // One request per selected folder; a new selection supersedes the one in flight.
  $effect(() => {
    const ctrl = new AbortController();
    const id = f.id;
    detail = null;
    correcting = false;
    notice = '';
    load(id, ctrl.signal);
    return () => ctrl.abort();
  });

  $effect(() => {
    if (!canEdit || vocabulary.length > 0) return;
    app.api.GET('/api/v1/taxonomy').then((r) => {
      if (r.data) vocabulary = [...new Set([...r.data.vocabulary, ...r.data.categories.map((c) => c.canonical)])];
    });
  });

  /** Runs an action, then refreshes the folder (the tree colours from it) and the panel. */
  async function act(what: string, run: () => Promise<unknown>) {
    busy = true;
    error = '';
    notice = '';
    try {
      await run();
      node.folder = unwrap(await app.api.GET('/api/v1/folders/{id}', { params: { path: { id: f.id } } }));
      await load(f.id);
      notice = what;
    } catch (e) {
      error = messageOf(e);
    } finally {
      busy = false;
    }
  }

  const validate = () =>
    act('Validated: this verdict is now yours.', async () => unwrap(await app.api.POST('/api/v1/folders/{id}/classification/validate', { params: { path: { id: f.id } }, body: {} })));

  async function submitCorrection(e: Event) {
    e.preventDefault();
    await act('Recorded: your decision wins and will guide similar folders.', async () => {
      unwrap(await app.api.POST('/api/v1/folders/{id}/classification', { params: { path: { id: f.id } }, body: { kind: kind as 'project', theme: kind === 'mixed' ? '' : theme, note } }));
      correcting = false;
    });
  }

  const prioritize = () =>
    act('Queued ahead of the rest (the folders below first).', async () => {
      const r = unwrap(await app.api.POST('/api/v1/folders/{id}/classification/prioritize', { params: { path: { id: f.id } }, body: {} }));
      notice = `${r.queued} queued, ${r.prioritized} now at priority ${r.priority}.`;
    });

  function startCorrecting() {
    kind = cur && cur.kind !== 'unknown' ? cur.kind : 'thematic_block';
    theme = cur?.theme ?? '';
    note = '';
    correcting = true;
  }

  async function doExport() {
    busy = true;
    error = '';
    try {
      await downloadExport(app.api, f.id, f.source, f.path, depth);
    } catch (e) {
      error = messageOf(e);
    } finally {
      busy = false;
    }
  }

  const reasonsOf = (d: Decision) => (d.reasons.length ? d.reasons : d.note ? [d.note] : []);
</script>

<section class="classification" aria-label="Classification">
  <h3>Classification</h3>
  {#if error}<p class="error" role="alert">{error}</p>{/if}
  {#if notice}<p class="note" role="status">{notice}</p>{/if}

  {#if f.classification}
    <p class="verdict">
      <span class={markerClass(f.classification)} title={markerTitle(f.classification)}></span>
      <strong>{KIND_LABEL[f.classification.kind] ?? f.classification.kind}</strong>
      {#if f.classification.theme}· {f.classification.theme}{/if}
      <span class="stats">{percent(f.classification.confidence)} · {f.classification.source} · {formatDate(f.classification.decided_at)}</span>
    </p>
    {#if changed}
      <p class="badge review">The content of this folder changed a lot since you decided. Your decision is untouched: confirm it again (Validate) or correct it.</p>
    {:else if cur?.needs_review && cur.source !== 'human'}<p class="badge review">to review</p>{/if}
    {#if detail?.conflict}
      <p class="badge review" role="alert">
        Disagreement:
        {#each detail.conflict.sides as side, i (side.decision_id)}{i ? ' · ' : ' '}{side.user} said {side.theme || KIND_LABEL[side.kind] || side.kind}{side.note ? ` (“${side.note}”)` : ''}{/each}.
        A new decision by either settles it.
      </p>
    {/if}
    {#if cur}
      {#if reasonsOf(cur).length}
        <ul class="reasons">{#each reasonsOf(cur) as why (why)}<li>{why}</li>{/each}</ul>
      {/if}
      {#if cur.source !== 'human'}
        <p class="stats">prompt {cur.prompt_version || '–'} · model {cur.model || '–'}</p>
      {/if}
    {/if}
  {:else}
    <p class="stats">Not classified yet{detail?.queue ? ` (queue: ${detail.queue.status})` : ''}.</p>
  {/if}

  {#if detail?.coherence}
    {@const c = detail.coherence}
    <h4>Coherence <span class="stats">computed without the model</span></h4>
    <dl class="coherence">
      <dt>Score</dt><dd>{percent(c.score)}{c.candidate ? ' — candidate thematic block' : ''}</dd>
      <dt>One theme</dt><dd>{percent(c.theme_share)} of the content{c.same_theme_children ? ' (all sub-folders: the same theme)' : ''}</dd>
      <dt>Dates</dt><dd>{percent(c.date_score)} concentrated</dd>
      <dt>Names</dt><dd>{percent(c.prefix_score)} start alike</dd>
    </dl>
    {#if c.disagreement && cur?.source !== 'human'}
      <p class="badge review">
        {c.disagreement === 'candidate_vs_llm' ? 'The score says one theme; the model says otherwise.' : 'The model says one theme; the score is low.'}
      </p>
    {/if}
  {/if}

  {#if detail?.queue && detail.queue.status !== 'done'}
    <p class="stats">
      Queue: {detail.queue.status}, priority {detail.queue.priority}{detail.queue.attempts ? `, ${detail.queue.attempts} attempt(s)` : ''}
      {#if detail.queue.last_error} — {detail.queue.last_error}{/if}
    </p>
  {/if}

  <div class="actions">
    {#if canEdit}
      <button disabled={busy || !canValidate} title="Confirm the current verdict as your decision" onclick={validate}>Validate</button>
      <button disabled={busy} onclick={startCorrecting}>Correct…</button>
      <button disabled={busy} title="Classify this subtree first, children before parents" onclick={prioritize}>Prioritise subtree</button>
    {:else if app.session}
      <span class="stats">Read-only token: ask for an admin token to validate or correct.</span>
    {/if}
    <label class="export">Export depth
      <input type="number" min="1" max="12" bind:value={depth} />
    </label>
    <button disabled={busy} title="Structure, statistics, decisions and reasons as Markdown (no file names, no content)" onclick={doExport}>Export Markdown</button>
  </div>

  {#if correcting}
    <form class="correct" onsubmit={submitCorrection}>
      <label>Kind
        <select bind:value={kind}>
          {#each KINDS.filter((k) => k !== 'unknown') as k (k)}<option value={k}>{KIND_LABEL[k]} — {KIND_HELP[k]}</option>{/each}
        </select>
      </label>
      {#if kind !== 'mixed'}
        <label>Theme (French)
          <input list="themes" bind:value={theme} maxlength="80" required />
          <datalist id="themes">{#each vocabulary as v (v)}<option value={v}></option>{/each}</datalist>
        </label>
      {/if}
      <label>Why (optional)
        <input bind:value={note} maxlength="1000" />
      </label>
      <p>
        <button type="submit" disabled={busy}>Record my decision</button>
        <button type="button" onclick={() => (correcting = false)}>Cancel</button>
      </p>
    </form>
  {/if}

  {#if detail && detail.history.length > 1}
    <details>
      <summary>History ({detail.history.length} decisions)</summary>
      <ol class="history">
        {#each detail.history as d (d.id)}
          <li>
            <strong>{d.source}</strong>{d.decided_by ? ` ${d.decided_by}` : ''} {formatDate(d.created_at)} — {KIND_LABEL[d.kind] ?? d.kind}{d.theme ? ` · ${d.theme}` : ''} ({percent(d.confidence)})
            {#if d.prompt_version}<span class="stats">{d.prompt_version}</span>{/if}
            {#if d.note}<span class="stats"> “{d.note}”</span>{/if}
          </li>
        {/each}
      </ol>
    </details>
  {/if}

  {#if detail && detail.files.length > 0}
    <details>
      <summary>Files classified one by one ({detail.files.length})</summary>
      <ul class="history">
        {#each detail.files as d (d.id)}
          <li>{d.path.split('/').pop()} — {d.theme} <span class="stats">{percent(d.confidence)}</span></li>
        {/each}
      </ul>
    </details>
  {/if}
</section>
