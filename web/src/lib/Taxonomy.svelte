<script lang="ts">
  import { unwrap, unwrapEmpty, type Taxonomy, type TaxonomyCategory } from './api';
  import { app, messageOf } from './state.svelte';
  import { formatCount } from './format';

  let tax = $state<Taxonomy | null>(null);
  let error = $state('');
  let notice = $state('');
  let busy = $state(false);
  let renaming = $state<number | null>(null);
  let newName = $state('');

  const canEdit = $derived(app.session?.scope === 'admin' && app.has('classification.edit'));

  async function load() {
    try {
      tax = unwrap(await app.api.GET('/api/v1/taxonomy'));
    } catch (e) {
      error = messageOf(e);
    }
  }
  $effect(() => {
    load();
  });

  async function act(done: string, run: () => Promise<unknown>) {
    busy = true;
    error = '';
    notice = '';
    try {
      await run();
      await load();
      notice = done;
    } catch (e) {
      error = messageOf(e);
    } finally {
      busy = false;
    }
  }

  const consolidate = () =>
    act('Consolidated.', async () => {
      const r = unwrap(await app.api.POST('/api/v1/taxonomy/consolidate'));
      notice = `${r.labels} labels: ${r.attached} attached, ${r.new_categories} new categories, ${r.unchanged} unchanged.`;
    });
  const setStatus = (c: TaxonomyCategory, status: 'validated' | 'rejected' | 'pending') =>
    act(`“${c.canonical}” is now ${status}.`, async () =>
      unwrapEmpty(await app.api.PATCH('/api/v1/taxonomy/categories/{id}', { params: { path: { id: c.id } }, body: { status } })));
  const rename = (c: TaxonomyCategory) =>
    act('Renamed.', async () => {
      unwrapEmpty(await app.api.PATCH('/api/v1/taxonomy/categories/{id}', { params: { path: { id: c.id } }, body: { canonical: newName } }));
      renaming = null;
    });
  const merge = (c: TaxonomyCategory, into: number) =>
    act(`“${c.canonical}” merged.`, async () =>
      unwrapEmpty(await app.api.POST('/api/v1/taxonomy/categories/{id}/merge', { params: { path: { id: c.id } }, body: { into } })));
  const move = (label: string, categoryId: number | null) =>
    act('Moved (the label stays where you put it).', async () =>
      unwrapEmpty(await app.api.POST('/api/v1/taxonomy/labels/move', { body: { label, category_id: categoryId } })));
</script>

<section class="taxonomy">
  <h2>Themes</h2>
  <p class="stats">
    The model writes a theme for each folder in its own words. Consolidation groups the labels by meaning into categories.
    Only <strong>validated</strong> categories are offered to the model as the vocabulary to reuse.
  </p>
  {#if error}<p class="error" role="alert">{error}</p>{/if}
  {#if notice}<p class="note" role="status">{notice}</p>{/if}
  {#if canEdit}
    <p>
      <button disabled={busy || !tax?.can_consolidate} onclick={consolidate}
        title={tax?.can_consolidate ? 'Group the labels in use by meaning' : 'Needs the embedding service'}>Consolidate labels</button>
      {#if tax && !tax.can_consolidate}<span class="stats">No embedding service configured.</span>{/if}
    </p>
  {/if}

  {#if tax}
    {#each tax.categories as c (c.id)}
      <article class="category {c.status}">
        <header>
          {#if renaming === c.id}
            <form onsubmit={(e) => { e.preventDefault(); rename(c); }}>
              <input bind:value={newName} maxlength="80" required />
              <button type="submit" disabled={busy}>Rename</button>
              <button type="button" onclick={() => (renaming = null)}>Cancel</button>
            </form>
          {:else}
            <h3>{c.canonical}</h3>
          {/if}
          <span class="badge {c.status === 'validated' ? 'code' : c.status === 'rejected' ? 'low' : 'marker'}">{c.status}</span>
          <span class="stats">{formatCount(c.uses)} folder(s)</span>
          {#if canEdit && renaming !== c.id}
            <span class="spacer"></span>
            {#if c.status !== 'validated'}<button disabled={busy} onclick={() => setStatus(c, 'validated')}>Validate</button>{/if}
            {#if c.status !== 'rejected'}<button disabled={busy} onclick={() => setStatus(c, 'rejected')}>Reject</button>{/if}
            {#if c.status !== 'pending'}<button disabled={busy} onclick={() => setStatus(c, 'pending')}>Reopen</button>{/if}
            <button disabled={busy} onclick={() => { renaming = c.id; newName = c.canonical; }}>Rename</button>
            <select disabled={busy} aria-label="Merge into" onchange={(e) => { const v = Number(e.currentTarget.value); e.currentTarget.value = ''; if (v) merge(c, v); }}>
              <option value="">Merge into…</option>
              {#each tax.categories.filter((o) => o.id !== c.id) as o (o.id)}<option value={o.id}>{o.canonical}</option>{/each}
            </select>
          {/if}
        </header>
        <ul class="labels">
          {#each c.labels as l (l.label)}
            <li>
              {l.display} <span class="stats">{formatCount(l.uses)}{l.pinned ? ' · yours' : ''}</span>
              {#if canEdit}
                <select disabled={busy} aria-label="Move {l.display}" onchange={(e) => { const v = e.currentTarget.value; e.currentTarget.value = ''; if (v) move(l.label, v === 'none' ? null : Number(v)); }}>
                  <option value="">move…</option>
                  {#each tax.categories.filter((o) => o.id !== c.id) as o (o.id)}<option value={o.id}>{o.canonical}</option>{/each}
                  <option value="none">no category</option>
                </select>
              {/if}
            </li>
          {/each}
        </ul>
      </article>
    {:else}
      <p>No category yet. {tax.unassigned.length ? 'Consolidate the labels below.' : 'Classify some folders first.'}</p>
    {/each}

    {#if tax.unassigned.length}
      <h3>Labels in use, in no category</h3>
      <ul class="labels">
        {#each tax.unassigned as l (l.label)}
          <li>
            {l.display} <span class="stats">{formatCount(l.uses)}</span>
            {#if canEdit && tax.categories.length}
              <select disabled={busy} aria-label="Put {l.display} in" onchange={(e) => { const v = Number(e.currentTarget.value); e.currentTarget.value = ''; if (v) move(l.label, v); }}>
                <option value="">put in…</option>
                {#each tax.categories as o (o.id)}<option value={o.id}>{o.canonical}</option>{/each}
              </select>
            {/if}
          </li>
        {/each}
      </ul>
    {/if}
  {:else if !error}
    <p>Loading…</p>
  {/if}
</section>
