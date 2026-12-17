<script lang="ts">
  import { untrack } from 'svelte';
  import { unwrap } from './api';
  import { app, messageOf } from './state.svelte';
  import { TreeNode } from './tree.svelte';
  import TreeRow from './TreeRow.svelte';
  import Badges from './Badges.svelte';
  import ClassificationPanel from './ClassificationPanel.svelte';
  import { KIND_LABEL } from './classification';
  import { formatCount, formatDate, formatSize } from './format';

  let { source, path }: { source: string; path: string } = $props();

  let root = $state<TreeNode | null>(null);
  let selected = $state<TreeNode | null>(null);
  let error = $state('');

  // The selected folder comes from the URL (source + path); a new request
  // supersedes the one in flight.
  $effect(() => {
    const ctrl = new AbortController();
    const src = source;
    const target = path;
    error = '';
    (async () => {
      try {
        // The effect must only depend on source and path, not on the tree it fills.
        const current = untrack(() => root);
        // A caller who sees part of a source gets that part as the whole tree.
        const roots = app.sources.find((s) => s.code === src)?.roots ?? [];
        const rootPath = roots.find((r) => target === r || target.startsWith(r + '/')) ?? roots[0] ?? '';
        if (!current || current.folder.source !== src || current.folder.path !== rootPath) {
          const f = unwrap(
            await app.api.GET('/api/v1/sources/{code}/folder', {
              params: { path: { code: src }, query: { path: rootPath } },
              signal: ctrl.signal,
            }),
          );
          root = new TreeNode(f);
          root.expanded = true;
          await root.loadChildren(app.api, ctrl.signal);
        }
        const top = untrack(() => root)!;
        selected = target ? await top.reveal(app.api, target) : top;
      } catch (e) {
        if (!ctrl.signal.aborted) error = messageOf(e);
      }
    })();
    return () => ctrl.abort();
  });

  function select(n: TreeNode) {
    app.navigate('tree', { source, path: n.folder.path });
  }

  const f = $derived(selected?.folder ?? null);
</script>

<div class="split">
  <section class="tree" aria-label="Folders">
    {#if app.has('classification')}
      <p class="legend" aria-label="Legend">
        {#each ['project', 'thematic_block', 'mixed', 'unknown'] as k (k)}
          <span class="cls {k} high"></span> {KIND_LABEL[k]}
        {/each}
        <span class="cls none"></span> not classified · fainter = less sure · ✓ yours · ! to review
      </p>
    {/if}
    {#if error}<p class="error" role="alert">{error}</p>{/if}
    {#if root}
      <ul>
        <TreeRow node={root} selectedId={f?.id ?? null} onselect={select} />
      </ul>
    {:else if !error}
      <p>Loading…</p>
    {/if}
  </section>

  <aside class="detail" aria-label="Folder detail">
    {#if f}
      <h2>{f.path || f.source}</h2>
      <p><Badges folder={f} /></p>
      <dl>
        <dt>Files</dt><dd>{formatCount(f.file_count)} ({formatCount(f.direct_file_count)} direct)</dd>
        <dt>Size</dt><dd>{formatSize(f.total_size)}</dd>
        <dt>Modified</dt><dd>{formatDate(f.min_mtime)} → {formatDate(f.max_mtime)}</dd>
        {#if f.project && f.project.type}
          <dt>Project</dt>
          <dd>
            {f.project.type} ({f.project.category}), {f.project.confidence} confidence{f.project.needs_review ? ', needs review' : ''}
          </dd>
        {:else if f.project?.root_id}
          <dt>Project</dt><dd>inside a project (folder #{f.project.root_id})</dd>
        {/if}
        {#if f.project?.review_reason}
          <dt>Why review</dt><dd>{f.project.review_reason}: a folder known only by its {f.project.markers.join(', ')}</dd>
        {/if}
        {#if f.dependency_dir}
          <dt>Dependencies</dt><dd>third-party code ({f.dependency_dir}): left out of the index and of the classification</dd>
        {/if}
        {#if f.markers.length}
          <dt>Markers</dt>
          <dd>{f.markers.map((m) => `${m.name} (${m.type}${m.weak ? ', weak' : ''})`).join(', ')}</dd>
        {/if}
      </dl>
      {#if f.mime_types.length}
        <h3>Types</h3>
        <ul class="mimes">
          {#each f.mime_types.slice(0, 8) as m (m.value)}
            <li>{m.value} <span class="stats">{formatCount(m.count)}</span></li>
          {/each}
        </ul>
      {/if}
      {#if selected && app.has('classification')}<ClassificationPanel node={selected} />{/if}
      <p><a href="#/review?source={encodeURIComponent(f.source)}&path={encodeURIComponent(f.path)}&filter=all">Review this subtree</a></p>
      {#if f.stale}<p class="note">The source changed since these statistics were computed.</p>{/if}
    {:else}
      <p>Select a folder.</p>
    {/if}
  </aside>
</div>
