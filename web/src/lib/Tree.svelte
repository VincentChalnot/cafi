<script lang="ts">
  import { untrack } from 'svelte';
  import { unwrap, type Source } from './api';
  import { buildHash } from './query';
  import { app, messageOf } from './state.svelte';
  import { TreeNode } from './tree.svelte';
  import TreeRow from './TreeRow.svelte';
  import AddToSpace from './AddToSpace.svelte';
  import Badges from './Badges.svelte';
  import ClassificationPanel from './ClassificationPanel.svelte';
  import { KIND_LABEL } from './classification';
  import { formatCount, formatDate, formatSize } from './format';

  let { source, path }: { source: Source; path: string } = $props();
  const personal = $derived(source.owner === app.session?.user.username);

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
    selected = null;
    (async () => {
      try {
        // The effect must only depend on source and path, not on the tree it fills.
        const current = untrack(() => root);
        // A caller who sees part of a source gets that part as the whole tree.
        const roots = src.roots ?? [''];
        const rootPath = target ? roots.find((r) => !r || target === r || target.startsWith(r + '/')) : roots[0];
        if (rootPath === undefined) {
          root = null;
          throw new Error('This folder is unavailable.');
        }
        if (!current || current.folder.path !== rootPath) {
          root = null;
          const f = unwrap(
            await app.api.GET('/api/v1/sources/{code}/folder', {
              params: { path: { code: src.code }, query: { path: rootPath, source_id: src.id } },
              signal: ctrl.signal,
            }),
          );
          if (ctrl.signal.aborted) return;
          root = new TreeNode(f);
          root.expanded = true;
          await root.loadChildren(app.api, ctrl.signal);
        }
        if (ctrl.signal.aborted) return;
        const top = untrack(() => root)!;
        const node = target ? await top.reveal(app.api, target, ctrl.signal) : top;
        if (target && node.folder.path !== target) throw new Error('This folder is unavailable.');
        if (!ctrl.signal.aborted) selected = node;
      } catch (e) {
        if (!ctrl.signal.aborted) error = messageOf(e);
      }
    })();
    return () => ctrl.abort();
  });

  function select(n: TreeNode) {
    app.navigate('tree', { source_id: source.id, path: n.folder.path });
  }

  const f = $derived(selected?.folder ?? null);
</script>

<div class="split">
  <section class="tree" aria-label="Folders">
    {#if source.roots && source.roots.length > 1}
      <nav class="tabs" aria-label="Visible folders">
        {#each source.roots as folder (folder)}
          <a href={buildHash('tree', { source_id: source.id, path: folder })}>{folder.split('/').at(-1)}</a>
        {/each}
      </nav>
    {/if}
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
      {#if personal && selected && app.has('classification')}
        <ClassificationPanel node={selected} />
        <p><a href={buildHash('review', { source_id: source.id, path: f.path, filter: 'all' })}>Review this subtree</a></p>
      {/if}
      {#if personal && app.canShare}{#key f.id}<AddToSpace item={{ folder_id: f.id }} />{/key}{/if}
      {#if f.stale}<p class="note">The source changed since these statistics were computed.</p>{/if}
    {:else}
      <p>Select a folder.</p>
    {/if}
  </aside>
</div>
