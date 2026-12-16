<script lang="ts">
  import { app } from './state.svelte';
  import type { TreeNode } from './tree.svelte';
  import { formatSize, plural } from './format';
  import Badges from './Badges.svelte';
  import { markerClass, markerTitle } from './classification';
  import TreeRow from './TreeRow.svelte';

  let { node, selectedId, onselect }: { node: TreeNode; selectedId: number | null; onselect: (n: TreeNode) => void } = $props();
</script>

<li>
  <div class="row" class:selected={selectedId === node.folder.id} class:inproject={node.folder.project?.role === 'inside'}>
    {#if node.expandable}
      <button class="twisty" aria-label={node.expanded ? 'Collapse' : 'Expand'} aria-expanded={node.expanded} onclick={() => node.toggle(app.api)}>
        {node.expanded ? '▾' : '▸'}
      </button>
    {:else}
      <span class="twisty"></span>
    {/if}
    <span class={markerClass(node.folder.classification)} title={markerTitle(node.folder.classification)} aria-label={markerTitle(node.folder.classification)}></span>
    <button class="name" onclick={() => onselect(node)}>{node.folder.name || node.folder.source}</button>
    {#if node.folder.classification?.theme}<span class="theme">{node.folder.classification.theme}</span>{/if}
    <Badges folder={node.folder} compact />
    <span class="stats">{plural(node.folder.file_count, 'file')} · {formatSize(node.folder.total_size)}</span>
  </div>
  {#if node.expanded}
    {#if node.error}<p class="error">{node.error}</p>{/if}
    <ul>
      {#each node.children as child (child.folder.id)}
        <TreeRow node={child} {selectedId} {onselect} />
      {/each}
    </ul>
    {#if node.children.length < node.total}
      <button class="more" disabled={node.loading} onclick={() => node.loadChildren(app.api, undefined, true)}>
        {node.loading ? 'Loading…' : `Show more (${node.total - node.children.length})`}
      </button>
    {/if}
  {/if}
</li>
