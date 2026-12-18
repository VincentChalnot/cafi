<script lang="ts">
  import type { Folder } from './api';

  let { folder, compact = false }: { folder: Folder; compact?: boolean } = $props();
  const p = $derived(folder.project);
</script>

{#if folder.dependency_dir}
  <span class="badge inside" title="Third-party code ({folder.dependency_dir}): never a project, not indexed, not classified">dependency</span>
{/if}
{#if p}
  {#if p.role === 'inside'}
    {#if !folder.dependency_dir}<span class="badge inside" title="Inside a project">in project</span>{/if}
  {:else}
    <span class="badge {p.category}" title="{p.category} project, detected from {p.markers.join(', ')}">{p.type}</span>
    {#if p.confidence === 'low'}
      <span class="badge low" title={p.review_reason ? `${p.review_reason}: probably a project whose manifest is missing or elsewhere` : 'Weak markers only: to be settled by the LLM'}>low confidence{p.needs_review ? ' · review' : ''}</span>
      {#if p.review_reason}<span class="badge review" title="Detected only because of its {p.markers.join(', ')}">{p.review_reason}</span>{/if}
    {/if}
    {#if p.role === 'subproject'}
      <span class="badge sub" title="Nested in a project: only noted">sub-project</span>
    {/if}
    {#if p.subproject_count > 0}
      <span class="badge sub" title="Nested projects">{p.subproject_count} sub</span>
    {/if}
    {#if !compact}
      {#each p.markers as m (m)}
        <span class="badge marker" title="Marker">{m}</span>
      {/each}
    {/if}
  {/if}
{:else if !compact && folder.markers.length > 0 && !folder.dependency_dir}
  {#each folder.markers as m (m.name)}
    <span class="badge marker" title="{m.type}{m.weak ? ' (weak)' : ''} marker, not a project here">{m.name}</span>
  {/each}
{/if}
