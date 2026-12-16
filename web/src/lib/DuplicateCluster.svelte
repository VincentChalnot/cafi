<script lang="ts">
  import { unwrap, type DuplicateCluster } from './api';
  import { app, messageOf } from './state.svelte';
  import { KIND_INFO, distanceToOriginal, exifCount, memberNoun, pathLabel, resolutionLabel, scoreParts, shortHash } from './duplicates';
  import { formatCount, formatDate, formatSize } from './format';
  import { percent } from './classification';

  let { id, backHref }: { id: number; backHref: string } = $props();

  let cluster = $state<DuplicateCluster | null>(null);
  let error = $state('');

  $effect(() => {
    const ctrl = new AbortController();
    cluster = null;
    error = '';
    app.api
      .GET('/api/v1/duplicates/clusters/{id}', { params: { path: { id } }, signal: ctrl.signal })
      .then((res) => (cluster = unwrap(res)))
      .catch((e) => {
        const m = messageOf(e);
        if (m) error = m;
      });
    return () => ctrl.abort();
  });
</script>

<p><a href={backHref}>← All clusters</a></p>
{#if error}<p class="error" role="alert">{error}</p>{/if}

{#if cluster}
  <header class="cluster-head">
    <span class="badge kind-{cluster.kind}" title={KIND_INFO[cluster.kind].help}>{KIND_INFO[cluster.kind].label}</span>
    <strong>{memberNoun(cluster.kind, cluster.member_count)}</strong>
    <span>{formatSize(cluster.reclaimable_bytes)} recoverable</span>
    {#if cluster.max_distance !== null}<span class="stats" title="Largest pairwise perceptual-hash distance">distance up to {cluster.max_distance}</span>{/if}
  </header>

  <div class="members">
    {#each cluster.members as m, i (i)}
      {@const parts = scoreParts(m.details)}
      {@const exif = exifCount(m)}
      {@const dist = distanceToOriginal(m)}
      <article class="member" class:original={m.is_original}>
        <h3>
          <code title={m.blob.blake3}>{shortHash(m.blob.blake3)}</code>
          {#if m.is_original}<span class="badge original" title="Ranked first by the likely-original rule (spec 08 §5): a guess, not a verdict">likely original</span>{/if}
        </h3>
        <dl>
          <dt>Type</dt><dd>{m.blob.mime_type ?? '–'}</dd>
          <dt>Size</dt><dd>{formatSize(m.blob.size)}</dd>
          <dt>Resolution</dt><dd>{resolutionLabel(m.width, m.height)}</dd>
          <dt>EXIF fields</dt><dd>{exif === null ? '–' : formatCount(exif)}</dd>
          {#if dist !== null && !m.is_original}<dt>Distance</dt><dd title="Perceptual-hash distance to the original">{dist}</dd>{/if}
        </dl>

        {#if m.score !== null}
          <h4>Score <span class="score">{percent(m.score)}</span></h4>
          <ul class="score-parts">
            {#each parts as part (part.key)}
              <li title="{part.help} · weight {Math.round(part.weight * 100)} %">
                <span class="label">{part.label}</span>
                <meter min="0" max="1" value={part.value ?? 0}></meter>
                <span class="num">{part.value === null ? '–' : percent(part.value)}</span>
                <span class="stats">× {Math.round(part.weight * 100)} %</span>
              </li>
            {/each}
          </ul>
        {/if}

        <h4>{m.path_count === 1 ? 'Path' : `Paths (${formatCount(m.path_count)})`}</h4>
        <ul class="paths">
          {#each m.paths as pth, j (j)}
            <li>
              <a href="#/tree?source={encodeURIComponent(pth.source)}&path={encodeURIComponent(pth.folder)}" title="Open the folder in the tree">{pathLabel(pth)}</a>
              <span class="stats">{formatDate(new Date(pth.mtime * 1000).toISOString())}</span>
            </li>
          {/each}
          {#if m.path_count > m.paths.length}<li class="stats">… and {formatCount(m.path_count - m.paths.length)} more</li>{/if}
        </ul>
      </article>
    {/each}
  </div>
  <p class="stats">
    Consultation only: nothing here moves or deletes a file. No preview is shown (the API serves no image content).
    {#if cluster.kind === 'exact'}
      An exact cluster is one content at several paths: the oldest, then the shallowest path is the likely original; there is no score.
    {:else}
      The score ranks the candidates by resolution (50 %), size (20 %), EXIF richness (20 %) and age (10 %); a guess to look at, not a verdict.
    {/if}
  </p>
{:else if !error}
  <p>Loading…</p>
{/if}
