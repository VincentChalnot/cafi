<script lang="ts">
  import { onDestroy } from 'svelte';
  import { unwrap } from './api';
  import PrivateImage from './PrivateImage.svelte';
  import { previewVariant } from './search';
  import { app, messageOf } from './state.svelte';

  /** What a reader with content access can do with one file version: preview it, download the original. */
  let { file_id, filename, mime_type }: { file_id: string; filename: string; mime_type: string | null } = $props();

  const ctrl = new AbortController();
  onDestroy(() => ctrl.abort());
  const variant = $derived(previewVariant(mime_type));
  const id = $derived(encodeURIComponent(file_id));
  let preview = $state(false);
  let busy = $state(false);
  let notice = $state('');
  let failed = $state('');

  async function download() {
    if (busy) return;
    busy = true;
    notice = failed = '';
    try {
      const { available } = unwrap(await app.api.GET('/api/v1/files/{file_id}/availability', {
        params: { path: { file_id } }, cache: 'no-store', signal: ctrl.signal,
      }));
      if (!available) {
        notice = 'The original is offline right now: the machine that holds it is not reachable. Try again later.';
        return;
      }
      const blob = await (await app.fetchPrivate(`/api/v1/files/${id}/download`, ctrl.signal)).blob();
      if (ctrl.signal.aborted) return;
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = filename;
      a.click();
      setTimeout(() => URL.revokeObjectURL(url), 30_000);
    } catch (e) {
      failed = messageOf(e);
    } finally {
      busy = false;
    }
  }
</script>

<div class="inline actions">
  {#if variant}
    <button aria-expanded={preview} onclick={() => (preview = !preview)}>{preview ? 'Hide preview' : 'Preview'}</button>
  {/if}
  {#if app.has('download')}
    <button disabled={busy} onclick={download}>{busy ? 'Downloading…' : 'Download original'}</button>
  {/if}
</div>
{#if preview && variant}
  <p><PrivateImage src={`/api/v1/files/${id}/previews/${variant}`} alt="Preview of {filename}" /></p>
{/if}
{#if notice}<p class="note" role="status">{notice}</p>{/if}
{#if failed}<p class="error" role="alert">{failed}</p>{/if}

<style>
  .actions { flex-wrap: wrap; margin-top: 0.4rem; }
  :global(.actions + p img) { max-width: min(100%, 32rem); max-height: 24rem; border-radius: 4px; }
</style>
