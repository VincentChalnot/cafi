<script lang="ts">
  import { app, messageOf } from './state.svelte';

  let { src, alt = '', ...rest }: { src: string; alt?: string; class?: string; height?: number } = $props();
  let url = $state('');
  let error = $state('');

  // The bytes are fetched with the credential and never enter the HTTP cache; the object
  // URL is revoked as soon as the image goes away (navigation, sign-out, revocation refresh).
  $effect(() => {
    const ctrl = new AbortController();
    let made = '';
    url = '';
    error = '';
    (async () => {
      try {
        const blob = await (await app.fetchPrivate(src, ctrl.signal)).blob();
        if (ctrl.signal.aborted) return;
        made = URL.createObjectURL(blob);
        url = made;
      } catch (e) {
        if (!ctrl.signal.aborted) error = messageOf(e) || 'Preview unavailable';
      }
    })();
    return () => {
      ctrl.abort();
      if (made) URL.revokeObjectURL(made);
    };
  });
</script>

{#if url}
  <img src={url} {alt} {...rest} />
{:else if error}
  <span class="note" role="status">{error}</span>
{:else}
  <span class="note">Loading preview…</span>
{/if}
