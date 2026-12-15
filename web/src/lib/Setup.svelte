<script lang="ts">
  import { app, messageOf } from './state.svelte';

  let token = $state('');
  let error = $state('');
  let busy = $state(false);

  async function submit(e: SubmitEvent) {
    e.preventDefault();
    error = '';
    busy = true;
    try {
      await app.signIn(token);
    } catch (err) {
      error = messageOf(err);
    } finally {
      busy = false;
    }
  }
</script>

<main class="setup">
  <h1>Cafi</h1>
  <p>
    Paste the access token created with <code>cafi-server webtoken create</code>. It is stored in this browser only and
    sent to the server as a bearer token.
  </p>
  <form onsubmit={submit}>
    <label for="token">Access token</label>
    <textarea id="token" bind:value={token} rows="5" spellcheck="false" autocomplete="off" required></textarea>
    <button type="submit" disabled={busy || token.trim() === ''}>{busy ? 'Checking…' : 'Connect'}</button>
  </form>
  {#if error}
    <p class="error" role="alert">{error}</p>
  {/if}
</main>
