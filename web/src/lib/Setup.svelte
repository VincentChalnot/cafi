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
  {#if app.authConfig?.oidc}
    <p>
      <button type="button" onclick={() => app.startLogin()} disabled={app.authConfig.oidc.status !== 'ok'}>Sign in</button>
    </p>
    {#if app.authConfig.oidc.status !== 'ok'}
      <p class="error" role="status">The identity provider cannot be reached right now. An access token still works.</p>
    {/if}
    <h2>With an access token</h2>
  {/if}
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
