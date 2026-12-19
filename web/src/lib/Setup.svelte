<script lang="ts">
  import { app, messageOf } from './state.svelte';

  let token = $state('');
  let error = $state('');
  let busy = $state(false);
  const oidc = $derived(app.authConfig?.methods.includes('oidc') ? app.authConfig.oidc : undefined);
  const tokenAllowed = $derived(!app.authConfig || app.authConfig.methods.includes('web_token'));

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
  {#snippet tokenForm()}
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
  {/snippet}
  {#if oidc}
    <p>
      <button type="button" class="primary" onclick={() => app.startLogin()} disabled={oidc.status !== 'ok'}>Sign in</button>
    </p>
    {#if oidc.status !== 'ok'}
      <p class="error" role="status">
        The identity provider cannot be reached right now.{tokenAllowed ? ' An access token still works.' : ' Try again in a moment.'}
      </p>
    {/if}
    {#if tokenAllowed}
      <details open={error !== '' || oidc.status !== 'ok'}>
        <summary>With an access token</summary>
        {@render tokenForm()}
      </details>
    {/if}
  {:else}
    {@render tokenForm()}
  {/if}
</main>
