import { ApiError, CSRF_HEADER, TOKEN_KEY, createApi, unwrap, type Api, type AuthConfig, type Session, type Source } from './api';
import { loadConfig } from './config';
import { buildHash, parseHash, type Route } from './query';

/**
 * App-wide state: the runtime configuration, the token (localStorage), the
 * session negotiated with the server, the user's sources and the route.
 */
const RETURN_KEY = 'cafi.return';
const LOGOUT_KEY = 'cafi.logoutPending';

class AppState {
  ready = $state(false);
  logout = $state<'pending' | 'failed' | null>(null);
  token = $state<string | null>(null);
  session = $state<Session | null>(null);
  sources = $state<Source[]>([]);
  personalSources = $derived(this.sources.filter((s) => s.owner === this.session?.user.username));
  route = $state<Route>(parseHash(typeof location === 'undefined' ? '' : location.hash));
  /** How this server lets users in; null until /api/v1/auth/config answered. */
  authConfig = $state<AuthConfig | null>(null);
  api: Api = createApi('', () => null, () => {});
  private baseUrl = '';

  async init() {
    const cfg = await loadConfig();
    this.baseUrl = cfg.baseUrl;
    this.token = localStorage.getItem(TOKEN_KEY);
    this.api = createApi(
      cfg.baseUrl,
      () => this.token,
      () => this.reset(),
      () => this.session?.auth.csrf_token ?? null,
    );
    window.addEventListener('hashchange', () => (this.route = parseHash(location.hash)));
    this.authConfig = await this.api.GET('/api/v1/auth/config').then((r) => r.data ?? null, () => null);
    window.addEventListener('storage', (event) => {
      if (event.key !== LOGOUT_KEY) return;
      this.reset();
      this.logout = event.newValue ? 'failed' : null;
    });
    // Never restore a cookie session after an interrupted sign-out, even on reload.
    if (localStorage.getItem(LOGOUT_KEY)) {
      this.reset();
      this.logout = 'failed';
      this.ready = true;
      return;
    }
    // A browser session (OIDC) needs no token: the cookie is sent by the browser. Try it first.
    if (this.token || this.authConfig?.oidc) await this.loadSession().catch(() => {});
    if (this.session && sessionStorage.getItem(RETURN_KEY)) {
      location.hash = sessionStorage.getItem(RETURN_KEY) ?? '';
      sessionStorage.removeItem(RETURN_KEY);
    }
    this.ready = true;
  }

  /** Leaves for the identity provider; the page the user was on is restored after the login. */
  startLogin() {
    sessionStorage.setItem(RETURN_KEY, location.hash);
    location.assign(`${this.baseUrl}/auth/login`);
  }

  /** Validates a pasted token against the server; the error message is the server's, verbatim. */
  async signIn(token: string): Promise<void> {
    const previous = this.token;
    this.token = token.trim();
    try {
      await this.loadSession();
      localStorage.setItem(TOKEN_KEY, this.token);
    } catch (e) {
      this.token = previous;
      throw e;
    }
  }

  private async loadSession() {
    const session = unwrap(await this.api.GET('/api/v1/session'));
    const sources = unwrap(await this.api.GET('/api/v1/sources')).sources;
    if (this.logout) return;
    this.sources = sources;
    this.session = session;
  }

  /** Clears the credentials and everything derived from them. Called on any 401. */
  private reset() {
    localStorage.removeItem(TOKEN_KEY);
    if (this.session || this.logout || localStorage.getItem(LOGOUT_KEY)) {
      sessionStorage.removeItem(RETURN_KEY);
      history.replaceState(null, '', location.pathname + location.search);
      this.route = parseHash('');
    }
    this.token = null;
    this.session = null;
    this.sources = [];
  }

  /**
   * The user's sign-out. A browser session ends on the server, then the browser goes to
   * the provider's logout page (RP-initiated logout) when it has one.
   */
  async signOut() {
    if (this.logout === 'pending') return;
    const retry = this.logout === 'failed';
    const auth = this.session?.auth;
    this.reset();
    if (!retry && auth?.via !== 'session') return;

    this.logout = 'pending';
    localStorage.setItem(LOGOUT_KEY, '1');
    try {
      // Refresh the CSRF token on retry without restoring any private views.
      // Even if the cookie already expired, logout is idempotent.
      let csrf = auth?.csrf_token;
      if (retry) {
        const session = await this.api.GET('/api/v1/session', { cache: 'no-store' });
        if (session.response.status !== 401) csrf = unwrap(session).auth.csrf_token;
      }
      const res = await fetch(`${this.baseUrl}/auth/logout`, {
        method: 'POST',
        headers: csrf ? { [CSRF_HEADER]: csrf } : {},
        redirect: 'error',
      });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const { end_session_url } = await res.json();
      if (end_session_url !== null && typeof end_session_url !== 'string') {
        throw new Error('Invalid sign-out response');
      }
      if (end_session_url) location.assign(end_session_url);
      localStorage.removeItem(LOGOUT_KEY);
      this.logout = null;
    } catch {
      this.logout = 'failed';
    }
  }

  has(capability: string): boolean {
    return this.session?.server.capabilities.includes(capability) ?? false;
  }

  /** The organization APIs return codes in the current owner's namespace only. */
  folderHref(code: string, path: string) {
    const source = this.personalSources.find((s) => s.code === code);
    return source && buildHash('tree', { source_id: source.id, path });
  }

  navigate(view: Route['view'], params: Record<string, string | number | boolean | null | undefined>) {
    location.hash = buildHash(view, params);
  }
}

export const app = new AppState();

export function messageOf(e: unknown): string {
  if (e instanceof ApiError) return e.message;
  if (e instanceof DOMException && e.name === 'AbortError') return '';
  return e instanceof Error ? e.message : String(e);
}
