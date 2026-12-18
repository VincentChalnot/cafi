import { ApiError, CSRF_HEADER, TOKEN_KEY, createApi, unwrap, type Api, type AuthConfig, type Session, type Source } from './api';
import { loadConfig } from './config';
import { buildHash, parseHash, type Route } from './query';

/**
 * App-wide state: the runtime configuration, the token (localStorage), the
 * session negotiated with the server, the user's sources and the route.
 */
const RETURN_KEY = 'cafi.return';

class AppState {
  ready = $state(false);
  token = $state<string | null>(null);
  session = $state<Session | null>(null);
  sources = $state<Source[]>([]);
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
    this.session = unwrap(await this.api.GET('/api/v1/session'));
    this.sources = unwrap(await this.api.GET('/api/v1/sources')).sources;
  }

  /** Clears the credentials and everything derived from them. Called on any 401. */
  private reset() {
    localStorage.removeItem(TOKEN_KEY);
    this.token = null;
    this.session = null;
    this.sources = [];
  }

  /**
   * The user's sign-out. A browser session ends on the server, then the browser goes to
   * the provider's logout page (RP-initiated logout) when it has one.
   */
  async signOut() {
    const viaSession = this.session?.auth.via === 'session';
    const csrf = this.session?.auth.csrf_token;
    this.reset();
    if (!viaSession) return;
    try {
      const res = await fetch(`${this.baseUrl}/auth/logout`, {
        method: 'POST',
        headers: csrf ? { [CSRF_HEADER]: csrf } : {},
      });
      const body = (await res.json()) as { end_session_url?: string | null };
      if (body.end_session_url) location.assign(body.end_session_url);
    } catch {
      /* the session ends by itself at its idle expiry */
    }
  }

  has(capability: string): boolean {
    return this.session?.server.capabilities.includes(capability) ?? false;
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
