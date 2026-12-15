import { ApiError, TOKEN_KEY, createApi, unwrap, type Api, type Session, type Source } from './api';
import { loadConfig } from './config';
import { buildHash, parseHash, type Route } from './query';

/**
 * App-wide state: the runtime configuration, the token (localStorage), the
 * session negotiated with the server, the user's sources and the route.
 */
class AppState {
  ready = $state(false);
  token = $state<string | null>(null);
  session = $state<Session | null>(null);
  sources = $state<Source[]>([]);
  route = $state<Route>(parseHash(typeof location === 'undefined' ? '' : location.hash));
  api: Api = createApi('', () => null, () => {});

  async init() {
    const cfg = await loadConfig();
    this.token = localStorage.getItem(TOKEN_KEY);
    this.api = createApi(cfg.baseUrl, () => this.token, () => this.signOut());
    window.addEventListener('hashchange', () => (this.route = parseHash(location.hash)));
    if (this.token) await this.loadSession().catch(() => {});
    this.ready = true;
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

  /** Clears the token and everything derived from it. Called on logout and on any 401. */
  signOut() {
    localStorage.removeItem(TOKEN_KEY);
    this.token = null;
    this.session = null;
    this.sources = [];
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
