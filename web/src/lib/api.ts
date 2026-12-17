import createClient, { type Middleware } from 'openapi-fetch';
import type { components, paths } from '../api/schema';

export type Folder = components['schemas']['Folder'];
export type Project = NonNullable<components['schemas']['Project']>;
export type ProjectList = components['schemas']['ProjectList'];
export type Source = components['schemas']['Source'];
export type Session = components['schemas']['Session'];
export type AuthConfig = components['schemas']['AuthConfig'];
export type Space = components['schemas']['Space'];
export type SpaceFolder = components['schemas']['SpaceFolder'];
export type FilePath = components['schemas']['BlobPath'];
export type SearchRequest = components['schemas']['SearchRequest'];
export type SearchResponse = components['schemas']['SearchResponse'];

export type Classification = NonNullable<components['schemas']['Classification']>;
export type Decision = components['schemas']['Decision'];
export type ClassificationDetail = components['schemas']['ClassificationDetail'];
export type ReviewList = components['schemas']['ReviewList'];
export type Taxonomy = components['schemas']['Taxonomy'];
export type TaxonomyCategory = components['schemas']['TaxonomyCategory'];
export type Dashboard = components['schemas']['Dashboard'];
export type DuplicateSummary = components['schemas']['DuplicateSummary'];
export type DuplicateClusterRow = components['schemas']['DuplicateClusterRow'];
export type DuplicateClusterList = components['schemas']['DuplicateClusterList'];
export type DuplicateCluster = components['schemas']['DuplicateCluster'];
export type DuplicateMember = components['schemas']['DuplicateMember'];
export type TriageQueue = components['schemas']['TriageQueue'];
export type TriageCard = components['schemas']['TriageCard'];
export type TriageSibling = components['schemas']['TriageSibling'];

export const TOKEN_KEY = 'cafi.token';

/** What the UI shows when the server answers with an error. */
export class ApiError extends Error {
  constructor(
    public status: number,
    public code: string,
    message: string,
  ) {
    super(message);
  }
}

export const CSRF_HEADER = 'X-Cafi-CSRF';

/**
 * The API client. Credentials: the pasted web token as a bearer, or, after an
 * OIDC login, the session cookie the browser sends by itself, in which case every
 * state-changing request carries the CSRF token the server gave with the session.
 */
export function createApi(
  baseUrl: string,
  getToken: () => string | null,
  onUnauthorized: () => void,
  getCsrf: () => string | null = () => null,
  fetcher?: typeof fetch,
) {
  const auth: Middleware = {
    onRequest({ request }) {
      const token = getToken();
      if (token) request.headers.set('Authorization', `Bearer ${token}`);
      else if (!['GET', 'HEAD', 'OPTIONS'].includes(request.method)) {
        const csrf = getCsrf();
        if (csrf) request.headers.set(CSRF_HEADER, csrf);
      }
      return request;
    },
    onResponse({ response }) {
      // A 401 anywhere clears the credentials and returns to the sign-in screen.
      if (response.status === 401) onUnauthorized();
      return undefined;
    },
  };
  const client = createClient<paths>({ baseUrl, ...(fetcher ? { fetch: fetcher } : {}) });
  client.use(auth);
  return client;
}

export type Api = ReturnType<typeof createApi>;

/** Unwraps an openapi-fetch result: the data, or an ApiError with the server's message verbatim. */
export function unwrap<T>(res: { data?: T; error?: unknown; response: Response }): T {
  if (res.data !== undefined) return res.data;
  const e = (res.error as { error?: { code?: string; message?: string } } | undefined)?.error;
  throw new ApiError(res.response.status, e?.code ?? 'unknown', e?.message ?? `HTTP ${res.response.status}`);
}

/** For endpoints that answer 204: succeeds on any 2xx, else throws the server's error. */
export function unwrapEmpty(res: { error?: unknown; response: Response }): void {
  if (res.response.ok) return;
  const e = (res.error as { error?: { code?: string; message?: string } } | undefined)?.error;
  throw new ApiError(res.response.status, e?.code ?? 'unknown', e?.message ?? `HTTP ${res.response.status}`);
}
