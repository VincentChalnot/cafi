import createClient, { type Middleware } from 'openapi-fetch';
import type { components, paths } from '../api/schema';

export type Folder = components['schemas']['Folder'];
export type Project = NonNullable<components['schemas']['Project']>;
export type ProjectList = components['schemas']['ProjectList'];
export type Source = components['schemas']['Source'];
export type Session = components['schemas']['Session'];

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

export function createApi(baseUrl: string, getToken: () => string | null, onUnauthorized: () => void) {
  const auth: Middleware = {
    onRequest({ request }) {
      const token = getToken();
      if (token) request.headers.set('Authorization', `Bearer ${token}`);
      return request;
    },
    onResponse({ response }) {
      // A 401 anywhere clears the token and returns to the setup screen.
      if (response.status === 401) onUnauthorized();
      return undefined;
    },
  };
  const client = createClient<paths>({ baseUrl });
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
