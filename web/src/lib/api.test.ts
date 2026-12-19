import { describe, expect, it } from 'vitest';
import { CSRF_HEADER, createApi } from './api';

function recorder() {
  const seen: Request[] = [];
  const fetcher: typeof fetch = async (input, init) => {
    seen.push(new Request(input, init));
    return new Response('{}', { status: 200, headers: { 'Content-Type': 'application/json' } });
  };
  return { seen, fetcher };
}

describe('credentials', () => {
  it('sends the CSRF token on state-changing requests of a browser session, never on reads', async () => {
    const { seen, fetcher } = recorder();
    const api = createApi('http://x', () => null, () => {}, () => 'csrf-1', fetcher);
    await api.GET('/api/v1/session');
    await api.POST('/api/v1/taxonomy/consolidate', { body: {} } as never);
    expect(seen[0]!.headers.get(CSRF_HEADER)).toBeNull();
    expect(seen[1]!.headers.get(CSRF_HEADER)).toBe('csrf-1');
    expect(seen[1]!.headers.get('Authorization')).toBeNull();
  });

  it('uses the bearer token alone when there is one', async () => {
    const { seen, fetcher } = recorder();
    const api = createApi('http://x', () => 'tok', () => {}, () => 'csrf-1', fetcher);
    await api.POST('/api/v1/taxonomy/consolidate', { body: {} } as never);
    expect(seen[0]!.headers.get('Authorization')).toBe('Bearer tok');
    expect(seen[0]!.headers.get(CSRF_HEADER)).toBeNull();
  });

  it('reports a 401 so the UI returns to the sign-in screen', async () => {
    let unauthorized = 0;
    const fetcher: typeof fetch = async () => new Response('{}', { status: 401, headers: { 'Content-Type': 'application/json' } });
    const api = createApi('http://x', () => null, () => unauthorized++, () => null, fetcher);
    await api.GET('/api/v1/session');
    expect(unauthorized).toBe(1);
  });
});

describe('errors', () => {
  it('keeps the request ID of a failed request, from the body or else the header', async () => {
    const { apiError } = await import('./api');
    expect(apiError(409, { error: { code: 'stale_card', message: 'Changed.', request_id: 'r-1' } }, 'h-1')).toMatchObject({ status: 409, code: 'stale_card', message: 'Changed.', requestId: 'r-1' });
    expect(apiError(502, null, 'h-2')).toMatchObject({ code: 'unknown', message: 'HTTP 502', requestId: 'h-2' });
  });

  it('quotes the reference when an error is shown to the user', async () => {
    const { ApiError } = await import('./api');
    const { messageOf } = await import('./state.svelte');
    expect(messageOf(new ApiError(500, 'internal', 'Something failed.', 'r-9'))).toBe('Something failed. (ref. r-9)');
    expect(messageOf(new ApiError(500, 'internal', 'Something failed.'))).toBe('Something failed.');
  });
});
