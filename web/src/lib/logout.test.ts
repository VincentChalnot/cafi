import { afterEach, expect, it, vi } from 'vitest';
import { createApi } from './api';
import { app } from './state.svelte';

afterEach(() => vi.unstubAllGlobals());

it('locks the view across rejected and interrupted sign-out until the server confirms', async () => {
  const storage = new Map<string, string>();
  vi.stubGlobal('sessionStorage', { removeItem: vi.fn() });
  vi.stubGlobal('location', { hash: '#/tree?path=private' });
  vi.stubGlobal('history', { replaceState: vi.fn() });
  vi.stubGlobal('localStorage', {
    setItem: (key: string, value: string) => storage.set(key, value),
    removeItem: (key: string) => storage.delete(key),
    getItem: (key: string) => storage.get(key),
  });
  const session = {
    user: { id: 1, username: 'test', display_name: 'Test' }, scope: 'admin', expires_at: '',
    can_manage_spaces: true,
    auth: { via: 'session' as const, methods: [], csrf_token: 'fresh' }, server: { version: '', capabilities: [] },
  };
  app.session = { ...session, auth: { ...session.auth, csrf_token: 'stale' } };
  app.api = createApi('https://cafi.test', () => null, () => {}, undefined, async () => Response.json(session));
  const logout = vi.fn()
    .mockResolvedValueOnce(Response.json({ error: {} }, { status: 403 }))
    .mockRejectedValueOnce(new TypeError('offline'))
    .mockResolvedValueOnce(Response.json({ end_session_url: null }));
  vi.stubGlobal('fetch', logout);
  app.route = { view: 'tree', params: new URLSearchParams('path=private') };
  const first = app.signOut();
  expect(app.session).toBeNull();
  expect(app.route.params.has('path')).toBe(false);
  expect(app.logout).toBe('pending');
  await first;
  expect(app.logout).toBe('failed');
  await app.signOut();
  expect(app.logout).toBe('failed');
  expect(storage.size).toBe(1);
  await app.signOut();
  expect(logout.mock.calls[2]![1].headers['X-Cafi-CSRF']).toBe('fresh');
  expect(app.logout).toBeNull();
  expect(storage.size).toBe(0);
});
