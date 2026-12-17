import { describe, expect, it } from 'vitest';
import { buildHash, isProjectOrder, parseHash } from './query';
import { app } from './state.svelte';

describe('route in the URL hash', () => {
  it('round-trips the filters', () => {
    const h = buildHash('projects', { source: 'home', type: 'go', review: true, q: '', order: '-size', offset: 0 });
    expect(h).toBe('#/projects?source=home&type=go&review=true&order=-size&offset=0');
    const r = parseHash(h);
    expect(r.view).toBe('projects');
    expect(r.params.get('type')).toBe('go');
    expect(r.params.get('q')).toBeNull();
  });

  it('defaults to the tree and drops empty values', () => {
    expect(parseHash('').view).toBe('tree');
    expect(parseHash('#/nonsense').view).toBe('tree');
    expect(buildHash('tree', { source: null, x: undefined, review: false })).toBe('#/tree');
    for (const v of ['review', 'taxonomy', 'dashboard', 'duplicates']) expect(parseHash(`#/${v}?source=home`).view).toBe(v);
  });

  it('links organization results to the owner rather than the first matching code', () => {
    const home = {
      code: 'home', strategy: 'remote' as const, path: null, file_count: 2, total_size: 10,
      last_seen_at: null, online: true, folders_built_at: null, folders_stale: false, roots: null,
    };
    app.session = {
      user: { id: 2, username: 'alice', display_name: 'Alice' }, scope: 'admin', expires_at: '',
      auth: { via: 'session', methods: [] }, server: { version: '', capabilities: [] }, can_manage_spaces: true,
    };
    app.sources = [{ ...home, id: 1, owner: 'bob', roots: ['Shared'] }, { ...home, id: 2, owner: 'alice' }];
    try {
      const route = parseHash(app.folderHref('home', 'Shared/A&B')!);
      expect(route.params.get('source_id')).toBe('2');
      expect(route.params.get('path')).toBe('Shared/A&B');
    } finally {
      app.session = null;
      app.sources = [];
    }
  });

  it('knows the documented orders only', () => {
    expect(isProjectOrder('-size')).toBe(true);
    expect(isProjectOrder('colour')).toBe(false);
    expect(isProjectOrder(null)).toBe(false);
  });
});
