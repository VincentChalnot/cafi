import { describe, expect, it } from 'vitest';
import { buildHash, isProjectOrder, parseHash } from './query';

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

  it('knows the documented orders only', () => {
    expect(isProjectOrder('-size')).toBe(true);
    expect(isProjectOrder('colour')).toBe(false);
    expect(isProjectOrder(null)).toBe(false);
  });
});
