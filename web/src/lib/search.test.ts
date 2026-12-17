import { describe, expect, it } from 'vitest';
import { canReadContent, parseSearch, searchHash, searchRequest, snippetParts } from './search';

describe('search params', () => {
  it('round-trips the form through the hash and clamps the page', () => {
    const p = parseSearch(new URLSearchParams('q=tax&mode=content&scope=personal&source_id=3&path=a/b&page=999999'));
    expect(p).toMatchObject({ q: 'tax', mode: 'content', scope: 'personal', sourceId: 3, path: 'a/b', page: 199 });
    expect(parseSearch(new URLSearchParams(searchHash({ ...p, page: 2 }).split('?')[1]))).toMatchObject({ q: 'tax', page: 2 });
  });

  it('falls back on an unknown mode and ignores a bad source id', () => {
    expect(parseSearch(new URLSearchParams('mode=bogus&source_id=x'))).toMatchObject({ mode: 'auto', sourceId: null, scope: 'all' });
  });

  it('only sends source filters for a personal search', () => {
    const p = parseSearch(new URLSearchParams('source_id=3&path=/a/b/&scope=received'));
    expect(searchRequest(p, true).filters).toEqual({});
    expect(searchRequest({ ...p, scope: 'personal' }, true).filters).toEqual({ source_ids: [3], path_prefix: 'a/b' });
  });
});

describe('snippets', () => {
  it('never interprets anything but the mark tags', () => {
    const parts = snippetParts('a <img src=x onerror=alert(1)> <mark>hit</mark> b');
    expect(parts).toEqual([
      { text: 'a <img src=x onerror=alert(1)> ', mark: false },
      { text: 'hit', mark: true },
      { text: ' b', mark: false },
    ]);
  });
});

describe('access', () => {
  it('lets metadata-only members neither read nor download', () => {
    expect(canReadContent('metadata')).toBe(false);
    expect(canReadContent('content')).toBe(true);
    expect(canReadContent('owner')).toBe(true);
  });
});
