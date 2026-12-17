import type { SearchRequest } from './api';
import { buildHash } from './query';

export const PAGE_SIZE = 50;
export const MODES = ['auto', 'filename', 'content', 'semantic', 'hybrid'] as const;
export type Mode = (typeof MODES)[number];

/** The search form, as it lives in the URL hash. `scope` is all, personal, received or a space ID. */
export interface SearchParams {
  q: string;
  mode: Mode;
  scope: string;
  sourceId: number | null;
  path: string;
  mime: string;
  page: number;
}

export function parseSearch(p: URLSearchParams): SearchParams {
  const mode = p.get('mode') ?? '';
  const source = Number(p.get('source_id'));
  const page = Number(p.get('page'));
  return {
    q: p.get('q') ?? '',
    mode: (MODES as readonly string[]).includes(mode) ? (mode as Mode) : 'auto',
    scope: p.get('scope') || 'all',
    sourceId: Number.isInteger(source) && source > 0 ? source : null,
    path: p.get('path') ?? '',
    mime: p.get('mime') ?? '',
    page: Number.isInteger(page) && page > 0 ? Math.min(page, 10000 / PAGE_SIZE - 1) : 0,
  };
}

export function searchHash(s: SearchParams): string {
  return buildHash('search', {
    q: s.q.trim(),
    mode: s.mode === 'auto' ? '' : s.mode,
    scope: s.scope === 'all' ? '' : s.scope,
    source_id: s.sourceId,
    path: s.sourceId === null ? '' : s.path.trim(),
    mime: s.mime,
    page: s.page || '',
  });
}

/**
 * The request for a search. Source and path filters only select personal paths, so they are
 * sent for a personal search only (or on a server without spaces, where every path is personal).
 */
export function searchRequest(s: SearchParams, spaces: boolean): SearchRequest {
  const filters: NonNullable<SearchRequest['filters']> = {};
  if (s.sourceId !== null && (!spaces || s.scope === 'personal')) {
    filters.source_ids = [s.sourceId];
    if (s.path.trim()) filters.path_prefix = s.path.trim().replace(/^\/+|\/+$/g, '');
  }
  if (s.mime) filters.mime_prefixes = [s.mime];
  return {
    scope: s.scope,
    q: s.q.trim(),
    mode: s.mode,
    filters,
    facets: ['mime_type'],
    highlight: true,
    limit: PAGE_SIZE,
    offset: s.page * PAGE_SIZE,
  };
}

export interface SnippetPart {
  text: string;
  mark: boolean;
}

/**
 * A highlight snippet carries `<mark>` around the matched terms. Everything else is text
 * the file's author wrote, so it is never interpreted as markup.
 */
export function snippetParts(snippet: string): SnippetPart[] {
  const parts: SnippetPart[] = [];
  let mark = false;
  for (const piece of snippet.split(/(<\/?mark>)/)) {
    if (piece === '<mark>') mark = true;
    else if (piece === '</mark>') mark = false;
    else if (piece) parts.push({ text: piece, mark });
  }
  return parts;
}

/** What a hit lets the user do. Metadata access never previews, downloads or reorganizes. */
export function canReadContent(access: string): boolean {
  return access === 'owner' || access === 'content';
}

export function previewVariant(mime: string | null): 'preview' | 'poster' | 'thumb' | null {
  if (!mime) return null;
  if (mime.startsWith('image/')) return 'preview';
  if (mime.startsWith('video/')) return 'poster';
  if (mime === 'application/pdf') return 'thumb';
  return null;
}
