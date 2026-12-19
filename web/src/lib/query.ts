/**
 * The state of a screen lives in the URL hash (`#/projects?type=go&order=-size`)
 * so views are linkable and the back button works.
 */
export const VIEWS = ['tree', 'projects', 'review', 'taxonomy', 'dashboard', 'duplicates', 'triage', 'search', 'spaces'] as const;
export type View = (typeof VIEWS)[number];

export interface Route {
  view: View;
  params: URLSearchParams;
}

export function parseHash(hash: string): Route {
  const h = hash.replace(/^#\/?/, '');
  const [name = '', qs = ''] = h.split('?', 2);
  const view = (VIEWS as readonly string[]).includes(name) ? (name as View) : 'tree';
  return { view, params: new URLSearchParams(qs) };
}

export function buildHash(view: Route['view'], params: Record<string, string | number | boolean | null | undefined>): string {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v === null || v === undefined || v === '' || v === false) continue;
    qs.set(k, String(v));
  }
  const s = qs.toString();
  return `#/${view}${s ? `?${s}` : ''}`;
}

/** The sort orders the projects endpoint documents, and what a column header toggles to. */
export const PROJECT_ORDERS = ['path', '-size', '-file_count', '-mtime', 'type', '-subprojects'] as const;
export type ProjectOrder = (typeof PROJECT_ORDERS)[number];

export function isProjectOrder(v: string | null): v is ProjectOrder {
  return v !== null && (PROJECT_ORDERS as readonly string[]).includes(v);
}
