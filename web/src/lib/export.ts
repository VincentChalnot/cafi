import type { Api } from './api';
import { ApiError } from './api';

/** A file name for an export: what the server would send, without characters a file system dislikes. */
export function exportFileName(source: string, path: string): string {
  const base = `cafi-${source}${path ? '-' + path : ''}`.replace(/[^\p{L}\p{N}._-]+/gu, '_');
  return `${base}.md`;
}

/**
 * Downloads the Markdown export of a subtree. The token travels in a header, so
 * the browser cannot just follow a link: the document is fetched and saved from
 * a Blob.
 */
export async function downloadExport(api: Api, id: number, source: string, path: string, depth: number): Promise<void> {
  const res = await api.GET('/api/v1/folders/{id}/export', { params: { path: { id }, query: { depth } }, parseAs: 'blob' });
  if (!res.response.ok) {
    const e = res.error as { error?: { message?: string } } | string | undefined;
    const message = typeof e === 'object' && e?.error?.message ? e.error.message : `HTTP ${res.response.status}`;
    throw new ApiError(res.response.status, 'export', message);
  }
  const url = URL.createObjectURL(res.data as Blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = exportFileName(source, path);
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 10_000);
}
