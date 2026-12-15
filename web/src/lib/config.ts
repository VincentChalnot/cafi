export interface Config {
  /** Base URL of the server. Empty = the origin serving the bundle. */
  baseUrl: string;
}

/**
 * Normalises `api_base_url` of config.json. The spec writes it with the
 * `/api/v1` suffix ("https://cafi.example.com/api/v1"); the generated client
 * already carries that prefix in its paths, so the suffix is dropped.
 */
export function normalizeBaseUrl(raw: unknown): string {
  if (typeof raw !== 'string') return '';
  return raw.trim().replace(/\/+$/, '').replace(/\/api\/v1$/, '');
}

/** Loads config.json next to the bundle; same-origin defaults when absent. */
export async function loadConfig(fetcher: typeof fetch = fetch): Promise<Config> {
  try {
    const res = await fetcher('config.json', { cache: 'no-store' });
    if (!res.ok) return { baseUrl: '' };
    const body: unknown = await res.json();
    const raw = typeof body === 'object' && body !== null ? (body as Record<string, unknown>)['api_base_url'] : undefined;
    return { baseUrl: normalizeBaseUrl(raw) };
  } catch {
    return { baseUrl: '' };
  }
}
