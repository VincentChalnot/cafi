const UNITS = ['B', 'kB', 'MB', 'GB', 'TB', 'PB'];

/** 1536 -> "1.5 kB" (decimal units, like the NAS and the file managers). */
export function formatSize(bytes: number): string {
  if (!Number.isFinite(bytes) || bytes < 0) return '–';
  let v = bytes;
  let i = 0;
  while (v >= 1000 && i < UNITS.length - 1) {
    v /= 1000;
    i++;
  }
  return `${i === 0 || v >= 100 ? Math.round(v) : v.toFixed(1)} ${UNITS[i]}`;
}

export function plural(n: number, one: string, many = `${one}s`): string {
  return `${formatCount(n)} ${n === 1 ? one : many}`;
}

export function formatCount(n: number): string {
  return new Intl.NumberFormat('en').format(n);
}

/** RFC 3339 -> "2024-03-11". */
export function formatDate(s: string | null | undefined): string {
  return s ? s.slice(0, 10) : '–';
}

/** Marker keys end with "/" for directories. */
export function markerLabel(key: string): string {
  return key;
}
