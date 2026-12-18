import type { DuplicateClusterRow, DuplicateMember } from './api';

export const KINDS = ['exact', 'near', 'visual'] as const;
export type DuplicateKind = (typeof KINDS)[number];

export function isDuplicateKind(v: string | null): v is DuplicateKind {
  return v !== null && (KINDS as readonly string[]).includes(v);
}

export const KIND_INFO: Record<DuplicateKind, { label: string; help: string }> = {
  exact: { label: 'Exact', help: 'The same content at several paths' },
  near: { label: 'Near', help: 'The same picture in another encoding or size (close perceptual hash)' },
  visual: { label: 'Visual', help: 'Groups found by Immich (similar pictures)' },
};

/** The sort orders the clusters endpoint documents. */
export const ORDERS = [
  { key: 'reclaimable', label: 'Recoverable space' },
  { key: 'members', label: 'Number of members' },
] as const;
export type DuplicateOrder = (typeof ORDERS)[number]['key'];

export function isDuplicateOrder(v: string | null): v is DuplicateOrder {
  return v !== null && ORDERS.some((o) => o.key === v);
}

/** The components of the likely-original score, with the weights of spec 08 §5 (they sum to 1). */
export const SCORE_PARTS = [
  { key: 'resolution', label: 'Resolution', weight: 0.5, help: 'Pixels, relative to the largest in the cluster' },
  { key: 'size', label: 'Size', weight: 0.2, help: 'Bytes, relative to the largest of the same type' },
  { key: 'exif', label: 'EXIF', weight: 0.2, help: 'Metadata fields, relative to the richest' },
  { key: 'age', label: 'Age', weight: 0.1, help: 'The oldest path scores 1, the newest 0' },
] as const;

export interface ScorePart {
  key: string;
  label: string;
  help: string;
  weight: number;
  /** The component in [0, 1], or null when the member has none (exact clusters have no score). */
  value: number | null;
  /** What it adds to the score: weight × value. */
  points: number | null;
}

/** The breakdown of a member's score, from its stored components. */
export function scoreParts(details: Record<string, unknown> | undefined): ScorePart[] {
  return SCORE_PARTS.map((p) => {
    const v = details?.[p.key];
    const value = typeof v === 'number' && Number.isFinite(v) ? v : null;
    return { key: p.key, label: p.label, help: p.help, weight: p.weight, value, points: value === null ? null : value * p.weight };
  });
}

/** How many EXIF fields the member carries, when the build recorded it (near and visual clusters). */
export function exifCount(m: Pick<DuplicateMember, 'details'>): number | null {
  const n = m.details?.['exif_fields'];
  return typeof n === 'number' && Number.isFinite(n) ? n : null;
}

/** "4032 × 3024 (12.2 MP)"; "–" when the dimensions are not known. */
export function resolutionLabel(width: number | null | undefined, height: number | null | undefined): string {
  if (!width || !height) return '–';
  const mp = (width * height) / 1e6;
  return `${width} × ${height} (${mp >= 10 ? mp.toFixed(0) : mp.toFixed(1)} MP)`;
}

export function pathLabel(p: { source: string; folder: string; filename: string }): string {
  return `${p.source}:/${p.folder ? `${p.folder}/` : ''}${p.filename}`;
}

export function shortHash(blake3: string): string {
  return blake3.slice(0, 12);
}

/** The distance of a near member to the original, when recorded. */
export function distanceToOriginal(m: Pick<DuplicateMember, 'details'>): number | null {
  const d = m.details?.['distance_to_original'];
  return typeof d === 'number' ? d : null;
}

/** "5 members" for the cluster list; exact clusters count paths, the others images. */
export function memberNoun(kind: DuplicateClusterRow['kind'], n: number): string {
  const one = kind === 'exact' ? 'path' : 'image';
  return `${n} ${n === 1 ? one : `${one}s`}`;
}
