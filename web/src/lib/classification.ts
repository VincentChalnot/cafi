import type { Classification } from './api';

/** The kinds a folder can be classified as, with what the UI says about them. */
export const KINDS = ['project', 'thematic_block', 'mixed', 'unknown'] as const;
export type Kind = (typeof KINDS)[number];

export const KIND_LABEL: Record<string, string> = {
  project: 'project',
  thematic_block: 'thematic block',
  mixed: 'mixed',
  unknown: 'unusable answer',
};

export const KIND_HELP: Record<string, string> = {
  project: 'One unit of work, kept together',
  thematic_block: 'Everything below belongs to one theme',
  mixed: 'Several themes, or a container',
  unknown: 'The model gave no usable answer: to review',
};

/** The review lists the API offers, in the order of the screen. */
export const REVIEW_FILTERS = [
  { key: 'unclassified', label: 'Unclassified', help: 'Worth a verdict, none yet' },
  { key: 'low_confidence', label: 'Low confidence', help: 'The model or the markers were unsure' },
  { key: 'disagreement', label: 'Score vs model', help: 'The coherence score and the model disagree' },
  { key: 'needs_review', label: 'To review', help: 'Marked to review (unusable answer, weak markers, contradicts markers)' },
  { key: 'candidates', label: 'Block candidates', help: 'The score says one theme, the verdict says otherwise' },
  { key: 'all', label: 'All', help: 'Every folder worth a verdict' },
] as const;
export type ReviewFilter = (typeof REVIEW_FILTERS)[number]['key'];

export function isReviewFilter(v: string | null): v is ReviewFilter {
  return v !== null && REVIEW_FILTERS.some((f) => f.key === v);
}

/** Below this the verdict is shown as doubtful in the tree. */
export const LOW_CONFIDENCE = 0.6;

export type Level = 'none' | 'low' | 'medium' | 'high' | 'human';

/** A human decision is certain; otherwise the model's number, in three bands. */
export function confidenceLevel(c: Classification | null | undefined): Level {
  if (!c) return 'none';
  if (c.source === 'human') return 'human';
  if (c.confidence < LOW_CONFIDENCE) return 'low';
  return c.confidence < 0.85 ? 'medium' : 'high';
}

/** CSS classes of a tree row marker: colour by kind, strength by confidence. */
export function markerClass(c: Classification | null | undefined): string {
  if (!c) return 'cls none';
  return `cls ${c.kind} ${confidenceLevel(c)}${c.needs_review ? ' flagged' : ''}${c.disagreement && c.source !== 'human' ? ' disagrees' : ''}`;
}

/** The sentence under the marker: what it says and why it may be doubtful. */
export function markerTitle(c: Classification | null | undefined): string {
  if (!c) return 'Not classified';
  const parts = [`${KIND_LABEL[c.kind] ?? c.kind}${c.theme ? ` · ${c.theme}` : ''}`, `${Math.round(c.confidence * 100)} % (${c.source})`];
  if (c.needs_review) parts.push(c.review_reason === 'content_changed' ? 'the content changed a lot since you decided' : 'to review');
  if (c.source !== 'human') {
    if (c.disagreement === 'candidate_vs_llm') parts.push('the score says one theme, the model says otherwise');
    if (c.disagreement === 'low_vs_block') parts.push('the model says one theme, the score is low');
  }
  return parts.join(' — ');
}

export function percent(x: number | null | undefined): string {
  return x === null || x === undefined ? '–' : `${Math.round(x * 100)} %`;
}

/** done/total as 0..1 (0 when there is nothing to do). */
export function share(done: number, total: number): number {
  return total > 0 ? Math.min(1, done / total) : 0;
}

/** Folds a label the way the server does, to compare what the user types with what exists. */
export function normalizeLabel(s: string): string {
  return s
    .toLowerCase()
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .replace(/[\s_]+/g, ' ')
    .trim();
}
