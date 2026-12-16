import { describe, expect, it } from 'vitest';
import type { Classification } from './api';
import { confidenceLevel, isReviewFilter, markerClass, markerTitle, normalizeLabel, percent, share } from './classification';

const base: Classification = {
  kind: 'thematic_block', theme: 'Factures', confidence: 0.9, source: 'llm', needs_review: false, review_reason: null,
  decided_at: '2024-01-01T00:00:00Z', score: null, candidate: false, disagreement: null,
};

describe('the tree marker', () => {
  it('colours by kind and shades by confidence', () => {
    expect(markerClass(null)).toBe('cls none');
    expect(markerClass(base)).toBe('cls thematic_block high');
    expect(markerClass({ ...base, confidence: 0.7 })).toBe('cls thematic_block medium');
    expect(markerClass({ ...base, kind: 'mixed', confidence: 0.3 })).toBe('cls mixed low');
    expect(confidenceLevel({ ...base, confidence: 0.6 })).toBe('medium');
    expect(confidenceLevel({ ...base, confidence: 0.59 })).toBe('low');
  });

  it('a human decision is certain whatever the number says; it is flagged only when its folder changed a lot', () => {
    const h = { ...base, source: 'human' as const, confidence: 1, disagreement: 'low_vs_block' as const };
    expect(confidenceLevel(h)).toBe('human');
    expect(markerClass(h)).toBe('cls thematic_block human');
    const changed = { ...h, needs_review: true, review_reason: 'content_changed' as const };
    expect(markerClass(changed)).toBe('cls thematic_block human flagged');
    expect(markerTitle(changed)).toContain('the content changed a lot since you decided');
  });

  it('flags what needs a look', () => {
    expect(markerClass({ ...base, needs_review: true })).toContain('flagged');
    expect(markerClass({ ...base, disagreement: 'candidate_vs_llm' })).toContain('disagrees');
    const t = markerTitle({ ...base, kind: 'mixed', theme: '', confidence: 0.55, disagreement: 'candidate_vs_llm', needs_review: true });
    expect(t).toContain('mixed');
    expect(t).toContain('55 % (llm)');
    expect(t).toContain('to review');
    expect(t).toContain('score says one theme');
    expect(markerTitle(null)).toBe('Not classified');
  });
});

describe('small helpers', () => {
  it('knows the review filters the API documents', () => {
    expect(isReviewFilter('low_confidence')).toBe(true);
    expect(isReviewFilter('disagreement')).toBe(true);
    expect(isReviewFilter('colour')).toBe(false);
    expect(isReviewFilter(null)).toBe(false);
  });

  it('formats progress', () => {
    expect(percent(0.456)).toBe('46 %');
    expect(percent(null)).toBe('–');
    expect(share(5, 20)).toBe(0.25);
    expect(share(30, 20)).toBe(1);
    expect(share(0, 0)).toBe(0);
  });

  it('folds labels like the server', () => {
    expect(normalizeLabel('  Montage  Vidéo_')).toBe('montage video');
  });
});
