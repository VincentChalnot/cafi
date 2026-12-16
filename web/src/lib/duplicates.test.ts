import { describe, expect, it } from 'vitest';
import { SCORE_PARTS, exifCount, isDuplicateKind, isDuplicateOrder, memberNoun, pathLabel, resolutionLabel, scoreParts } from './duplicates';

describe('duplicates view helpers', () => {
  it('the score weights are the ones of the spec and sum to 1', () => {
    expect(SCORE_PARTS.map((p) => [p.key, p.weight])).toEqual([['resolution', 0.5], ['size', 0.2], ['exif', 0.2], ['age', 0.1]]);
    expect(SCORE_PARTS.reduce((a, p) => a + p.weight, 0)).toBeCloseTo(1);
  });

  it('breaks a score down into weighted points, and tolerates missing components', () => {
    const parts = scoreParts({ resolution: 1, size: 0.5, exif: 0, age: 'x' });
    expect(parts.map((p) => p.value)).toEqual([1, 0.5, 0, null]);
    expect(parts.map((p) => p.points)).toEqual([0.5, 0.1, 0, null]);
    expect(scoreParts(undefined).every((p) => p.value === null && p.points === null)).toBe(true);
  });

  it('reads the EXIF count only when the build recorded one', () => {
    expect(exifCount({ details: { exif_fields: 12 } })).toBe(12);
    expect(exifCount({ details: { exif_fields: 0 } })).toBe(0);
    expect(exifCount({ details: { mtime: 5 } })).toBeNull();
  });

  it('formats resolution and paths', () => {
    expect(resolutionLabel(4032, 3024)).toBe('4032 × 3024 (12 MP)');
    expect(resolutionLabel(640, 480)).toBe('640 × 480 (0.3 MP)');
    expect(resolutionLabel(null, 480)).toBe('–');
    expect(pathLabel({ source: 'home', folder: 'Photos/2023', filename: 'a.jpg' })).toBe('home:/Photos/2023/a.jpg');
    expect(pathLabel({ source: 'home', folder: '', filename: 'a.jpg' })).toBe('home:/a.jpg');
  });

  it('knows the documented kinds and orders only', () => {
    expect(isDuplicateKind('near')).toBe(true);
    expect(isDuplicateKind('exactish')).toBe(false);
    expect(isDuplicateKind(null)).toBe(false);
    expect(isDuplicateOrder('members')).toBe(true);
    expect(isDuplicateOrder('-size')).toBe(false);
  });

  it('counts paths for exact clusters and images for the others', () => {
    expect(memberNoun('exact', 1)).toBe('1 path');
    expect(memberNoun('exact', 3)).toBe('3 paths');
    expect(memberNoun('near', 2)).toBe('2 images');
  });
});
