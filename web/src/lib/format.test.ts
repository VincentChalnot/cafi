import { describe, expect, it } from 'vitest';
import { formatCount, formatDate, formatSize, plural } from './format';
import { normalizeBaseUrl } from './config';

describe('format', () => {
  it('sizes use decimal units', () => {
    expect(formatSize(0)).toBe('0 B');
    expect(formatSize(999)).toBe('999 B');
    expect(formatSize(1536)).toBe('1.5 kB');
    expect(formatSize(284719)).toBe('285 kB');
    expect(formatSize(2_500_000_000)).toBe('2.5 GB');
    expect(formatSize(-1)).toBe('–');
  });
  it('counts and dates', () => {
    expect(formatCount(1234567)).toBe('1,234,567');
    expect(formatDate('2024-03-11T14:22:31Z')).toBe('2024-03-11');
    expect(formatDate(null)).toBe('–');
    expect(plural(1, 'file')).toBe('1 file');
    expect(plural(2200, 'file')).toBe('2,200 files');
  });
});

describe('config', () => {
  it('accepts the base URL with or without the /api/v1 suffix', () => {
    expect(normalizeBaseUrl('https://cafi.example.com/api/v1')).toBe('https://cafi.example.com');
    expect(normalizeBaseUrl('https://cafi.example.com/')).toBe('https://cafi.example.com');
    expect(normalizeBaseUrl('/api/v1')).toBe('');
    expect(normalizeBaseUrl('')).toBe('');
    expect(normalizeBaseUrl(42)).toBe('');
  });
});
