import { describe, expect, it } from 'vitest';
import { exportFileName } from './export';

describe('export file name', () => {
  it('names the subtree and is safe on a file system', () => {
    expect(exportFileName('home', '')).toBe('cafi-home.md');
    expect(exportFileName('home', 'Documents/Factures EDF')).toBe('cafi-home-Documents_Factures_EDF.md');
    expect(exportFileName('nas', 'a"b\\c:d')).toBe('cafi-nas-a_b_c_d.md');
    expect(exportFileName('home', 'Impôts/2021')).toBe('cafi-home-Impôts_2021.md');
  });
});
