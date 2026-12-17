import { describe, expect, it } from 'vitest';
import { KEY_HELP, decisionBody, keyAction } from './triage';

describe('the triage keyboard map', () => {
  it('maps the keys of the spec', () => {
    const t = (key: string) => keyAction({ key });
    expect(t('j')).toEqual({ type: 'next' });
    expect(t('k')).toEqual({ type: 'previous' });
    expect(t('a')).toEqual({ type: 'accept' });
    expect(t('A')).toEqual({ type: 'similar' });
    expect(t('c')).toEqual({ type: 'correct' });
    expect(t('p')).toEqual({ type: 'kind', kind: 'project' });
    expect(t('b')).toEqual({ type: 'kind', kind: 'thematic_block' });
    expect(t('m')).toEqual({ type: 'kind', kind: 'mixed' });
    expect(t('s')).toEqual({ type: 'skip' });
    expect(t('z')).toEqual({ type: 'undo' });
    expect(t('?')).toEqual({ type: 'help' });
    expect(t('3')).toEqual({ type: 'alternative', index: 2 });
    expect(t('0')).toBeNull();
    expect(t('x')).toBeNull();
  });

  it('leaves text fields and browser shortcuts alone', () => {
    expect(keyAction({ key: 'a', typing: true })).toBeNull();
    expect(keyAction({ key: 'a', metaKey: true })).toBeNull();
    expect(keyAction({ key: 'a', altKey: true })).toBeNull();
    expect(keyAction({ key: 'z', ctrlKey: true })).toEqual({ type: 'undo' });
    expect(keyAction({ key: 'a', ctrlKey: true })).toBeNull();
  });

  it('documents every key it handles', () => {
    const doc = KEY_HELP.map(([k]) => k).join(' ');
    for (const k of ['j', 'k', 'a', 'c', 'p', 'b', 'm', 'A', 's', 'z', '?', '1']) expect(doc).toContain(k);
  });

  it('turns a key on a card into the decision it sends', () => {
    const card = { folder_id: 7, verdict: { decision_id: 32 }, alternatives: [{ theme: 'Vacances' }, { theme: 'Voyages' }] };
    const accepted = { folder_id: 7, action: 'accept', expected_decision_id: 32 };
    expect(decisionBody(card, { type: 'accept' })).toEqual({ actions: [accepted] });
    expect(decisionBody({ ...card, verdict: null }, { type: 'accept' })).toBeNull();
    expect(decisionBody(card, { type: 'kind', kind: 'mixed' })).toEqual({ actions: [{ folder_id: 7, action: 'correct', kind: 'mixed', expected_decision_id: 32 }] });
    expect(decisionBody(card, { type: 'alternative', index: 1 })).toEqual({ actions: [{ folder_id: 7, action: 'correct', theme: 'Voyages', expected_decision_id: 32 }] });
    expect(decisionBody(card, { type: 'alternative', index: 5 })).toBeNull();
    expect(decisionBody(card, { type: 'correct' }, '  ')).toBeNull();
    expect(decisionBody(card, { type: 'correct' }, ' Impôts ')).toEqual({ actions: [{ folder_id: 7, action: 'correct', theme: 'Impôts', expected_decision_id: 32 }] });
    expect(decisionBody(card, { type: 'accept' }, '', [8, 9])).toEqual({ actions: [accepted], apply_to_similar_of: 7, apply_to: [8, 9] });
    expect(decisionBody(card, { type: 'skip' })).toBeNull();
  });
});
