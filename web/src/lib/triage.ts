import type { components } from '../api/schema';
/** The keyboard map of the triage queue (docs/specs/10-triage-workflows.md §A.3): what a key does, as data. */

export type TriageAction =
  | { type: 'next' }
  | { type: 'previous' }
  | { type: 'accept' }
  | { type: 'correct' }
  | { type: 'kind'; kind: 'project' | 'thematic_block' | 'mixed' }
  | { type: 'alternative'; index: number }
  | { type: 'skip' }
  | { type: 'undo' }
  | { type: 'similar' }
  | { type: 'help' };

export interface KeyEvent {
  key: string;
  ctrlKey?: boolean;
  metaKey?: boolean;
  altKey?: boolean;
  /** The target is a text field: typing there is not a command. */
  typing?: boolean;
}

/** One line per key, for the help overlay. */
export const KEY_HELP: ReadonlyArray<readonly [string, string]> = [
  ['j / k', 'next / previous card (does not decide)'],
  ['a', 'accept the suggested verdict'],
  ['c', 'correct: type a theme'],
  ['1 … 9', 'pick the n-th suggested alternative'],
  ['p / b / m', 'set the kind: project / thematic block / mixed'],
  ['A', 'apply this verdict to the similar siblings'],
  ['s', 'skip: the card goes behind the others'],
  ['z', 'undo the last batch'],
  ['?', 'this help'],
];

/** keyAction maps a key press to an action, or null when the key is not ours. */
export function keyAction(e: KeyEvent): TriageAction | null {
  if (e.typing || e.metaKey || e.altKey) return null;
  if (e.ctrlKey) return e.key === 'z' ? { type: 'undo' } : null;
  switch (e.key) {
    case 'j':
      return { type: 'next' };
    case 'k':
      return { type: 'previous' };
    case 'a':
      return { type: 'accept' };
    case 'A':
      return { type: 'similar' };
    case 'c':
      return { type: 'correct' };
    case 'p':
      return { type: 'kind', kind: 'project' };
    case 'b':
      return { type: 'kind', kind: 'thematic_block' };
    case 'm':
      return { type: 'kind', kind: 'mixed' };
    case 's':
      return { type: 'skip' };
    case 'z':
      return { type: 'undo' };
    case '?':
      return { type: 'help' };
  }
  if (/^[1-9]$/.test(e.key)) return { type: 'alternative', index: Number(e.key) - 1 };
  return null;
}

type Decisions = components['schemas']['TriageDecisions'];

/** Use the detailed card, never the older queue summary, as the basis for acceptance. */
export function decisionBody(
  card: { folder_id: number; verdict: { decision_id: number } | null; alternatives: ReadonlyArray<{ theme: string }> },
  a: TriageAction,
  theme = '',
  similar: number[] = [],
): Decisions | null {
  const { folder_id: folderId, alternatives, verdict } = card;
  let action: Decisions['actions'][number] | null = null;
  // A correction keeps what it omits from the verdict shown, so it names that verdict too.
  const shown = verdict ? { expected_decision_id: verdict.decision_id } : {};
  switch (a.type) {
    case 'accept':
      if (!verdict) return null;
      action = { folder_id: folderId, action: 'accept', expected_decision_id: verdict.decision_id };
      break;
    case 'kind':
      action = { folder_id: folderId, action: 'correct', kind: a.kind, ...shown };
      break;
    case 'correct':
      if (theme.trim()) action = { folder_id: folderId, action: 'correct', theme: theme.trim(), ...shown };
      break;
    case 'alternative': {
      const alt = alternatives[a.index];
      if (alt) action = { folder_id: folderId, action: 'correct', theme: alt.theme, ...shown };
      break;
    }
  }
  if (!action) return null;
  return similar.length > 0 ? { actions: [action], apply_to_similar_of: folderId, apply_to: similar } : { actions: [action] };
}
