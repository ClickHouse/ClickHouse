"""Exercise session selection and conversion without uploading a transcript."""

import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from share import resolve_session, transcript


THREAD = '11111111-1111-4111-8111-111111111111'
REVERT = '22222222-2222-4222-8222-222222222222'
FORK = '33333333-3333-4333-8333-333333333333'


def write_rollout(directory, thread, text, tokens, *, rollout=None, base=None, **metadata):
    directory.mkdir(parents=True, exist_ok=True)
    suffix = thread + ('_' + rollout if rollout else '')
    path = directory / f'rollout-2026-12-22T18-00-00-{suffix}.jsonl'
    rows = [
        ('session_meta', dict(id=thread, history_mode='paginated', history_base=base, **metadata)),
        ('response_item', dict(type='message', role='user', content=[dict(type='input_text', text=text)])),
        ('response_item', dict(type='message', role='assistant', phase='partial_answer',
                               content=[dict(type='output_text', text=text + '!')])),
        ('token_usage_record', dict(response_id=thread + text, usage=dict(input_tokens=tokens, output_tokens=1))),
    ]
    start = base['end_ordinal_exclusive'] if base else 0
    with path.open('wb') as stream:
        for ordinal, (kind, payload) in enumerate(rows, start):
            row = dict(timestamp='2026-12-22T18:00:00Z', ordinal=ordinal, type=kind, payload=payload)
            stream.write((json.dumps(row, ensure_ascii=False) + '\n').encode())
    return path, dict(thread_id=rollout or thread, end_ordinal_exclusive=start + len(rows),
                      end_byte_offset=path.stat().st_size)


def messages(path):
    return [(row['message']['content'][0]['text'], row['message'].get('usage', {}).get('input_tokens'))
            for row in map(json.loads, transcript(path).splitlines())]


class TestCodexSession(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.sessions = self.home / 'sessions'
        env = patch.dict(os.environ, CODEX_HOME=str(self.home), CODEX_SQLITE_HOME=str(self.home),
                         CODEX_THREAD_ID=THREAD, CLAUDE_CODE_SESSION_ID='')
        env.start()
        self.addCleanup(env.stop)

    def test_reverted_thread(self):
        write_rollout(self.sessions, THREAD, 'discarded', 10)
        selected, _ = write_rollout(self.sessions, THREAD, 'current', 20, rollout=REVERT)
        for arg in (None, THREAD):
            with self.assertRaises(SystemExit):
                resolve_session(arg)

        db = sqlite3.connect(self.home / 'state_5.sqlite')
        self.addCleanup(db.close)
        db.execute('CREATE TABLE threads (id TEXT, rollout_path TEXT)')
        db.execute('INSERT INTO threads VALUES (?, ?)', (THREAD, str(selected)))
        db.commit()
        for arg in (None, THREAD):
            self.assertEqual(messages(resolve_session(arg)), [('current', None), ('current!', 20)])
        selected.unlink()
        with self.assertRaises(SystemExit):
            resolve_session(THREAD)

    def test_legacy_rollback(self):
        def message(role, text):
            part = dict(type='input_text' if role == 'user' else 'output_text', text=text)
            return 'response_item', dict(type='message', role=role, content=[part])

        def usage(tokens):
            return 'event_msg', dict(type='token_count', info=dict(
                last_token_usage=dict(input_tokens=tokens, output_tokens=1)))

        rows = [
            ('session_meta', dict(id=THREAD, history_mode='legacy')),
            message('user', 'Keep'), message('assistant', 'Kept answer'), usage(10),
            message('user', 'Discard'), message('assistant', 'Discarded answer'), usage(20),
            message('user', '<turn_aborted>Interrupted</turn_aborted>'),
            message('user', 'Warning: apply_patch was requested via exec_command. '
                            'Use the apply_patch tool instead of exec_command.'),
            ('event_msg', dict(type='thread_rolled_back', num_turns=1)),
            message('user', 'Replacement'), message('assistant', 'New answer'), usage(30),
        ]
        self.sessions.mkdir()
        path = self.sessions / f'rollout-2026-12-22T18-00-00-{THREAD}.jsonl'
        with path.open('w') as stream:
            for kind, payload in rows:
                row = dict(timestamp='2026-12-22T18:00:00Z', type=kind, payload=payload)
                stream.write(json.dumps(row) + '\n')
        self.assertEqual(messages(resolve_session(THREAD)), [
            ('Keep', None), ('Kept answer', 10), ('Replacement', None), ('New answer', 30)])

    def test_fork_of_reverted_thread(self):
        original, base = write_rollout(self.sessions / '01', THREAD, 'café', 10)
        reverted, fork_base = write_rollout(self.sessions / '02', THREAD, 'new', 20, rollout=REVERT, base=base)
        child, _ = write_rollout(self.sessions / '03', FORK, 'fork', 30, base=fork_base)
        for path in (original, reverted):
            with path.open('ab') as stream:
                stream.write(b'unreadable data after the cutoff\n')
        self.assertEqual(messages(child), [('café', None), ('café!', 10), ('new', None), ('new!', 20),
                                           ('fork', None), ('fork!', 30)])

    def test_private_parent_context(self):
        _, base = write_rollout(self.home, THREAD, 'hidden', 10)
        for metadata in (dict(attached_thread=True, forked_from_id=THREAD),
                         dict(subagent_history_start_ordinal=base['end_ordinal_exclusive'] + 1)):
            child, _ = write_rollout(self.home, FORK, 'visible', 20, base=base, **metadata)
            self.assertEqual(messages(child), [('visible', None), ('visible!', 20)])

    def test_incomplete_prefix(self):
        parent, base = write_rollout(self.home, THREAD, 'parent', 10)
        child, _ = write_rollout(self.home, FORK, 'fork', 20, base=base)
        self.assertEqual(messages(child), [('parent', None), ('parent!', 10), ('fork', None), ('fork!', 20)])
        for field in ('end_ordinal_exclusive', 'end_byte_offset'):
            child, _ = write_rollout(self.home, FORK, 'fork', 20, base={**base, field: base[field] - 1})
            with self.assertRaises(ValueError):
                transcript(child)
        parent.unlink()
        child, _ = write_rollout(self.home, FORK, 'fork', 20, base=base)
        with self.assertRaises(ValueError):
            transcript(child)


if __name__ == '__main__':
    unittest.main()
