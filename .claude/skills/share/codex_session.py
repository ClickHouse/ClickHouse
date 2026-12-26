"""Project a Codex rollout onto Pastila's Claude JSONL message format."""

import json
import os
import re
import uuid
from pathlib import Path


def codex_home():
    return Path(os.environ.get('CODEX_HOME') or Path.home() / '.codex')


def inherited_rollout(path, rollout_id):
    # history_base.thread_id identifies an immutable file, even if its
    # owner has since reverted the thread and selected a different file.
    rollout_id = str(uuid.UUID(rollout_id))
    pattern = f'rollout-*{rollout_id}.jsonl'
    roots = [codex_home() / name for name in ('sessions', 'archived_sessions')]
    if any(path.resolve().is_relative_to(root.resolve()) for root in roots):
        candidates = [p for root in roots for p in root.rglob(pattern)]
    else:
        # An explicitly supplied copy can only reference sibling files.
        candidates = list(path.parent.glob(pattern))
    matches = []
    for candidate in candidates:
        ids = re.fullmatch(r'rollout-.*-([0-9a-f-]{36})(?:_([0-9a-f-]{36}))?\.jsonl', candidate.name)
        if ids and (ids[2] or ids[1]) == rollout_id and not candidate.is_symlink():
            matches.append((candidate, ids[1]))
    if len(matches) != 1:
        raise ValueError(f'Missing or ambiguous inherited Codex rollout {rollout_id}')
    return matches[0]


def rollout_rows(path, stream, first, end=None, visible_from=0):
    """Read inherited prefixes oldest first. Ordinals span files, byte offsets do not."""
    meta = first['payload']
    base = meta.get('history_base')
    if base is not None and not (
        isinstance(base, dict) and isinstance(base.get('thread_id'), str)
        and all(isinstance(base.get(k), int) and base[k] > 0 for k in ('end_ordinal_exclusive', 'end_byte_offset'))
    ):
        raise ValueError('Invalid Codex history reference')
    start = base['end_ordinal_exclusive'] if base else 0
    # A strictly decreasing cutoff also rules out cyclic references.
    if (base or end) and first.get('ordinal', start) != start:
        raise ValueError('Invalid Codex history ordinals')
    if end and start >= end['end_ordinal_exclusive']:
        raise ValueError('Invalid Codex history ordinals')

    # Attached threads and subagents can inherit private context that isn't
    # part of the child's visible conversation.
    visible_from = max(visible_from, meta.get('subagent_history_start_ordinal') or 0)
    if meta.get('attached_thread'):
        visible_from = max(visible_from, meta.get('forked_from_ordinal_exclusive', start))
    if base and visible_from < start:
        parent, owner = inherited_rollout(path, base['thread_id'])
        with parent.open('rb') as source:
            header = json.loads(source.readline())
            if (header.get('type') != 'session_meta' or header['payload'].get('id') != owner
                    or header['payload'].get('history_mode') != 'paginated'):
                raise ValueError('Inherited Codex rollout has the wrong session metadata')
            yield from rollout_rows(parent, source, header, base, visible_from)

    # Each file starts with a session_meta record at ordinal `start`.
    ordinal = start + 1
    while not end or ordinal < end['end_ordinal_exclusive']:
        remaining = end['end_byte_offset'] - stream.tell() if end else -1
        if end and remaining <= 0:
            break
        line = stream.readline(remaining)
        if not line:
            break
        if end and not line.endswith(b'\n'):
            raise ValueError('Codex history cutoff splits a record')
        if not line.strip():
            continue
        row = json.loads(line)
        if end and row.get('ordinal', ordinal) != ordinal:
            raise ValueError('Invalid Codex history ordinals')
        if ordinal >= visible_from:
            yield row
        ordinal += 1
    if end and (stream.tell() != end['end_byte_offset'] or ordinal != end['end_ordinal_exclusive']):
        raise ValueError('Incomplete or inconsistent inherited Codex history')


def is_context(part):
    # Codex records injected context as user messages. These do not start turns.
    prefixes = ('<environment_context>', '<turn_aborted>', '<permissions instructions>',
                '# AGENTS.md instructions', '<skill>', '<subagent_notification>',
                '<user_shell_command>', '<hook_prompt ', '<codex_internal_context',
                '<goal_context>', '<agent_message_board_notification>', '<recommended_plugins>',
                'Another language model started to solve this problem and produced a summary of its thinking process.')
    if part.get('type') not in ('input_text', 'output_text'):
        return False
    text = part['text'].strip()
    return text.startswith(prefixes) or is_legacy_warning(text)


def is_legacy_warning(text):
    # Older rollouts stored these harness warnings as user messages.
    return (text.startswith('Warning: The maximum number of unified exec processes you can keep open is')
            or (text.startswith('Warning: apply_patch was requested via ')
                and text.endswith('Use the apply_patch tool instead of exec_command.'))
            or text.startswith('Warning: Your account was flagged for potentially high-risk cyber activity'))


def visible_text(item):
    return '\n'.join(part['text'] for part in item['content']
                     if part.get('type') in ('input_text', 'output_text')
                     and not (item['role'] == 'user' and is_context(part)))


def token_counts(usage):
    # Codex includes cache hits and writes in input, and reasoning in output.
    read = usage.get('cached_input_tokens', 0)
    write = usage.get('cache_write_input_tokens', 0)
    uncached = usage['input_tokens'] - read - write
    return dict(input_tokens=uncached, output_tokens=usage['output_tokens'],
                cache_read_input_tokens=read, cache_creation_input_tokens=write)


def convert(rows):
    records = []
    turn_starts = []
    model = None
    previous_legacy_total = None
    seen_responses = set()
    has_request_records = False

    def append(role, timestamp, text=None):
        message = dict(role=role, content=[dict(type='text', text=text)] if text else [])
        if role == 'assistant' and model:
            message['model'] = model
        records.append(dict(type=role, timestamp=timestamp, message=message,
                            uuid=str(uuid.uuid4()), parentUuid=records[-1]['uuid'] if records else None))
        return message

    for row in rows:
        kind = row['type']
        p = row.get('payload') or {}
        if kind == 'event_msg' and p.get('type') == 'task_started':
            has_request_records = False
        elif kind == 'event_msg' and p.get('type') == 'thread_rolled_back':
            # Legacy rollouts keep discarded turns in the same file. Truncate
            # their messages and usage together before appending replacements.
            count = p.get('num_turns')
            if type(count) is not int or count < 0:
                raise ValueError('Invalid Codex rollback count')
            if count and turn_starts:
                first = max(0, len(turn_starts) - count)
                del records[turn_starts[first]:]
                del turn_starts[first:]
                has_request_records = False
        elif kind == 'turn_context':
            model = p.get('model')
        elif kind == 'response_item' and p.get('type') == 'agent_message':
            turn_starts.append(len(records))
        elif kind == 'response_item' and p.get('type') == 'message':
            if p['role'] not in ('user', 'assistant'):
                continue
            # An image-only prompt still starts a turn even though it has no exported text.
            if (p['role'] == 'user' and not any(is_context(part) for part in p['content'])
                    and not (row.get('metadata') or {}).get('realtime_session_end_input')):
                turn_starts.append(len(records))
            if p.get('phase') not in (None, 'commentary', 'partial_answer', 'final_answer'):
                continue
            text = visible_text(p)
            if text.strip():
                append(p['role'], row['timestamp'], text)
        elif kind == 'token_usage_record' or (kind == 'event_msg' and p.get('type') == 'token_count'):
            # Recent rollouts emit both records for the same response. Older
            # ones only have token_count, sometimes repeated on rate updates.
            if kind == 'token_usage_record':
                has_request_records = True
                response = p.get('response_id')
                if response and response in seen_responses:
                    continue
                seen_responses.add(response)
                usage = p['usage']
            else:
                info = p.get('info') or {}
                usage = info.get('last_token_usage')
                total = info.get('total_token_usage')
                if not usage or (total and total == previous_legacy_total):
                    continue
                # On resume, thread_token_usage can start at zero while the legacy
                # total carries over. Track the latter even for requests already
                # exported, as the next turn can repeat it on a rate update.
                previous_legacy_total = total
                if has_request_records:
                    continue
            # Keep one usage block per request for long-context pricing. Empty
            # content accounts for tool-only calls without exposing their data.
            turn_start = turn_starts[-1] if turn_starts else 0
            msg = records[-1]['message'] if len(records) > turn_start else None
            if not msg or msg['role'] != 'assistant' or 'usage' in msg:
                msg = append('assistant', row['timestamp'])
            if p.get('model'):
                msg['model'] = p['model']
            msg['usage'] = token_counts(usage)

    if not any(r['message']['content'] for r in records):
        raise ValueError('No visible Codex messages to share')
    return ''.join(json.dumps(r, ensure_ascii=False) + '\n' for r in records).encode()
