"""Project a Codex rollout onto Pastila's Claude JSONL message format."""

import json
import uuid


def visible_text(item):
    # Codex also records injected context as user messages.
    context = ('<environment_context>', '<turn_aborted>', '<permissions instructions>',
               '# AGENTS.md instructions', '<skill>', '<subagent_notification>')
    return '\n'.join(part['text'] for part in item['content']
                     if part.get('type') in ('input_text', 'output_text')
                     and not (item['role'] == 'user' and part['text'].lstrip().startswith(context)))


def token_counts(usage):
    # Codex includes cache hits and writes in input, and reasoning in output.
    read = usage.get('cached_input_tokens', 0)
    write = usage.get('cache_write_input_tokens', 0)
    uncached = usage['input_tokens'] - read - write
    return dict(input_tokens=uncached, output_tokens=usage['output_tokens'],
                cache_read_input_tokens=read, cache_creation_input_tokens=write)


def convert(rows):
    records = []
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
        elif kind == 'turn_context':
            model = p.get('model')
        elif kind == 'response_item' and p.get('type') == 'message':
            if p['role'] not in ('user', 'assistant'):
                continue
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
            msg = records[-1]['message'] if records else None
            if not msg or msg['role'] != 'assistant' or 'usage' in msg:
                msg = append('assistant', row['timestamp'])
            if p.get('model'):
                msg['model'] = p['model']
            msg['usage'] = token_counts(usage)

    if not any(r['message']['content'] for r in records):
        raise ValueError('No visible Codex messages to share')
    return ''.join(json.dumps(r, ensure_ascii=False) + '\n' for r in records).encode()
