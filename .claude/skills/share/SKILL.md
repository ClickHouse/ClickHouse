---
name: share
description: Share a Codex or Claude Code session to pastila.nl and return a viewer link. Shares the current session by default, or a session specified as a transcript path, a session id, or a project. Use when the user asks to share, publish, or get a link to this conversation or to a session/transcript.
argument-hint: "[session: path | session-id | project]"
disable-model-invocation: false
allowed-tools: Bash
---

# Share a Codex or Claude session

Upload a Codex or Claude Code session transcript to pastila.nl (encrypted) and return a
`.claude.jsonl` link that renders it like the viewer at
https://github.com/ClickHouse/alexeyprompts

## Steps

1. Run the bundled helper. It lives in the same directory as this SKILL.md — use
   its absolute path (here this is `.claude/skills/share/share.py`):

   ```sh
   python3 <skill-dir>/share.py [session]
   ```

   - **No argument** → shares the **current** session (identified strictly by
     `$CODEX_THREAD_ID` or `$CLAUDE_CODE_SESSION_ID`). If both or neither are set, or the transcript
     cannot be found, the script errors out and asks for an explicit argument
     rather than guessing — it never falls back to "the newest transcript", so
     it cannot publish an unrelated session by mistake.
   - **`[session]`** → shares another session, given as one of:
     - a path to a `.jsonl` transcript,
     - a Codex thread ID or Claude session ID (UUID), or
     - a project path or its `~/.claude/projects` directory name (shares the
       newest session in it).

2. Report the URL the script prints to the user.

The script delegates the upload to `pastila.py` (encryption + INSERT), so that
logic is not duplicated; it then inserts the `.claude.jsonl` extension before the
`#` key anchor to produce the viewer link.

## Notes

- The link contains the decryption key in its `#` fragment — anyone with the link
  can read the session. Share it only intentionally.
- Review sensitive content before sharing. Claude transcripts include tool calls
  and results. Codex exports include visible text, models and per-request token
  counts. They omit raw tool calls, tool results and reasoning. Empty assistant
  blocks account for requests with no visible text. Viewer costs are estimates.
- For reverted Codex threads, use the thread ID to share the current version.
  An explicit path selects that exact file, which may contain discarded turns.
  Forks include visible history up to the fork point. Sharing stops if the
  selected file or its required history cannot be identified or read.
- Keep `codex_session.py` beside `share.py` when copying the skill.
- `pastila.py` (the encryption + upload script from the pastila repo) is bundled
  next to `share.py` in this skill, so the skill is self-contained. It still needs
  the Python packages `requests` and `cryptography` installed.
