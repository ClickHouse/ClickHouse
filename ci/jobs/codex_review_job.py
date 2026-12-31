"""
AI-based automated PR code review job, backed by the OpenAI Codex CLI
(auth: OPENAI_API_KEY from `/ci/llm/openai_api_key`).

Codex shells out to `gh` with `GH_CONFIG_DIR` unset (`GH_PREFIX`), so it runs as
the app the job requires to be authenticated up front (`enable_gh_auth=True`).

The agent writes a Markdown summary to `REVIEW_FILE`. The job lays it out (`_render_review`: the
verdict badge, the findings table, collapsed secondary sections) and posts it into
the `review` section of praktika's combined report comment (via
`post_updateable_comment`), so it is always authored by the pre-authenticated app, not
the agent's account, and embeds a hidden review-state marker in it (the hash of the
reviewed change and the gate verdict) that `filter_job` and this job read to skip the
whole job, or just the model pass, when the change was already reviewed. When the
summary's Final Verdict is `✅ Approve`, the job also
submits an `APPROVE` review on the reviewed commit, so the approval is recorded
on GitHub (needed for compliance); any other verdict dismisses the app's earlier
approvals of the PR.

When a review session is stopped as a cybersecurity risk, the review is re-run with the
daybreak cyber-access program, which reaches the finding, and the PR is labeled
`cybersecurity-review` for visibility.

The agent occasionally hits transient GitHub authorization errors mid-run
("Authorization error, you may need to run /login"). The whole attempt is
wrapped in a retry loop with exponential backoff so a single transient API
failure does not fail the Code Review job. Authorization-style
failures do not always surface as a Python exception — they show up as a
non-zero exit code and a missing/empty review file — so both are checked here.
"""

import os
import re
import shlex
import subprocess
import tempfile
import time
import traceback
import urllib.parse

from ci.jobs.scripts.workflow_hooks.pr_labels_and_category import Labels
from ci.jobs.scripts.workflow_hooks.review_threads import (
    REVIEW_COMMENT_TAG,
    REVIEW_STATE_BLOCKED,
    REVIEW_STATE_GREEN,
    ai_review_bot_login,
    ai_review_bot_rest_login,
    fetch_live_labels,
    fetch_review_state,
    get_unresolved_review_threads_count,
    review_state_marker,
    review_threads_gate_bypassed,
)
from ci.praktika import Secret
from ci.praktika._environment import _Environment
from ci.praktika.gh import GH
from ci.praktika.info import Info
from ci.praktika.result import Result
from ci.praktika.settings import Settings
from ci.settings.settings import GH_STATUS_BADGE_URL

REVIEW_FILE = "./ci/tmp/codex_review.md"
GH_PREFIX = "env -u GH_CONFIG_DIR"

# Number of attempts at a full agent run. The agent fetches auth state and makes
# GitHub / model-provider API calls during execution; either layer can hit a
# transient 5xx / authorization error that no single inner subprocess controls.
# Retrying the whole sequence is the only reliable way to recover.
MAX_ATTEMPTS = 3

# Attempts at recording the verdict as a GitHub review, see `_update_approval`.
APPROVAL_ATTEMPTS = 7

# OpenAI API key for the Codex CLI, written into `$CODEX_HOME/auth.json`
# via `codex login --with-api-key`.
OPENAI_KEY_SECRET = "/ci/llm/openai_api_key"

MODEL = "gpt-6.1-sol"
# When `gpt-6.1-sol` is at capacity, the last attempt uses `FALLBACK_MODEL` instead:
# a same-model retry usually recovers.
FALLBACK_MODEL = "gpt-5.4"
MODEL_AT_CAPACITY = "Selected model is at capacity"

# `gpt-6.1-sol` stops some reviews with "This content was flagged for possible
# cybersecurity risk" at a security finding. The remaining attempts then re-run the same
# model with the `daybreak_blue` cyber-access program, which reaches the finding instead
# of losing it, and the PR is labeled `cybersecurity-review` for visibility.
CYBER_RISK_FLAG = "flagged for possible cybersecurity risk"
DAYBREAK_CYBER_ACCESS_PROGRAM = "daybreak_blue"
STATUS_PREFIX = "Status:"
VERDICT_APPROVE = "✅ Approve"
VERDICT_REQUEST_CHANGES = "⚠️ Request changes"
VERDICT_BLOCK = "❌ Block"
# Nothing to change in the PR, but pre-existing issues it found have no GitHub issue yet.
VERDICT_COMMENT = "💬 Comment"
# The emoji variation selector and the spacing are optional, the words are matched case-insensitively.
_VERDICT_PATTERNS = {
    VERDICT_APPROVE: r"✅\s*(?i:approve)",
    VERDICT_REQUEST_CHANGES: r"⚠\ufe0f?\s*(?i:request\s+changes)",
    VERDICT_BLOCK: r"❌\s*(?i:block)",
    VERDICT_COMMENT: r"💬\s*(?i:comment)",
}
VERDICT_BADGES = {
    VERDICT_APPROVE: ("approved", "Approved"),
    VERDICT_REQUEST_CHANGES: ("changes-requested", "Changes requested"),
    VERDICT_BLOCK: ("blocked", "Blocked"),
    VERDICT_COMMENT: ("comment", "Comment"),
}
SEVERITIES = {"Blocker": "blocker", "Major": "major", "Nit": "nit"}
# Summary sections shown open; the others collapse. Their display titles, in sentence case.
OPEN_SECTIONS = ("Summary", "Findings", "Final Verdict")
SECTION_TITLES = {
    "PR Metadata": "PR metadata",
    "Missing context / blind spots": "Blind spots",
    "ClickHouse-Specific Rule Notes": "ClickHouse rules",
    "Performance & Safety": "Performance and safety",
    "User-Lens": "User lens",
}
_FINDING_ROW_RE = re.compile(r"^\|\s*\**(Blocker|Major|Nit)\**\s*\|", re.MULTILINE)


def _join_prompt(*sections):
    return "\n\n".join(section.rstrip() for section in sections if section).rstrip() + "\n"


def _repo_from_pr_url(pr_url):
    path_parts = urllib.parse.urlparse(pr_url).path.strip("/").split("/")
    if len(path_parts) >= 4 and path_parts[2] == "pull":
        return f"{path_parts[0]}/{path_parts[1]}"
    return ""


def _pr_repository(info):
    return _repo_from_pr_url(info.pr_url) or info.repo_name


def status_badge(name, alt):
    """The `name` status badge of `GH_STATUS_BADGE_URL` for a PR comment, switching to its dark
    variant with the GitHub theme, or `alt` in bold when the setting is empty. HTML either way, as it can
    follow an HTML comment on the same line, where Markdown is not parsed.

    Kept here, not in the vendored `ci/praktika/gh.py`: `status_badge` is a ClickHouse-local helper (it
    renders `ci/assets/badges` via the ClickHouse-only `GH_STATUS_BADGE_URL`), so it lives outside the
    framework copy that praktika syncs overwrite. `GH_STATUS_BADGE_URL` is read straight from
    `ci/settings/settings.py` rather than through the praktika `Settings` proxy, which only exposes the
    framework's own whitelisted settings."""
    base = GH_STATUS_BADGE_URL
    if not base:
        return f"<b>{alt}</b>"
    if "{ref}" in base:
        # A PR that changes the badges shows its own: the main branch has them only once it is merged.
        info = Info()
        directory = base.split("{ref}/", 1)[1]
        changed = any(f.startswith(f"{directory}/") for f in info.get_changed_files() or [])
        base = base.replace("{ref}", info.sha if changed else Settings.MAIN_BRANCH)
    return (
        f'<picture><source media="(prefers-color-scheme: dark)" srcset="{base}/{name}-dark.svg">'
        f'<img src="{base}/{name}.svg" alt="{alt}" height="20" align="absmiddle"></picture>'
    )


def _severity_line(severity):
    """Start of an inline comment of `severity`: the tag the review-threads gate reads, hidden, then its badge."""
    return f"<!-- [{severity}] -->{status_badge(SEVERITIES[severity], severity)}"


def _pre_review_instructions():
    return f"""\
Review instructions:
- Follow the Review Instructions in .claude/skills/review/SKILL.md.
- Repo is checked out at PR head.
- Post findings as individual inline review comments on specific lines.
- Start the body of every new inline comment with its severity line, copied verbatim, then ` · ` and the
  kind of impact in two or three words (`Wrong result`, `Exception`, `Data loss`, `Performance`):
  for a `❌ Blockers` finding `{_severity_line('Blocker')}`,
  for a `⚠️ Majors` finding `{_severity_line('Major')}`.
  This `Code Review` job turns red and holds the full test suite and the merge only on unresolved threads
  that are not tagged as non-blocking (`[Major]`, `[P2]`, `[P3]`, `[Nit]`), see
  `ci/jobs/scripts/workflow_hooks/review_threads.py`.
- After the severity line and a blank line, an inline comment has this layout, replacing the one in the skill:
  ````
  **<Impact: one sentence on what a user or operator sees and when.>**

  ```sql
  <Repro, with the expected and the actual result in comments>
  ```

  **Cause.** <The defect in the code, in a few sentences.>

  > <Evidence: `✅ Reproduced with <binary>` or `📖 Code reading: <reason>`>

  <details><summary>Prompt to fix</summary>

  ```text
  <A prompt for a coding agent: the file and line, the defect, and the behavior to restore. One paragraph.>
  ```

  </details>
  ````
"""


def _review_target(info):
    repo_name = _pr_repository(info)
    return f"""\
Review target:
- PR URL: {info.pr_url}
- PR repository: `{repo_name}`
- Always derive the PR repository from the PR URL or the CI event. For ClickHouse reviews this will be either
  `ClickHouse/ClickHouse` or `ClickHouse/ClickHouse-private`. Do not infer the review repository from
  the local checkout remote, because local checkouts may point to a fork.
"""


def _pre_review_tools(pr_number, repo_name, pr_url):
    return f"""\
Tools:
- Prefix every `gh` call with `{GH_PREFIX}`.
- Pass `--repo {repo_name}` exactly as shown in each command below. For `gh` subcommands not shown
  here, only add `--repo` if the command documents it. Do NOT add `--repo` to
  `resolve-pr-review-thread` / `unresolve-pr-review-thread`: they take only `--thread-id` (a globally
  unique GraphQL node id that already identifies the repo) and reject `--repo` with
  `error: unrecognized arguments`.
- Post ALL new inline findings as ONE batched review, not as separate comments. Write each finding's
  body to its own Markdown file, then list the findings in a single JSON file: an array of objects
  `{{"path": "<file>", "line": <N>, "side": "RIGHT", "body_file": "<body.md>"}}` (for a multi-line
  range add `"start_line": <N>` and `"start_side": "RIGHT"`; use `"side": "LEFT"` for a deleted line).
  Submit the whole batch with a single call:
  `{GH_PREFIX} python3 -m ci.praktika.gh post-pr-review --comments-file <comments.json> --commit <sha> --repo {repo_name}`.
  The wrapper reads each `body_file` and assembles the review payload, so multi-line Markdown is
  uploaded correctly. Call it exactly once per run, and only if there is at least one new inline finding.
- Do NOT post new findings as individual comments (`post-pr-line-comment` without `--reply-to`); that
  is reserved for thread replies (see below). Do NOT call `gh api .../pulls/.../comments`,
  `gh api .../pulls/.../reviews`, or `gh pr review` directly: the wrappers exist to avoid the
  `-f`/`-F` and JSON-escaping footguns that have posted literal `@<file>` / `\\n` bodies before.
- Fetch inline review threads with:
  `{GH_PREFIX} python3 -m ci.praktika.gh list-pr-review-threads --pr {pr_number} --repo {repo_name}`.
  The command returns JSON; each thread carries its node `id`, `isResolved`, `resolvedBy.login`
  (the user who most recently resolved it, or `null`), `path`, `line`, and `comments.nodes` with
  author, body, `databaseId`, and `createdAt`.
- Fetch top-level conversation with:
  `{GH_PREFIX} gh api '/repos/{repo_name}/issues/{pr_number}/comments' --paginate`.
- Reply on an existing thread with:
  `{GH_PREFIX} python3 -m ci.praktika.gh post-pr-line-comment --file <body.md> --reply-to <parent_databaseId> --repo {repo_name}`.
  Use the `databaseId` of the first comment on the thread as `<parent_databaseId>`, and omit
  `--commit`, `--path`, and `--line`.
- Resolve or unresolve bot-authored review threads with:
  `{GH_PREFIX} python3 -m ci.praktika.gh resolve-pr-review-thread --thread-id <thread_node_id>`
  `{GH_PREFIX} python3 -m ci.praktika.gh unresolve-pr-review-thread --thread-id <thread_node_id>`.
- List the issues, open and closed, that already link to this PR, including the ones earlier review runs
  created for it, with:
  `{GH_PREFIX} python3 -m ci.praktika.gh list-pr-referencing-issues --pr {pr_number} --repo {repo_name}`.
  Unlike the search API, it also returns issues created seconds ago.
- Look for an existing issue about each pre-existing defect, open and closed, with
  `{GH_PREFIX} python3 -m ci.praktika.gh search-issues --term <name> [--term <name> ...] --repo {repo_name}`,
  adding `--repo ClickHouse/ClickHouse` for `ClickHouse/ClickHouse-private`. All terms must match, so run several
  short searches, one or two names each. Do NOT call `gh search issues`: it turns a quoted string into one exact
  phrase and misses names written with punctuation. The search API allows 30 requests per minute.
- Create an issue with:
  `{GH_PREFIX} python3 -m ci.praktika.gh create-issue --title-file <title.txt> --body-file <body.md> --related {pr_url} --repo {repo_name}`,
  adding `--label <label>` for each label, and `--assignee groeneai` in `ClickHouse/ClickHouse`: that agent decides
  whether the issue needs a fix, and sends it. Leave `--assignee` out for a security or access control defect.
  It prints the URL of the new issue. Do NOT call `gh issue create` directly: a title passed on the command line
  has lost its backticks to the shell before.
- To reproduce a finding, download a CI binary as described in
  `.claude/skills/review/references/binaries.md` into `./ci/tmp`, and run it there.
- Do NOT run `python3 -m ci.praktika run ...` (for example to run tests): you are inside a CI job, and
  a nested local run replaces the state of this job in `ci/tmp` (the PR number, the job name), which
  breaks the `ci.praktika.gh` wrappers above and the publishing of this review. Rely on the CI reports
  of the PR for the test results.
"""


def _pre_review_procedure(pr_url, repo_name):
    login = ai_review_bot_login(repo_name)
    rest_login = ai_review_bot_rest_login(repo_name)
    return f"""\
Procedure:
1. In GitHub discussions, "you" are the `{login}` GitHub App. Its identity appears in two
   forms depending on which GraphQL field returns it: `{login}` in `author.login` (comments,
   reviews) and `{rest_login}` in `resolvedBy.login` (review threads). Treat both as you.
2. Fetch all prior discussion on this PR before reviewing.
3. Provide a thorough review of {pr_url}. Read the current code and PR diff, not only the discussion.
4. Read every reply on every thread. Treat each reply as a deliberate engineering decision by the
   author. An explanation that holds up, a pointer to a fixing commit, or a tradeoff you agree with
   means drop the point. A dismissal ("no", "won't fix", "by design", "pathological", "wontfix",
   "agree to disagree", a silent thread resolution) is also a deliberate decision -- accept it. If
   you still believe the issue is real after the author's reply, see step 5 for what to do with it.
5. Apply the same judgment to your own prior summary: drop findings that have been addressed, keep
   or sharpen the rest. Verify by reading the current code, not by trusting the author's reply.
   Findings the author dismissed but you still consider real STAY in the summary's `Findings`
   table, after the other findings of their severity, with their thread link as usual, and their
   Finding cell says why the issue is still present in the current code (see Output). Do NOT migrate
   them back to the inline thread.
6. On existing threads, post a new comment only in these two cases:
   (a) The author asked you a direct, answerable question (e.g. "what would the fix look like?",
       "do you have a repro?"). Answer it once and stop -- do not restate the original finding.
   (b) The author explicitly claimed the issue is fixed ("fixed in <commit>", "this is fixed now")
       but the current code shows the original issue is still present. Reply once pointing to the
       `file:line` that disproves the claim. Distinguish this from a dismissal: "won't fix",
       "by design", "pathological", "no", a silent thread resolution are NOT fixed claims.
   In every other case, do not reply on the thread.
7. Resolve and re-open only threads you created yourself: that means threads whose first entry in
   `comments.nodes` has `author.login == "{login}"`. Resolve such a thread when the issue no
   longer holds in the current code, or when it is now listed in `Pre-existing issues`. Re-open such
   a thread only when it is resolved AND the issue is still present AND it is not listed in
   `Pre-existing issues` AND either:
   (a) the thread's `resolvedBy.login` is `"{rest_login}"` (whether you resolved it
       prematurely or a later commit reintroduced the issue). Re-open silently, no reply needed.
   (b) case 6(b) fires -- re-open AND post the 6(b) reply in the same run.
   Never resolve or unresolve threads whose first comment was authored by anyone else.
8. For genuinely new issues that do not already have a thread, collect them all into the single
   batched review described under Tools (one inline comment per issue, on the relevant changed line).
   For architectural issues that do not map cleanly to one line, attach the comment to the most
   relevant change in the diff. Submit the whole batch with one `post-pr-review` call; never post new
   findings one at a time.
9. Do NOT post inline comments for issues that dedicated CI jobs already catch and report: build /
   compilation failures (missing headers, undeclared symbols, type errors, link errors) and style
   check failures (formatting, linters, `check_cpp.sh` / `check_style.sh` output). These are not
   blockers in this review context: the build and Style Check jobs surface them with full toolchain
   output, so a review comment is pure noise. If you want to mention them, include them only as
   `💡 Nits` in the summary file, never as inline comments or as `❌ Blockers` / `⚠️ Majors`.
10. Track every pre-existing defect that the PR does not claim to fix, so that it does not hold the approval.
   This review runs in CI, so you create the missing issues yourself; a local review leaves them to the author.
   (a) Look for an issue that tracks it, as described under ATTRIBUTION in the review skill, starting
       with `list-pr-referencing-issues`.
   (b) If there is none, run `list-pr-referencing-issues` once more right before creating it, because
       another review run of this PR may have created it in the meantime, then create it with
       `create-issue` in `{repo_name}`, following the rules for issues in `.claude/CLAUDE.md`. Create one
       issue per cause and never create an issue twice: fix a wrong title or body with
       `{GH_PREFIX} gh issue edit <number> --repo {repo_name} --title "$(cat <title.txt>)" --body-file <body.md>`
       instead, where `<body.md>` ends with the line `Related: {pr_url}`, which `create-issue` added.
   (c) List the defect in `Pre-existing issues` with `Tracked: <issue URL>`. Leave it `Not tracked` only
       when creating the issue failed.
"""


def _pre_review_output(pr_url):
    return f"""\
Output:
Write a self-contained summary of ALL findings, regardless of previous summaries, as plain Markdown
to {REVIEW_FILE} using the REQUESTED OUTPUT FORMAT from .claude/skills/review/SKILL.md, with no title:
the job adds the title and the verdict badge. Use ##### for section headers. Keep `Summary` to two or
three sentences.
The `Findings` section is one table, replacing the layout in the skill, with one row per finding,
Blockers first, then Majors, then Nits:
    | Severity | Finding | Where |
    |:--|:--|:--|
    | Blocker | <Impact, one sentence> | [`<file name>:<line>`]({pr_url}#discussion_r<databaseId>) |
The Severity cell is exactly `Blocker`, `Major` or `Nit`. A Nit's Finding cell adds its quick fix. For a
finding the author dismissed, the Finding cell ends with `Dismissed by author; still open: <one sentence>`.
The Where cell names the file without its directories and links the thread: `<databaseId>` is the one of
the first comment of the thread. After posting the batched review, fetch the threads again to get the ids
of the new ones. A finding without a thread has its plain `<file name>:<line>` there, or `PR description`.
Repro, evidence and cause stay in the inline comment. Write `\\|` for a `|` inside a cell.
After the `Status:` line, the Final Verdict section lists only the actions required before merge, as a
numbered list, and nothing for an approval.
Do NOT post the summary yourself: the job script will post it after you finish.
The first line of the Final Verdict section must be exactly one of these lines, copied verbatim with no
bold, list marker or other text on it: `{STATUS_PREFIX} {VERDICT_APPROVE}`, `{STATUS_PREFIX} {VERDICT_REQUEST_CHANGES}`,
`{STATUS_PREFIX} {VERDICT_BLOCK}`, `{STATUS_PREFIX} {VERDICT_COMMENT}`. The job reads the verdict from this line, and `{STATUS_PREFIX} {VERDICT_APPROVE}`
makes it submit a GitHub approval of the PR on your behalf.
"""


# Changes under this path are to the Praktika CI framework itself, which is shared
# across repositories, so the review gets the extra guidance in `_praktika_review_guidance`.
_PRAKTIKA_DIR = "ci/praktika/"


def _changed_paths(info):
    """Repo-relative paths changed by the PR, best effort (empty when unknown)."""
    paths = info.get_changed_files()
    if paths is None:
        paths = GH.get_changed_files() or []
    return paths


def _is_praktika_sync_pr(info):
    """A PR whose title says it syncs the framework (e.g. the upstream->ci/praktika
    sync) changes the public surface on purpose, so the framework-protection
    guidance would only produce expected-interface-change noise. Skip it there.
    Matches both tokens so "Sync praktika" and "Sync the praktika framework ..."
    both count."""
    title = (info.pr_title or "").lower()
    return "sync" in title and "praktika" in title


def _touches_praktika(info):
    if _is_praktika_sync_pr(info):
        return False
    return any(path.startswith(_PRAKTIKA_DIR) for path in _changed_paths(info))


def _praktika_review_guidance():
    return f"""\
Reviewing changes to the Praktika framework (`{_PRAKTIKA_DIR}`):
This PR changes `{_PRAKTIKA_DIR}`, the general-purpose CI framework that ClickHouse and other
repositories share. Review these files as a reusable library, not as application code, and be
protective of the framework. Add a review finding for every change below; tag it `[Blocker]`
when it breaks or narrows the shared surface, `[Major]` otherwise.
- Public surface. The classes and their public fields and methods here (for example `Workflow.Config`,
  `Job.Config`, `Result`, `Runner`, `GH`, `Info`, the validator) are the contract every consumer depends
  on. Flag renamed, removed, retyped, or reordered fields and changed method signatures or defaults:
  they can silently break other repositories. A new field or option that another repository would never
  set should not be added to a shared config class just to carry one project's behavior.
- Too narrow or too project-specific. Flag anything that bakes one project's assumptions into the
  framework: hardcoded repository, branch, workflow, or job names, paths, URLs, commit-status or label
  names, project-specific magic strings, or control flow that only makes sense for ClickHouse's own
  workflows. The test is simple: would an unrelated repository using Praktika want this exact behavior?
  If not, it does not belong in `{_PRAKTIKA_DIR}`.
- `runner.py` and `native_jobs.py` especially. These orchestrate every job of every workflow, so any
  project-specific branch added here runs for all consumers. Project-specific behavior must stay out of
  the core: it belongs in the project's own `ci/` as a job or workflow `pre_hook`/`post_hook`, a
  `workflow_filter_hook`, a custom job command or script, the `ext` dict, or CLI arguments of a native
  job - the same extension points the framework already offers. If the diff adds an `if` on a
  project-specific condition, a hardcoded name, or a new config flag to the core run loop, say so and
  point to the hook, config, or script that should carry it instead.
- Generality and compatibility. Prefer a change that any consumer would plausibly want and that keeps
  existing behavior the default. When a change only serves this repository, recommend moving it out of
  `{_PRAKTIKA_DIR}` into the project's `ci/` instead.
"""


def _pre_review_prompt(info):
    repo_name = _pr_repository(info)
    sections = [
        _pre_review_instructions(),
        _review_target(info),
        _pre_review_tools(info.pr_number, repo_name, info.pr_url),
        _pre_review_procedure(info.pr_url, repo_name),
    ]
    if _touches_praktika(info):
        sections.append(_praktika_review_guidance())
    sections.append(_pre_review_output(info.pr_url))
    return _join_prompt(*sections)


def _render_review(text, info):
    """The agent's summary `text` laid out for the PR comment: the verdict badge and finding counts, the summary,
    the findings table with severity badges, the actions required before merge, then the other sections and a
    prompt to fix the findings, collapsed, and a footer with the reviewed commit."""
    verdicts = _review_verdicts(text)
    # The badge shows an approval only when the job records one.
    if verdicts == [VERDICT_APPROVE] and not _approves(text):
        verdicts = []
    sections = {}
    title = "Summary"
    lines = text.split("\n")
    for line, outside in zip(lines, _unfenced(lines)):
        heading = outside and re.match(r"^ {0,3}#{1,6}\s+(.+?)\s*$", line)
        if heading:
            title = re.sub(r"\s+#+$", "", heading.group(1)).strip("*: ")
            continue
        if outside and line.strip() == "---":
            continue
        sections.setdefault(title, []).append(line)
    # Only blank lines are trimmed: the indentation of a code fence sets that of its contents.
    sections = {t: "\n".join(lines).strip("\n") for t, lines in sections.items()}
    sections = {t: body for t, body in sections.items() if body.strip()}

    # Rows of the findings table, not of an example in a code block, get counted and a badge.
    counts = {severity: 0 for severity in SEVERITIES}
    finding_lines = sections.get("Findings", "").split("\n")
    for i, outside in enumerate(_unfenced(finding_lines)):
        row = outside and _FINDING_ROW_RE.match(finding_lines[i])
        if row:
            counts[row.group(1)] += 1
            finding_lines[i] = _FINDING_ROW_RE.sub(f"| {status_badge(SEVERITIES[row.group(1)], row.group(1))} |", finding_lines[i], count=1)
    findings = "\n".join(finding_lines)
    count_text = " · ".join(f"{n} {s.lower()}{'s' if n > 1 else ''}" for s, n in counts.items() if n)

    header = "**AI review**"
    if len(verdicts) == 1:
        header = f"{status_badge(*VERDICT_BADGES[verdicts[0]])} {header}"
    if count_text or not findings:
        header += f" · {count_text or 'no findings'}"
    parts = [header, sections.get("Summary", ""), findings]

    actions = re.sub(rf"^\W*{STATUS_PREFIX}.*\n?", "", sections.get("Final Verdict", ""), count=1, flags=re.MULTILINE)
    actions = actions.strip("\n")
    # An approval requires nothing, whatever the agent wrote under it.
    if actions.strip() and verdicts != [VERDICT_APPROVE]:
        parts.append(f"**Before merge**\n\n{actions}")
    for t, body in sections.items():
        if t in OPEN_SECTIONS:
            continue
        items = len(re.findall(r"^[-*] ", body, re.MULTILINE))
        summary = f"<b>{SECTION_TITLES.get(t, t)}</b>" + (f" · {items}" if items else "")
        parts.append(f"<details><summary>{summary}</summary>\n\n{body}\n\n</details>")
    if any(counts.values()):
        prompt = f"Address the unresolved review threads of {info.pr_url}. Verify each finding against the current code first."
        parts.append(f"<details><summary><b>Prompt to fix</b></summary>\n\n```text\n{prompt}\n```\n\n</details>")
    commit_url = f"https://github.com/{_pr_repository(info)}/commit/{info.sha}"
    parts.append(f"<sub>Reviewed [`{info.sha[:8]}`]({commit_url}) · reruns on every push</sub>")
    return "\n\n".join(part for part in parts if part)


def _post_review_comment(info, diff_hash, verdict):
    """Write the review into the `review` section of praktika's combined report comment:
    the agent's summary from REVIEW_FILE, laid out by `_render_review`, followed by the hidden
    review-state marker (the change hash and the gate `verdict`), which `filter_job` and this
    job read on the next run. This replaces any pending note the `review_state.py` pre-hook had added.

    `native_jobs.py` reserves the `review` section with `None` (preserve), so it exists
    for this update and is not wiped on a config re-run. Raises on failure."""
    with open(REVIEW_FILE, encoding="utf-8") as f:
        body = f"{_render_review(f.read(), info)}\n\n{review_state_marker(diff_hash, verdict)}\n"
    if not GH.post_updateable_comment(comment_tags_and_bodies={REVIEW_COMMENT_TAG: body}):
        raise RuntimeError("Failed to post the review comment")


_APPROVED_REVIEWS_QUERY = """
query($owner: String!, $name: String!, $number: Int!, $after: String) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      viewerDidAuthor
      headRefOid
      reviews(states: [APPROVED], first: 100, after: $after) {
        pageInfo { hasNextPage endCursor }
        nodes { databaseId viewerDidAuthor commit { oid } }
      }
    }
  }
}
"""


_QUOTE_MARKER_RE = re.compile(r" {0,3}> ?")
_LIST_MARKER_RE = re.compile(r"( *)(?:[-+*]|\d{1,9}[.)])(?: {1,4}|$)")
# The tags of GFM HTML blocks that end at a blank line.
_HTML_BLOCK_TAGS = "address|article|aside|blockquote|body|caption|center|dd|details|dialog|div|dl|dt|fieldset|figure|footer|form|h[1-6]|header|hr|li|main|nav|ol|p|section|summary|table|tbody|td|tfoot|th|thead|tr|ul"
_FENCE_OPEN_RE = re.compile(r" {0,3}(?:(`{3,})[^`]*|(~{3,}).*)$")


def _strip_quote_markers(line, depth=None):
    """`line` without its leading quote markers, at most `depth` of them, and how many were removed."""
    removed = 0
    while depth is None or removed < depth:
        marker = _QUOTE_MARKER_RE.match(line)
        if not marker:
            break
        line, removed = line[marker.end():], removed + 1
    return line, removed


def _strip_container(line, container):
    """`line` without the prefix of `container`, a list of quote markers (`None`) and list item indents from the
    outside in, or `None` if the line is not in it."""
    for indent in container:
        if indent is None:
            line, removed = _strip_quote_markers(line, 1)
            if not removed:
                return None
        elif line.strip() and len(line) - len(line.lstrip(" ")) < indent:
            return None
        else:
            line = line[indent:]
    return line


def _unfenced(lines):
    """For each of `lines`, whether it is Markdown outside a code block, whose lines are literal text. As in GFM, a
    fenced block belongs to the quotes and the list item it opens in and ends with them, and a line indented by
    four spaces more than its list item is code unless it continues a paragraph. An HTML block, such as `<pre>`, a
    comment or a `<div>` up to a blank line, is literal too."""
    flags, fence, item, paragraph = [], None, (0, 0), False
    for line in lines:
        line = line.expandtabs(4)
        if fence and fence[0] == "html":
            body = _strip_container(line, fence[2])
            if body is not None and (fence[1] or body.strip()):
                fence = None if fence[1] and fence[1] in line.lower() else fence
                flags.append(False)
                continue
            fence = None
        if fence:
            kind, length, container = fence
            body = _strip_container(line, container)
            if body is not None and (kind != "indented" or not body.strip() or body.startswith("    ")):
                if kind != "indented" and re.fullmatch(rf" {{0,3}}{re.escape(kind)}{{{length},}}\s*", body):
                    fence = None
                flags.append(False)
                continue
            fence = None
        body, depth = _strip_quote_markers(line)
        marker = _LIST_MARKER_RE.match(body)
        # A list item starts at most 3 spaces past the content of the enclosing one.
        if marker and len(marker.group(1)) > (item[1] if item[0] == depth else 0) + 3:
            marker = None
        if marker:
            item, paragraph = (depth, marker.end()), False
        elif item[0] != depth or (body.strip() and len(body) - len(body.lstrip(" ")) < item[1]):
            item = (depth, 0)
        rest, inner = _strip_quote_markers(body[item[1]:])
        container = [None] * depth + [item[1]] + [None] * inner
        opener = _FENCE_OPEN_RE.match(rest)
        html = re.match(rf" {{0,3}}<(?:(!--)|(pre|script|style|textarea)(?:[\s>]|$)|/?(?:{_HTML_BLOCK_TAGS})(?:[\s/>]|$))", rest, re.IGNORECASE)
        if html and not opener:
            # A block of another tag, such as `<div>`, ends at a blank line.
            end = "-->" if html.group(1) else f"</{html.group(2).lower()}>" if html.group(2) else ""
            fence = None if end and end in rest[html.end():].lower() else ("html", end, container)
            flags.append(False)
            paragraph = False
            continue
        if opener:
            mark = opener.group(1) or opener.group(2)
            fence = (mark[0], len(mark), container)
        elif rest.startswith("    ") and rest.strip() and not paragraph:
            fence = ("indented", 0, container)
        flags.append(not fence)
        # A paragraph goes on to the next line, unless this one is blank, code, a heading or a thematic break.
        paragraph = bool(rest.strip()) and not fence and not re.match(r" {0,3}(#{1,6}(\s|$)|([-*_])( *\3){2,} *$)", rest)
    return flags


def _review_verdicts(text, skip_code=True):
    """The verdicts that the last `Final Verdict` section of the summary `text` states, see the REQUESTED OUTPUT
    FORMAT in .claude/skills/review/SKILL.md. The section starts at the last line that is only a `Final Verdict`
    heading. Its first `Status:` line is read if it has a verdict, otherwise the whole section, so a summary that
    drops the prefix or adds bold still counts. A valid summary states exactly one. With `skip_code`, code blocks,
    such as an example of the format, are ignored."""
    if skip_code:
        lines = text.split("\n")
        text = "\n".join(line if outside else "" for line, outside in zip(lines, _unfenced(lines)))
    # A rationale can mention "Final Verdict" or quote a `Status:` line, so match whole lines only, not in a quote.
    headings = list(re.finditer(r"^ {0,3}(?:#{1,6} +)?[*_]*Final Verdict\W*$", text, re.MULTILINE))
    if not headings:
        print(f"WARNING: No Final Verdict in {REVIEW_FILE}")
        return []
    section = text[headings[-1].end():]
    status = re.search(rf"^ {{0,3}}[*_]*{STATUS_PREFIX}(.*)", section, re.MULTILINE)
    verdicts = _find_verdicts(status.group(1)) if status else []
    if not verdicts:
        verdicts = _find_verdicts(section)
    return verdicts


def _find_verdicts(text):
    text = text.replace("*", "")
    return [verdict for verdict, pattern in _VERDICT_PATTERNS.items() if re.search(pattern, text)]


def _approves(text):
    """True if the summary `text` states `✅ Approve` alone on its status line, as its only verdict both when code
    blocks are skipped and when they are read, and no `Status:` line outside code states another. The actual
    verdict is never in code, so a misread code block can only withhold an approval."""
    lines = text.split("\n")
    prose = [line for line, outside in zip(lines, _unfenced(lines)) if outside]
    statuses = [line for line in prose if STATUS_PREFIX in line]
    other_statuses = [v for line in statuses for v in _find_verdicts(line) if v != VERDICT_APPROVE]
    if other_statuses or not _review_verdicts(text) == _review_verdicts(text, skip_code=False) == [VERDICT_APPROVE]:
        return False
    # Only an unconditional approval, not one such as "✅ Approve once CI passes".
    exact = rf"[\W_]*{STATUS_PREFIX}[\W_]*{_VERDICT_PATTERNS[VERDICT_APPROVE]}[\W_]*"
    approvals = [line for line in statuses if _find_verdicts(line)]
    return bool(approvals) and all(re.fullmatch(exact, line) for line in approvals)


def _review_approves():
    """True if the summary in REVIEW_FILE is an approval, see `_approves`. No verdict, or more than one (such as
    the template's list of all statuses), is not an approval."""
    with open(REVIEW_FILE, encoding="utf-8") as f:
        text = f.read()
    if not _approves(text):
        print(f"Final Verdict in {REVIEW_FILE} is not an approval, found verdicts: {_review_verdicts(text)}")
        return False
    return True


def _update_approval_once(info):
    """Record the verdict as a GitHub review of the app: approve the reviewed commit on `✅ Approve`,
    otherwise dismiss the app's approvals left by earlier runs, so that a PR which needs changes does not
    keep an approval. A run for a commit that is no longer the PR head changes nothing: overlapping runs
    for different commits may finish in any order, and only the head commit's verdict is current."""
    repo = _pr_repository(info)
    owner, name = repo.split("/")
    variables = {"owner": owner, "name": name, "number": int(info.pr_number)}
    own_approvals = []
    while True:
        pr = GH._gh_graphql_json(_APPROVED_REVIEWS_QUERY, variables)["data"]["repository"]["pullRequest"]
        if pr["viewerDidAuthor"]:
            print("The PR is authored by the reviewing app, which cannot approve its own PR")
            return
        own_approvals += [r for r in pr["reviews"]["nodes"] if r["viewerDidAuthor"]]
        page = pr["reviews"]["pageInfo"]
        if not page["hasNextPage"]:
            break
        variables["after"] = page["endCursor"]

    # The last fetched page has the latest head, closest to the update below.
    if pr["headRefOid"] != info.sha:
        print(f"Commit {info.sha} is superseded by the PR head {pr['headRefOid']}, keeping the approval state")
        return

    if _review_approves():
        if any((r.get("commit") or {}).get("oid") == info.sha for r in own_approvals):
            print(f"Commit {info.sha} is already approved")
            return
        print(f"Approving commit {info.sha}")
        GH.api(
            f"/repos/{repo}/pulls/{info.pr_number}/reviews",
            method="POST",
            payload={
                "commit_id": info.sha,
                "event": "APPROVE",
            },
            strict=True,
            retries=1,
        )
        return

    for r in own_approvals:
        print(f"Dismissing approval {r['databaseId']}: the review no longer approves the PR")
        GH.api(
            f"/repos/{repo}/pulls/{info.pr_number}/reviews/{r['databaseId']}/dismissals",
            method="PUT",
            payload={
                "event": "DISMISS",
                "message": "AI review of a later commit does not approve the PR, see the `AI review` comment.",
            },
            strict=True,
            retries=1,
        )


def _update_approval(info):
    """Run `_update_approval_once` until it succeeds. Each attempt re-reads the reviews, so a write that GitHub
    applied but answered with an error is not sent again. Raises on persistent failure, failing the job."""
    for attempt in range(1, APPROVAL_ATTEMPTS + 1):
        try:
            _update_approval_once(info)
            return
        except Exception as e:  # noqa: BLE001 - a GitHub 5xx burst can outlast the retries of one call
            if attempt == APPROVAL_ATTEMPTS:
                raise
            delay = min(15 * 2 ** (attempt - 1), 120)
            print(f"WARNING: Approval update attempt {attempt}/{APPROVAL_ATTEMPTS} failed: {e}, retrying in {delay}s")
            time.sleep(delay)


def _drop_stale_review_file():
    """Remove any leftover REVIEW_FILE so a prior attempt's artifact cannot
    be mistaken for the result of a later failed attempt."""
    if os.path.exists(REVIEW_FILE):
        try:
            os.unlink(REVIEW_FILE)
        except OSError as e:
            print(f"WARNING: Failed to remove stale {REVIEW_FILE}: {e}")


def _run_codex_once(prompt, model, daybreak):
    """Run a single attempt of `codex login` + `codex exec`.

    Codex stores credentials in `$CODEX_HOME/auth.json` and does NOT consult
    `OPENAI_API_KEY` directly when invoked — you have to run
    `codex login --with-api-key` first, which reads the key from stdin and
    writes it into `auth.json`. `CODEX_HOME` is scoped to a per-attempt
    temporary directory under `./ci/tmp` (not `/tmp`, which codex refuses
    to use for helper binaries) so the API key never lands on global runner
    state.

    The agent's own `gh` calls run as the app authenticated before the job.
    """
    _drop_stale_review_file()
    with tempfile.TemporaryDirectory(dir="./ci/tmp") as codex_home:
        openai_key = Secret.Config(
            name=OPENAI_KEY_SECRET,
            type=Secret.Type.AWS_SSM_PARAMETER,
            region="us-east-1",
        ).get_value()
        subprocess.run(
            ["codex", "login", "--with-api-key"],
            input=openai_key, text=True, check=True,
            env={**os.environ, "CODEX_HOME": codex_home},
        )

        # On a cybersecurity-risk stop, `daybreak` re-runs with the cyber-access
        # program so the review reaches the finding instead of losing it.
        cyber_access = ""
        if daybreak:
            cyber_access = f"--cyber-access-program {DAYBREAK_CYBER_ACCESS_PROGRAM} "
        return Result.from_commands_run(
            name="codex review",
            # -m: the review model.
            # -s workspace-write: writable workspace + /tmp + CODEX_HOME,
            #   read-only elsewhere; sufficient for the review output.
            # sandbox_workspace_write.network_access=true: the agent
            #   shells out to `gh` to post inline comments, which needs
            #   network.
            # approval_policy=never: codex `exec` is non-interactive,
            #   but the approval policy still applies; "never" lets the
            #   agent execute without blocking on an approval request.
            # --color never: no ANSI codes in the job log.
            command=f"CODEX_HOME={shlex.quote(codex_home)} "
                    f"codex exec "
                    f"{cyber_access}"
                    f"-m {model} -c 'model_reasoning_effort=xhigh' "
                    f"-s workspace-write "
                    f"-c sandbox_workspace_write.network_access=true "
                    f"-c approval_policy=never "
                    f"--color never "
                    f"{shlex.quote(prompt)}",
            with_info=True,
        )


def _restore_job_state(path, saved):
    """Restore the state file of this job if the agent has replaced it.

    The agent sometimes starts a nested local run (`python3 -m ci.praktika run ...`), which writes the
    environment of a local run - without the PR number and with another job name - over the one of
    this job. The review then cannot be posted, and the job result is reported under a wrong name.
    """
    current = None
    if os.path.isfile(path):
        with open(path, "r", encoding="utf-8") as f:
            current = f.read()
    if current == saved:
        return
    print(f"WARNING: the agent has changed {path}, restoring it")
    with open(path, "w", encoding="utf-8") as f:
        f.write(saved)


def _run(prompt, cyber_risk):
    """Run the Codex agent with retries, then post the review comment.

    Each attempt re-fetches secrets and re-runs the agent. The attempt counts
    as success only if the subprocess exits 0 AND `REVIEW_FILE` was written
    with non-empty content. A session stopped as a cybersecurity risk switches the
    remaining attempts to the daybreak cyber-access program and is recorded in
    `cyber_risk`, so the caller labels the PR even if the run then fails.
    """
    last_error = None
    model = MODEL
    daybreak = False
    # Make sure that the environment of this job is on disk before the agent can touch it.
    _Environment.get()
    environment_file = _Environment.file_name_static()
    with open(environment_file, "r", encoding="utf-8") as f:
        environment = f.read()
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            try:
                result = _run_codex_once(prompt, model, daybreak)
            finally:
                _restore_job_state(environment_file, environment)
            if not daybreak and CYBER_RISK_FLAG in result.info:
                # Reached a security finding; the remaining attempts use daybreak,
                # which reaches it instead of being stopped.
                cyber_risk.append(attempt)
                daybreak = True
                last_error = f"{model} was stopped as a cybersecurity risk, retrying with daybreak"
                print(f"WARNING: Codex attempt {attempt}/{MAX_ATTEMPTS}: {last_error}")
            elif model != FALLBACK_MODEL and attempt == MAX_ATTEMPTS - 1 and MODEL_AT_CAPACITY in result.info:
                print(f"WARNING: {model} is at capacity, the last attempt uses {FALLBACK_MODEL}")
                model = FALLBACK_MODEL
                last_error = f"{model} was at capacity"
            elif not result.is_ok():
                last_error = (
                    f"Codex subprocess exited with non-OK status [{result.status}]"
                )
                print(f"WARNING: Codex attempt {attempt}/{MAX_ATTEMPTS} failed: {last_error}")
            elif not os.path.exists(REVIEW_FILE):
                last_error = f"Codex did not write {REVIEW_FILE}"
                print(f"WARNING: Codex attempt {attempt}/{MAX_ATTEMPTS} failed: {last_error}")
            elif os.path.getsize(REVIEW_FILE) == 0:
                last_error = f"{REVIEW_FILE} is empty"
                print(f"WARNING: Codex attempt {attempt}/{MAX_ATTEMPTS} failed: {last_error}")
            else:
                last_error = None
                break
        except Exception as e:  # noqa: BLE001 — broad catch: any exception is retryable here
            last_error = f"{type(e).__name__}: {e}"
            print(f"WARNING: Codex attempt {attempt}/{MAX_ATTEMPTS} raised: {last_error}")
            traceback.print_exc()

        if attempt < MAX_ATTEMPTS:
            delay = min(2 ** attempt, 60)
            print(f"Retrying Codex in {delay}s ...")
            time.sleep(delay)

    if last_error is not None:
        raise RuntimeError(
            f"Codex review failed after {MAX_ATTEMPTS} attempts: {last_error}"
        )
    # The summary is posted by `review`, after the approval is reconciled, so its
    # completion marker is written only once the whole review has finished.


def _review_threads_gate(info, bypass):
    """(blocked, description, verdict) of the review-threads gate from live state.

    The job turns red while the PR has unresolved blocking AI review threads,
    unless the `ignore-unresolved-threads` label bypasses the gate, or `bypass`
    is set. `bypass` is true on a re-run of an already-reviewed commit: re-running
    the job (manually, or by the reconciliation workflow after the threads were
    resolved) is an explicit decision to proceed, so the gate goes green and only
    records in the description that the threads were bypassed.

    `verdict` is the recorded review state, and reflects the findings only
    (`REVIEW_STATE_GREEN` iff there is no unresolved blocking thread), not the label
    or re-run bypass: a verdict recorded under the bypass must not let a later run
    without it skip the gate. Raises on API failure (the caller fails open)."""
    count = get_unresolved_review_threads_count(pr=info.pr_number, repo=info.repo_name)
    verdict = REVIEW_STATE_GREEN if count == 0 else REVIEW_STATE_BLOCKED
    if review_threads_gate_bypassed(fetch_live_labels(info)):
        return False, "review threads gate bypassed by CI label", verdict
    if count == 0:
        return False, "all review threads resolved", verdict
    if bypass:
        return False, f"{count} unresolved review thread(s) bypassed by re-run", verdict
    return True, f"{count} unresolved review thread(s)", verdict


def _flag_for_cybersecurity_review(info):
    """Label the PR `cybersecurity-review` for visibility after a review session was
    stopped as a cybersecurity risk and re-run with daybreak. Best-effort: the finding
    is in the review itself, so a labeling failure only warns."""
    repo = _pr_repository(info)
    try:
        GH.api(
            f"/repos/{repo}/issues/{info.pr_number}/labels",
            method="POST",
            payload={"labels": [Labels.CYBERSECURITY_REVIEW]},
            strict=True,
        )
        print(f"Added the `{Labels.CYBERSECURITY_REVIEW}` label")
    except Exception as e:  # noqa: BLE001 - labeling is best-effort, the finding is the signal
        print(f"WARNING: could not add the label: {e}")


def review(info, skip_model):
    """Review the current change, unless `skip_model` - its change was already
    reviewed (same `Info.change_diff_hash`), so the model pass is skipped and only the
    live thread gate below applies. The review comment (summary + state marker) is
    posted by the caller when the model ran; on a skip it keeps the previous one."""
    os.makedirs("./ci/tmp", exist_ok=True)
    if skip_model:
        print("This change was already reviewed - skipping the codex pass, evaluating the review threads only")
        return
    prompt = _pre_review_prompt(info)
    cyber_risk = []
    try:
        _run(prompt, cyber_risk)
    except Exception:
        # A session stopped as a cybersecurity risk must still label the PR, even when
        # the daybreak retries then fail.
        if cyber_risk:
            _flag_for_cybersecurity_review(info)
        raise
    if cyber_risk:
        _flag_for_cybersecurity_review(info)
    _update_approval(info)


if __name__ == "__main__":
    status = Result.Status.OK
    info_str = ""
    # The job is not `allow_failure` (see `job_configs.py`), so any non-OK status
    # turns `Mergeable Check` red and blocks the merge - a PR cannot be merged
    # without a passing review. `do_not_block_pipeline_on_failure` is a separate
    # axis: it keeps `pipeline_status` at "success" so the failure does not drop
    # the jobs that `run_after` this one. Left off for a real blocking verdict (so
    # the downstream matrix is dropped too), on for an infrastructure failure (the
    # build/test matrix still runs while the merge stays blocked).
    do_not_block = False
    pr_info = Info()
    if not pr_info.pr_number:
        print("Not a PR, skipping")
    else:
        try:
            diff_hash = pr_info.change_diff_hash()  # cached in kv, stable for the change
            # The review state is read live, not from kv: a `rerun --failed` keeps the
            # successful Config Workflow's kv snapshot, which predates the verdict this
            # job recorded, so the cached state would be stale and make a re-run review
            # the change again. The kv copy is for `filter_job` at config time only.
            state = fetch_review_state(pr_info)  # (hash, verdict) or None
            # The exact change was already reviewed if the recorded hash matches the
            # current one: skip the model pass and only re-check the live threads.
            reviewed_this_change = (
                diff_hash is not None and bool(state) and state[0] == diff_hash
            )
            review(pr_info, skip_model=reviewed_this_change)
            # A re-run of an already-reviewed change (a new attempt of the same run:
            # the reconciliation workflow, or a manual re-run) is an explicit decision
            # to proceed, so the gate goes green even if blocking threads remain. A
            # fresh run of a new change (attempt 1) never bypasses, so an empty merge
            # or any other push still gates on the threads.
            is_rerun = str(pr_info.run_attempt or "1").isdigit() and int(pr_info.run_attempt) > 1
            blocked, description, verdict = _review_threads_gate(
                pr_info, bypass=reviewed_this_change and is_rerun
            )
            print(f"Review threads gate: blocked [{blocked}] ({description})")
            info_str = description
            # When the model ran, post the review comment with the summary and the
            # state marker (the change hash and this verdict), which the next run reads
            # to skip the model pass, or the whole job once the verdict is green. On a
            # skip the previous comment and its marker are kept. The summary is posted
            # even without a change hash (the diff was not stored) - then the marker
            # just never matches and the change is reviewed again next time.
            if not reviewed_this_change:
                _post_review_comment(pr_info, diff_hash, verdict)
            if blocked:
                status = Result.Status.FAIL
        except Exception as e:
            # An infrastructure failure (the model/provider or a GitHub API error)
            # blocks the merge but must not drop the downstream matrix; the review
            # is re-run on the next push or by the reconciliation workflow, and
            # `retry_infra_failures.yml` leaves this failure alone.
            info_str = f"ERROR: {e}"
            print(info_str)
            traceback.print_exc()
            status = Result.Status.ERROR
            do_not_block = True

    # `complete_job` exits non-zero on any non-OK status, so the GH check is red on
    # both a block and an infra error; only the `do_not_block` flag above decides
    # whether that failure also drops the downstream jobs.
    Result.create_from(status=status, info=info_str).complete_job(
        do_not_block_pipeline_on_failure=do_not_block
    )
