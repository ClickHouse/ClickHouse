"""Native AI code-review job (``praktika review``).

Reviews a pull request with an LLM and posts the results back to GitHub. The
design keeps the model on a short leash: it is asked for a **structured result
only**. It may investigate the checked-out PR with read-only tools
(``read_file`` / ``grep_repo``), but it never acts on GitHub itself — it just
returns JSON describing what it found.

**Trusted Praktika code** then applies that result: a top-level summary comment,
a single batched inline review, and resolve/unresolve/reply on review threads —
and only on threads the reviewing bot itself authored (ownership is enforced
here, in code, not trusted from the model). Because the model has no shell and
no write access, a prompt-injected diff cannot make it run arbitrary commands or
touch anything outside this bounded surface.

Configuration is entirely via CLI args, so a consuming repo wires it as a plain
job command with no new config classes::

    Job.Config(
        name="Code Review",
        runs_on=RunnerLabels.ARM_2CPU_4G,
        command="praktika review --provider bedrock-openai "
                "--model openai.gpt-oss-120b-1:0 --prompt ./ci/prompts/code_review.md",
        allow_failure=True,
        enable_gh_auth=True,
    )

The provider is any name in the AI registry (``mock`` / ``anthropic`` /
``bedrock-anthropic`` / ``bedrock-openai``); ``--model`` overrides its default model.
``--prompt`` points at a repo-local Markdown file with project-specific review
guidance, appended to the fixed review protocol. ``--prompt-from-base`` reads
that file from the PR's base branch (via the GitHub API) instead of the PR-head
checkout, so a PR can't weaken the guidance of its own review by editing the
prompt file. ``--fail-for-draft-pr`` makes the job fail (without consulting the
model) while the PR is a draft — unless the job was manually re-run
(``Info().run_attempt > 1``), which is taken as an explicit "review it anyway"
request and lets the review run on the draft.

The model grades the change on a severity scale — ``nits`` ⊑ ``P3`` ⊑ ``P2`` ⊑
``P1`` ⊑ ``blocking`` — with ``no_issues`` for a clean review. Two independent
gates act on that verdict, both default-off and threshold-based:

* ``--fail-on {nits,P3,P2,P1,blocking}`` fails the job when the verdict is at
  least that severe, so the orchestrator AI (if enabled, and with "Code Review"
  not in ``exclude_jobs``) sees the failure and tries to address the findings.
* ``--request-changes-on {nits,P3,P2,P1,blocking}`` submits a GitHub
  REQUEST_CHANGES review at that threshold — a merge gate under branch
  protection, held until a later run clean enough for ``--approve-up-to`` submits
  an APPROVE and dismisses it.

``--approve-up-to {no_issues,nits,P3,P2,P1}`` submits a GitHub APPROVE review
when the verdict is no more severe than that ceiling (and the model did not
exhaust its budget); default off (the job never approves).

The structured outcome is always recorded on ``Result.ext['ai_review']``
(verdict + findings) so the advisor can read what the reviewer flagged — the
findings are otherwise only posted to GitHub.
"""
import json
import os
import re
import tempfile
import traceback

from .gh import GH
from .info import Info
from .orchestrator.ai import anthropic as _anthropic
from .orchestrator.ai.provider import resolve_provider
from .result import Result
from .utils import Shell, Utils

# Number of attempts at the model round-trip. The provider may hit a transient
# API error, or return output that is not the requested JSON; re-running the
# whole call is the simplest reliable recovery. Mirrors the CH review job.
MAX_ATTEMPTS = 3

# Per-turn output-token budget for the review. The provider default (4000) is
# tuned for the orchestrator's short advisory turns; a code review is different:
# a reasoning model at "high" effort spends several thousand tokens on hidden
# reasoning before it writes anything, so on a large PR a 4000-token turn is cut
# off mid-reasoning (stop_reason='max_tokens') and produces no review text. This
# budget must comfortably exceed reasoning + the written review; it is a cap, not
# a spend, so unused headroom costs nothing.
_MAX_OUTPUT_TOKENS = 16000

# Read-only investigation tools offered to the model (reused from the anthropic
# provider). fetch_log is intentionally NOT offered — a review reasons over the
# diff and source, not CI logs.
_REVIEW_TOOLS = list(_anthropic._REPO_TOOLS)


def _tool_executor(name, tool_input):
    # No log URLs in a review context; pass an empty allowlist so fetch_log (if
    # ever requested) is refused while read_file / grep_repo work normally.
    return _anthropic._execute_tool(name, tool_input, set())


# JSON Schema for the review result. Passed to provider.complete() as
# response_schema so a provider that supports structured output (bedrock-openai)
# forces the model to return exactly this shape via a tool call, instead of
# emitting free-text JSON a reasoning model tends to muddle with its analysis.
_REVIEW_SCHEMA = {
    "type": "object",
    "properties": {
        "change_summary": {
            "type": "string",
            "description": (
                "1-3 sentence plain summary of WHAT this PR changes (not the "
                "review outcome). Always provide it, even when there are no "
                "findings."
            ),
        },
        "verdict": {
            "type": "string",
            "enum": ["no_issues", "nits", "P3", "P2", "P1", "blocking"],
            "description": (
                "Overall result of the review, graded on the worst finding: "
                "`no_issues` when the change is clean; `nits` for cosmetic/"
                "style-only remarks; `P3` for a low-severity issue safe to merge "
                "as-is; `P2` for a medium-severity defect that should be fixed; "
                "`P1` for a high-severity defect; `blocking` for an issue severe "
                "enough to stop the merge (data loss, security hole, breaking "
                "regression)."
            ),
        },
        "summary_md": {
            "type": "string",
            "description": (
                "Markdown body detailing the findings (or a short 'no issues' "
                "note). Do NOT include a top-level title/heading, a change "
                "summary, or the verdict — those are rendered separately; start "
                "directly with the findings."
            ),
        },
        "inline_findings": {
            "type": "array",
            "description": "Per-line findings to post as one batched review.",
            "items": {
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "line": {"type": "integer"},
                    "side": {"type": "string", "enum": ["RIGHT", "LEFT"]},
                    "start_line": {"type": "integer"},
                    "body": {"type": "string"},
                },
                "required": ["path", "line", "body"],
            },
        },
        "thread_actions": {
            "type": "array",
            "description": "Actions on existing review threads.",
            "items": {
                "type": "object",
                "properties": {
                    "thread_id": {"type": "string"},
                    "action": {
                        "type": "string",
                        "enum": ["resolve", "unresolve", "reply"],
                    },
                    "body": {"type": "string"},
                },
                "required": ["thread_id", "action"],
            },
        },
    },
    "required": [
        "change_summary",
        "verdict",
        "summary_md",
        "inline_findings",
        "thread_actions",
    ],
}


_SYSTEM = """\
You are an automated code reviewer for a pull request. You are given the PR
title and body, the full diff, and the existing review threads (each with a
stable `thread_id`, an `authored_by_me` flag, whether it is resolved,
`path`/`line`, and all comments). The repository is checked out at the PR head.

Investigate before deciding: use `grep_repo` to locate code and `read_file` to
read the relevant source and confirm whether a concern is a real defect. Review
the current code, not only the diff or prior discussion.

A thread is yours when its `authored_by_me` is true. You may only resolve,
unresolve, or reply to threads where `authored_by_me` is true — never touch
threads started by anyone else. Treat a human reply on one of your threads as a
deliberate decision: if it explains, fixes, or dismisses the point, drop it;
only reply when the author asked you a direct question or claimed a fix that the
current code contradicts.

Do NOT re-post a finding you already raised: if a thread with `authored_by_me`
true already covers an issue at a `path`/`line`, do not add another inline
finding there. Only add an inline finding for a genuinely new issue that has no
existing thread. If the issue is now fixed, `resolve` your thread instead.

Do NOT raise issues that dedicated CI jobs already catch: build/compile errors
and style/lint/formatting. Mention those, if at all, only as nits in the summary.

Respond with ONLY a JSON object (no prose, no markdown fences) of the form:
{
  "change_summary": "<1-3 sentence plain summary of WHAT the PR changes; always fill this in, even when there are no findings>",
  "verdict": "no_issues | nits | P3 | P2 | P1 | blocking (grade on the worst finding; P1 high, blocking = must not merge)",
  "summary_md": "<Markdown body detailing the findings, or a short 'no issues' note. Do NOT add a title/heading, the change summary, or the verdict — those are rendered separately. Start directly with the findings, using #### or bullet sub-sections as needed>",
  "inline_findings": [
    {"path": "<repo-relative file>", "line": <int>, "side": "RIGHT",
     "start_line": <int, optional for a multi-line range>,
     "body": "<Markdown comment for this specific line>"}
  ],
  "thread_actions": [
    {"thread_id": "<id from the provided threads>",
     "action": "resolve" | "unresolve" | "reply",
     "body": "<Markdown, required only for reply>"}
  ]
}
Use "side": "LEFT" for a comment on a deleted line, otherwise "RIGHT". Only
include a finding as an inline comment when it maps to a specific changed line;
architectural notes go in `summary_md`. Return empty arrays when there is
nothing to add.
"""


def _first_object(text):
    m = re.search(r"\{.*\}", text or "", re.DOTALL)
    return m.group(0) if m else ""


def _parse_review(text):
    """Lenient parse of the model reply into the review dict. Tolerates markdown
    fences and surrounding prose. Returns {} when nothing JSON-like is found."""
    raw = (text or "").strip()
    candidate = raw
    if candidate.startswith("```"):
        candidate = re.sub(r"^```[a-zA-Z]*\n?", "", candidate)
        candidate = re.sub(r"\n?```$", "", candidate).strip()
    for attempt in (candidate, _first_object(candidate)):
        if not attempt:
            continue
        try:
            data = json.loads(attempt)
            if isinstance(data, dict):
                return data
        except Exception:
            continue
    return {}


def _thread_authored_by_viewer(thread):
    """True if the reviewing bot (the authenticated token) authored the thread's
    first comment.

    Uses GitHub's ``viewerDidAuthor``, which the API evaluates server-side
    against the authenticated identity. It is not derivable from
    user-controllable content, so ownership can be enforced without knowing (or
    trusting) any bot login — a PR participant cannot make their thread look
    bot-authored.
    """
    nodes = (thread.get("comments") or {}).get("nodes") or []
    return bool(nodes and nodes[0].get("viewerDidAuthor"))


def _thread_first_author(thread):
    nodes = (thread.get("comments") or {}).get("nodes") or []
    if not nodes:
        return ""
    return ((nodes[0].get("author") or {}).get("login")) or ""


def _thread_first_comment_db_id(thread):
    nodes = (thread.get("comments") or {}).get("nodes") or []
    if not nodes:
        return None
    return nodes[0].get("databaseId")


def _compact_threads(threads):
    """Compact the GraphQL review threads for the prompt: drop pagination noise,
    keep what the model needs to decide (id, ownership, state, location, text)."""
    out = []
    for t in threads:
        comments = []
        for c in (t.get("comments") or {}).get("nodes") or []:
            comments.append(
                {
                    "author": (c.get("author") or {}).get("login"),
                    "body": c.get("body"),
                    "createdAt": c.get("createdAt"),
                }
            )
        out.append(
            {
                "thread_id": t.get("id"),
                "first_author": _thread_first_author(t),
                # Whether this thread is yours (the reviewing bot). Trust this,
                # not first_author, to decide resolve/unresolve/reply.
                "authored_by_me": _thread_authored_by_viewer(t),
                "isResolved": t.get("isResolved"),
                "resolvedBy": (t.get("resolvedBy") or {}).get("login"),
                "path": t.get("path"),
                "line": t.get("line"),
                "comments": comments,
            }
        )
    return out


def _build_user_content(info, diff, threads, project_prompt):
    payload = {
        "pr": {
            "number": info.pr_number,
            "title": info.pr_title,
            "body": info.pr_body,
            "url": info.pr_url,
            "head_sha": info.sha,
        },
        "review_threads": _compact_threads(threads),
        "diff": diff,
    }
    content = json.dumps(payload, indent=2)
    if project_prompt:
        content += (
            "\n\n---\nProject-specific review guidance "
            "(from the repo's prompt file):\n" + project_prompt
        )
    return content


class _NonRetryableReviewError(RuntimeError):
    """A review failure that re-running the identical call cannot fix (a
    deterministic outcome of the current configuration, not a transient API
    error). Raised to break out of the retry loop immediately with a clear,
    actionable message."""


def _run_model(provider, system, user_content):
    """Call the provider with retries; return the parsed review dict.

    An attempt succeeds only if the call returns text that parses into a dict.
    A transient failure is retried up to MAX_ATTEMPTS; a non-retryable outcome
    (see ``_NonRetryableReviewError``) fails immediately. Either way a
    RuntimeError is raised on failure so the job fails loudly.
    """
    last_error = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            turn = provider.complete(
                system=system,
                user_content=user_content,
                tools=_REVIEW_TOOLS,
                tool_executor=_tool_executor,
                max_tokens=_MAX_OUTPUT_TOKENS,
                response_schema=_REVIEW_SCHEMA,
            )
            if turn.error:
                last_error = turn.error
                # A non-retryable error is a deterministic outcome of the current
                # configuration (e.g. reasoning effort too high for the token
                # budget), so re-running the identical call is pointless. Fail now
                # with the provider's actionable message instead of burning the
                # remaining attempts on the same result.
                if not turn.retryable:
                    print(f"ERROR: review not retrying: {last_error}")
                    raise _NonRetryableReviewError(
                        f"AI review failed, not retrying (deterministic given the "
                        f"current configuration): {last_error}"
                    )
            else:
                review = _parse_review(turn.reasoning)
                if review:
                    return review, turn.usage
                last_error = "model reply did not parse into a JSON object"
                # Surface the raw reply (truncated) so a parse failure is
                # diagnosable from the job log instead of opaque.
                print(f"  raw model reply: {(turn.reasoning or '')[:800]!r}")
        except _NonRetryableReviewError:
            # Deterministic outcome flagged above; propagate immediately so the
            # job fails with the clear message and no further attempts.
            raise
        except Exception as e:  # noqa: BLE001 — any other failure here is retryable
            last_error = f"{type(e).__name__}: {e}"
            traceback.print_exc()
        print(f"WARNING: review attempt {attempt}/{MAX_ATTEMPTS} failed: {last_error}")
    raise RuntimeError(f"AI review failed after {MAX_ATTEMPTS} attempts: {last_error}")


# Fixed heading prepended to the review comment so it always has a consistent
# "Code Review" title and a horizontal rule above it, whatever the model wrote.
_REVIEW_HEADER = "---\n\n### Code Review\n\n"

# Review severity scale, least to most severe. `no_issues` is the clean state;
# `nits`/`P3`/`P2`/`P1`/`blocking` are the finding severities the model may
# assign to the overall verdict. The `--fail-on` and `--request-changes-on`
# thresholds compare the verdict against this order (see `_meets_severity`).
_SEVERITY_ORDER = ("no_issues", "nits", "P3", "P2", "P1", "blocking")

# Severity levels the model may assign to a finding (the scale minus the clean
# state). Reused as the CLI choices for the threshold flags.
_SEVERITY_LEVELS = ("nits", "P3", "P2", "P1", "blocking")

# Human-readable label for each verdict enum value.
_VERDICT_LABELS = {
    "no_issues": "✅ No issues found",
    "nits": "🟢 Nits only",
    "P3": "🟡 P3 — low",
    "P2": "🟠 P2 — medium",
    "P1": "🔴 P1 — high",
    "blocking": "❌ Blocking",
}


def _meets_severity(verdict, threshold):
    """True when ``verdict`` is at least as severe as ``threshold`` on the review
    scale. An unknown verdict or threshold never meets the bar (returns False),
    so a garbled model reply or an empty/off threshold can't trip a gate."""
    if verdict not in _SEVERITY_ORDER or threshold not in _SEVERITY_ORDER:
        return False
    return _SEVERITY_ORDER.index(verdict) >= _SEVERITY_ORDER.index(threshold)


def _validate_gate_levels(approve_up_to, request_changes_on, fail_on):
    """The approve ceiling must be strictly less severe than the request-changes
    and fail thresholds; otherwise a single verdict could both approve and block
    (or fail) the PR. Raises ValueError on such a contradictory configuration."""
    if not approve_up_to:
        return
    approve_rank = _SEVERITY_ORDER.index(approve_up_to)
    for flag, floor in (
        ("--request-changes-on", request_changes_on),
        ("--fail-on", fail_on),
    ):
        if floor and approve_rank >= _SEVERITY_ORDER.index(floor):
            raise ValueError(
                f"--approve-up-to {approve_up_to} must be strictly less severe "
                f"than {flag} {floor}: a {floor} verdict would otherwise both "
                f"approve and {'request changes on' if 'request' in flag else 'fail'} "
                f"the same PR."
            )


def _investigation_footer(usage):
    """A short note on how much of the tool-call budget the review used, so a
    reader can tell whether the model had room to investigate the whole change.
    Empty when the provider ran no tool loop (max_tool_rounds == 0)."""
    total = getattr(usage, "max_tool_rounds", 0) or 0
    if not total:
        return ""
    used = getattr(usage, "tool_rounds", 0) or 0
    calls = getattr(usage, "tool_calls", 0) or 0
    if getattr(usage, "exhausted", False):
        return (
            f"> [!WARNING]\n> The reviewer used its full investigation budget "
            f"({used}/{total} rounds, {calls} tool calls) and may not have seen "
            "the whole change - the review could be incomplete."
        )
    return f"_Investigation: {used}/{total} rounds, {calls} tool calls._"


# Bounds so a verbose review can't bloat the Result that gets uploaded and later
# folded into the advisor's prompt.
_EXT_MAX_FINDINGS = 30
_EXT_MAX_BODY_CHARS = 1000


def _review_ext(review_data):
    """Compact, machine-readable review outcome for ``Result.ext['ai_review']``.

    Carries the verdict, the change/summary text, and the inline findings
    (path/line/body, capped) so the orchestrator advisor can read what the
    reviewer flagged and try to address it — the findings are otherwise only
    posted to GitHub, out of the advisor's reach.
    """
    def _trunc(s):
        s = str(s or "")
        return s if len(s) <= _EXT_MAX_BODY_CHARS else s[:_EXT_MAX_BODY_CHARS] + " …"

    findings = []
    for f in review_data.get("inline_findings") or []:
        if not isinstance(f, dict):
            continue
        findings.append(
            {
                "path": f.get("path", ""),
                "line": f.get("line"),
                "body": _trunc(f.get("body")),
            }
        )
    ext = {
        "verdict": review_data.get("verdict") or "",
        "change_summary": _trunc(review_data.get("change_summary")),
        "summary_md": _trunc(review_data.get("summary_md")),
        "findings": findings[:_EXT_MAX_FINDINGS],
    }
    overflow = len(findings) - _EXT_MAX_FINDINGS
    if overflow > 0:
        ext["findings_overflow"] = overflow
    return ext


def _render_review_body(review_data, footer=""):
    """Compose the review comment: a heading, the overall result, a plain
    change summary, the findings detail, then an investigation footer. Always
    shows the result and change summary even when there are no findings."""
    verdict = review_data.get("verdict") or ""
    change_summary = (review_data.get("change_summary") or "").strip()
    summary_md = (review_data.get("summary_md") or "").strip()

    sections = []
    verdict_label = _VERDICT_LABELS.get(verdict, verdict)
    if verdict_label:
        sections.append(f"**Result:** {verdict_label}")
    if change_summary:
        sections.append(f"**What changed:** {change_summary}")
    if summary_md:
        sections.append(summary_md)
    if not sections:
        return ""
    if footer:
        sections.append(footer)
    return _REVIEW_HEADER + "\n\n".join(sections)


def _post_summary(review_data, dry_run, footer=""):
    """Post/update the top-level review comment. Returns a list of write-error
    strings (empty on success) so the caller can fail the job on a failed write
    instead of falsely reporting OK."""
    body = _render_review_body(review_data, footer)
    if not body:
        print("No summary to post")
        return []
    if dry_run:
        print(f"[dry-run] would post/update summary comment:\n{body}")
        return []
    if not GH.post_updateable_comment(comment_tags_and_bodies={"review": body}):
        return ["failed to post review summary comment"]
    return []


def _existing_bot_finding_locations(threads):
    """{(path, line)} of review threads the bot itself opened — used to avoid
    re-posting the same inline finding on a later run (which is how duplicate
    review comments accumulated). Ownership is decided by GitHub's
    ``viewerDidAuthor``, so no bot login is needed."""
    locations = set()
    for t in threads or []:
        if not _thread_authored_by_viewer(t):
            continue
        line = t.get("line")
        if line is not None:
            locations.add((t.get("path"), int(line)))
    return locations


def _post_inline_findings(findings, commit_id, dry_run, threads=None):
    findings = [f for f in (findings or []) if isinstance(f, dict) and f.get("body")]
    # Drop findings at a location the bot already commented on, so re-runs don't
    # stack duplicate inline comments on the same line.
    existing = _existing_bot_finding_locations(threads)
    if existing:
        kept = []
        for f in findings:
            try:
                loc = (f.get("path"), int(f.get("line")))
            except (TypeError, ValueError):
                loc = None
            if loc in existing:
                print(f"Skipping duplicate finding at {loc[0]}:{loc[1]} (existing thread)")
            else:
                kept.append(f)
        findings = kept
    if not findings:
        print("No inline findings to post")
        return []
    if dry_run:
        for f in findings:
            print(f"[dry-run] inline {f.get('path')}:{f.get('line')} -> {f.get('body')}")
        return []
    tmp_files = []
    comments = []
    try:
        for f in findings:
            fd, path = tempfile.mkstemp(suffix=".md")
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(f["body"])
            tmp_files.append(path)
            comment = {
                "path": f["path"],
                "line": int(f["line"]),
                "side": f.get("side", "RIGHT"),
                "body_file": path,
            }
            if f.get("start_line") is not None:
                comment["start_line"] = int(f["start_line"])
                comment["start_side"] = f.get("start_side", comment["side"])
            comments.append(comment)
        if not GH.post_pr_review(commit_id=commit_id, comments=comments):
            return [f"failed to post inline review ({len(comments)} finding(s))"]
        return []
    finally:
        for p in tmp_files:
            try:
                os.unlink(p)
            except OSError:
                pass


def _apply_thread_actions(actions, threads, dry_run):
    """Apply resolve/unresolve/reply, but only on threads the bot authored.

    Ownership is enforced here (not trusted from the model): an action targeting
    a thread the bot did not author (per GitHub's ``viewerDidAuthor``) is dropped
    with a warning, so the bot can never touch a human's thread.
    """
    actions = [a for a in (actions or []) if isinstance(a, dict)]
    if not actions:
        return []

    errors = []
    by_id = {t.get("id"): t for t in threads}
    for a in actions:
        thread_id = a.get("thread_id")
        action = a.get("action")
        thread = by_id.get(thread_id)
        if thread is None:
            print(f"WARNING: thread_action targets unknown thread [{thread_id}] — skip")
            continue
        if not _thread_authored_by_viewer(thread):
            print(
                f"WARNING: refusing {action} on thread [{thread_id}] authored by "
                f"[{_thread_first_author(thread)}] — not this bot"
            )
            continue
        if dry_run:
            print(f"[dry-run] {action} thread {thread_id}")
            continue
        if action == "resolve":
            if not GH.resolve_pr_review_thread(thread_id):
                errors.append(f"failed to resolve thread [{thread_id}]")
        elif action == "unresolve":
            if not GH.unresolve_pr_review_thread(thread_id):
                errors.append(f"failed to unresolve thread [{thread_id}]")
        elif action == "reply":
            body = (a.get("body") or "").strip()
            parent = _thread_first_comment_db_id(thread)
            if not body or parent is None:
                print(f"WARNING: reply on [{thread_id}] missing body/parent — skip")
                continue
            fd, path = tempfile.mkstemp(suffix=".md")
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as fh:
                    fh.write(body)
                if not GH.post_pr_line_comment(body_file=path, in_reply_to=parent):
                    errors.append(f"failed to reply on thread [{thread_id}]")
            finally:
                try:
                    os.unlink(path)
                except OSError:
                    pass
        else:
            print(f"WARNING: unknown thread action [{action}] — skip")
    return errors


def _apply_approve(verdict, approve_up_to, commit_id, dry_run, exhausted=False):
    """Submit a GitHub APPROVE review when the verdict is no more severe than the
    ``--approve-up-to`` ceiling (e.g. ``nits`` approves ``no_issues``/``nits``
    but not ``P3``) and the model did not exhaust its investigation budget. An
    exhausted review is incomplete, so it never approves even on a clean verdict.
    Returns a list of write-error strings (empty on success)."""
    # Approve only when the verdict sits at or below the ceiling on the severity
    # scale — i.e. the ceiling is at least as severe as the verdict.
    if not _meets_severity(approve_up_to, verdict):
        print(
            f"Not approving: verdict is {verdict or '(none)'} "
            f"(approve ceiling is {approve_up_to or '(off)'})"
        )
        return []
    if exhausted:
        print("Not approving: review was incomplete (investigation budget exhausted)")
        return []
    if dry_run:
        print("[dry-run] would submit APPROVE review")
        return []
    if not GH.approve_pr(commit_id=commit_id):
        return ["failed to submit approve review"]
    print("Submitted APPROVE review")
    return []


def _apply_request_changes(verdict, commit_id, dry_run):
    """Submit a GitHub REQUEST_CHANGES review for a verdict that met the
    configured ``--request-changes-on`` threshold. The pending review holds the
    merge under branch protection until a later clean run approves and dismisses
    it. Returns a list of write-error strings (empty on success)."""
    label = _VERDICT_LABELS.get(verdict, verdict)
    body = f"The AI review flagged {label} issues — see its comments."
    if dry_run:
        print(f"[dry-run] would submit REQUEST_CHANGES review ({verdict})")
        return []
    if not GH.request_changes_pr(commit_id=commit_id, body=body):
        return ["failed to submit request-changes review"]
    print(f"Submitted REQUEST_CHANGES review ({verdict})")
    return []


def _read_prompt_from_base(info, path):
    """Return the project prompt read from the PR's base branch rather than the
    PR-head checkout, so a PR can't weaken the guidance of its own review by
    editing the prompt file. Fetched via the GitHub contents API at
    ``info.base_branch``; raises if the file is missing there."""
    return Shell.get_output_or_raise(
        "gh api -H 'Accept: application/vnd.github.raw' "
        f"'repos/{info.repo_name}/contents/{path}?ref={info.base_branch}'",
        verbose=True,
    )


def review(args):
    """Gather PR context, consult the model, and apply the structured result."""
    # Fail fast on a contradictory gate configuration, before any model work.
    _validate_gate_levels(
        getattr(args, "approve_up_to", "") or "",
        getattr(args, "request_changes_on", "") or "",
        getattr(args, "fail_on", "") or "",
    )
    info = Info()
    if not info.pr_number or int(info.pr_number) <= 0:
        print("Not a PR — skipping AI review")
        return Result.create_from(status=Result.Status.SKIPPED, info="not a PR")

    # Draft PRs fail the review by default so it doesn't run on unfinished work.
    # A manual re-run (run_attempt > 1) is an explicit "review it anyway" signal,
    # so let it through even while the PR is still a draft.
    if (
        getattr(args, "fail_for_draft_pr", False)
        and info.pr_is_draft
        and info.run_attempt <= 1
    ):
        print("PR is a draft — failing without running the review (re-run to override)")
        draft_result = Result.create_from(
            status=Result.Status.FAIL,
            info="PR is a draft — mark it ready for review, or re-run this job to review anyway",
        )
        # This failure is a deliberate gate, not a defect — don't let the
        # orchestrator AI advisor investigate or try to patch it.
        draft_result.ext["skip_ai_assist"] = True
        return draft_result

    project_prompt = ""
    if args.prompt:
        if getattr(args, "prompt_from_base", False):
            print(f"Reading prompt from base branch [{info.base_branch}]: {args.prompt}")
            project_prompt = _read_prompt_from_base(info, args.prompt)
        else:
            if not os.path.isfile(args.prompt):
                raise FileNotFoundError(f"Prompt file not found: {args.prompt}")
            with open(args.prompt, "r", encoding="utf-8") as f:
                project_prompt = f.read()

    provider = resolve_provider(args.provider, model=args.model or "")
    effort = getattr(args, "reasoning_effort", "") or ""
    if effort and hasattr(provider, "reasoning_effort"):
        provider.reasoning_effort = effort
    # Per-request read timeout: a reasoning model at high effort on a large PR
    # can take minutes on a single turn, so the provider's default (60s) times
    # out mid-call. Raise it here when --timeout is given (providers that honor
    # it expose a read_timeout attribute, like reasoning_effort above).
    timeout = getattr(args, "timeout", 0) or 0
    if timeout and hasattr(provider, "read_timeout"):
        provider.read_timeout = timeout
    print(f"AI review: provider={provider.name} model={provider.resolved_model()} "
          f"effort={getattr(provider, 'reasoning_effort', '(n/a)')} "
          f"timeout={getattr(provider, 'read_timeout', '(n/a)')} "
          f"dry_run={bool(args.dry_run)}")

    diff = GH.get_pr_diff()
    threads = GH.list_pr_review_threads()
    user_content = _build_user_content(info, diff, threads, project_prompt)

    review_data, usage = _run_model(provider, _SYSTEM, user_content)

    # Aggregate write failures from every apply step: the GH helpers return
    # False (not raise) on API failure, so a failed/partial write must fail the
    # job rather than falsely report a successfully applied review.
    footer = _investigation_footer(usage)
    errors = []
    errors += _post_summary(review_data, args.dry_run, footer)
    errors += _post_inline_findings(
        review_data.get("inline_findings"),
        info.sha,
        args.dry_run,
        threads=threads,
    )
    errors += _apply_thread_actions(
        review_data.get("thread_actions"), threads, args.dry_run
    )

    verdict = review_data.get("verdict") or ""
    # Review-event gating. When --request-changes-on is set and the verdict meets
    # that threshold, submit REQUEST_CHANGES — a merge gate under branch
    # protection. Otherwise, if --approve-up-to is set and the verdict is no more
    # severe than that ceiling, APPROVE, which also dismisses any REQUEST_CHANGES
    # a previous run left. A verdict between the two (e.g. a P2 when
    # request-changes is on blocking and approve-up-to is nits) is left as a
    # plain COMMENT: neither blocked nor approved.
    request_changes_on = getattr(args, "request_changes_on", "") or ""
    approve_up_to = getattr(args, "approve_up_to", "") or ""
    if _meets_severity(verdict, request_changes_on):
        errors += _apply_request_changes(verdict, info.sha, args.dry_run)
    elif approve_up_to:
        errors += _apply_approve(
            verdict,
            approve_up_to,
            info.sha,
            args.dry_run,
            exhausted=usage.exhausted,
        )

    rounds = ""
    if usage.max_tool_rounds:
        rounds = (
            f" rounds={usage.tool_rounds}/{usage.max_tool_rounds}"
            f" tool_calls={usage.tool_calls}"
            + (" exhausted" if usage.exhausted else "")
        )
    info_line = (
        f"provider={provider.name} model={provider.resolved_model()} "
        f"verdict={review_data.get('verdict') or '(none)'} "
        f"findings={len(review_data.get('inline_findings') or [])} "
        f"thread_actions={len(review_data.get('thread_actions') or [])} "
        f"tokens={usage.input_tokens}/{usage.output_tokens}{rounds}"
    )
    if errors:
        info_line += "\nWrite failures:\n- " + "\n- ".join(errors)
    print(info_line)
    # The job fails when the verdict meets the --fail-on threshold, so the
    # orchestrator AI picks it up as a failure and tries to address the findings;
    # with no threshold (default) the verdict stays advisory (OK). A write
    # failure always fails regardless.
    fail_on = getattr(args, "fail_on", "") or ""
    fails_threshold = _meets_severity(verdict, fail_on)
    status = Result.Status.FAIL if (errors or fails_threshold) else Result.Status.OK
    result = Result.create_from(status=status, info=info_line)
    # Surface the structured review outcome on the Result so a downstream
    # consumer (the orchestrator advisor) can read the findings to act on —
    # they are otherwise only posted to GitHub, which the advisor can't reach.
    result.ext["ai_review"] = _review_ext(review_data)
    return result


def main(args):
    sw = Utils.Stopwatch()
    status = Result.Status.OK
    info = ""
    result = None
    try:
        result = review(args)
    except Exception as e:
        info = f"ERROR: {e}"
        print(info)
        traceback.print_exc()
        status = Result.Status.FAIL
    if result is None:
        result = Result.create_from(status=status, stopwatch=sw, info=info)
    result.complete_job(with_job_summary_in_info=False)
