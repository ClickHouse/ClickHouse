"""
AI-based automated PR code review job, backed by the OpenAI Codex CLI
(auth: OPENAI_API_KEY from `/ci/llm/openai_api_key`).

Codex shells out to `gh` with `GH_CONFIG_DIR` unset (`GH_PREFIX`), so it runs as
the app the job requires to be authenticated up front (`enable_gh_auth=True`).

The agent writes a free-form Markdown summary to `REVIEW_FILE`. The job script
then posts that summary via `python3 -m ci.praktika.gh post-or-update --tag review`
so the top-level comment is always authored by the pre-authenticated app, not
the agent's account. When the summary's Final Verdict is `✅ Approve`, the job also
submits an `APPROVE` review on the reviewed commit, so the approval is recorded
on GitHub (needed for compliance); any other verdict dismisses the app's earlier
approvals of the PR. A review whose sessions the provider stopped as a cybersecurity risk does not
approve: its summary comes from the fallback model and can miss a finding.

An approved PR that is small and changes only tests is also put into the merge queue, see
`_update_auto_merge`.

The agent occasionally hits transient GitHub authorization errors mid-run
("Authorization error, you may need to run /login"). The whole attempt is
wrapped in a retry loop with exponential backoff so a single transient API
failure does not fail the Code Review job. Authorization-style
failures do not always surface as a Python exception — they show up as a
non-zero exit code and a missing/empty review file — so both are checked here.
"""

import configparser
import os
import re
import shlex
import subprocess
import sys
import tempfile
import time
import traceback
import urllib.parse

from ci.praktika import Secret
from ci.praktika._environment import _Environment
from ci.praktika.gh import GH
from ci.praktika.info import Info
from ci.praktika.result import Result

REVIEW_FILE = "./ci/tmp/codex_review.md"
GH_PREFIX = "env -u GH_CONFIG_DIR"

# Number of attempts at a full agent run. The agent fetches auth state and makes
# GitHub / model-provider API calls during execution; either layer can hit a
# transient 5xx / authorization error that no single inner subprocess controls.
# Retrying the whole sequence is the only reliable way to recover.
MAX_ATTEMPTS = 3

# Attempts at recording the verdict as a GitHub review, see `_update_approval`.
APPROVAL_ATTEMPTS = 7

# Limit for putting an approved PR into the merge queue, see `_update_auto_merge`.
AUTO_MERGE_MAX_CHANGED_LINES = 100
# Test files: functional, integration, performance and unit tests.
_AUTO_MERGE_TEST_PATHS = re.compile(
    r"tests/queries/.+"
    r"|tests/integration/test_[^/]+/.+"
    r"|tests/performance/.+"
    r"|src/(?:.+/)?tests/.+"
)

# OpenAI API key for the Codex CLI, written into `$CODEX_HOME/auth.json`
# via `codex login --with-api-key`.
OPENAI_KEY_SECRET = "/ci/llm/openai_api_key"

MODEL = "gpt-6.1-sol"
# `gpt-6.1-sol` refuses some reviews with "This content was flagged for possible
# cybersecurity risk"; the remaining attempts then use `FALLBACK_MODEL`. When it is
# at capacity, only the last attempt does: a same-model retry usually recovers.
FALLBACK_MODEL = "gpt-5.4"
CYBER_RISK_FLAG = "flagged for possible cybersecurity risk"
MODEL_AT_CAPACITY = "Selected model is at capacity"
REVIEW_HEADER = "#### AI Review"
STATUS_PREFIX = "Status:"
VERDICT_APPROVE = "✅ Approve"
VERDICT_REQUEST_CHANGES = "⚠️ Request changes"
VERDICT_BLOCK = "❌ Block"
# The emoji variation selector and the spacing are optional, the words are matched case-insensitively.
_VERDICT_PATTERNS = {
    VERDICT_APPROVE: r"✅\s*(?i:approve)",
    VERDICT_REQUEST_CHANGES: r"⚠\ufe0f?\s*(?i:request\s+changes)",
    VERDICT_BLOCK: r"❌\s*(?i:block)",
}


def _join_prompt(*sections):
    return "\n\n".join(section.rstrip() for section in sections if section).rstrip() + "\n"


def _repo_from_pr_url(pr_url):
    path_parts = urllib.parse.urlparse(pr_url).path.strip("/").split("/")
    if len(path_parts) >= 4 and path_parts[2] == "pull":
        return f"{path_parts[0]}/{path_parts[1]}"
    return ""


def _pr_repository(info):
    return _repo_from_pr_url(info.pr_url) or info.repo_name


def _pre_review_instructions():
    return """\
Review instructions:
- Follow the Review Instructions in .claude/skills/review/SKILL.md.
- Repo is checked out at PR head.
- Post findings as individual inline review comments on specific lines.
- Start the body of every new inline comment with its severity tag: `[Blocker]` for a `❌ Blockers`
  finding, `[Major]` for a `⚠️ Majors` finding. The CI review-threads gate holds the full test suite
  and the merge only on unresolved threads that are not tagged as non-blocking (`[Major]`, `[P2]`,
  `[P3]`, `[Nit]`), see `ci/jobs/scripts/workflow_hooks/review_threads.py`.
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


def _pre_review_tools(pr_number, repo_name):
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
- To reproduce a finding, download a CI binary as described in
  `.claude/skills/review/references/binaries.md` into `./ci/tmp`, and run it there.
- Do NOT run `python3 -m ci.praktika run ...` (for example to run tests): you are inside a CI job, and
  a nested local run replaces the state of this job in `ci/tmp` (the PR number, the job name), which
  breaks the `ci.praktika.gh` wrappers above and the publishing of this review. Rely on the CI reports
  of the PR for the test results.
"""


def _pre_review_procedure(pr_url):
    return f"""\
Procedure:
1. In GitHub discussions, "you" are the `clickhouse-gh` GitHub App. Its identity appears in two
   forms depending on which GraphQL field returns it: `clickhouse-gh` in `author.login` (comments,
   reviews) and `clickhouse-gh[bot]` in `resolvedBy.login` (review threads). Treat both as you.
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
   section, marked `[dismissed by author -- <thread URL>]` with a one-line note on why you still
   consider it real. Do NOT migrate them back to the inline thread.
6. On existing threads, post a new comment only in these two cases:
   (a) The author asked you a direct, answerable question (e.g. "what would the fix look like?",
       "do you have a repro?"). Answer it once and stop -- do not restate the original finding.
   (b) The author explicitly claimed the issue is fixed ("fixed in <commit>", "this is fixed now")
       but the current code shows the original issue is still present. Reply once pointing to the
       `file:line` that disproves the claim. Distinguish this from a dismissal: "won't fix",
       "by design", "pathological", "no", a silent thread resolution are NOT fixed claims.
   In every other case, do not reply on the thread.
7. Resolve and re-open only threads you created yourself: that means threads whose first entry in
   `comments.nodes` has `author.login == "clickhouse-gh"`. Resolve such a thread when the issue no
   longer holds in the current code. Re-open such a thread only when it is resolved AND the issue
   is still present AND either:
   (a) the thread's `resolvedBy.login` is `"clickhouse-gh[bot]"` (whether you resolved it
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
"""


def _pre_review_output(pr_url):
    return f"""\
Output:
Write a self-contained summary of ALL findings, regardless of previous summaries, as plain Markdown
to {REVIEW_FILE} using the REQUESTED OUTPUT FORMAT from .claude/skills/review/SKILL.md:
start with `---
{REVIEW_HEADER}`, then use ##### for section headers.
In the summary, every finding that has a review thread starts with a link to that thread, before its
location, as in this line:
    - [Link to the thread]({pr_url}#discussion_r<databaseId>) `<path>:<line>` <Impact>
`<databaseId>` is the one of the first comment of the thread. After posting the batched review,
fetch the threads again to get the ids of the new ones. A finding without a thread starts with its
`<path>:<line>`.
Do NOT post the summary yourself: the job script will post it after you finish.
The first line of the Final Verdict section must be exactly one of these lines, copied verbatim with no
bold, list marker or other text on it: `{STATUS_PREFIX} {VERDICT_APPROVE}`, `{STATUS_PREFIX} {VERDICT_REQUEST_CHANGES}`,
`{STATUS_PREFIX} {VERDICT_BLOCK}`. The job reads the verdict from this line, and `{STATUS_PREFIX} {VERDICT_APPROVE}`
makes it submit a GitHub approval of the PR on your behalf.
"""


def _pre_review_prompt(info):
    repo_name = _pr_repository(info)
    return _join_prompt(
        _pre_review_instructions(),
        _review_target(info),
        _pre_review_tools(info.pr_number, repo_name),
        _pre_review_procedure(info.pr_url),
        _pre_review_output(info.pr_url),
    )


def _post_review():
    """Post REVIEW_FILE as a PR comment. Raises on failure, failing the job."""
    subprocess.run(
        [
            sys.executable, "-m", "ci.praktika.gh",
            "post-or-update", "--tag", "review", "--file", REVIEW_FILE,
        ],
        check=True,
    )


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


def _review_approves():
    """True if the last `Final Verdict` section in REVIEW_FILE states `✅ Approve` and no other verdict,
    see the REQUESTED OUTPUT FORMAT in .claude/skills/review/SKILL.md. The `Status:` line is read if it has
    a verdict, otherwise the whole section, so a summary that drops the prefix or adds bold still counts.
    No verdict, or more than one (such as the template's list of all statuses), is not an approval."""
    with open(REVIEW_FILE, encoding="utf-8") as f:
        _, found, section = f.read().rpartition("Final Verdict")
    if not found:
        print(f"WARNING: No Final Verdict in {REVIEW_FILE}")
        return False

    def find_verdicts(text):
        text = text.replace("*", "")
        return [verdict for verdict, pattern in _VERDICT_PATTERNS.items() if re.search(pattern, text)]

    status = re.search(rf"{STATUS_PREFIX}(.*)", section)
    verdicts = find_verdicts(status.group(1)) if status else []
    if not verdicts:
        verdicts = find_verdicts(section)
    if verdicts != [VERDICT_APPROVE]:
        print(f"Final Verdict in {REVIEW_FILE} is not an approval, found verdicts: {verdicts}")
        return False
    return True


_AUTO_MERGE_QUERY = """
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    defaultBranchRef { name }
    pullRequest(number: $number) {
      id
      state
      isDraft
      headRefOid
      baseRefName
      additions
      deletions
      changedFiles
      mergeQueueEntry { enqueuer { login } }
      autoMergeRequest { enabledBy { login } }
      latestOpinionatedReviews(first: 100) {
        totalCount
        nodes { state viewerDidAuthor author { login } }
      }
    }
  }
}
"""


def _submodule_paths():
    """Paths of the submodules in the checkout, from `.gitmodules`."""
    config = configparser.ConfigParser()
    with open(".gitmodules", encoding="utf-8") as f:
        config.read_file(f)
    return [config[section]["path"] for section in config.sections() if "path" in config[section]]


def _auto_merge_blockers(repo, info, pr, default_branch):
    """The reasons why the approved PR must not go into the merge queue automatically, empty if it may.
    It may when it targets the default branch, nobody else requests changes, the diff has at most
    `AUTO_MERGE_MAX_CHANGED_LINES` changed lines, and every file it touches (including the old path of a
    renamed file) is a test and is not a submodule."""
    blockers = []
    if pr["state"] != "OPEN" or pr["isDraft"]:
        blockers.append(f"the PR is not an open ready-for-review PR (state {pr['state']}, draft {pr['isDraft']})")
    if pr["baseRefName"] != default_branch:
        blockers.append(f"the base branch {pr['baseRefName']} is not the default branch {default_branch}")

    reviews = pr["latestOpinionatedReviews"]
    if reviews["totalCount"] > len(reviews["nodes"]):
        blockers.append(f"the PR has {reviews['totalCount']} reviewers, too many to check")
    negative = sorted(
        (r.get("author") or {}).get("login", "<deleted user>")
        for r in reviews["nodes"]
        if r["state"] == "CHANGES_REQUESTED" and not r["viewerDidAuthor"]
    )
    if negative:
        blockers.append(f"changes are requested by {', '.join(negative)}")

    changed_lines = pr["additions"] + pr["deletions"]
    if changed_lines > AUTO_MERGE_MAX_CHANGED_LINES:
        blockers.append(f"the diff has {changed_lines} changed lines, more than {AUTO_MERGE_MAX_CHANGED_LINES}")
    # A PR this small cannot touch many files, and the files API lists at most 3000.
    if pr["changedFiles"] > AUTO_MERGE_MAX_CHANGED_LINES:
        blockers.append(f"the PR changes {pr['changedFiles']} files")
    if blockers:
        return blockers

    files = GH.api_json(f"/repos/{repo}/pulls/{info.pr_number}/files?per_page=100", paginate=True) or []
    if len(files) != pr["changedFiles"]:
        return [f"the files API lists {len(files)} files instead of {pr['changedFiles']}"]
    paths = set()
    for f in files:
        paths.add(f["filename"])
        if f.get("previous_filename"):
            paths.add(f["previous_filename"])
    submodules = _submodule_paths()
    for path in sorted(paths):
        if path == ".gitmodules" or any(path == s or path.startswith(s + "/") for s in submodules):
            blockers.append(f"`{path}` is a submodule change")
        elif not _AUTO_MERGE_TEST_PATHS.fullmatch(path):
            blockers.append(f"`{path}` is not a test")
    return blockers


def _update_auto_merge(info, approved):
    """Put the PR into the merge queue when the app approved its head commit and `_auto_merge_blockers` finds
    nothing, by enabling auto-merge for that commit: GitHub adds the PR to the merge queue once the required
    checks pass. Otherwise undo what the app did earlier: a later commit that is not approved, or is no longer
    small and test-only, must not be merged by an auto-merge that the app enabled. Auto-merge enabled by
    somebody else is never touched. Called while the app's approval of an earlier commit is still in place,
    so the app's login is known from its review."""
    repo = _pr_repository(info)
    owner, name = repo.split("/")
    variables = {"owner": owner, "name": name, "number": int(info.pr_number)}
    data = GH._gh_graphql_json(_AUTO_MERGE_QUERY, variables)["data"]["repository"]
    pr = data["pullRequest"]
    if pr["headRefOid"] != info.sha:
        print(f"Commit {info.sha} is superseded by the PR head {pr['headRefOid']}, keeping the auto-merge state")
        return

    own_logins = {
        r["author"]["login"]
        for r in pr["latestOpinionatedReviews"]["nodes"]
        if r["viewerDidAuthor"] and r.get("author")
    }
    auto_merge_by = ((pr.get("autoMergeRequest") or {}).get("enabledBy") or {}).get("login")
    enqueued_by = ((pr.get("mergeQueueEntry") or {}).get("enqueuer") or {}).get("login")

    if approved:
        blockers = _auto_merge_blockers(repo, info, pr, data["defaultBranchRef"]["name"])
        if not blockers:
            if auto_merge_by or enqueued_by:
                print(f"Auto-merge is already enabled by {auto_merge_by or enqueued_by}")
                return
            print(f"Enabling auto-merge for commit {info.sha}: the PR is small and changes only tests")
            GH.do_command_with_retries(
                shlex.join(
                    ["gh", "pr", "merge", str(info.pr_number), "--repo", repo, "--auto", "--match-head-commit", info.sha]
                ),
                strict=True,
            )
            return
        print("Not adding the PR to the merge queue automatically:\n" + "\n".join(f"- {b}" for b in blockers))

    if enqueued_by and enqueued_by in own_logins:
        print(f"Removing the PR from the merge queue, it was added by {enqueued_by}")
        GH._gh_graphql_json(
            "mutation($id: ID!) { dequeuePullRequest(input: {id: $id}) { clientMutationId } }", {"id": pr["id"]}
        )
    if auto_merge_by and auto_merge_by in own_logins:
        print(f"Disabling auto-merge, it was enabled by {auto_merge_by}")
        GH.do_command_with_retries(
            shlex.join(["gh", "pr", "merge", str(info.pr_number), "--repo", repo, "--disable-auto"]),
            strict=True,
        )


def _update_approval_once(info, cyber_risk_flagged):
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

    if cyber_risk_flagged:
        print("Not approving: a review session was stopped as a cybersecurity risk")
    elif _review_approves():
        if any((r.get("commit") or {}).get("oid") == info.sha for r in own_approvals):
            print(f"Commit {info.sha} is already approved")
        else:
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
        _update_auto_merge(info, approved=True)
        return

    # Before the dismissals below, while the app's login is still known from its approval.
    _update_auto_merge(info, approved=False)

    for r in own_approvals:
        print(f"Dismissing approval {r['databaseId']}: the review no longer approves the PR")
        GH.api(
            f"/repos/{repo}/pulls/{info.pr_number}/reviews/{r['databaseId']}/dismissals",
            method="PUT",
            payload={
                "event": "DISMISS",
                "message": "AI review of a later commit does not approve the PR, see the `AI Review` comment.",
            },
            strict=True,
            retries=1,
        )


def _update_approval(info, cyber_risk_flagged):
    """Run `_update_approval_once` until it succeeds. Each attempt re-reads the reviews, so a write that GitHub
    applied but answered with an error is not sent again. Raises on persistent failure, failing the job."""
    for attempt in range(1, APPROVAL_ATTEMPTS + 1):
        try:
            _update_approval_once(info, cyber_risk_flagged)
            return
        except Exception as e:  # noqa: BLE001 - a GitHub 5xx burst can outlast the retries of one call
            if attempt == APPROVAL_ATTEMPTS:
                raise
            delay = min(15 * 2 ** (attempt - 1), 120)
            print(f"WARNING: Approval update attempt {attempt}/{APPROVAL_ATTEMPTS} failed: {e}, retrying in {delay}s")
            time.sleep(delay)


def _add_cyber_risk_note(flagged_sessions, review_model):
    """Put the sessions that the provider stopped as a cybersecurity risk at the top of `REVIEW_FILE`.

    A session is typically stopped when it reaches a memory-safety finding, which is then missing from
    the posted summary. Only the attempt and the model are listed: the partial output can describe an
    unfixed vulnerability, and the PR may be public.
    """
    sessions = "\n".join(f"- attempt {attempt}: `{model}`" for attempt, model in flagged_sessions)
    note = f"""\
##### ⚠️ Review sessions stopped as a cybersecurity risk
The model provider stopped these review sessions as a possible cybersecurity risk:
{sessions}

This summary comes from a session with `{review_model}`. A session is typically stopped when it reaches \
a memory-safety finding, and the finding is lost with it, so this review can miss a real defect. \
Please review the change in detail, and run the review internally with a model that has cyber access.

"""
    with open(REVIEW_FILE, encoding="utf-8") as f:
        lines = f.readlines()
    position = next((i + 1 for i, line in enumerate(lines) if line.startswith(REVIEW_HEADER)), 0)
    lines.insert(position, note)
    with open(REVIEW_FILE, "w", encoding="utf-8") as f:
        f.writelines(lines)


def _drop_stale_review_file():
    """Remove any leftover REVIEW_FILE so a prior attempt's artifact cannot
    be mistaken for the result of a later failed attempt."""
    if os.path.exists(REVIEW_FILE):
        try:
            os.unlink(REVIEW_FILE)
        except OSError as e:
            print(f"WARNING: Failed to remove stale {REVIEW_FILE}: {e}")


def _run_codex_once(prompt, model):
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


def _run(prompt, flagged_sessions):
    """Run the Codex agent with retries, then post the review comment.

    Each attempt re-fetches secrets and re-runs the agent. The attempt counts
    as success only if the subprocess exits 0 AND `REVIEW_FILE` was written
    with non-empty content.
    """
    last_error = None
    model = MODEL
    review_model = model
    # Make sure that the environment of this job is on disk before the agent can touch it.
    _Environment.get()
    environment_file = _Environment.file_name_static()
    with open(environment_file, "r", encoding="utf-8") as f:
        environment = f.read()
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            review_model = model
            try:
                result = _run_codex_once(prompt, model)
            finally:
                _restore_job_state(environment_file, environment)
            if CYBER_RISK_FLAG in result.info:
                flagged_sessions.append((attempt, model))
                print(f"WARNING: {model} flagged the review as a cybersecurity risk")
                if model != FALLBACK_MODEL:
                    print(f"Switching to {FALLBACK_MODEL}")
                    model = FALLBACK_MODEL
            elif model != FALLBACK_MODEL and attempt == MAX_ATTEMPTS - 1 and MODEL_AT_CAPACITY in result.info:
                print(f"WARNING: {model} is at capacity, the last attempt uses {FALLBACK_MODEL}")
                model = FALLBACK_MODEL
            if not result.is_ok():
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

    if flagged_sessions:
        _add_cyber_risk_note(flagged_sessions, review_model)

    # Post the summary from the job script so the job fails loudly if anything is broken.
    _post_review()


def review():
    info = Info()
    if not info.pr_number:
        print("Not a PR, skipping")
        return

    os.makedirs("./ci/tmp", exist_ok=True)
    prompt = _pre_review_prompt(info)
    flagged_sessions = []
    try:
        _run(prompt, flagged_sessions)
    except Exception:
        # A stopped session must not leave an earlier approval behind when the retries then fail.
        if flagged_sessions:
            _update_approval(info, cyber_risk_flagged=True)
        raise
    _update_approval(info, bool(flagged_sessions))


if __name__ == "__main__":
    status = Result.Status.OK
    info = ""
    try:
        review()
    except Exception as e:
        info = f"ERROR: {e}"
        print(info)
        traceback.print_exc()
        status = Result.Status.FAIL

    Result.create_from(status=status, info=info).complete_job()
