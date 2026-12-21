"""Check incremental rebuild scope independently of the advisory build profile diff."""

import datetime
import gzip
import json
import re
import urllib.parse
import urllib.request
from collections import defaultdict, deque
from pathlib import Path

from ci.jobs.scripts.header_dependencies import SNAPSHOT
from ci.jobs.scripts.relocation_headroom import master_report
from ci.praktika.gh import GH
from ci.praktika.info import Info
from ci.praktika.result import Result
from ci.praktika.settings import Settings

WARN = 100
ACKNOWLEDGE = 500
APPROVE = 1000
REVIEW_MARKER = "header-dependencies-ok"
COMMENT_TAG = "header-dependencies"
REFERENCE_JOB = "Build (arm_release_performance_reference)"


def baseline(info):
    """Only compare against an ancestor of this PR, built with the PR's flags."""
    commits = info.get_kv_data("master_track_commits_sha")
    if not commits:
        raise RuntimeError("Missing master parent history")
    for sha in commits:
        report = master_report(sha, REFERENCE_JOB)
        if not report or report["status"] != Result.Status.OK:
            continue
        for row in report["results"]:
            if row["name"] != "Header dependencies":
                continue
            endpoint = Settings.S3_BUCKET_TO_HTTP_ENDPOINT[Settings.S3_REPORT_BUCKET]
            (url,) = row["links"]
            if not url.startswith(f"https://{endpoint}/REFs/master/{sha}/") or not url.endswith("/" + SNAPSHOT):
                raise ValueError(f"Unexpected dependency snapshot URL for {sha}")
            with urllib.request.urlopen(url, timeout=30) as response:
                return sha, json.loads(gzip.decompress(response.read()))
        # The nearest successful build predates collection.
        return sha, None
    raise RuntimeError("No successful reference build on the PR's master parent chain")


def increases(base, pr):
    # The reference builds every object, including targets the PR never builds.
    # Index the two sides independently because Ninja's completion order differs.
    if not base["headers"] or not pr["headers"]:
        raise ValueError("Empty header dependency snapshot")
    common = set(base["targets"]).intersection(pr["targets"])
    if not common:
        raise ValueError("No matching compilation targets")

    def counts(data):
        mask = sum(1 << i for i, name in enumerate(data["targets"]) if name in common)
        return {name: (int(bits, 16) & mask).bit_count() for name, bits in data["headers"].items()}

    before, after = counts(base), counts(pr)
    # A new header has no previous rebuild scope. Its existing dependencies
    # still count, including ones reached through a newly added wrapper.
    changes = [
        (after[name] - before[name], name, before[name], after[name])
        for name in before.keys() & after.keys()
        if after[name] - before[name] >= WARN
    ]
    return sorted(changes, key=lambda row: (-row[0], row[1]))


def new_consumers(base, pr, header):
    def consumers(data):
        mask = int(data["headers"][header], 16)
        return {name for i, name in enumerate(data["targets"]) if (mask >> i) & 1}

    return (consumers(pr) - consumers(base)).intersection(base["targets"])


def added_paths(base, pr, header):
    """Explain a measured increase with paths from edited headers, through any new wrappers."""
    parents = defaultdict(list)
    for name, children in pr["includes"].items():
        for child in children:
            parents[child].append(name)
    queue = deque([(header,)])
    seen = {header}
    while queue:
        path = queue.popleft()
        for parent in sorted(parents[path[0]]):
            if parent in seen:
                continue
            seen.add(parent)
            candidate = (parent, *path)
            if parent in base["headers"] and path[0] not in base["includes"].get(parent, []):
                yield candidate
            elif len(candidate) < 6:
                queue.append(candidate)


def acknowledged(info, delta):
    """Acknowledge on this head. For the largest increases the review must also approve."""
    raw = GH.get_output_with_retries(
        ["gh", "api", f"repos/{info.repo_name}/pulls/{info.pr_number}/reviews", "--paginate", "--jq", ".[] | @json"],
        strict=True,
    )
    decisions = {}
    for line in raw.splitlines():
        review = json.loads(line)
        user = review["user"]
        if not user or user["type"] != "User" or user["login"] == info.user_name:
            continue
        if review["author_association"] not in ("OWNER", "MEMBER", "COLLABORATOR"):
            continue
        state = review["state"]
        marked = REVIEW_MARKER in (review["body"] or "").splitlines()
        if state == "COMMENTED" and (not marked or delta >= APPROVE):
            continue
        decisions[user["login"]] = review["commit_id"] == info.sha and marked and state in ("APPROVED", "COMMENTED")
    return any(decisions.values())


def code(name):
    # File names in a PR are untrusted Markdown.
    return "`" + re.sub(r"[^a-zA-Z0-9_./+-]", "?", name)[:120] + "`"


def rebuild_cost(info, sha, base, pr, header):
    """Put the largest increase in context without making the verdict depend on cache hits."""
    added = new_consumers(base, pr, header)
    durations = base["compile_ms"] | pr["compile_ms"]
    measured = [durations[t] for t in added if t in durations]
    cost = ""
    if measured:
        minutes = sum(measured) / 60000
        cost = (
            f"Of the {len(added):,} new consumers of {code(header)}, {len(measured):,} had uncached compile times "
            f"totalling {minutes:.1f} compiler-minutes. "
        )
    since = datetime.datetime.fromisoformat(info.event_time.replace("Z", "+00:00")) - datetime.timedelta(days=30)
    params = urllib.parse.urlencode({"path": header, "sha": sha, "since": since.isoformat(), "per_page": 100})
    count = GH.get_output_with_retries(
        ["gh", "api", f"repos/{info.repo_name}/commits?{params}", "--jq", "length"],
    )
    # An unavailable edit history must not turn a warning into a blocking verdict.
    if not count.strip():
        return cost + "Header edit history unavailable."
    edits = int(count)
    return cost + (
        f"{code(header)} changed {'at least ' if edits == 100 else ''}{edits} "
        f"{'time' if edits == 1 else 'times'} in the 30 days preceding this PR run."
    )


def describe(base, pr, changes):
    lines = [
        "| Header | Master | PR | Extra translation units |",
        "|---|---:|---:|---:|",
    ]
    for delta, header, before, after in changes[:10]:
        lines.append(f"| {code(header)} | {before:,} | {after:,} | +{delta:,} |")
    if len(changes) > 10:
        lines.append(f"\n{len(changes) - 10} more headers exceed the warning threshold.")
    header = changes[0][1]
    added = new_consumers(base, pr, header)
    mask = sum(1 << i for i, t in enumerate(pr["targets"]) if t in added)
    paths = sorted(
        added_paths(base, pr, header),
        key=lambda path: -(int(pr["headers"][path[0]], 16) & mask).bit_count(),
    )
    if paths:
        lines += ["", "New include paths to the first header", ""]
        lines += ["- " + " → ".join(map(code, path)) for path in paths[:5]]
    lines += ["", "Consider a forward declaration or moving the include to an implementation file."]
    return "\n".join(lines)


def check(info):
    with gzip.open(Path(Settings.INPUT_DIR) / SNAPSHOT) as stream:
        pr = json.load(stream)
    sha, base = baseline(info)
    if base is None:
        return Result.Status.SKIPPED, f"Master {sha[:12]} predates header dependency collection", ""
    changes = increases(base, pr)
    if not changes:
        return Result.Status.OK, f"No header gained {WARN} or more translation units vs {sha[:12]}", ""
    delta, name, _, _ = changes[0]
    summary = f"Editing {code(name)} rebuilds {delta:,} additional translation units"
    body = [
        f"### ⚠️ Header dependencies · `{info.sha[:12]}` vs master `{sha[:12]}`",
        "",
        summary + ".",
        "",
        describe(base, pr, changes),
    ]
    body += ["", rebuild_cost(info, sha, base, pr, name)]
    if delta >= ACKNOWLEDGE:
        action = "approve" if delta >= APPROVE else "acknowledge"
        if not acknowledged(info, delta):
            instruction = (
                f"To {action} this increase, a repository member or collaborator must submit "
                + ("an approving review" if delta >= APPROVE else "a review")
                + f" on this commit with `{REVIEW_MARKER}` on its own line, then re-run this job."
            )
            body += ["", instruction]
            return Result.Status.FAIL, summary + ". " + instruction, "\n".join(body)
        body += ["", "A reviewer accepted this increase on this commit."]
    return Result.Status.OK, summary, "\n".join(body)


def main():
    info = Info()
    try:
        status, summary, body = check(info)
    except Exception:
        # An old warning would otherwise appear to describe the current head.
        GH.post_updateable_comment(
            comment_tags_and_bodies={COMMENT_TAG: f"Header dependencies could not be compared for `{info.sha[:12]}`."},
            only_update=True,
        )
        raise
    if body:
        info.add_workflow_warning(summary)
    # Share the build profile comment, preserving the other job's section.
    tags = {"build-profile-diff": None, COMMENT_TAG: body} if body else {COMMENT_TAG: ""}
    GH.post_updateable_comment(comment_tags_and_bodies=tags, only_update=not body)
    print(body)
    Result.create_from(status=status, info=summary).complete_job()


if __name__ == "__main__":
    main()
