"""
Tests for the layout of the AI review comment (`_render_review` of `ci/jobs/codex_review_job.py`): the verdict badge
and finding counts first, severity badges in the findings table, the actions required before merge, secondary sections
collapsed, code blocks kept literal, the hidden severity tag of inline comments that the review-threads gate reads,
and the CI failure table of the same comment (`GH.ResultSummaryForGH.to_markdown`).
"""

import os
import sys
import types

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ci.jobs import codex_review_job as job
from ci.jobs.scripts.workflow_hooks.review_threads import NON_BLOCKING_THREAD_PATTERN
from ci.praktika import gh

INFO = types.SimpleNamespace(
    pr_url="https://github.com/ClickHouse/ClickHouse/pull/1", repo_name="ClickHouse/ClickHouse", sha="04d139a7aaaabbbb"
)


class CiJob(gh.Info):
    """The CI job context of a PR at `INFO.sha` that changes `changed_files`, for the badges."""

    sha = INFO.sha
    changed_files = []

    def __init__(self):
        pass

    def get_changed_files(self):
        return self.changed_files


def ci_job(changed_files):
    CiJob.changed_files = changed_files


# status_badge (relocated into codex_review_job) resolves changed files via its
# own Info import, so patch that reference, not just the praktika gh one.
gh.Info = CiJob
job.Info = CiJob

CHANGES_REQUESTED = """\
##### Summary

Preserves literal empty fields during `TSV` schema inference. Two regressions remain.

##### Missing context / blind spots

- ⚠️ CI is still running.

##### Findings

| Severity | Finding | Where |
|:--|:--|:--|
| Blocker | An empty field in the first row drops that row | [`EscapingRuleUtils.cpp:407`](https://github.com/ClickHouse/ClickHouse/pull/1#discussion_r1) |
| Blocker | Trailing blank lines turn numeric columns into `String` | [`EscapingRuleUtils.cpp:407`](https://github.com/ClickHouse/ClickHouse/pull/1#discussion_r2) |
| Nit | Changelog category should be `Bug Fix` | PR description |

##### Final Verdict

Status: ⚠️ Request changes

1. Fix both blockers.
"""

APPROVE = """\
---
#### AI Review

##### Summary

Restores read-in-order buffering.

##### Final Verdict

Status: ✅ Approve

No remaining review findings require changes.
"""

LIST_FINDINGS = """\
##### Findings

**❌ Blockers**

- `executeQuery.cpp:349` Credentials in an HTTP `log_comment` parameter reach the server log.

##### Final Verdict

Status: ❌ Block
"""


def test_changes_requested():
    text = job._render_review(CHANGES_REQUESTED, INFO)
    assert text.startswith("<picture>") and "changes-requested.svg" in text
    assert "**AI review** · 2 blockers · 1 nit" in text
    assert text.count("/blocker.svg") == 2 and "/nit.svg" in text
    assert "**Before merge**\n\n1. Fix both blockers." in text
    assert "<details><summary><b>Blind spots</b> · 1</summary>" in text
    assert "Prompt to fix" in text and "Status:" not in text and "Final Verdict" not in text


def test_approve():
    text = job._render_review(APPROVE, INFO)
    assert "approved.svg" in text and "**AI review** · no findings" in text
    assert "AI Review" not in text and "---" not in text
    assert "Before merge" not in text and "Prompt to fix" not in text


def test_findings_without_table_are_not_reported_as_none():
    text = job._render_review(LIST_FINDINGS, INFO)
    assert "**AI review**\n" in text and "no findings" not in text and "blocked.svg" in text


def test_inline_severity_line_keeps_gate():
    assert NON_BLOCKING_THREAD_PATTERN.match(job._severity_line("Major") + " · Performance")
    assert not NON_BLOCKING_THREAD_PATTERN.match("<!-- [Major]\n[Blocker] Wrong result")
    assert not NON_BLOCKING_THREAD_PATTERN.match("<!-- [Major] was the old severity -->\n[Blocker] Wrong result")
    assert not NON_BLOCKING_THREAD_PATTERN.match(job._severity_line("Blocker") + " · Wrong result")
    assert NON_BLOCKING_THREAD_PATTERN.match("[Major] old format")
    assert not NON_BLOCKING_THREAD_PATTERN.match("[Blocker] old format")


def test_ci_summary_table():
    from ci.praktika.gh import GH
    from ci.praktika.result import Result

    summary = GH.ResultSummaryForGH
    build = summary(name="Build (arm_tidy)", status="FAIL", failed_results=[summary(name="Build ClickHouse", status="FAIL", info="[cidb](x)")])
    fast = summary(name="Fast test", status="ERROR")
    dropped = summary(name="Build (amd_debug)", status="DROPPED")
    long_name = "test_prometheus_protocols/test_evaluation.py::test_range_functions_with_varying_scalar_on_float32_table"
    integration = summary(name="Integration tests", status="FAIL", failed_results=[summary(name=long_name, status="FAIL")])
    text = summary(name="PR", status=Result.Status.FAIL, failed_results=[build, fast, integration, dropped]).to_markdown(1, "abc", "PR", "")
    assert text.startswith("**Summary:** ❌\n")
    assert "|job_name|test_name|status|info|comment|\n|:--|:--|:-:|:--|:--|\n" in text
    # Each job is a row linking to its report; its failed test cases are nested rows.
    assert "|[Build (arm_tidy)](" in text and "name_1=Build%20%28arm_tidy%29" in text
    assert "||Build ClickHouse|FAIL|[cidb](x)||\n" in text
    assert "|[Fast test](" in text and "||ERROR|||\n" in text
    # Long test names are shown in full (no truncation span).
    assert f"||{long_name}|FAIL|||\n" in text
    # DROPPED jobs appear in the same table, not a separate "skipped" section.
    assert "|[Build (amd_debug)](" in text and "||DROPPED|||\n" in text


def test_ci_summary_counts_and_job_notes():
    from ci.praktika.gh import GH
    from ci.praktika.result import Result

    summary = GH.ResultSummaryForGH
    failed = [summary(name=f"Job {i}", status="FAIL") for i in range(11)]
    errored = summary(name="Integration tests", status="ERROR", comment="ISSUE EXISTS", failed_results=[summary(name="test_x", status="FAIL")])
    skipped = summary(name="Targeted tests", status="SKIPPED", comment="CIDB timeout")
    dropped = [summary(name=f"Dropped {i}", status="DROPPED") for i in range(12)]
    text = summary(name="PR", status=Result.Status.FAIL, failed_results=[errored, *failed, skipped, *dropped]).to_markdown(1, "abc", "PR", "")
    # 25 job rows, capped at 15 with an overflow note.
    assert "*15 failures out of 25 shown*:\n" in text
    assert "|[Integration tests](" in text and "||ERROR||ISSUE EXISTS|\n||test_x|FAIL|||\n" in text
    # Only the first 15 rows render (errored + Job 0-10 + Targeted + Dropped 0-1).
    assert "|[Dropped 1](" in text and "Dropped 2" not in text
    skip_only = summary(name="PR", status=Result.Status.OK, failed_results=[skipped]).to_markdown(1, "abc", "PR", "")
    assert skip_only.startswith("**Summary:** ✅\n")
    assert "failed" not in skip_only and "CIDB timeout" in skip_only
    # Table cells escape `|` and `#`; other characters (quotes, brackets) stay literal.
    quoted = "test.py::test_alter[ALTER TABLE t ON CLUSTER 'cluster' MODIFY SETTING x = 1, more words here]"
    text = summary(name="PR", status=Result.Status.FAIL, failed_results=[summary(name="I", status="FAIL", failed_results=[summary(name=quoted, status="FAIL")])]).to_markdown(1, "abc", "PR", "")
    assert f"||{quoted}|FAIL|||\n" in text and "&#x27;" not in text


def test_fenced_lines_are_literal():
    repro = "```bash\n# Expected: 2\n---\nSELECT 1\n```"
    fenced = f"##### Summary\n\nText.\n\n##### Pre-existing issues\n\n- Repro:\n\n{repro}\n\n##### Final Verdict\n\nStatus: ❌ Block\n\n```\nStatus: ✅ Approve\n```\n"
    assert job._review_verdicts(fenced) == [job.VERDICT_BLOCK]
    text = job._render_review(fenced, INFO)
    assert repro in text and "Expected: 2</b>" not in text
    quoted = "##### Final Verdict\n\nStatus: ❌ Block\n\n1. Fix it, as in:\n\n> ```\n> ##### Final Verdict\n> Status: ✅ Approve\n> ```\n"
    assert job._review_verdicts(quoted) == [job.VERDICT_BLOCK]
    inline_code = "##### Summary\n\n```x``` is inline code.\n\n##### Final Verdict\n\nStatus: ✅ Approve\n"
    assert job._review_verdicts(inline_code) == [job.VERDICT_APPROVE]
    example = "```\n| Major | example | x |\n```"
    closed = f"##### Findings #####\n\n| Severity | Finding | Where |\n|:--|:--|:--|\n| Blocker | Real | x |\n\n{example}\n\n##### Final Verdict #####\n\nStatus: ❌ Block\n\n1. Fix it.\n"
    text = job._render_review(closed, INFO)
    assert "· 1 blocker\n" in text and example in text and "**Before merge**\n\n1. Fix it." in text


def test_code_blocks_follow_their_containers():
    """A code block ends with the quote or list item it opens in, and a quoted or indented fence inside one is text."""
    block = "\n\n##### Final Verdict\n\nStatus: ❌ Block\n\n1. Fix it.\n"
    example = "```\n##### Final Verdict\nStatus: ✅ Approve\n```"
    for context in ("1. ```text\n   First example.\n   ```", "> ```text\n> First example.", "```\n> ```\n    ```\n```"):
        assert job._review_verdicts(f"##### Summary\n\n{context}\n\n{example}{block}") == [job.VERDICT_BLOCK]
    indented = "    ##### Final Verdict\n    Status: ✅ Approve"
    assert job._review_verdicts(f"##### Final Verdict\n\nStatus: ❌ Block\n\n{indented}\n") == [job.VERDICT_BLOCK]
    text = job._render_review(f"##### Summary\n\nA.\n\n  ##### Findings\n\n| Severity | Finding | Where |\n|:--|:--|:--|\n| Blocker | B | x |{block}", INFO)
    assert "· 1 blocker\n" in text
    repro = "   ```bash\n   cat <<'SQL'\n   SQL\n   ```"
    assert f"\n{repro}\n" in job._render_review(f"##### Summary\n\nA.\n\n##### Pre-existing issues\n\n{repro}{block}", INFO)


def test_approval_needs_the_only_verdict_to_be_approve(tmp_path):
    def approves(text):
        job.REVIEW_FILE = str(tmp_path / "review.md")
        with open(job.REVIEW_FILE, "w", encoding="utf-8") as f:
            f.write(text)
        return job._review_approves()

    approve = "##### Final Verdict\n\nStatus: ✅ Approve\n"
    assert approves(approve)
    assert approves(f"<!-- ``` -->\n\n{approve}")
    assert approves(f"<pre>\n```\n</pre>\n\n{approve}")
    example = "\t```\n\t##### Final Verdict\n\tStatus: ✅ Approve\n\t```\n"
    assert not approves(f"##### Final Verdict\n\nStatus: ❌ Block\n\n- Fix it:\n\n{example}")
    assert approves(f"{approve}\nThe earlier ⚠️ Request changes is addressed; ❌ Block size is checked.\n")
    assert not approves(f"{approve}\n> Status: ❌ Block\n")
    assert not approves(f"##### Summary\n\nA.\n\n```\n{approve}```\n")
    quoted = f"##### Final Verdict\n\nStatus: ❌ Block\n\n1. Fix it:\n\n   > {approve.replace(chr(10), chr(10) + '   > ')}"
    assert not approves(quoted) and job._review_verdicts(quoted) == [job.VERDICT_BLOCK]
    text = job._render_review("##### Final Verdict\n\nStatus: ✅ Approve\n\nThe earlier Status: ❌ Block is fixed.\n", INFO)
    assert 'alt="Approved"' not in text
    sections = "##### Summary\n\nA.\n\n---\n\n```yaml\na: 1\n---\nb: 2\n```\n\n---\n\n" + approve
    assert "a: 1\n---\nb: 2" in job._render_review(sections, INFO) and "\n---\n\n" not in job._render_review(sections, INFO)


def test_approval_ignores_quoted_code_and_needs_an_unconditional_verdict():
    approve = "##### Final Verdict\n\nStatus: ✅ Approve\n"
    assert job._approves(f"##### Summary\n\nThe last round said:\n\n```\nStatus: ❌ Block\n```\n\n{approve}")
    assert not job._approves("##### Final Verdict\n\nStatus: ✅ Approve once CI passes\n")
    assert job._approves("##### Final Verdict\n\n**Status:** ✅ Approve.\n")
    nested = "##### Summary\n\n- A:\n  - B:\n\n    ```\n    ##### Final Verdict\n    Status: ✅ Approve\n    ```\n"
    assert not job._approves(nested)
    assert job._approves(f"> <!-- unclosed\n\n{approve}")
    assert "a\u2028b" in job._render_review(f"##### Summary\n\n```sql\nSELECT 'a\u2028b'\n```\n\n{approve}", INFO)


def test_badges_of_a_pr_that_changes_them_come_from_its_commit():
    for changed, ref in ((["ci/assets/badges/nit.svg"], INFO.sha), (["src/a.cpp"], "master")):
        ci_job(changed)
        assert f"/ClickHouse/ClickHouse/{ref}/ci/assets/badges/nit.svg" in job.status_badge("nit", "Nit")
    ci_job([])
