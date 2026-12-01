"""Dedicated ``PromQL Compliance`` job: fetch PR compliance JSON from S3, compare to master baseline, write comment payload for the post-hook."""

from __future__ import annotations

import json
import math
import sys
import traceback
import urllib.error
import urllib.request
from pathlib import Path
from typing import Optional

from ci.jobs.scripts.job_hooks.promql_compliance_s3 import (
    SUITE_COMPLIANCE,
    SUITE_EXTENDED,
    SUITE_NATIVE_HISTOGRAMS,
    fetch_baseline_from_s3,
    master_track_commits,
    result_url_for_pr_commit,
    suites_from_payload,
)
from ci.jobs.scripts.workflow_hooks.pr_labels_and_category import Labels
from ci.praktika.gh import GH
from ci.praktika.info import Info
from ci.praktika.result import Result

COMMENT_OUT = Path("./ci/tmp/promql_compliance_comment.json")

_EPS = 1e-4

_SUITE_TITLES = {
    SUITE_COMPLIANCE: "Prometheus compliance",
    SUITE_EXTENDED: "Extended support (upstream engine tests)",
    SUITE_NATIVE_HISTOGRAMS: "Native histograms (upstream engine tests)",
}


def _finish_ok(info: str = "") -> int:
    Result.create_from(status=Result.Status.OK, info=info).dump()
    return 0


def _finish_error(info: str) -> int:
    Result.create_from(status=Result.Status.ERROR, info=info).dump()
    return 1


def _http_get_json(url: str):
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "ClickHouse-CI-promql-compliance"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as e:
        if e.code in (403, 404):
            return None
        raise
    try:
        return json.loads(raw.decode("utf-8"))
    except json.JSONDecodeError as e:
        raise ValueError(f"malformed compliance JSON at {url}: {e}") from e


def _pr_has_comp_promql(info: Info) -> bool:
    labels = list(info.pr_labels or [])
    if Labels.COMP_PROMQL in labels:
        return True
    if info.is_local_run or not info.pr_number:
        return False
    try:
        remote_labels = GH.get_pr_labels(pr=info.pr_number)
        if Labels.COMP_PROMQL in remote_labels:
            return True
    except Exception:
        pass
    return False


_CASE_SET_META_KEYS = (
    "upstream_sha",
    "excluded_files",
    "excluded_native_histogram",
    "excluded_assertions",
)


def _suite_total(suite: dict) -> int:
    total = suite.get("total")
    if total is not None:
        return int(total)
    return int(suite["passed"]) + int(suite["failed"]) + int(suite["unsupported"])


def _suite_case_sets_match(current: dict, baseline: dict) -> bool:
    if _suite_total(current) != _suite_total(baseline):
        return False
    for key in _CASE_SET_META_KEYS:
        cur_val = current.get(key)
        base_val = baseline.get(key)
        if cur_val is not None and base_val is not None and cur_val != base_val:
            return False
    return True


def _suite_row(
    suite_id: str,
    current: dict,
    baseline: Optional[dict],
    *,
    from_zero: bool = False,
) -> dict:
    new_pct = float(current["pct"])
    cur_passed = int(current["passed"])
    cur_failed = int(current["failed"])
    cur_unsup = int(current["unsupported"])
    if not math.isfinite(new_pct):
        raise ValueError(f"non-finite pct in suite {suite_id}")
    if (
        baseline is not None
        and not from_zero
        and not _suite_case_sets_match(current, baseline)
    ):
        baseline = None
    row = {
        "id": suite_id,
        "title": _SUITE_TITLES.get(suite_id, suite_id),
        "has_baseline": baseline is not None,
        "new_pct": new_pct,
        "cur_passed": cur_passed,
        "cur_failed": cur_failed,
        "cur_unsup": cur_unsup,
        "excluded_native_histogram": int(current.get("excluded_native_histogram") or 0),
        "excluded_assertions": int(current.get("excluded_assertions") or 0),
        "upstream_sha": current.get("upstream_sha"),
    }
    if baseline is None:
        row.update(
            {
                "base_pct": None,
                "base_passed": None,
                "base_failed": None,
                "base_unsup": None,
                "delta": None,
            }
        )
        return row
    base_pct = float(baseline["pct"])
    if not math.isfinite(base_pct):
        raise ValueError(f"non-finite baseline pct in suite {suite_id}")
    row.update(
        {
            "base_pct": base_pct,
            "base_passed": int(baseline["passed"]),
            "base_failed": int(baseline["failed"]),
            "base_unsup": int(baseline["unsupported"]),
            "delta": new_pct - base_pct,
        }
    )
    return row


def main() -> int:
    info = Info()

    if info.pr_number <= 0:
        print(
            "PromQL compliance job: not a PR run; "
            "master baseline upload is handled by integration-test upload hook."
        )
        return _finish_ok("Not a PR run.")

    if not _pr_has_comp_promql(info):
        print(f"PromQL compliance job: PR not labeled '{Labels.COMP_PROMQL}', skip.")
        return _finish_ok(f"PR not labeled '{Labels.COMP_PROMQL}'.")

    sha = (info.sha or "").strip()
    if len(sha) != 40:
        print(f"PromQL compliance job: unexpected SHA [{sha!r}], skip.")
        return _finish_ok("Unexpected commit SHA.")

    url = result_url_for_pr_commit(info.pr_number, sha)
    try:
        new = _http_get_json(url)
    except Exception as e:
        print(f"PromQL compliance job: failed to fetch PR compliance JSON from S3: {e}")
        traceback.print_exc()
        return _finish_error(f"Failed to fetch PR compliance JSON: {e}")

    if new is None:
        print(
            f"PromQL compliance job: no PR-scoped JSON in S3 at {url} "
            "(integration batches were cached, filtered, or skipped, or the "
            "batch did not run test_compliance)."
        )
        return _finish_ok(f"No PR compliance JSON in S3 at {url}; nothing to report.")

    new_suites = suites_from_payload(new)
    if SUITE_COMPLIANCE not in new_suites:
        print("PromQL compliance job: result JSON missing compliance suite")
        return _finish_error("Result JSON missing compliance suite.")

    commits = master_track_commits(info)
    base, s3_sha = fetch_baseline_from_s3(commits)
    if base is not None and s3_sha:
        baseline_source = f"S3 master `{s3_sha[:9]}`"
        from_zero = False
        base_suites = suites_from_payload(base)
    else:
        baseline_source = "none on S3 (baseline 0; see note below)"
        from_zero = True
        s3_sha = None
        base_suites = {}

    try:
        rows = []
        for suite_id in (SUITE_COMPLIANCE, SUITE_EXTENDED, SUITE_NATIVE_HISTOGRAMS):
            current = new_suites.get(suite_id)
            if current is None:
                continue
            baseline = base_suites.get(suite_id)
            if suite_id == SUITE_COMPLIANCE and from_zero:
                baseline = {
                    "pct": 0.0,
                    "passed": 0,
                    "failed": 0,
                    "unsupported": 0,
                }
            elif suite_id != SUITE_COMPLIANCE and from_zero:
                baseline = None
            rows.append(_suite_row(suite_id, current, baseline, from_zero=from_zero))
    except (KeyError, TypeError, ValueError) as e:
        print(
            "PromQL compliance job: invalid result or baseline "
            f"(missing keys or non-numeric pct/counts): {e}"
        )
        return _finish_error(f"Invalid numeric fields in result/baseline: {e}")

    payload = {
        "baseline_source": baseline_source,
        "from_zero": from_zero,
        "s3_sha": s3_sha,
        "result_json_url": url,
        "suites": rows,
    }

    COMMENT_OUT.parent.mkdir(parents=True, exist_ok=True)
    with open(COMMENT_OUT, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
        f.write("\n")

    print(f"PromQL compliance job: wrote comment payload to {COMMENT_OUT}")
    return _finish_ok("Wrote comment payload for post-hook.")


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        traceback.print_exc()
        sys.exit(1)
