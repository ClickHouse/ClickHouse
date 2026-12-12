#!/usr/bin/env python3
"""Post a Slack alert when the nightly `libFuzzer tests` finds a failure it has not reported before.

Runs as a post hook of every `libFuzzer tests` shard, after the job script has written
its result. The same approach as `sqlancer_notify.py`, whose helpers it uses: alert on
NEW failures only, and answer "new" from CI DB itself.

A target is one report row whatever it found, so the row name cannot tell one failure
from another. Instead, `libfuzzer_test_check.py` appends a `fingerprint: ...` line per
failure (the target, the kind of report and the top frames of its stack) to the report
of every failed target, praktika stores that report as `test_context_raw` in CI DB, and
the fingerprints seen in the last days are extracted back from there. The query covers
all shards, because a target moves between shards when targets are added or removed.

A shard that produced no target results at all (the job broke before or while fuzzing)
is always alerted about: a lost night is worth a message every time.

Everything here is best-effort: no webhook, no network, a bad response - the script
says so and exits 0. A notification problem must never change a fuzzing run's verdict.
"""

import argparse
import json
import os
import sys
import traceback
import urllib.parse
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO_ROOT))

from ci.jobs.scripts import sqlancer_notify as notify  # noqa: E402
from ci.jobs.libfuzzer_test_check import FINGERPRINT_PREFIX  # noqa: E402
from ci.praktika.result import Result  # noqa: E402

# The shards are named `libFuzzer tests (i/N)`.
JOB_NAME_PREFIX = "libFuzzer tests"
# The fingerprint lines of a report, for `extractAll` in CI DB. Not `(.+)$`: `.` matches a
# newline in ClickHouse regular expressions.
FINGERPRINT_REGEX = "(?m)^" + FINGERPRINT_PREFIX + r"([^\n]+)"


def collect_failures(result: Result) -> list:
    """The failures of the target rows of the job result, in the format of `sqlancer_notify.slack_blocks`."""
    failures = {}
    for row in result.results:
        if row.status not in (Result.Status.FAIL, Result.Status.ERROR):
            continue
        lines = (row.info or "").splitlines()
        # The first finding (`<source>\t<reason>\t<test unit>\t<trace file>`), if any, as the message.
        shape = next(
            (lines[i + 1] for i, line in enumerate(lines[:-1]) if line == "New findings:"),
            f"{row.name}: {row.status}",
        )
        for line in lines:
            if not line.startswith(FINGERPRINT_PREFIX):
                continue
            fingerprint = line[len(FINGERPRINT_PREFIX):]
            failure = failures.setdefault(
                fingerprint,
                {"fingerprint": fingerprint, "count": 0, "message_shapes": [shape.replace("\t", " ")]},
            )
            failure["count"] += 1
    return list(failures.values())


def has_target_results(result: Result) -> bool:
    return any(row.name.endswith("_fuzzer") for row in result.results)


def known_fingerprints() -> set:
    """Fingerprints any `libFuzzer tests` shard has already reported in this stream, from CI DB."""
    pr_number, head_ref = notify.current_stream()
    query = (
        "SELECT DISTINCT arrayJoin(extractAll(test_context_raw, "
        f"{notify.sql_string(FINGERPRINT_REGEX)})) "
        f"FROM {notify.CI_DB_NAME}.{notify.CI_DB_TABLE} "
        f"WHERE startsWith(check_name, {notify.sql_string(JOB_NAME_PREFIX)}) "
        f"AND pull_request_number = {pr_number} "
        f"AND head_ref = {notify.sql_string(head_ref)} "
        f"AND check_start_time > now() - INTERVAL {notify.HISTORY_DAYS} DAY "
        f"AND test_status IN ('FAIL', 'ERROR') "
        f"AND position(test_context_raw, {notify.sql_string(FINGERPRINT_PREFIX)}) > 0"
    )
    url = f"{notify.CI_DB_READ_URL}/?" + urllib.parse.urlencode(
        {"user": notify.CI_DB_READ_USER, "default_format": "TSVRaw"}
    )
    status, body = notify.http_post(url, query.encode("utf-8"))
    if status != 200:
        raise RuntimeError(f"CI DB query failed with status {status}: {body[:200]}")
    return {line for line in body.splitlines() if line}


def post(job_name: str, new_failures: list, total: int, info: str, dry_run: bool) -> None:
    blocks = notify.slack_blocks(
        job_name, new_failures, {"findings": total, "distinct_failures": total}, info
    )
    webhook = os.getenv(notify.SLACK_WEBHOOK_ENV)
    if dry_run or not webhook:
        if not webhook:
            print(f"{notify.SLACK_WEBHOOK_ENV} not set - would have alerted about {len(new_failures)} failure(s)")
        print(json.dumps(blocks, indent=1))
        return
    status, body = notify.http_post(
        webhook,
        json.dumps({"blocks": blocks}).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    if status == 200:
        print(f"Alerted about {len(new_failures)} failure(s)")
    else:
        print(f"WARNING: Slack post failed: {status} {body[:200]}")


def run(args) -> None:
    if args.result:
        result = Result.from_file(args.result)
    else:
        result = Result.get()
    job_name = result.name
    info = f"status {result.status}"

    if not has_target_results(result):
        # Nothing was fuzzed, or the results were lost: no history check, alert every time.
        fingerprint = f"{job_name}: no fuzzing results"
        shape = (result.info or "").splitlines()[:1] or [f"job status {result.status}"]
        failure = {"fingerprint": fingerprint, "count": 1, "message_shapes": shape}
        post(job_name, [failure], 1, info, args.dry_run)
        return

    failures = collect_failures(result)
    if not failures:
        print("No failed targets - nothing to notify about")
        return

    try:
        seen = known_fingerprints()
        print(f"CI DB knows {len(seen)} libFuzzer failure fingerprint(s) from the last {notify.HISTORY_DAYS} days")
    except Exception as e:  # noqa: BLE001
        # Fail closed, as `sqlancer_notify.py` does: without the history every known
        # failure looks new, and one CI DB blip would post the whole backlog.
        print(f"WARNING: could not read failure history from CI DB ({e}) - skipping the alert")
        return

    new_failures = [f for f in failures if f["fingerprint"] not in seen]
    for failure in failures:
        state = "NEW" if failure["fingerprint"] not in seen else "known"
        print(f"  [{state}] {failure['fingerprint']}")
    if not new_failures:
        print("All failures are already known - no alert")
        return
    post(job_name, new_failures, len(failures), info, args.dry_run)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--result", help="result JSON file to read instead of the current job's result")
    parser.add_argument("--dry-run", action="store_true", help="print the message instead of posting it")
    args = parser.parse_args()
    try:
        run(args)
    except Exception:  # noqa: BLE001 - never fail the job over a notification
        print("WARNING: libFuzzer failure notification failed")
        traceback.print_exc()


if __name__ == "__main__":
    main()
