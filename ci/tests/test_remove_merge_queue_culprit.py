import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from ci.jobs.scripts.job_hooks.remove_merge_queue_culprit import MergeQueue


@pytest.mark.parametrize(
    "status, conclusion, expected",
    [
        ("completed", "skipped", MergeQueue.Verdict.NOT_PASSED),
        ("completed", "failure", MergeQueue.Verdict.NOT_PASSED),
        ("completed", "success", MergeQueue.Verdict.PASSED),
        ("in_progress", None, MergeQueue.Verdict.PENDING),
    ],
)
def test_base_verdict_with_unrelated_success(status, conclusion, expected):
    job = "Build (amd_freebsd)"
    base_run = {
        "status": status,
        "jobs": [
            {"name": "Fast test", "status": "completed", "conclusion": "success"},
            {"name": job, "status": status, "conclusion": conclusion},
        ],
    }
    assert MergeQueue.base_verdict(base_run, job) == expected
