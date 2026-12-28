from dataclasses import dataclass, replace


@dataclass(frozen=True)
class SelectionConfig:
    version: str = "precise-coverage-v7"
    path_version: str = "repo-relative-v1-with-dotted-compatibility"
    narrow_region_max_lines: int = 40
    max_precise_region_owners: int = 150
    max_selected_tests_temporary: int = 250
    # Summed measured duration of the coverage-ranked tests a job runs besides its
    # mandatory ones; 0 limits them by the count `max_selected_tests_temporary` instead.
    coverage_time_budget_ms: int = 0
    selection_target: int = 100
    # Only the newest healthy export of each shard. The exports run nightly, one revision of
    # `master` each, and a region is keyed by its line numbers in that revision. In the `src/`
    # files changed in between, 67% of the regions of an export two days older had line
    # numbers the newest export no longer has (0.3% in the unchanged files, the run-to-run
    # noise), so older exports matched the changed lines of a pull request against code that
    # has since moved, and added almost nothing else (shard 1/8, 2026-12-19 vs 2026-12-21).
    coverage_run_count: int = 1
    coverage_search_days: int = 14
    coverage_max_age_hours: int = 72
    coverage_settle_hours: int = 1
    # A coverage export is stamped when its job finishes, hours after the
    # `master` revision it ran on was checked out (build, queueing, tests). The
    # merge-queue check of the tests changed on `master` assumes no export is
    # older than its revision by more than this, and fails when one is.
    coverage_revision_lag_hours: int = 24
    # The coverage export of a job is written this close to the end of the job
    # (it is followed only by the upload of the job's results).
    snapshot_job_end_slack_minutes: int = 30
    coverage_shards: int = 8
    min_exported_tests_per_shard: int = 100
    # Timestamps whose exported tests are counted per snapshot query.
    snapshot_batch_timestamps: int = 5
    # Per-attempt timeout of the snapshot queries; the default 60 s is too
    # short while the coverage export is inserting.
    snapshot_query_timeout_sec: int = 180
    # The snapshot queries only read settled exports, so their results do not
    # change and can be shared by all jobs and pull requests.
    snapshot_query_cache_ttl_sec: int = 3600
    # A refused CIDB connection is retried this long, then the targeted job skips.
    cidb_refused_retry_sec: int = 180
    hunk_context_weight: float = 0.5
    # A changed hunk that overlaps no coverage region is attributed to the tests that
    # own both the nearest region before it and the nearest region after it, when both
    # are at most this many lines away. The exported regions omit straight-line code
    # between branches (`src/Common/CoverageRegions.cpp` keeps one region per
    # counter), so a change there otherwise matches only its context lines. 0 disables.
    bracket_gap_lines: int = 0
    # Rows of `checks_coverage_lines` that belong to this kind of test.
    coverage_check_name_like: str = "Stateless%per_test_coverage%"
    coverage_test_name_pattern: str = "^[0-9]{5}_"
    # A failed GitHub API read of the selection is retried this long, then the targeted job skips.
    github_retry_sec: int = 180
    # Coverage queries are split by file into queries of at most this size: CIDB
    # rejects queries over 256 KiB (`max_query_size`), and smaller ones run faster.
    coverage_query_max_bytes: int = 32 * 1024


SELECTION_CONFIG = SelectionConfig()

# Integration tests are covered per module (e.g. `test_storage_s3/test.py`), see
# `ci/jobs/scripts/integration_coverage_export.py`. A shard holds 100-200 modules,
# and the targeted job runs its selection once, so it takes fewer tests.
INTEGRATION_SELECTION_CONFIG = replace(
    SELECTION_CONFIG,
    version="precise-coverage-v8-integration",
    max_selected_tests_temporary=100,
    coverage_time_budget_ms=90 * 60 * 1000,
    bracket_gap_lines=40,
    min_exported_tests_per_shard=50,
    coverage_check_name_like="Integration%per_test_coverage%",
    coverage_test_name_pattern="^test_",
)
