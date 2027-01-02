from praktika import Job, Workflow

from ci.defs.defs import (
    BASE_BRANCH,
    DOCKERS,
    SECRETS,
    ArtifactConfigs,
    ArtifactNames,
    JobNames,
    RunnerLabels,
)
from ci.defs.job_configs import HOST_NETWORK, JobConfigs, common_integration_test_job_config
from ci.jobs.scripts.workflow_hooks.filter_job import (
    PR_SINGLE_ARCH_SKIPPED_BUILDS,
    PR_SINGLE_ARCH_SKIPPED_JOBS,
    configure_performance_shards,
    configure_toolchain_builds,
    should_skip_job,
)
from ci.jobs.scripts.workflow_hooks.trusted import can_be_tested

# PR sanitizer jobs repeat tests related to the change to find intermittent failures.
# Debug and plain binary jobs run the full suite. Master keeps the full suite in
# every configuration; coverage-based targeting is specific to pull requests.
FUNCTIONAL_TESTS_JOBS = JobConfigs.functional_tests_pr_jobs

ALL_FUNCTIONAL_TESTS = [job.name for job in FUNCTIONAL_TESTS_JOBS]

CORE_BLOCKING_JOB_NAMES = [
    job.name
    for job in FUNCTIONAL_TESTS_JOBS
    if any(
        substr in job.name
        for substr in (
            "_debug, parallel",
            "_release, parallel",
            "_release, sequential",
            "_asan_ubsan, db disk, distributed plan, targeted",
        )
    )
] + [
    job.name
    for job in JobConfigs.unittest_jobs
]

# Starts right after its build, like the gate, but is not part of it: its coverage-based
# selection grows with the PR, and on the largest PRs it ran 100-160 minutes, which delayed
# stage 2 by up to an hour. It was the only failing gate job on 2.1% of PR commits, and stage 2
# has integration jobs of its own (the full `arm_release` run and the other targeted ones).
UNGATED_INTEGRATION_JOB_NAMES = [
    job.name
    for job in JobConfigs.integration_test_targeted_pr_jobs
    if "_asan_ubsan, db disk, targeted" in job.name
]

STYLE_AND_FAST_TESTS = [
    JobNames.STYLE_CHECK,
    JobNames.FAST_TEST,
    *[j.name for j in JobConfigs.tidy_build_arm_jobs],
]

CODE_REVIEW_BLOCKING_JOBS = [
    JobNames.STYLE_CHECK,
]

# The build jobs wait for the AI `Code Review` on top of the preliminary checks: while the PR
# has unresolved blocking review threads the review job turns red, and GitHub Actions then skips
# every job whose `needs` sees that failure. Gating the builds therefore drops the whole expensive
# matrix (every test consumes a build artifact, so it transitively needs the build and the review),
# so it does not run on code that is going to change again. A resolved review (or the
# `ignore-unresolved-threads` label) turns the job green and releases the matrix; see
# `ci/jobs/codex_review_job.py` and `.github/workflows/rerun_on_review_threads.yml`.
BUILD_GATE_JOBS = STYLE_AND_FAST_TESTS + [JobNames.CODE_REVIEW]

REGULAR_BUILD_NAMES = [job.name for job in JobConfigs.build_jobs]

WINDOWS_BUILD_JOB = next(
    job for job in JobConfigs.special_build_jobs if "(amd_windows)" in job.name
)

SPECIAL_BUILD_JOBS_EXCEPT_WINDOWS = [
    job for job in JobConfigs.special_build_pr_jobs if job.name != WINDOWS_BUILD_JOB.name
]

PLAIN_FUNCTIONAL_TEST_JOB = [
    j for j in JobConfigs.functional_tests_jobs if "amd_debug, parallel" in j.name
][0]

# Pull requests run the integration tests only in targeted jobs (the changed tests, the
# tests covering the changed lines and the tests that failed in the PR before, each run
# once), except for the full `arm_release` run below and, with the `ci-coverage` or
# `ci-llvm-coverage` label, the full LLVM coverage run and the tests excluded from it.
INTEGRATION_TARGETED_JOBS = JobConfigs.integration_test_targeted_pr_jobs

# The LLVM coverage jobs run in pull requests only with the `ci-coverage` or `ci-llvm-coverage`
# label (see `should_skip_job`); by default these `arm_release` jobs run the same configurations instead.
# Master runs the coverage jobs on every commit.
FUNCTIONAL_COVERAGE_REPLACEMENT_JOBS = (
    JobConfigs.functional_tests_arm_release_coverage_replacement_pr_jobs
)
INTEGRATION_COVERAGE_REPLACEMENT_JOBS = (
    JobConfigs.integration_test_arm_release_coverage_replacement_pr_jobs
)

PLAIN_INTEGRATION_TEST_JOB = [
    j for j in INTEGRATION_TARGETED_JOBS if "(amd_tsan, targeted)" in j.name
][0]

# TEMPORARY (revert before merge): run the full stateless and integration suites against the
# CFI (ThinLTO) release binaries, to find every CFI violation in https://github.com/ClickHouse/ClickHouse/pull/133736.
CFI_TEMP_INTEGRATION_RELEASE_JOBS = common_integration_test_job_config.parametrize(
    *[
        Job.ParamSet(
            parameter=f"{build}, {batch}/{total_batches}",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_RELEASE],
        )
        for build in ("amd_release",)
        for total_batches in (5,)
        for batch in range(1, total_batches + 1)
    ],
)

workflow = Workflow.Config(
    name="PR",
    event=Workflow.Event.PULL_REQUEST,
    base_branches=[BASE_BRANCH],
    engine=Workflow.Engine.GH_ACTIONS,
    jobs=[
        JobConfigs.style_check,
        JobConfigs.code_review.set_run_after(CODE_REVIEW_BLOCKING_JOBS),
        # Only PRs are synced to the private repository, so the `CH Inc sync` awaiting
        # marker is posted in this workflow only. It runs after `Style check` and
        # `Code Review` so it fires only once both passed (a red dependency drops it).
        JobConfigs.set_sync_status_job.set_run_after(
            [JobNames.STYLE_CHECK, JobNames.CODE_REVIEW]
        ),
        JobConfigs.docs_job_mintlify,
        JobConfigs.fast_test,
        *JobConfigs.libcxx_external_threading_jobs,
        *JobConfigs.darwin_fast_test_jobs,
        *JobConfigs.tidy_build_arm_jobs,
        *[
            job.set_run_after(BUILD_GATE_JOBS)
            for job in JobConfigs.build_jobs_with_examples
        ],
        *[
            job.set_run_after(BUILD_GATE_JOBS)
            for job in JobConfigs.extra_validation_build_jobs
        ],
        # First wave, like the regular builds: nearly every test now runs on the release
        # binary, so it must start as early as possible rather than after the other builds.
        *[
            job.set_run_after(BUILD_GATE_JOBS)
            for job in JobConfigs.release_build_jobs
        ],
        # The other cross-compiled builds run in the merge queue, see `MERGE_QUEUE_SPECIAL_BUILD_TYPES`.
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES + [JobNames.CODE_REVIEW])
            for job in SPECIAL_BUILD_JOBS_EXCEPT_WINDOWS
        ],
        # Gated like the regular builds rather than like the special ones: it is the only job
        # that compiles the standalone parser at all, and it needs no build artifact, so there
        # is nothing to gain by deferring it behind the functional tests.
        *[
            job.set_run_after(BUILD_GATE_JOBS)
            for job in JobConfigs.wasm_parser_build_jobs
        ],
        WINDOWS_BUILD_JOB.set_run_after(BUILD_GATE_JOBS),
        *[
            job.set_run_after(BUILD_GATE_JOBS)
            for job in JobConfigs.build_llvm_coverage_job
        ],
        # TODO: stabilize new jobs and remove set_allow_failure
        *[j.set_allow_failure() for j in JobConfigs.stateless_tests_targeted_pr_jobs],
        *[
            job.set_run_after(
                CORE_BLOCKING_JOB_NAMES
                if job.name not in UNGATED_INTEGRATION_JOB_NAMES
                else []
            )
            for job in INTEGRATION_TARGETED_JOBS
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.integration_test_contrib_tsan_pr_jobs
        ],
        # Fuzzer failures are a valid signal and block the merge, like those of the
        # untargeted `AST fuzzer` jobs. A failure matching an open issue still does
        # not block, through `enable_open_issues_check`.
        *JobConfigs.ast_fuzzer_targeted_pr_jobs,
        *JobConfigs.stateless_tests_flaky_pr_jobs,
        # The non-sanitizer (`amd_release`) flaky check, so a test that is only
        # too slow (or only flaky) without a sanitizer is reported in the PR.
        *JobConfigs.stateless_tests_flaky_amd_release_jobs,
        *JobConfigs.integration_test_asan_flaky_pr_jobs,
        # Per-arch Bugfix Validation Checks (functional + integration tests on
        # both amd64 and aarch64). Each per-arch variant has
        # `allow_failure=True` so an individual FAIL doesn't block PR merge -
        # the aggregate decision (validate iff at least one arch passed) lives
        # in the `new_tests_check.py` workflow post-hook below.
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.bugfix_validation_ft_pr_jobs
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.bugfix_validation_it_jobs
        ],
        # Unit-test (gtest) bugfix validation: a single ARM-only job (allow_failure)
        # that builds a merge-base "before" binary and runs the touched suite against it.
        # It is not part of the per-arch FT/IT aggregation; instead new_tests_check.py
        # blocks the unit case iff this job reported a definitive FAIL (failed to
        # reproduce) — a reproduction or an inconclusive ERROR does not block.
        # Like the sibling FT/IT jobs, it is deferred behind the core blocking jobs.
        JobConfigs.bugfix_validation_ut_job.set_run_after(CORE_BLOCKING_JOB_NAMES),
        *[
            j.set_run_after(
                CORE_BLOCKING_JOB_NAMES if j.name not in CORE_BLOCKING_JOB_NAMES else []
            )
            for j in FUNCTIONAL_TESTS_JOBS
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.functional_tests_azure_targeted_pr_jobs
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in FUNCTIONAL_COVERAGE_REPLACEMENT_JOBS
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in INTEGRATION_COVERAGE_REPLACEMENT_JOBS
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.functional_tests_arm_release_plan_based_parallel_replicas_jobs
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.functional_tests_arm_release_clock_offset_jobs
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.functional_test_llvm_coverage_jobs
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.functional_test_excluded_from_llvm_job
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.integration_test_llvm_coverage_jobs
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.integration_test_excluded_from_llvm_job
        ],
        *JobConfigs.unittest_jobs,
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.unittest_llvm_coverage_job
        ],
        JobConfigs.docker_server.set_run_after(CORE_BLOCKING_JOB_NAMES),
        JobConfigs.docker_keeper.set_run_after(CORE_BLOCKING_JOB_NAMES),
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.install_check_jobs
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.compatibility_test_jobs
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.stress_test_jobs
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.upgrade_test_jobs
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.ast_fuzzer_jobs
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.lacasadeldolor_jobs
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.performance_comparison_pr_jobs
        ],
        # Only when the Iceberg code changes, see `_has_iceberg_performance_changes` in `filter_job.py`.
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.performance_comparison_iceberg_jobs
        ],
        JobConfigs.parser_memory_check_job,
        JobConfigs.storage_memory_check_job,
        # ClickBench runs on PRs only when files in its digest change
        # (see `clickbench_jobs.digest_config`), so the cost is bounded.
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.clickbench_jobs
        ],
        JobConfigs.llvm_coverage_job,
        # TEMPORARY (revert before merge), see `CFI_TEMP_INTEGRATION_RELEASE_JOBS`.
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in JobConfigs.functional_tests_master_release_jobs
        ],
        *[
            job.set_run_after(CORE_BLOCKING_JOB_NAMES)
            for job in CFI_TEMP_INTEGRATION_RELEASE_JOBS
        ],
        # Waits for the integration jobs of this workflow, which upload the compliance results.
        # The full `arm_release` run (or, with `ci-coverage`, the LLVM coverage run) is the one that
        # always runs the compliance suite.
        JobConfigs.promql_compliance_job.set_run_after(
            INTEGRATION_TARGETED_JOBS
            + INTEGRATION_COVERAGE_REPLACEMENT_JOBS
            + JobConfigs.integration_test_llvm_coverage_jobs
            + JobConfigs.integration_test_excluded_from_llvm_job,
            reset=True,
        ),
        # TODO: stabilize and remove set_allow_failure
        JobConfigs.build_profile_diff_job.set_allow_failure(),
        JobConfigs.docs_examples_job.set_run_after(CORE_BLOCKING_JOB_NAMES),
        # Keeper stress (PR): 3 no-fault scenarios (prod-mix, read-multi, write-multi),
        # default backend only, 15 min each. Runs when `KEEPER_STRESS_PATHS` (filter_job.py) change.
        JobConfigs.keeper_stress_job.set_name("Keeper Stress Tests (PR)").set_timeout(
            3 * 3600
        ),
        # Opt-in (filtered unless labeled `ci-toolchain`), but gated like the other builds so a
        # giant PGO+BOLT build is not spent while the review is red.
        *[
            job.set_run_after([JobNames.CODE_REVIEW])
            for job in JobConfigs.toolchain_build_jobs
        ],
    ],
    artifacts=[
        *ArtifactConfigs.unittests_binaries,
        *ArtifactConfigs.clickhouse_binaries,
        *ArtifactConfigs.clickhouse_darwin_plain_binaries,
        *ArtifactConfigs.clickhouse_debians,
        *ArtifactConfigs.clickhouse_rpms,
        *ArtifactConfigs.clickhouse_tgzs,
        ArtifactConfigs.clickhouse_wasm,
        ArtifactConfigs.wasm_parser,
        ArtifactConfigs.fuzzers,
        ArtifactConfigs.fuzzers_corpus,
        ArtifactConfigs.clickhouse_examples,
        *ArtifactConfigs.llvm_profdata_file,
        ArtifactConfigs.llvm_coverage_info_file,
        ArtifactConfigs.toolchain_pgo_bolt_amd,
        ArtifactConfigs.toolchain_pgo_bolt_arm,
    ],
    dockers=DOCKERS,
    enable_dockers_manifest_merge=True,
    secrets=SECRETS,
    enable_job_filtering_by_changes=True,
    enable_cache=True,
    enable_report=True,
    enable_cidb=True,
    enable_merge_ready_status=True,
    enable_gh_summary_comment=True,
    enable_commit_status_on_failure=False,
    enable_open_issues_check=True,
    enable_slack_feed=True,
    # The Config Workflow stores the PR diff once for the jobs that select tests by it.
    ext={"enable_change_diff": True},
    pre_hooks=[
        can_be_tested,
        "python3 ./ci/jobs/scripts/workflow_hooks/ci_links.py",
        "python3 ./ci/jobs/scripts/workflow_hooks/store_data.py",
        "python3 ./ci/jobs/scripts/workflow_hooks/pr_labels_and_category.py",
        # Marks the AI review comment as pending (for the previous change) when the
        # change has moved on, keeping the previous review visible until it re-runs.
        "python3 ./ci/jobs/scripts/workflow_hooks/review_state.py",
        configure_performance_shards,
        configure_toolchain_builds,
        "python3 ./ci/jobs/scripts/workflow_hooks/version_log.py",
        "python3 ./ci/jobs/scripts/workflow_hooks/team_notifications.py",
    ],
    workflow_filter_hooks=[should_skip_job],
    post_hooks=[
        "python3 ./ci/jobs/scripts/workflow_hooks/pr_body_check.py",
        "python3 ./ci/jobs/scripts/workflow_hooks/feature_docs.py",
        "python3 ./ci/jobs/scripts/workflow_hooks/new_tests_check.py",
        "python3 ./ci/jobs/scripts/workflow_hooks/can_be_merged.py",
        "python3 ./ci/jobs/scripts/workflow_hooks/check_report_messages.py",
    ],
    job_aliases={
        # plain integration test job, no dist plan; runs `--test` as a regular job locally
        "integration": PLAIN_INTEGRATION_TEST_JOB.name,
        "fast": "Fast test",
        "functional": PLAIN_FUNCTIONAL_TEST_JOB.name,
        "build_debug": "Build (amd_debug)",
        "build": "Build (amd_release)",
    },
    runs_on_label_prefix="pr-",
)

# `should_skip_job` skips these builds together with the stress tests that use them, so
# no other job may require their binaries: it would find no artifact to download.
_SINGLE_ARCH_SKIPPED_ARTIFACTS = {
    artifact
    for job in workflow.jobs
    if job.name in PR_SINGLE_ARCH_SKIPPED_BUILDS
    for artifact in job.provides
}
assert len(UNGATED_INTEGRATION_JOB_NAMES) == 1, (
    "the ASan targeted integration job is not found by its name"
)
assert len(_SINGLE_ARCH_SKIPPED_ARTIFACTS) == len(PR_SINGLE_ARCH_SKIPPED_BUILDS), (
    "every build in PR_SINGLE_ARCH_SKIPPED_BUILDS must be in the PR workflow"
)
_SINGLE_ARCH_SKIPPED_ARTIFACT_USERS = [
    job.name
    for job in workflow.jobs
    if job.name not in PR_SINGLE_ARCH_SKIPPED_JOBS
    and _SINGLE_ARCH_SKIPPED_ARTIFACTS & set(job.requires or [])
]
assert not _SINGLE_ARCH_SKIPPED_ARTIFACT_USERS, (
    f"jobs {_SINGLE_ARCH_SKIPPED_ARTIFACT_USERS} require binaries of "
    f"{PR_SINGLE_ARCH_SKIPPED_BUILDS}, which pull requests skip: remove the build "
    "from PR_SINGLE_ARCH_SKIPPED_BUILDS in ci/jobs/scripts/workflow_hooks/filter_job.py"
)

_JOBS_WITH_NETWORK = [
    job.name
    for job in workflow.jobs
    if "--network" in job.run_in_docker.replace(HOST_NETWORK, "", 1)
    or "--network" in (job.command or "")
]
assert not _JOBS_WITH_NETWORK, (
    f"PR jobs must not set a docker --network flag; gate it behind HOST_NETWORK: "
    f"{_JOBS_WITH_NETWORK}"
)

# enable_gh_auth hands the GitHub App token to the code the job runs, which in the PR
# workflow can be fork code. Every job that carries it must be deliberately accepted
# here: it runs on the host (no container), or it runs CI code only after the run was
# manually approved. A new job gains the token only by being reviewed and added below.
_GH_AUTH_ALLOWED_JOBS = {
    JobNames.CODE_REVIEW,  # host; manually approved
    JobNames.SET_SYNC_STATUS,  # host; posts the sync marker
    JobNames.BUILD_PROFILE_DIFF,  # manually approved; posts from the container
    JobNames.LLVM_COVERAGE,  # posts the coverage comment from a host hook
    JobNames.PROMQL_COMPLIANCE,  # posts the compliance comment from a host hook
}
_JOBS_WITH_GH_AUTH = [
    job.name
    for job in workflow.jobs
    if job.enable_gh_auth and job.name not in _GH_AUTH_ALLOWED_JOBS
]
assert not _JOBS_WITH_GH_AUTH, (
    f"PR jobs must not set enable_gh_auth unless reviewed and added to "
    f"_GH_AUTH_ALLOWED_JOBS: {_JOBS_WITH_GH_AUTH}"
)

WORKFLOWS = [
    workflow,
]

# TEMPORARY (revert before merge): run only the release (CFI) builds, their performance comparison, the
# stateless, integration and stress tests on them (to find CFI violations), and the build profile diff.
_RELEASE_BUILDS = [j for j in workflow.jobs if j.name in {b.name for b in JobConfigs.release_build_jobs}]
_RELEASE_ARTIFACTS = {a for b in _RELEASE_BUILDS for a in b.provides} | {b.name for b in _RELEASE_BUILDS}
_RELEASE_TEST_PREFIXES = ("Performance Comparison", "Stateless tests", "Integration tests", "Stress test", JobNames.BUILD_PROFILE_DIFF)
workflow.jobs = [
    j.set_run_after([], reset=True)
    for j in workflow.jobs
    if j in _RELEASE_BUILDS
    or (j.requires and set(j.requires) <= _RELEASE_ARTIFACTS and j.name.startswith(_RELEASE_TEST_PREFIXES))
]
workflow.job_aliases = {}
