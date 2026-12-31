from praktika import Workflow

from ci.defs.defs import (
    BASE_BRANCH,
    DOCKERS,
    LOOM_SECRETS,
    SECRETS,
    ArtifactConfigs,
    with_long_retention_tags,
)
from ci.defs.job_configs import JobConfigs
from ci.jobs.scripts.workflow_hooks.filter_job import should_skip_job
from ci.workflows.pull_request import REGULAR_BUILD_NAMES, WINDOWS_BUILD_JOB

# On master the plain (non-sanitizer) stateless suite runs against the optimized release
# binary, the same `arm_release` `functional_tests_jobs` that pull requests run. Master does
# not run the LLVM coverage jobs (the scheduled coverage workflow does), so the
# `amd_llvm_coverage` jobs of `functional_tests_jobs` are dropped and the `DBReplicated`,
# `ParallelReplicas` and `AsyncInsert` configurations run on the `arm_release` build, exactly
# as in pull requests (see `ci/workflows/pull_request.py`). The master-only
# `amd_release` full-suite jobs run the suite on the binary pull requests do not build.
MASTER_FUNCTIONAL_TESTS_JOBS = (
    [
        job
        for job in JobConfigs.functional_tests_jobs
        if "llvm_coverage" not in job.name
    ]
    + JobConfigs.functional_tests_master_release_jobs
    + JobConfigs.functional_tests_arm_release_coverage_replacement_pr_jobs
    + JobConfigs.functional_tests_arm_release_plan_based_parallel_replicas_jobs
    + JobConfigs.functional_tests_arm_release_clock_offset_jobs
)

clickhouse_binaries_with_tags = with_long_retention_tags(
    ArtifactConfigs.clickhouse_binaries
)

master_test_jobs = [
    *JobConfigs.unittest_jobs,
    *JobConfigs.install_check_master_jobs,
    *JobConfigs.compatibility_test_jobs,
    *MASTER_FUNCTIONAL_TESTS_JOBS,
    *JobConfigs.functional_tests_jobs_azure,
    *JobConfigs.integration_test_jobs_required,
    *JobConfigs.integration_test_jobs_non_required,
    *JobConfigs.integration_test_arm_release_coverage_replacement_pr_jobs,
    *JobConfigs.stress_test_jobs,
    *JobConfigs.stress_test_azure_jobs,
    *JobConfigs.ast_fuzzer_jobs,
    *JobConfigs.lacasadeldolor_jobs,
    JobConfigs.sqltest_master_job,
    JobConfigs.sqllogic_test_master_job,
    JobConfigs.sqlstorm_test_job,
    JobConfigs.docs_examples_job,
    *JobConfigs.fast_test_qemu_jobs,
]

# What the test jobs need from the builds. A special build among them (s390x, for
# `fast_test_qemu_jobs`) does not wait for the regular and the tidy builds as the other special
# builds do: MasterTests lists the builds of the tests with the same configuration, the jobs
# to run after included, and it has no tidy builds.
_required_by_tests = {r for j in master_test_jobs for r in j.requires}

# Test jobs do not run per push: they run in MasterTests (`ci/workflows/master_tests.py`),
# hourly on the newest master head, and reuse the builds of this workflow through the job
# cache, as private master does with `PrivateMasterTests`. One run tests the whole batch of
# commits merged since the previous one. Builds, Docker images and the per-commit
# performance jobs (Performance Comparison compares each commit with the previous one,
# ClickBench feeds the per-commit history) stay per push, so every master commit still has
# binaries for bisect, release tooling and performance history.
master_build_jobs = [
    # Pull requests only read the Fast test build's sccache entries, so master writes them.
    JobConfigs.fast_test,
    *JobConfigs.tidy_build_arm_jobs,
    *JobConfigs.build_jobs_with_examples,
    *JobConfigs.release_build_jobs,
    *JobConfigs.performance_reference_build_jobs,
    *[
        (
            job
            if set(job.provides) & _required_by_tests
            else job.set_run_after(
                REGULAR_BUILD_NAMES + [j.name for j in JobConfigs.tidy_build_arm_jobs]
            )
        )
        for job in JobConfigs.special_build_jobs
        if job.name != WINDOWS_BUILD_JOB.name
    ],
    *JobConfigs.wasm_parser_build_jobs,
    # Nothing consumes the Windows cross-build and nothing gates on it, so it starts
    # right away instead of waiting for every regular build and the tidy build.
    WINDOWS_BUILD_JOB,
]

# The builds the test jobs need. MasterTests lists them with the same configuration, so
# that its cache lookup finds the records this workflow pushed for the same commit and the
# test jobs download the artifacts from this workflow's S3 prefix.
master_test_build_jobs = [
    j
    for j in master_build_jobs
    if j.name in _required_by_tests or set(j.provides) & _required_by_tests
]

# MasterTests must declare the exact same artifacts: the artifact configs (with the
# retention tags) are part of the build job digest, so any difference turns the reuse of
# these builds into a rebuild.
master_artifacts = [
    *ArtifactConfigs.unittests_binaries,
    *clickhouse_binaries_with_tags,
    *ArtifactConfigs.clickhouse_performance_reference_binaries,
    *ArtifactConfigs.clickhouse_darwin_plain_binaries,
    *ArtifactConfigs.clickhouse_debians,
    *ArtifactConfigs.clickhouse_rpms,
    *ArtifactConfigs.clickhouse_tgzs,
    ArtifactConfigs.clickhouse_wasm,
    ArtifactConfigs.wasm_parser,
    ArtifactConfigs.fuzzers,
    ArtifactConfigs.fuzzers_corpus,
    ArtifactConfigs.clickhouse_examples,
]

workflow = Workflow.Config(
    name="MasterCI",
    event=Workflow.Event.PUSH,
    # The second branch is a throwaway test branch so the native-engine run can be
    # exercised off master; remove it once the switch is validated.
    branches=[BASE_BRANCH, "worktree-ci-master-native-engine"],
    engine=Workflow.Engine.PRAKTIKA,
    jobs=[
        *master_build_jobs,
        JobConfigs.docker_server,
        JobConfigs.docker_keeper,
        *JobConfigs.performance_comparison_with_master_head_jobs,
        *JobConfigs.clickbench_jobs,
    ],
    artifacts=master_artifacts,
    dockers=DOCKERS,
    enable_dockers_manifest_merge=True,
    set_latest_for_docker_merged_manifest=True,
    secrets=SECRETS + LOOM_SECRETS,
    # No filtering by changed files: MasterTests reuses these builds through the job cache,
    # so every push must leave a cache record for the current build digests. The filter
    # skips a build whose input files did not change, but the digest also covers the job
    # config and the docker image, so a CI-only change can give a new digest with no build
    # behind it. Without the filter, an unchanged build is still skipped as a cache hit.
    enable_job_filtering_by_changes=False,
    enable_cache=True,
    enable_report=True,
    enable_cidb=True,
    enable_commit_status_on_failure=True,
    enable_slack_feed=True,
    pre_hooks=[
        "python3 ./ci/jobs/scripts/workflow_hooks/store_data.py",
        "python3 ./ci/jobs/scripts/workflow_hooks/version_log.py",
        "python3 ./ci/jobs/scripts/workflow_hooks/merge_sync_pr.py",
        "python3 ./ci/jobs/scripts/workflow_hooks/loom_code_refresh.py",
    ],
    workflow_filter_hooks=[should_skip_job],
    post_hooks=[],
    # Use the default gh-token lambda (Settings.GH_AUTH_LAMBDA_NAME): the native
    # engine's runner pools are only granted invoke on it, not on the trusted
    # lambda. The trusted (broader-scope) token is only needed by merge_sync_pr.py
    # to touch ClickHouse/clickhouse-private, which no-ops off real master.
)

WORKFLOWS = [
    workflow,
]
