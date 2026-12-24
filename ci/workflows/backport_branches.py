from praktika import Workflow

from ci.defs.defs import DOCKERS, GH_AUTH_WRITE_LAMBDA_NAME, SECRETS, ArtifactConfigs
from ci.defs.job_configs import JobConfigs
from ci.jobs.scripts.workflow_hooks.filter_job import should_skip_job

workflow = Workflow.Config(
    name="BackportPR",
    event=Workflow.Event.PULL_REQUEST,
    base_branches=["2[1-9].[1-9][0-9]", "2[1-9].[1-9]"],
    engine=Workflow.Engine.GH_ACTIONS,
    # Publish the change diff for `Info.get_change_diff`, as the `PR` workflow does: the
    # shared `style_check` reads it (in `check_broken_links_in_diff`) to validate the
    # links added by a backport.
    ext={"enable_change_diff": True},
    jobs=[
        # Runs the settings-history check (check_settings_changes_history) so that a backport
        # that changes a setting must record the change under the release branch's version,
        # not only under the master version the record was cherry-picked with.
        JobConfigs.style_check,
        *[
            job
            for job in JobConfigs.build_jobs
            if any(
                t in job.name
                for t in ("amd_asan_ubsan", "amd_tsan", "amd_debug", "arm_asan_ubsan", "arm_tsan")
            )
        ],
        *JobConfigs.release_build_jobs,
        *[
            job
            for job in JobConfigs.special_build_jobs
            if any(t in job.name for t in ("darwin", "illumos", "compat"))
        ],
        JobConfigs.docker_server,
        JobConfigs.docker_keeper,
        *JobConfigs.install_check_jobs,
        *JobConfigs.compatibility_test_jobs,
        *[job for job in JobConfigs.functional_tests_jobs if "amd_asan_ubsan" in job.name],
        *[
            job
            for job in JobConfigs.unittest_jobs
            if any(t in job.name for t in ("asan_ubsan", "tsan"))
        ],
        *[job for job in JobConfigs.stress_test_jobs if "amd_tsan" in job.name],
        *[
            job
            for job in JobConfigs.integration_test_jobs_required
            if "amd_asan_ubsan" in job.name
        ],
        *[
            job
            for job in JobConfigs.integration_test_jobs_non_required
            if "amd_tsan" in job.name
        ],
    ],
    artifacts=[
        *ArtifactConfigs.unittests_binaries,
        *ArtifactConfigs.clickhouse_binaries,
        *ArtifactConfigs.clickhouse_darwin_plain_binaries,
        *ArtifactConfigs.clickhouse_debians,
        *ArtifactConfigs.clickhouse_rpms,
        *ArtifactConfigs.clickhouse_tgzs,
    ],
    dockers=DOCKERS,
    secrets=SECRETS,
    enable_job_filtering_by_changes=True,
    enable_cache=True,
    enable_report=True,
    enable_automerge=True,
    enable_cidb=True,
    enable_commit_status_on_failure=True,
    enable_gh_summary_comment=True,
    pre_hooks=[
        "python3 ./ci/jobs/scripts/workflow_hooks/store_data.py",
        "python3 ./ci/jobs/scripts/workflow_hooks/version_log.py",
        "python3 ./ci/jobs/scripts/workflow_hooks/check_backport_branch.py",
    ],
    workflow_filter_hooks=[should_skip_job],
    post_hooks=[],
    # `enable_automerge` merges a green backport from the final job, and merging
    # a pull request needs `contents: write`. The default token minter
    # (`Settings.GH_AUTH_LAMBDA_NAME`) gives `contents: read` only, and the merge
    # is refused with "Resource not accessible by integration
    # (mergePullRequest)" - mint the token from the write-capable lambda.
    gh_auth_lambda_name=GH_AUTH_WRITE_LAMBDA_NAME,
)

WORKFLOWS = [
    workflow,
]
