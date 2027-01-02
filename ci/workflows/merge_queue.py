from praktika import Workflow

from ci.defs.defs import (
    DOCKERS,
    GH_AUTH_WRITE_LAMBDA_NAME,
    SECRETS,
    ArtifactConfigs,
    ArtifactNames,
)
from ci.defs.job_configs import JobConfigs
from ci.jobs.scripts.workflow_hooks.filter_job import should_skip_merge_queue_job

# GitHub removes a failing pull request from the queue only when its group is the first
# one. Until then every group built on top of it is lost. This hook runs after every
# job: when the job breaks the merge group it tells GitHub the group is not mergeable
# and, when the same job passed in the group below, removes the pull request of the
# group at once. See `ci/jobs/scripts/job_hooks/remove_merge_queue_culprit.py`.
REMOVE_MERGE_QUEUE_CULPRIT_HOOK = (
    "python3 ./ci/jobs/scripts/job_hooks/remove_merge_queue_culprit.py"
)


def _with_culprit_removal(jobs):
    """Append the culprit-removal post-hook to every job, keeping its own post-hooks.
    The hook mints its own `gh` token (see `GHAuth.auth` there), so the jobs do not need
    `enable_gh_auth`, which would also expose the token to the job's own code."""
    return [
        job.set_post_hooks(job.post_hooks + [REMOVE_MERGE_QUEUE_CULPRIT_HOOK])
        for job in jobs
    ]


workflow = Workflow.Config(
    name="MergeQueueCI",
    event=Workflow.Event.MERGE_QUEUE,
    engine=Workflow.Engine.GH_ACTIONS,
    jobs=_with_culprit_removal([
        JobConfigs.style_check,
        # The whole Fast test set on the merge group state. The targeted stateless check
        # below runs only the tests selected for the change, and a change at the top of a
        # function that thousands of tests execute has no coverage region narrow enough to
        # select from (`max_precise_region_owners`), so a test the PR breaks without touching
        # it reaches `master`: e.g. `05628_aggregate_function_explicit_state_version_0` after
        # https://github.com/ClickHouse/ClickHouse/pull/125411. Fast test builds its own
        # binary, so it runs beside `Build (amd_release)` and is not on the critical path.
        # The full `amd_release` stateless suite runs in `MasterTests` instead.
        JobConfigs.fast_test,
        # Only the binary is needed here, so drop the package artifacts the release build
        # also provides (the merge queue has no config for them).
        *[
            job.set_provides(ArtifactNames.CH_AMD_RELEASE, reset=True)
            for job in JobConfigs.release_build_jobs
            if job.name == "Build (amd_release)"
        ],
        *JobConfigs.stateless_tests_targeted_mq_jobs,
        *JobConfigs.integration_test_targeted_mq_jobs,
        # Reruns the documentation examples against the merge group state, so a
        # pull request and a `master` commit that are each green on their own
        # cannot break them together. Cheap enough to run unconditionally - see
        # `JobConfigs.docs_examples_mq_job`.
        JobConfigs.docs_examples_mq_job,
        # clang-tidy on the merge group state. The full tidy build takes hours,
        # so the queue cannot run it, and clang-tidy breakage keeps reaching
        # `master` from pull requests that were green before the changes they are
        # merged on top of. This job analyzes only the translation units the pull
        # request touches, which is cheap enough for the queue; the full check on
        # `master` still covers the rest of the tree.
        JobConfigs.tidy_changed_files_job,
        # The cross-compiled builds that pull requests do not run, see
        # `MERGE_QUEUE_SPECIAL_BUILD_TYPES`. They need nothing but the source,
        # so they start right away.
        *JobConfigs.special_build_mq_jobs,
    ]),
    artifacts=[
        *[
            a
            for a in ArtifactConfigs.clickhouse_binaries
            if a.name == ArtifactNames.CH_AMD_RELEASE
        ],
    ],
    dockers=DOCKERS,
    secrets=SECRETS,
    enable_cache=True,
    enable_report=True,
    enable_cidb=True,
    enable_merge_ready_status=True,
    enable_commit_status_on_failure=True,
    enable_job_filtering_by_changes=True,
    # The Config Workflow stores the PR diff once for the jobs that select tests by it.
    ext={"enable_change_diff": True},
    workflow_filter_hooks=[should_skip_merge_queue_job],
    pre_hooks=[
        "python3 ./ci/jobs/scripts/workflow_hooks/store_data.py",
        "python3 ./ci/jobs/scripts/workflow_hooks/set_dummy_sync_commit_status.py",
        "python3 ./ci/jobs/scripts/workflow_hooks/check_sync_pr_mergeable.py",
    ],
    # The same hook in the final `Finish Workflow` job: a safety-net sweep over every job
    # that failed the merge group, in case a per-job run did not act.
    post_hooks=[REMOVE_MERGE_QUEUE_CULPRIT_HOOK],
    # check_sync_pr_mergeable.py needs a token with a broader permission scope
    # (org-wide reach to read the sync PR in clickhouse-private) - mint it from
    # the extended-scope write lambda.
    gh_auth_lambda_name=GH_AUTH_WRITE_LAMBDA_NAME,
)

WORKFLOWS = [
    workflow,
]
