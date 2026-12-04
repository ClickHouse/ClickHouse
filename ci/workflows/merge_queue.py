from praktika import Workflow

from ci.defs.defs import (
    DOCKERS,
    GH_AUTH_TRUSTED_LAMBDA_NAME,
    SECRETS,
    ArtifactConfigs,
    ArtifactNames,
)
from ci.defs.job_configs import JobConfigs
from ci.jobs.scripts.workflow_hooks.filter_job import should_skip_merge_queue_job

workflow = Workflow.Config(
    name="MergeQueueCI",
    event=Workflow.Event.MERGE_QUEUE,
    engine=Workflow.Engine.GH_ACTIONS,
    jobs=[
        JobConfigs.style_check,
        JobConfigs.fast_test,
        # Only the binary is needed here, so drop the package artifacts the release build
        # also provides (the merge queue has no config for them).
        *[
            job.set_provides(ArtifactNames.CH_AMD_RELEASE, reset=True)
            for job in JobConfigs.release_build_jobs
            if job.name == "Build (amd_release)"
        ],
        # Rerun the full `amd_release` stateless suite against the merge group state,
        # so a PR that was tested against an older `master` is re-validated on the
        # state it will actually merge into - catching a test newly added on `master`
        # and a PR that changes that test's output, each green on its own but broken
        # once combined in the queue. Running the whole suite (rather than only the
        # PR's targeted selection) is what makes the queue catch tests the PR does not
        # touch. See `JobConfigs.functional_tests_full_mq_jobs`.
        *JobConfigs.functional_tests_full_mq_jobs,
        # The PR's targeted selection (its changed tests and the tests covering its
        # changed lines), repeated with randomized settings, which the full suite above
        # does not do. Kept alongside the full suite for now; its fail-fast MQ behavior
        # lives in `ci/jobs/functional_tests.py`.
        # TODO: once there is enough statistics, check whether this adds coverage on
        # top of the full suite in the queue and drop it if it does not.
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
    ],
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
    # check_sync_pr_mergeable.py needs a token with a broader permission scope -
    # mint it from the dedicated lambda.
    gh_auth_lambda_name=GH_AUTH_TRUSTED_LAMBDA_NAME,
)

WORKFLOWS = [
    workflow,
]
