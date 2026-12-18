from praktika import Workflow

from ci.defs.defs import BASE_BRANCH, DOCKERS, LOOM_SECRETS, SECRETS
from ci.jobs.scripts.workflow_hooks.master_tests_gate import (
    WAIT_TIMEOUT_SEC,
    wait_for_master_builds,
)
from ci.workflows.master import (
    master_artifacts,
    master_test_build_jobs,
    master_test_jobs,
)

# The test jobs of master. MasterCI (`ci/workflows/master.py`) builds every push; this
# workflow tests the newest master head once an hour, so one run covers all commits merged
# since the previous one. The private repository does the same with `PrivateMasterTests`.
#
# The `Start MasterTests` job of the Hourly workflow dispatches it, and only when the master
# head has no run yet (see `start_master_tests`). A cron trigger here would start a run on
# an already tested head every idle hour, and the Config Workflow of that run would reset
# the commit's report before any hook could decide to skip it.
#
# The build jobs are listed with the same configuration as in MasterCI, so their digests
# match: the cache lookup finds the records MasterCI pushed for this commit, the builds are
# skipped here, and the test jobs download the binaries from MasterCI's S3 prefix.
# `wait_for_master_builds` holds the Config Workflow until MasterCI has finished these
# builds for the head commit, so they are never built a second time; it fails the run if
# one of them failed in MasterCI.
workflow = Workflow.Config(
    name="MasterTests",
    event=Workflow.Event.DISPATCH,
    branches=[BASE_BRANCH],
    engine=Workflow.Engine.GH_ACTIONS,
    jobs=[
        *master_test_build_jobs,
        *master_test_jobs,
    ],
    artifacts=master_artifacts,
    # Same docker setup as MasterCI: mangle appends the docker job names to every job's
    # run_after, which is part of the job digest, so a different docker graph would turn
    # the reuse of the MasterCI builds into a rebuild. The docker jobs themselves are cache
    # hits on the images MasterCI built for the same commit.
    dockers=DOCKERS,
    enable_dockers_manifest_merge=True,
    # The merge job's own digest does not cover this flag, so the two workflows share a
    # cache entry and must tag `latest` the same way.
    set_latest_for_docker_merged_manifest=True,
    secrets=SECRETS + LOOM_SECRETS,
    # No filtering by changed files: it would see only the head commit's diff, not the
    # whole batch. The job cache already skips jobs whose inputs did not
    # change since a run that passed.
    enable_job_filtering_by_changes=False,
    enable_cache=True,
    enable_report=True,
    enable_cidb=True,
    enable_commit_status_on_failure=True,
    enable_slack_feed=True,
    pre_hooks=[
        wait_for_master_builds,
    ],
    # Runs on different heads overlap, like MasterCI did per push. Runs on the same head
    # (a manual dispatch next to the hourly one) are serialized.
    concurrency_group="${{{{ github.workflow }}}}-${{{{ github.sha }}}}",
    # Allow the Config Workflow to wait for the MasterCI builds.
    config_job_timeout=WAIT_TIMEOUT_SEC + 30 * 60,
)

WORKFLOWS = [
    workflow,
]
