from praktika import Job, Workflow

from ci.defs.defs import (
    BASE_BRANCH,
    DOCKERS,
    SECRETS,
    ArtifactConfigs,
    ArtifactNames,
    RunnerLabels,
)
from ci.defs.job_configs import JobConfigs

# Reuse the regular ARM release build so the generator queries `system.documentation`
# from a fresh master binary. Only the binary is needed, so drop the package artifacts
# the release build also provides (this workflow has no config for them).
arm_release_build = next(
    job
    for job in JobConfigs.release_build_jobs
    if ArtifactNames.CH_ARM_RELEASE in job.provides
).set_provides(ArtifactNames.CH_ARM_RELEASE, reset=True)

# Runs directly on the runner (no container), matching the other `enable_gh_auth`
# jobs: the generator only needs python3 and the built `clickhouse` binary, and
# the pull-request management needs `gh`, which the runner provides. `enable_gh_auth`
# supplies the GitHub App token used to push the branch and open the pull request.
# Requiring the artifact orders it after the build.
docs_autogen_job = Job.Config(
    name="Docs autogenerate",
    runs_on=RunnerLabels.FUNC_TESTER_ARM,
    command="python3 ./ci/jobs/docs_autogen_nightly.py",
    requires=[ArtifactNames.CH_ARM_RELEASE],
    enable_gh_auth=True,
)

# The changelog needs only Python and git, not reference-doc artifacts or Docker.
changelog_sync_job = Job.Config(
    name="Sync OSS changelog",
    runs_on=RunnerLabels.ARM_TINY,
    command="python3 ./ci/jobs/scripts/sync_oss_changelog.py",
    enable_gh_auth=True,
    wait_for_dockers=False,
)

workflow = Workflow.Config(
    name="NightlyDocsAutogenerate",
    engine=Workflow.Engine.GH_ACTIONS,
    event=Workflow.Event.SCHEDULE,
    branches=[BASE_BRANCH],
    jobs=[
        arm_release_build,
        docs_autogen_job,
        changelog_sync_job,
    ],
    dockers=DOCKERS,
    secrets=SECRETS,
    artifacts=[
        *ArtifactConfigs.clickhouse_binaries,
    ],
    enable_report=True,
    enable_cidb=False,
    cron_schedules=["0 14 * * *"],  # 09:00 EST / 10:00 EDT, distinct from the other nightlies
)

WORKFLOWS = [
    workflow,
]
