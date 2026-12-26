from dataclasses import replace

from praktika import Job, Workflow

from ci.defs.defs import BASE_BRANCH, DOCKERS, SECRETS, ArtifactConfigs, ArtifactNames, BuildTypes
from ci.defs.job_configs import JobConfigs

release_build_job = Job.Config.get_job(
    JobConfigs.release_build_jobs, f"Build ({BuildTypes.ARM_RELEASE})"
).set_provides(ArtifactNames.CH_ARM_RELEASE, reset=True)

# Do not share the generic arm-large label with these disposable ARM pools.
# The bind mount must already exist and survives cleanup of the checkout.
faults = replace(
    JobConfigs.keeper_stress_job,
    name="Keeper Stress (Faults)",
    runs_on=["self-hosted", "keeper-disk-primary"],
    run_in_docker=JobConfigs.keeper_stress_job.run_in_docker
    + "+--mount=type=bind,src=/var/lib/keeper-stress,dst=/var/lib/keeper-stress",
    digest_config=None,
)
retry = replace(
    faults,
    name="Keeper Stress (Faults retry)",
    runs_on=["self-hosted", "keeper-disk-alternate"],
    run_after=[faults.name],
    always_run=True,
    gh_retry_of=faults.name,
)

# Fault run: Mon / Wed / Fri
workflow = Workflow.Config(
    name="NightlyKeeperFaults",
    event=Workflow.Event.SCHEDULE,
    branches=[BASE_BRANCH],
    engine=Workflow.Engine.GH_ACTIONS,
    jobs=[
        release_build_job,
        faults,
        retry,
    ],
    artifacts=[
        *ArtifactConfigs.clickhouse_binaries,
    ],
    dockers=DOCKERS,
    secrets=SECRETS,
    enable_cache=True,
    enable_report=True,
    enable_cidb=True,
    cron_schedules=["17 1 * * 1,3,5"],
    pre_hooks=["python3 ./ci/jobs/scripts/workflow_hooks/store_data.py"],
)

WORKFLOWS = [workflow]
