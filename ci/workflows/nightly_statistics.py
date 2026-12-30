from praktika import Job, Workflow

from ci.defs.defs import BASE_BRANCH, SECRETS, RunnerLabels
from ci.defs.job_configs import CI_BUDDY_ALERT_HOOK

# TODO: make it native praktika workflow + native praktika job - generated automatically if statistics feature is enabled for any workflow

workflow = Workflow.Config(
    name="NightlyStatistics",
    event=Workflow.Event.SCHEDULE,
    branches=[BASE_BRANCH],
    engine=Workflow.Engine.GH_ACTIONS,
    jobs=[
        Job.Config(
            name="Collect Job Duration Statistics",
            command="python3 ./ci/jobs/collect_job_duration_statistics.py",
            runs_on=RunnerLabels.ARM_TINY,
            post_hooks=[CI_BUDDY_ALERT_HOOK],
        ),
        Job.Config(
            name="Collect Test Duration Statistics",
            command="python3 ./ci/jobs/collect_test_duration_statistics.py",
            runs_on=RunnerLabels.ARM_TINY,
            post_hooks=[CI_BUDDY_ALERT_HOOK],
        ),
    ],
    secrets=SECRETS,
    enable_report=True,
    enable_cidb=False,
    cron_schedules=["13 5 * * *"],
)
WORKFLOWS = [
    workflow,
]
