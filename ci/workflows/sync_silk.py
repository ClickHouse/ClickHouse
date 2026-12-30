from praktika import Job, Workflow

from ci.defs.defs import BASE_BRANCH, GH_AUTH_WRITE_LAMBDA_NAME, SECRETS, RunnerLabels
from ci.defs.job_configs import CI_BUDDY_ALERT_HOOK

workflow = Workflow.Config(
    name="SyncSilk",
    engine=Workflow.Engine.GH_ACTIONS,
    event=Workflow.Event.SCHEDULE,
    branches=[BASE_BRANCH],
    jobs=[
        Job.Config(
            name="Sync silk submodule",
            command="python3 ./ci/jobs/update_silk_submodule.py",
            runs_on=RunnerLabels.ARM_TINY,
            enable_gh_auth=True,
            # Pushes the submodule bump branch, so it needs the write-capable
            # minter rather than the minimal-scope default.
            gh_auth_lambda_name=GH_AUTH_WRITE_LAMBDA_NAME,
            post_hooks=[CI_BUDDY_ALERT_HOOK],
        ),
    ],
    secrets=SECRETS,
    enable_report=True,
    enable_cidb=False,
    cron_schedules=["17 */6 * * *"],
)

WORKFLOWS = [
    workflow,
]
