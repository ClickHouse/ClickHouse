"""Nightly ClickHouse workflow for the ClickStack schema synchronization."""

from praktika import Job, Workflow

from ci.defs.defs import BASE_BRANCH, GH_AUTH_WRITE_LAMBDA_NAME, SECRETS, RunnerLabels
from ci.defs.job_configs import CI_BUDDY_ALERT_HOOK


workflow = Workflow.Config(
    name="SyncClickStackSchemas",
    engine=Workflow.Engine.GH_ACTIONS,
    event=Workflow.Event.SCHEDULE,
    branches=[BASE_BRANCH],
    jobs=[
        Job.Config(
            name="Sync ClickStack schemas",
            command="python3 ./ci/jobs/sync_clickstack_schemas.py",
            runs_on=RunnerLabels.ARM_TINY,
            enable_gh_auth=True,
            # Pushes the schema sync branch, so it needs the write-capable minter
            # rather than the minimal-scope default.
            gh_auth_lambda_name=GH_AUTH_WRITE_LAMBDA_NAME,
            post_hooks=[CI_BUDDY_ALERT_HOOK],
        ),
    ],
    secrets=SECRETS,
    enable_report=True,
    enable_cidb=False,
    cron_schedules=["17 8 * * *"],
)

WORKFLOWS = [
    workflow,
]
