from praktika import Job, Workflow

from ci.defs.defs import BASE_BRANCH, GH_AUTH_WRITE_LAMBDA_NAME, SECRETS, RunnerLabels
from ci.defs.job_configs import CI_BUDDY_ALERT_HOOK

# Nightly sync of the ClickHouse Cloud API reference docs from the live OpenAPI
# spec (https://api.clickhouse.cloud/v1). The job regenerates the per-endpoint
# pages + docs.json navigation so each endpoint carries its own maturity badge
# (Beta / Private preview / Deprecated), and opens or refreshes a single bot PR
# when the docs drift from the spec. See ci/jobs/cloud_api_docs_nightly.py.

workflow = Workflow.Config(
    name="NightlyCloudAPIDocs",
    engine=Workflow.Engine.GH_ACTIONS,
    event=Workflow.Event.SCHEDULE,
    branches=[BASE_BRANCH],
    jobs=[
        Job.Config(
            name="Sync Cloud API docs",
            command="python3 ./ci/jobs/cloud_api_docs_nightly.py",
            runs_on=RunnerLabels.ARM_TINY,
            enable_gh_auth=True,
            # Opens/refreshes the bot PR, so it needs the write-capable minter
            # rather than the minimal-scope default.
            gh_auth_lambda_name=GH_AUTH_WRITE_LAMBDA_NAME,
            post_hooks=[CI_BUDDY_ALERT_HOOK],
        ),
    ],
    secrets=SECRETS,
    enable_report=True,
    enable_cidb=False,
    cron_schedules=["0 14 * * *"],
)

WORKFLOWS = [
    workflow,
]
