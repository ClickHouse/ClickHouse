from praktika import Job, Secret, Workflow

from ci.defs.defs import BASE_BRANCH, SECRETS, RunnerLabels
from ci.defs.job_configs import CI_BUDDY_ALERT_HOOK
from ci.jobs.scripts.workflow_hooks.master_tests_gate import ROBOT_TOKEN_SECRET_NAME

robot_token_secret = Secret.Config(
    name=ROBOT_TOKEN_SECRET_NAME,
    type=Secret.Type.GH_SECRET,
)

# TODO: make it native praktika workflow + native praktika job - generated automatically if statistics feature is enabled for any workflow

workflow = Workflow.Config(
    name="Hourly",
    event=Workflow.Event.SCHEDULE,
    branches=[BASE_BRANCH],
    engine=Workflow.Engine.GH_ACTIONS,
    jobs=[
        Job.Config(
            name="Collect flaky tests",
            command="python3 ./ci/praktika/issue.py --collect-and-upload",
            runs_on=RunnerLabels.ARM_TINY,
            enable_gh_auth=True,
            post_hooks=[CI_BUDDY_ALERT_HOOK],
        ),
        Job.Config(
            name="Autoassign approvers",
            command="python3 ./ci/jobs/autoassign_approvers.py",
            runs_on=RunnerLabels.ARM_TINY,
            enable_gh_auth=True,
            post_hooks=[CI_BUDDY_ALERT_HOOK],
        ),
        Job.Config(
            # Dispatches the MasterTests workflow on the master head, unless that head
            # already has a run (see ci/workflows/master_tests.py).
            name="Start MasterTests",
            command="python3 ./ci/jobs/scripts/workflow_hooks/master_tests_gate.py",
            runs_on=RunnerLabels.ARM_TINY,
            enable_gh_auth=True,
            secrets=[robot_token_secret],
            post_hooks=[CI_BUDDY_ALERT_HOOK],
        ),
        Job.Config(
            # Investigates the failures that keep happening on master and
            # reverts the pull requests that caused them. See
            # ci/jobs/revert_ci_regressions.py. The job bounds itself to
            # RUN_BUDGET_SEC so that consecutive hourly runs never overlap;
            # the timeout here only catches a run that hangs past that.
            name="Revert CI regressions",
            command="python3 ./ci/jobs/revert_ci_regressions.py",
            runs_on=RunnerLabels.ARM_TINY,
            # The job runs an AI agent over CI output that a merged pull
            # request can write, so nothing may hand it a GitHub credential
            # before any guard has run: the checkout must not carry the
            # workflow token in its git config, and the runner must not
            # pre-authenticate `gh` for the job -- that would write the App
            # token into the default `gh` store on disk, where the agent can
            # read it however its own environment is pointed. The job fetches
            # the public repository anonymously and mints its own App token in
            # the revert path instead, after the agent has run.
            enable_gh_auth=False,
            checkout_persist_credentials=False,
            timeout=70 * 60,
            # Safe after the agent: it never writes to this checkout (see `run_agent`).
            post_hooks=[CI_BUDDY_ALERT_HOOK],
        ),
    ],
    secrets=SECRETS + [robot_token_secret],
    enable_report=True,
    enable_cidb=False,
    # Every hour, every day: a regression merged on a Friday evening must not
    # sit on master until Monday.
    cron_schedules=["0 * * * *"],
)

WORKFLOWS = [
    workflow,
]
