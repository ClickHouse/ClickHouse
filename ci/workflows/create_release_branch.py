from praktika import Job, Workflow

from ci.defs.defs import GH_AUTH_WRITE_LAMBDA_NAME, SECRETS, RunnerLabels

release_branch_job = Job.Config(
    name="CreateReleaseBranch",
    # A general-purpose runner suffices: the flow needs git and gh, none of the release-maker's tooling.
    runs_on=RunnerLabels.ARM_SMALL,
    command="PYTHONPATH=. python3 ./ci/jobs/release_branch_job.py",
    timeout=2 * 3600,
    enable_gh_auth=True,
    gh_auth_lambda_name=GH_AUTH_WRITE_LAMBDA_NAME,
)

workflow = Workflow.Config(
    name="CreateReleaseBranch",
    event=Workflow.Event.DISPATCH,
    engine=Workflow.Engine.GH_ACTIONS,
    jobs=[release_branch_job],
    secrets=SECRETS,
    # Join CreateRelease's group so a branch cut cannot overlap an in-flight patch and publish a stale `:latest`.
    concurrency_group="CreateRelease",
    enable_concurrency_queue=True,
    # Cutting a branch mutates shared state (tag, branch, master bump PR); the
    # dispatch concurrency group serializes runs. It must never overlap a patch
    # release either - that flow lives in the separate CreateRelease workflow.
    enable_slack_feed=True,
    inputs=[
        Workflow.Config.InputConfig(
            name="dry-run",
            description="Dry run — show what would be done without making changes",
            is_required=False,
            default_value="false",
            is_boolean=True,
        ),
    ],
)

WORKFLOWS = [workflow]
