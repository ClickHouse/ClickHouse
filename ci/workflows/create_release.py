import os

from praktika import Job, Workflow

from ci.defs.defs import GH_AUTH_WRITE_LAMBDA_NAME, SECRETS

release_job = Job.Config(
    # Differs from the workflow name: both results share one S3 key otherwise
    name="Create Release",
    runs_on=["self-hosted", "amd-release-maker"],
    command="PYTHONPATH=. python3 ./ci/jobs/release_job.py",
    timeout=2 * 3600,
    enable_gh_auth=True,
    gh_auth_lambda_name=GH_AUTH_WRITE_LAMBDA_NAME,
)

workflow = Workflow.Config(
    name="CreateRelease",
    engine=Workflow.Engine.GH_ACTIONS,
    event=Workflow.Event.DISPATCH,
    jobs=[release_job],
    secrets=SECRETS,
    # Releases mutate shared state (tags, package repos, Docker tags); never run
    # two concurrently. Dispatch workflows always emit `concurrency: group:
    # ${{ github.workflow }}`, which serializes CreateRelease runs. auto_releases.yml
    # reuses this workflow via `uses:`, relying on the `workflow_call` trigger that
    # dispatch workflows now always emit.
    # Route the job's pass/fail to the Slack Praktika app (the praktika-native
    # replacement for the dropped CIBuddy notifications), as master /
    # release_branches / pull_request do, so a failed release is not silent.
    enable_concurrency_queue=True,
    enable_slack_feed=True,
    # Uploads the job's `Result.files` (the reprepro, createrepo_c and geesefs logs) to S3
    enable_report=os.getenv("GITHUB_REPOSITORY", "ClickHouse/ClickHouse")
    == "ClickHouse/ClickHouse",
    inputs=[
        Workflow.Config.InputConfig(
            name="ref",
            description="Git reference (branch or commit SHA) from which to create the release",
            is_required=True,
            default_value="",
        ),
        Workflow.Config.InputConfig(
            name="skip-repo",
            description="Skip repo updates (package export/test); for recovery/rerun",
            is_required=False,
            default_value="false",
            is_boolean=True,
        ),
        Workflow.Config.InputConfig(
            name="skip-docker",
            description="Skip docker image builds; for recovery/rerun",
            is_required=False,
            default_value="false",
            is_boolean=True,
        ),
        Workflow.Config.InputConfig(
            name="dry-run",
            description="Dry run — show what would be done without making changes",
            is_required=False,
            default_value="false",
            is_boolean=True,
        ),
        Workflow.Config.InputConfig(
            name="assignee",
            description="GitHub login to assign the changelog PR to (optional)",
            is_required=False,
            default_value="",
        ),
    ],
)

WORKFLOWS = [workflow]
