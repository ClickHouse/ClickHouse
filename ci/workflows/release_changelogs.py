from praktika import Job, Secret, Workflow

from ci.defs.defs import BASE_BRANCH, SECRETS

# The changelogs of the new releases, pushed to master once a day as one commit
# (`ci/jobs/release_changelogs_job.py`).
#
# Every release used to push its own commit to master right after the release, in the
# afternoon: `AutoReleases` starts at 11:45 UTC and makes the releases one after
# another, so the pushes came about 50 minutes apart between 13:00 and 16:15 UTC.
# A push to master moves the base of the merge queue, and the queue throws away every
# merge group it is building and starts again. Over 2026-12-17 to 2026-12-20 thirteen
# such pushes discarded 163 `MergeQueueCI` runs, in the busiest hours of the queue
# (14 to 21 runs started per hour on average, against 3 to 4 at 06:00 and 07:00 UTC).
#
# Now there is one push a day, at the hour when the queue is the least busy: over
# 2026-11-29 to 2026-12-19 the median number of merge groups started between 06:00
# and 08:00 UTC was one per hour, and on 9 of the 21 days there was none at 06:00.

robot_token_secret = Secret.Config(
    name="ROBOT_CLICKHOUSE_COMMIT_TOKEN",
    type=Secret.Type.GH_SECRET,
)

release_changelogs_job = Job.Config(
    # Differs from the workflow name: both results share one S3 key otherwise
    name="Push Release Changelogs",
    # The pool of the release job: the push to master takes the same robot token.
    runs_on=["self-hosted", "amd-release-maker"],
    command="PYTHONPATH=. python3 ./ci/jobs/release_changelogs_job.py",
    timeout=2 * 3600,
    secrets=[robot_token_secret],
)

workflow = Workflow.Config(
    name="ReleaseChangelogs",
    engine=Workflow.Engine.GH_ACTIONS,
    event=Workflow.Event.SCHEDULE,
    branches=[BASE_BRANCH],
    jobs=[release_changelogs_job],
    secrets=SECRETS + [robot_token_secret],
    # A failure must not be silent: the changelogs then stay off master until the
    # next run that succeeds picks them up.
    enable_slack_feed=True,
    enable_report=True,
    enable_cidb=False,
    cron_schedules=["15 6 * * *"],
    inputs=[
        Workflow.Config.InputConfig(
            name="dry-run",
            description="Dry run — generate the changelogs, do not commit and do not push",
            is_required=False,
            default_value="false",
            is_boolean=True,
        ),
    ],
)

WORKFLOWS = [
    workflow,
]
