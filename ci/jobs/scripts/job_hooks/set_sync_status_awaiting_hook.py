from ci.defs.defs import SYNC
from ci.praktika.gh import GH
from ci.praktika.info import Info
from ci.praktika.result import Result

# This status is a marker that the sync process can be started. We set it from
# the `Style check` job because that job always runs for PRs, whereas the
# `Code Review` job can be skipped, and as a post-hook so it is posted only after
# the job's preliminary checks pass. It is wired only in the `PR` workflow: that
# is the only workflow whose changes are synced to the private repository, so the
# backport and merge-queue workflows reuse the shared `Style check` job config
# without this hook.


def main():
    if Info().repo_name != "ClickHouse/ClickHouse":
        print(f"Not applicable for repo [{Info().repo_name}], skipping")
        return

    # Post-hooks run even when the job fails; do not advertise that the sync can
    # be started if the `Style check` preliminary checks did not pass.
    job_result = Result.from_fs(Info().job_name)
    if not job_result.is_ok():
        print(f"[{Info().job_name}] did not pass, skip setting [{SYNC}]")
        return

    statuses = GH.get_commit_statuses()
    if statuses is None:
        print(f"Failed to fetch commit statuses, skip setting [{SYNC}]")
        return

    if SYNC in statuses:
        print(
            f"Commit status [{SYNC}] already exists with description "
            f"[{statuses[SYNC].description}], skipping"
        )
        return

    GH.post_commit_status(
        name=SYNC,
        status=Result.Status.PENDING,
        description="awaiting",
        url="",
    )


if __name__ == "__main__":
    main()
