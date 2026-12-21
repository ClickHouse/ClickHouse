from ci.defs.defs import SYNC
from ci.praktika.gh import GH
from ci.praktika.info import Info
from ci.praktika.result import Result

# Posts the `CH Inc sync` awaiting marker that tells the sync process it can start.
# It runs as a tiny job after `Style check` and `Code Review`, so it fires only once
# both passed (a red dependency drops this job via `run_after`). It is wired only into
# the `PR` workflow, because only its changes are synced to the private repository.


def set_sync_status_awaiting():
    if Info().repo_name != "ClickHouse/ClickHouse":
        print(f"Not applicable for repo [{Info().repo_name}], skipping")
        return True

    statuses = GH.get_commit_statuses()
    if statuses is None:
        print(f"Failed to fetch commit statuses, cannot set [{SYNC}]")
        return False

    if SYNC in statuses:
        print(
            f"Commit status [{SYNC}] already exists with description "
            f"[{statuses[SYNC].description}], skipping"
        )
        return True

    return GH.post_commit_status(
        name=SYNC,
        status=Result.Status.PENDING,
        description="awaiting",
        url="",
    )


if __name__ == "__main__":
    # The top-level result must be named after the job (not `SYNC`), so the runner
    # finds `result_set_sync_status.json` instead of leaving the job result RUNNING.
    Result.create_from(
        results=[
            Result.from_commands_run(
                name="set pending status",
                command=set_sync_status_awaiting,
            )
        ]
    ).complete_job()
