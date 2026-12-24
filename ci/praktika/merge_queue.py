"""
Removing the pull request that broke its merge group from the merge queue.

The merge queue builds a stack: the group of the first entry is the base branch plus
its pull request, the group of every next entry is the group below plus one more pull
request. Each group gets its own workflow run. When a pull request breaks a job, its
group fails, and so does every group above it, because they all contain it.

GitHub removes a failing pull request only when its group is the first one of the
queue. A pull request that fails in the middle of the stack stays there until the
entries below it are merged or removed. Until then every group above it is lost, and
whenever the stack is rebuilt for another reason, it is built on top of the broken
pull request again.

A group knows more than the queue does. If a job fails in a group and the same job
passed in the group below (the base of the group), the failure came with the pull
request of this group, or it is a flaky failure of this group: either way the queue
would remove this pull request once it reaches the head. This module removes it at
once, so the groups above are rebuilt without it.

Nothing is removed when the group below failed the same job (the culprit is below, and
its own run removes it), when the group below has not said yet (see `wait_s`), or when
the queue has already rebuilt the entry and this run is not its current one.
"""

import json
import time
import traceback
from typing import Dict, List, Optional

from ._environment import _Environment
from .gh import GH


class MergeQueue:
    class Verdict:
        # The base passed the job: the failure came with the pull request of this group.
        PASSED = "passed"
        # The base did not pass it, or it cannot tell: do not remove.
        NOT_PASSED = "not passed"
        # The base has not finished the job yet.
        PENDING = "pending"

    class Outcome:
        REMOVED = "removed"
        NOT_CURRENT = "not current"
        NOT_CULPRIT = "not the culprit"
        UNDECIDED = "undecided"

    # Conclusions of a GitHub Actions job that mean it did not pass.
    _NOT_PASSED_CONCLUSIONS = (
        "failure",
        "cancelled",
        "timed_out",
        "startup_failure",
        "action_required",
        "stale",
    )
    POLL_INTERVAL_S = 60
    # How many times to ask GitHub to remove the pull request, see `remove_culprit`.
    DEQUEUE_ATTEMPTS = 3
    # How long the final job of a failed group waits for the group below to finish the
    # jobs that failed here. The groups of a rebuilt stack start together, so this is
    # about the duration of the longest job.
    BASE_WAIT_S = 20 * 60

    _ENTRY_QUERY = """
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      id
      mergeQueueEntry {
        position
        state
        headCommit { oid }
        baseCommit { oid }
      }
    }
  }
}
"""

    _DEQUEUE_MUTATION = """
mutation($id: ID!) {
  dequeuePullRequest(input: {id: $id}) {
    mergeQueueEntry { position }
  }
}
"""

    @classmethod
    def base_verdict(cls, base_run: Optional[Dict], job_name: str) -> str:
        """What the workflow run of the base commit says about `job_name`.

        `base_run` is that run as `get_base_run` returns it: its `status` and its
        `jobs` as the GitHub API lists them (`name`, `status`, `conclusion`). It is
        `None` if the base commit has no such run: it is not a commit of the merge
        queue (a direct push to the base branch).
        """
        if base_run is None:
            return cls.Verdict.NOT_PASSED
        base_jobs = base_run["jobs"]
        job = next((j for j in base_jobs if j.get("name") == job_name), None)
        if job is None or job.get("status") != "completed":
            # A job that waits for its dependencies is not listed yet. In a run that
            # has ended it will never be.
            if base_run["status"] == "completed":
                return cls.Verdict.NOT_PASSED
            return cls.Verdict.PENDING
        conclusion = job.get("conclusion")
        if conclusion == "success":
            return cls.Verdict.PASSED
        if conclusion == "skipped":
            # Skipped because the cache has a successful run with the same digest, or
            # because the changes do not affect the job: the job does not fail on
            # the base. Skipped because a job it depends on failed: it did not run.
            # In the second case the failed job is in the list by now.
            if any(
                j.get("conclusion") in cls._NOT_PASSED_CONCLUSIONS for j in base_jobs
            ):
                return cls.Verdict.NOT_PASSED
            return cls.Verdict.PASSED
        return cls.Verdict.NOT_PASSED

    @classmethod
    def get_entry(cls, pr_number: int, repo: str) -> Optional[Dict]:
        """The pull request's node id and its merge queue entry (`None` if not queued)."""
        owner, name = repo.split("/", 1)
        data = GH._gh_graphql_json(
            cls._ENTRY_QUERY, {"owner": owner, "name": name, "number": int(pr_number)}
        )
        pull_request = data["data"]["repository"]["pullRequest"]
        entry = pull_request["mergeQueueEntry"]
        if not entry:
            return None
        return {
            "id": pull_request["id"],
            "position": entry["position"],
            "state": entry["state"],
            "head_sha": (entry["headCommit"] or {}).get("oid", ""),
            "base_sha": (entry["baseCommit"] or {}).get("oid", ""),
        }

    @classmethod
    def get_base_run(
        cls, base_sha: str, workflow_name: str, repo: str
    ) -> Optional[Dict]:
        """The merge queue run of `workflow_name` on `base_sha` (its `status` and its
        `jobs`), or `None` if there is no such run."""
        runs = GH.api_json(
            f"repos/{repo}/actions/runs",
            fields={"head_sha": base_sha, "event": "merge_group", "per_page": 100},
        )
        runs = [
            run
            for run in (runs or {}).get("workflow_runs", [])
            if run.get("name") == workflow_name
        ]
        if not runs:
            return None
        run = max(runs, key=lambda run: (run.get("created_at", ""), run.get("id", 0)))
        pages = GH.api_json(
            f"repos/{repo}/actions/runs/{run['id']}/jobs",
            fields={"filter": "latest", "per_page": 100},
            paginate=True,
        )
        return {
            "status": run.get("status"),
            "jobs": [job for page in pages or [] for job in page.get("jobs", [])],
        }

    @classmethod
    def dequeue(cls, pull_request_id: str) -> None:
        """Ask GitHub once to remove the pull request from the merge queue. Raises if
        the request fails or GitHub refuses.

        Once: the mutation takes the pull request, not the merge group, so it removes
        whatever entry the pull request has when it arrives. A retry inside this call
        would send it again after a backoff, without a look at the entry in between.
        The caller repeats the call, and reads the entry before each one.
        """
        out = GH.get_output_with_retries(
            [
                "gh",
                "api",
                "graphql",
                "-f",
                f"query={cls._DEQUEUE_MUTATION}",
                "-f",
                f"id={pull_request_id}",
            ],
            retries=1,
            strict=True,
        )
        errors = json.loads(out).get("errors")
        if errors:
            raise RuntimeError(f"dequeuePullRequest returned errors: {errors}")

    @classmethod
    def remove_culprit(
        cls,
        workflow_name: str,
        failed_job_names: List[str],
        report_url: str = "",
        wait_s: int = 0,
    ) -> str:
        """Remove the pull request of this merge group from the queue if one of
        `failed_job_names` passed in the group below. Returns a `MergeQueue.Outcome`.

        With `wait_s` it waits up to that long for the group below to finish the jobs
        that it has not finished yet: the groups of a rebuilt stack start together, and
        a job usually fails sooner than it passes.
        """
        env = _Environment.get()
        repo = env.REPOSITORY
        pr_number = env.LINKED_PR_NUMBER
        assert pr_number, "the merge group has no pull request number"
        deadline = time.monotonic() + wait_s
        while True:
            entry = cls._current_entry(pr_number, repo, env.SHA)
            if not entry:
                return cls.Outcome.NOT_CURRENT

            base_run = cls.get_base_run(entry["base_sha"], workflow_name, repo)
            verdicts = {
                job_name: cls.base_verdict(base_run, job_name)
                for job_name in failed_job_names
            }
            print(
                f"Merge queue: PR #{pr_number} at position [{entry['position']}], "
                f"base [{entry['base_sha']}], the failed jobs in the base: {verdicts}"
            )
            passed = [j for j, v in verdicts.items() if v == cls.Verdict.PASSED]
            if passed:
                # The mutation takes the pull request, not the group, so it removes
                # whatever entry the pull request has by then. The verdict above took
                # several requests, and a failed attempt takes time too, and the queue
                # could rebuild the group meanwhile: read the entry again right
                # before every attempt. GitHub has no removal that is conditional on
                # the head commit, so the time between this read and the one request
                # of the attempt stays unprotected.
                #
                # After a failed attempt the entry can be gone: the queue removes
                # the first entry itself when its group fails, or the request did its
                # work and only the answer was lost (then there is no comment). Either
                # way there is nothing left to do.
                error = None
                for attempt in range(cls.DEQUEUE_ATTEMPTS + 1):
                    entry = cls._current_entry(pr_number, repo, env.SHA)
                    if not entry:
                        return cls.Outcome.NOT_CURRENT
                    if attempt == cls.DEQUEUE_ATTEMPTS:
                        raise error
                    try:
                        cls.dequeue(entry["id"])
                        break
                    except Exception as e:
                        error = e
                        print(
                            f"Merge queue: attempt [{attempt + 1}] to remove "
                            f"PR #{pr_number} failed: {e}"
                        )
                print(
                    f"Merge queue: removed PR #{pr_number} - {passed} failed in its "
                    f"group and passed in the group below"
                )
                cls._comment(pr_number, repo, passed, report_url)
                return cls.Outcome.REMOVED
            if cls.Verdict.PENDING not in verdicts.values():
                return cls.Outcome.NOT_CULPRIT
            if time.monotonic() + cls.POLL_INTERVAL_S > deadline:
                return cls.Outcome.UNDECIDED
            time.sleep(cls.POLL_INTERVAL_S)

    @classmethod
    def _current_entry(cls, pr_number: int, repo: str, sha: str) -> Optional[Dict]:
        """The merge queue entry of the pull request if `sha` is the head commit of
        its group. `None` if the pull request has left the queue or the queue has
        rebuilt its group: then the run of `sha` is not the one the queue waits for,
        and it must not touch the entry."""
        entry = cls.get_entry(pr_number, repo)
        if entry and entry["head_sha"] == sha:
            return entry
        print(
            f"Merge queue: this run is not of the current group of PR #{pr_number} "
            f"(entry: {entry}) - nothing to remove"
        )
        return None

    @classmethod
    def try_remove_culprit(cls, *args, **kwargs) -> Optional[str]:
        """`remove_culprit` for a job whose verdict is already decided: an error here
        (GitHub is not available, the token may not change the queue) is reported in
        the workflow report and does not change the result of the job. The queue then
        removes the pull request itself, later."""
        try:
            return cls.remove_culprit(*args, **kwargs)
        except Exception as e:
            traceback.print_exc()
            error = f"Failed to remove the pull request from the merge queue: {e}"
            print(f"ERROR: {error}")
            _Environment.get().add_workflow_error(error)
            return None

    @classmethod
    def _comment(
        cls, pr_number: int, repo: str, passed_in_base: List[str], report_url: str
    ) -> None:
        jobs = ", ".join(f"`{job}`" for job in passed_in_base)
        report = f" ([report]({report_url}))" if report_url else ""
        body = (
            f"Removed from the merge queue: {jobs} failed in the merge group of this "
            f"pull request{report} and passed in the group it was built on, so the "
            f"failure comes with this pull request, or it is flaky. It was removed "
            f"without waiting for its turn, so that the pull requests behind it "
            f"are not built on top of it. It can be added to the queue again once "
            f"the failure is dealt with."
        )
        if not GH.post_pr_comment(comment_body=body, pr=pr_number, repo=repo):
            print(f"ERROR: failed to comment on PR #{pr_number}")
