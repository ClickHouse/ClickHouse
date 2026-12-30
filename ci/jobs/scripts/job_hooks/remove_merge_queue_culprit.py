"""
A merge queue job post-hook: when the job fails its merge group, tell GitHub the
group is not mergeable and remove the pull request that broke it from the queue.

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
would remove this pull request once it reaches the head. This hook removes it at once,
so the groups above are rebuilt without it.

Nothing is removed when the group below failed the same job (the culprit is below, and
its own run removes it), when the group below has not said yet (see `wait_s`), or when
the queue has already rebuilt the entry and this run is not its current one.

It is wired both as a post-hook of every job and as a workflow post-hook:
- As a job post-hook it runs right after the job fails, so it acts earlier than the
  final `Finish Workflow` job would.
- As a workflow post-hook it runs in the `Finish Workflow` job and sweeps every job
  that failed the merge group - a safety net for the case a per-job run did not act
  (it died for an unknown reason, or the group below had not finished the job yet).

The `Finish Workflow` job is also the only one that sets the required `Mergeable Check`
commit status, so this hook sets it to a failure too - GitHub then knows the group is
not mergeable without waiting for that job.
"""

import json
import time
import traceback
from typing import Dict, List, Optional

from ci.praktika._environment import _Environment
from ci.praktika.gh import GH
from ci.praktika.gh_auth import GHAuth
from ci.praktika.info import Info
from ci.praktika.mangle import _get_workflows
from ci.praktika.result import Result
from ci.praktika.settings import Settings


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
    # How long a failed job waits for the group below to finish the same job. The groups
    # of a rebuilt stack start together, and a job usually fails sooner than it passes,
    # so this is about the duration of the longest job.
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

    @staticmethod
    def fails_merge_group(job_config, job_result) -> bool:
        """Whether a job's failure fails its merge group: it is a real job that is not
        allowed to fail, and it completed with a failure (not dropped)."""
        return (
            job_config is not None
            and not job_config.allow_failure
            and job_result.is_completed()
            and not job_result.is_ok()
            and not job_result.is_dropped()
        )

    @classmethod
    def mark_not_mergeable(cls, workflow_name: str, failed_job_names: List[str]) -> None:
        """Set the required `Mergeable Check` commit status of the merge group to a
        failure, so GitHub knows the group is not mergeable without waiting for the
        final job (the only other place that sets it). Best effort: an error is reported
        in the workflow report and changes nothing else."""
        name = (
            Settings.READY_FOR_MERGE_CUSTOM_STATUS_NAME
            or f"Ready For Merge [{workflow_name}]"
        )
        failed_csv = ",".join(failed_job_names)
        description = (
            f"Failed: {failed_csv}"
            if failed_csv and len(failed_csv) < 80
            else f"Failed: {len(failed_job_names)}"
        )
        if not GH.post_commit_status(
            name=name,
            status=Result.Status.FAIL,
            description=description,
            url="",
        ):
            error = f"Failed to set the [{name}] commit status for the merge group"
            print(f"ERROR: {error}")
            _Environment.get().add_workflow_error(error)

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


def _failed_merge_group_jobs(workflow) -> List[str]:
    """Every job of the workflow that failed its merge group, read from the workflow
    result on the filesystem. Used by the final-job sweep (the workflow post-hook).

    It reads the published results, so it misses a job whose runner died before writing
    one: its result stays unfinished, and `_finish_workflow` reconciles it into a failure
    only after this post-hook runs. That is a rare infrastructure loss, and GitHub still
    removes such a pull request when its group reaches the head of the queue, so the gap
    is left as is."""
    names = []
    for job_result in Result.from_fs(workflow.name).results:
        if job_result.name == Settings.FINISH_WORKFLOW_JOB_NAME:
            continue
        job_config = next(iter(workflow.find_jobs(job_result.name)), None)
        if MergeQueue.fails_merge_group(job_config, job_result):
            names.append(job_result.name)
    return names


def main():
    env = _Environment.get()
    if not Info().is_merge_queue_event:
        print("Not a merge queue event - nothing to do")
        return

    job_name = env.JOB_NAME
    workflow = _get_workflows(name=env.WORKFLOW_NAME)[0]

    # Wired both as a post-hook of every job and as a workflow post-hook. In the final
    # `Finish Workflow` job it sweeps every job that failed the merge group (a safety net
    # for a per-job run that did not act); in any other job it looks at that job alone.
    if job_name == Settings.FINISH_WORKFLOW_JOB_NAME:
        failed_job_names = _failed_merge_group_jobs(workflow)
        report_url = Info().get_report_url(latest=False)
    else:
        job_config = next(iter(workflow.find_jobs(job_name)), None)
        result = Result.from_fs(job_name)
        failed_job_names = (
            [job_name] if MergeQueue.fails_merge_group(job_config, result) else []
        )
        report_url = Info().get_job_report_url(latest=False)

    if not failed_job_names:
        print(f"[{job_name}]: no job failed the merge group - nothing to do")
        return

    # Mint a token for the merge queue API calls from the workflow's lambda. The hook does
    # this itself, so the jobs do not need `enable_gh_auth`. Without a token there is
    # nothing to do here; the queue then removes the pull request itself, as before.
    if not GHAuth.auth(workflow, no_strict=True):
        error = "Failed to authenticate to GitHub to look at the merge queue"
        print(f"ERROR: {error}")
        env.add_workflow_error(error)
        return

    # Tell GitHub the group is not mergeable now, with the required status that only the
    # final job sets otherwise, so the queue does not wait for it.
    MergeQueue.mark_not_mergeable(workflow.name, failed_job_names)

    # Remove the pull request from the queue if the failure came with it (see the module
    # docstring). Best effort: an error falls back to the queue's own removal.
    MergeQueue.try_remove_culprit(
        workflow.name,
        failed_job_names,
        report_url=report_url,
        wait_s=MergeQueue.BASE_WAIT_S,
    )


if __name__ == "__main__":
    main()
