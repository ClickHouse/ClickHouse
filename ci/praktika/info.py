import hashlib
import json
import os
import tempfile
import traceback
import urllib.parse
from pathlib import Path
from typing import Optional

from .settings import Settings
from .workflow import Workflow

class Info:

    def __init__(self):
        from ._environment import _Environment

        self.env = _Environment.get()
        self.workflow = None

    @property
    def sha(self):
        return self.env.SHA

    @property
    def pr_number(self):
        return self.env.PR_NUMBER

    @property
    def linked_pr_number(self):
        """
        PR associated with the merge commit for Push or Merge Queue workflow
        :return: PR number or 0 if not applicable or not found
        """
        return self.env.LINKED_PR_NUMBER

    def set_parent_pr_number(self, pr_number):
        self.env.JOB_KV_DATA["parent_pr_number"] = pr_number
        self.env.dump()
        return self

    @property
    def workflow_name(self):
        return self.env.WORKFLOW_NAME

    @property
    def event_time(self):
        return self.env.EVENT_TIME

    @property
    def workflow_start_time(self):
        """When this workflow run started, as a Unix timestamp.

        The same value in every job of the run, and a rerun keeps it, unlike
        the per-job start time.
        """
        return self.env.WORKFLOW_START_TIME

    @property
    def ci_config(self):
        """Out-of-repo CI config ({slug}-ci-config in SSM), resolved once by the
        controller at run start and frozen into run metadata. The same value in
        every job of the run (and across a resume); read from here, not SSM.
        Empty dict when no config parameter is set. See praktika/docs/ci-config.md.
        """
        return self.env.CI_CONFIG or {}

    @property
    def event_action(self):
        return self.env.EVENT_ACTION

    @property
    def job_config(self):
        return self.env.JOB_CONFIG

    @property
    def job_name(self):
        return self.env.JOB_NAME

    @property
    def pr_body(self):
        return self.env.PR_BODY

    @property
    def pr_title(self):
        return self.env.PR_TITLE

    @property
    def updated_at(self):
        return self.env.EVENT_TIME

    @property
    def pr_url(self):
        return self.env.CHANGE_URL

    @property
    def commit_url(self):
        return self.env.COMMIT_URL

    @property
    def change_url(self):
        return self.pr_url if self.pr_number else self.commit_url

    @property
    def git_branch(self):
        return self.env.BRANCH

    @property
    def base_branch(self):
        return self.env.BASE_BRANCH

    @property
    def git_sha(self):
        return self.env.SHA

    @property
    def repo_name(self):
        return self.env.REPOSITORY

    @property
    def repo_owner(self):
        return os.getenv("GITHUB_REPOSITORY_OWNER", "")

    @property
    def fork_name(self):
        return self.env.FORK_NAME

    @property
    def commit_message(self):
        return self.env.COMMIT_MESSAGE

    @property
    def user_name(self):
        return self.env.USER_LOGIN

    @property
    def commit_authors(self):
        return self.env.COMMIT_AUTHORS or []

    def base_git_history(self):
        """Base-branch commit SHAs from this PR's merge-base back, newest first
        (capped at a fixed depth). For a push/dispatch run, the history from HEAD.

        Resolved once by the controller from the repo's real git history and the
        same for every job of the run — works whether or not the S3 repo snapshot
        and ephemeral PR merge are enabled (jobs restore a history-free snapshot, so
        they cannot compute it locally). Returns an empty list when it could not be
        determined.
        """
        return self.env.BASE_GIT_HISTORY or []

    @property
    def run_url(self):
        return self.env.RUN_URL

    @property
    def run_id(self):
        return self.env.RUN_ID

    @property
    def run_attempt(self):
        """Attempt number of this run, 1-based (1 = first attempt). Unified
        across engines: GITHUB_RUN_ATTEMPT on GitHub Actions, per-job re-run
        count + 1 on the native orchestrator."""
        return self.env.RUN_ATTEMPT

    @property
    def run_attempt_started_at(self):
        """Wall-clock start (Unix ts) of the current attempt, set by the native
        orchestrator when it re-runs a job; 0 on the first attempt and on GitHub
        Actions (which exposes the attempt start via the REST API instead)."""
        return self.env.RUN_ATTEMPT_STARTED_AT

    @property
    def pr_labels(self):
        return self.env.PR_LABELS

    @property
    def pr_is_draft(self):
        return self.env.PR_IS_DRAFT

    @property
    def instance_type(self):
        return self.env.INSTANCE_TYPE

    @property
    def is_merge_queue_event(self):
        # EVENT_TYPE always holds a Workflow.Event value, never GitHub's event
        # name: the GitHub event is called "merge_group", praktika's value is
        # "merge_queue". Compare against the enum so the two cannot drift.
        return self.env.EVENT_TYPE == Workflow.Event.MERGE_QUEUE

    @property
    def target_branch(self):
        """The branch the commit lands on: the base branch of a PR, the queue's base branch in the merge
        queue (`gh-readonly-queue/<base branch>/pr-<number>-<sha>`), else the pushed branch."""
        if self.pr_number > 0:
            return self.base_branch
        if self.is_merge_queue_event:
            return self.git_branch.removeprefix("gh-readonly-queue/").split("/pr-")[0]
        return self.git_branch

    @property
    def is_push_event(self):
        return self.env.EVENT_TYPE == "push"

    @property
    def is_dispatch_event(self):
        return self.env.EVENT_TYPE == "dispatch"

    @property
    def instance_lifecycle(self):
        return self.env.INSTANCE_LIFE_CYCLE

    @property
    def instance_id(self):
        return self.env.INSTANCE_ID

    @property
    def is_local_run(self):
        return self.env.LOCAL_RUN

    # TODO: Consider defining secrets outside of workflow as it project data in most of the cases
    def get_secret(self, name):
        from .mangle import _get_workflows

        if not self.workflow:
            self.workflow = _get_workflows(self.env.WORKFLOW_NAME)[0]
        return self.workflow.get_secret(name)

    def get_job_url(self):
        if not self.env.WORKFLOW_JOB_DATA:
            return ""
        check_run_id = self.env.WORKFLOW_JOB_DATA.get("check_run_id")
        # GitHub Actions: RUN_URL is the actions run page, whose per-job view is
        # <run>/job/<id>. Native path: RUN_URL is just the change/PR URL, so
        # <run>/job/<id> would be a dead link — build the check-run URL instead.
        if "/actions/runs/" in (self.env.RUN_URL or ""):
            return f"{self.env.RUN_URL}/job/{check_run_id}"
        return self.get_check_run_url_static(
            repo=self.env.REPOSITORY,
            check_run_id=check_run_id,
            pr_number=self.env.PR_NUMBER,
            sha=self.env.SHA,
        )

    def get_job_report_url(self, latest=False):
        url = self.get_report_url(latest=latest)
        return url + f"&name_1={urllib.parse.quote(self.env.JOB_NAME, safe='')}"

    def get_report_url(self, latest=False):
        sha = self.env.SHA
        if latest:
            sha = "latest"
        return self.get_specific_report_url(
            pr_number=self.env.PR_NUMBER, branch=self.env.BRANCH, sha=sha
        )

    def dump(self):
        self.env.dump()

    def get_specific_report_url(
        self, pr_number, branch, sha, job_name="", workflow_name=""
    ):
        from .settings import Settings

        if pr_number:
            ref_param = f"PR={pr_number}"
        else:
            assert branch
            ref_param = f"REF={branch}"
        path = Settings.S3_REPORT_BUCKET
        for bucket, endpoint in (Settings.S3_BUCKET_TO_HTTP_ENDPOINT or {}).items():
            if bucket in path:
                path = path.replace(bucket, endpoint)
                break
        workflow_name = workflow_name or self.env.WORKFLOW_NAME
        res = f"https://{path}/{Settings.HTML_PAGE_NAME}?{ref_param}&sha={sha}&name_0={urllib.parse.quote(workflow_name, safe='')}"
        if job_name:
            res += f"&name_1={urllib.parse.quote(job_name, safe='')}"
        return res

    @staticmethod
    def get_specific_report_url_static(pr_number, branch, sha, job_name, workflow_name):
        from .settings import Settings

        if pr_number:
            ref_param = f"PR={pr_number}"
        else:
            assert branch
            ref_param = f"REF={branch}"
        path = Settings.S3_REPORT_BUCKET
        for bucket, endpoint in (Settings.S3_BUCKET_TO_HTTP_ENDPOINT or {}).items():
            if bucket in path:
                path = path.replace(bucket, endpoint)
                break
        res = f"https://{path}/{Settings.HTML_PAGE_NAME}?{ref_param}&sha={sha}&name_0={urllib.parse.quote(workflow_name, safe='')}"
        if job_name:
            res += f"&name_1={urllib.parse.quote(job_name, safe='')}"
        return res

    @staticmethod
    def get_check_run_url_static(repo, check_run_id, pr_number=0, sha=""):
        """GitHub UI URL for a check run, e.g.
        ``https://github.com/ClickHouse/praktika/pull/147/checks?check_run_id=106575590543``.

        A check run is anchored to a PR when there is one (the tabbed
        Checks view under the PR), otherwise to its head commit. Returns ""
        when repo or id is missing so callers can skip the link cleanly.
        """
        if not repo or not check_run_id:
            return ""
        if pr_number:
            anchor = f"pull/{int(pr_number)}"
        elif sha:
            anchor = f"commit/{sha}"
        else:
            # No PR and no sha to anchor to; GitHub's bare check-run URL
            # redirects to the right place on its own.
            return f"https://github.com/{repo}/runs/{check_run_id}"
        return f"https://github.com/{repo}/{anchor}/checks?check_run_id={check_run_id}"

    @staticmethod
    def get_workflow_input_value(input_name) -> Optional[str]:
        from .settings import _Settings

        try:
            with open(_Settings.WORKFLOW_INPUTS_FILE, "r", encoding="utf8") as f:
                input_obj = json.load(f)
                return input_obj[input_name]
        except Exception as e:
            print(f"ERROR: Exception, while reading workflow input [{e}]")
        return None

    @staticmethod
    def set_workflow_inputs(inputs: dict) -> None:
        """Persist workflow_dispatch inputs for jobs to read via
        `get_workflow_input_value`.

        Mirrors the heredoc the YAML generator emits in CI; used by the
        praktika `--workflow-input` CLI flag for local job runs.
        """
        from .settings import _Settings

        os.makedirs(_Settings.TEMP_DIR, exist_ok=True)
        with open(_Settings.WORKFLOW_INPUTS_FILE, "w", encoding="utf8") as f:
            json.dump(inputs, f)

    def set_pr_labels(self, labels, reset=False):
        self.env.set_pr_labels(labels, reset=reset)

    def add_pr_label(self, label):
        self.env.add_pr_label(label)

    def remove_pr_label(self, label):
        self.env.remove_pr_label(label)

    def store_kv_data(self, key, value):
        print(f"Store workflow kv data: key [{key}], value [{value}]")
        self.env.JOB_KV_DATA[key] = value
        self.env.dump()

    def get_kv_data(self, key=None):
        kv_data = self.env.JOB_KV_DATA
        if key:
            return kv_data.get(key, None)
        return kv_data

    def get_changed_files(self):
        return self.get_kv_data().get("changed_files", None)

    def get_changed_file_statuses(self):
        return self.get_kv_data().get("changed_file_statuses", None)

    def get_added_files(self):
        return self.get_kv_data().get("added_files", None)

    # Object with the run's change diff under the run's S3 prefix, see `store_change_diff`.
    CHANGE_DIFF_FILE_NAME = "change_diff.json"
    # kv data key under which the Config Workflow caches the change diff hash, see
    # `change_diff_hash` and `_store_change_diff` in `native_jobs.py`.
    CHANGE_DIFF_HASH_KV_KEY = "change_diff_hash"

    def _change_diff_s3_path(self):
        return f"{Settings.S3_ARTIFACT_BUCKET}/{self.env.get_s3_prefix()}/{self.CHANGE_DIFF_FILE_NAME}"

    def store_change_diff(self, change_diff):
        """Publish the change diff of a run (see `GH.get_change_diff`) next to its
        artifacts, for `get_change_diff` in the jobs of the run."""
        from .s3 import S3

        local_path = f"{Settings.TEMP_DIR}/{self.CHANGE_DIFF_FILE_NAME}"
        with open(local_path, "w", encoding="utf8") as f:
            json.dump(change_diff, f)
        S3.copy_file_to_s3(
            s3_path=self._change_diff_s3_path(),
            local_path=local_path,
            tags={"retention": "default"},
        )

    def get_change_diff(self, anonymous=False):
        """The change diff of the pull request under test, as the Config Workflow stored
        it for a workflow with `ext={"enable_change_diff": True}`: the unified diff as
        `diff`, and the commits it is between as `head_sha`, `base_sha` and
        `merge_base_sha`. None if the run did not store it.

        Pass `anonymous=True` to read it from the public bucket without credentials, e.g.
        from a container that has no AWS secrets."""
        from .s3 import S3

        with tempfile.TemporaryDirectory() as tmp_dir:
            if not S3.copy_file_from_s3(
                s3_path=self._change_diff_s3_path(),
                local_path=tmp_dir,
                no_strict=True,
                anonymous=anonymous,
            ):
                return None
            with open(
                Path(tmp_dir) / self.CHANGE_DIFF_FILE_NAME, "r", encoding="utf8"
            ) as f:
                return json.load(f)

    @staticmethod
    def hash_change_diff(change_diff):
        """A stable hash of a change diff (as `get_change_diff` returns it), or None.

        Keyed on the merge-base..head unified diff: commit messages, dates and SHAs are
        not part of a diff, so the hash identifies the change itself. GitHub returns the
        same diff for the same commit pair, so an empty merge or a rebase that does not
        touch the change produces the same diff and the same hash; any content change -
        including of a binary file, which shows up only as its `index` blob line - gives
        a different one. So it tells whether this exact change was seen before without
        depending on the commit SHA (worst case, an unrelated diff shift just re-reviews).
        """
        if not change_diff or not change_diff.get("diff"):
            return None
        return hashlib.sha256(change_diff["diff"].encode("utf-8")).hexdigest()[:16]

    def change_diff_hash(self):
        """The hash of the change under test (see `hash_change_diff`), or None.

        The Config Workflow computes it once when it stores the diff
        (`_store_change_diff`) and caches it in kv under `CHANGE_DIFF_HASH_KV_KEY`, so
        every later call reads it from kv instead of fetching the diff from S3 and
        re-hashing. Falls back to computing it if the run did not store it."""
        kv = self.get_kv_data()
        if self.CHANGE_DIFF_HASH_KV_KEY in kv:
            return kv[self.CHANGE_DIFF_HASH_KV_KEY]
        return self.hash_change_diff(self.get_change_diff())

    def store_traceback(self):
        self.env.TRACEBACKS.append(traceback.format_exc())
        self.env.dump()

    def add_workflow_warning(self, message):
        """
        Add a warning visible on both the job report page and the workflow
        report page.

        The message is stored as ``{"message": str, "from": str}`` in both the
        current job's ``Result.ext["warnings"]`` and the workflow-level
        ``Result.ext["warnings"]``.  If the same message is posted by multiple
        jobs, the report page groups them into a single entry at render time.

        Unlike ``Result.add_warning``, which only affects the specific result
        it is called on, this method ensures the message appears at both levels.
        """
        self.env.add_workflow_warning(message)

    def add_workflow_error(self, message):
        """
        Add an error visible on both the job and workflow report pages.

        See ``add_workflow_warning`` for propagation semantics.
        """
        self.env.add_workflow_error(message)

    def add_workflow_note(self, message):
        """
        Add a note visible on both the job and workflow report pages.

        See ``add_workflow_warning`` for propagation semantics.
        """
        self.env.add_workflow_note(message)

    def is_workflow_ok(self):
        """
        Experimental function
        :return:
        """
        from .result import Result

        result = Result.from_fs(self.env.WORKFLOW_NAME)
        for subresult in result.results:
            if subresult.name == Settings.FINISH_WORKFLOW_JOB_NAME:
                continue
            if not subresult.is_ok():
                print(f"Job [{subresult.name}] is not ok, status [{subresult.status}]")
                return False
        return True

    def docker_tag(self, image_name):
        if self.env.WORKFLOW_CONFIG:
            digest_dockers = self.env.WORKFLOW_CONFIG.get("digest_dockers", None)
            if digest_dockers:
                return digest_dockers.get(image_name, None)
        return None
