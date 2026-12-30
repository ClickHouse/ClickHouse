"""Runtime state of a workflow execution.

`WorkflowState` is the live, mutable counterpart to the static `Workflow` config:
it owns a `JobState` per job, tracks DAG-ready jobs, and exposes a small
kick/wait interface so the orchestrator's main loop reads as:

    state = WorkflowState(workflow)
    state.print_plan()
    while state.not_finished():
        for job in state.get_ready():
            job.kick()
        state.wait()
    state.print_summary()

`kick` dispatches each job: in CI mode by sending a ``job_task`` to the
runner-specific SQS queue (the runner picks it up, executes, and posts a
``job_completion`` message back); in local mode by running ``praktika
orchestrate job`` synchronously as a subprocess. ``wait`` long-polls the
per-run completions queue in CI mode, and is a no-op in local mode (the
sync subprocess already advanced state by the time it returned).
"""

import json
import os
import time
from collections import defaultdict
from enum import Enum

from . import build_job_dag
from praktika.settings import Settings

# Marks a per-job check's external_id as one the rerun path understands. The
# lambda parses check_run.external_id on a `rerequested` webhook to recover the
# exact run_id + job to re-run. Kept in sync with the lambda's copy.
JOB_CHECK_EXTERNAL_ID_KIND = "praktika_job_check"

# Custom per-job check-run action button. Clicking it re-runs this job (+ its
# failed downstream) on a FRESH ephemeral merge against the current base tip —
# but only for a FINISHED run; while the run is in progress it falls back to the
# existing snapshot (see the lambda's _handle_partial_rerun). GitHub caps the
# label at 20 chars and the description at 40. Identifier kept in sync with the
# lambda's copy.
RERUN_FRESH_BASE_ACTION = "rerun_fresh_base"
_RERUN_FRESH_BASE_ACTIONS = [
    {
        "label": "Rerun w/ fresh base",
        "description": "Re-run on a fresh merge with base",
        "identifier": RERUN_FRESH_BASE_ACTION,
    }
]


def _job_check_external_id(run_id, job_name):
    return json.dumps(
        {"kind": JOB_CHECK_EXTERNAL_ID_KIND, "run_id": str(run_id), "job": job_name},
        sort_keys=True,
    )


def load_run_snapshot(run_id):
    """Read ``runs/<run_id>/state.json`` from S3. Returns the dict or None.

    Used by the resume path (finished-run re-run) to recover the workflow name
    and per-job terminal state before a WorkflowState is built. Own client so it
    can run before any WorkflowState exists.
    """
    import boto3

    region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
    s3 = boto3.client("s3", region_name=region)
    key = f"runs/{run_id}/state.json"
    try:
        obj = s3.get_object(Bucket=Settings.S3_ARTIFACT_BUCKET, Key=key)
    except Exception as e:
        # Only a genuinely absent snapshot is "None" (nothing to resume). A
        # transient/permission error must propagate so the resume fails as an
        # INFRA error and the controller retries the message on a fresh
        # orchestrator — otherwise the finished-run rerun would be silently lost.
        if _is_missing_s3_key_error(e):
            return None
        raise
    return json.loads(obj["Body"].read())


def _queue_prefix():
    project_slug = (getattr(Settings, "PROJECT_SLUG", "") or "").strip()
    if project_slug:
        return f"{project_slug}-"
    gh_auth_lambda = (getattr(Settings, "GH_AUTH_LAMBDA_NAME", "") or "").strip()
    if gh_auth_lambda.endswith("-gh-token"):
        return gh_auth_lambda.removesuffix("-gh-token") + "-"
    return ""


# Job liveness — S3-based heartbeat (see roadmap). The job agent posts
# ``heartbeat.json`` under ``job-data/<run_id>/<job>/`` every
# ``HEARTBEAT_INTERVAL_S``. The orchestrator sweeps dispatched jobs once per
# wait() cycle and marks them dead under two rules:
#   - still QUEUED (dispatched but never picked up) AND age since kick >
#     RUNNER_PICKUP_TIMEOUT_S → runner pool did not pick up the job;
#   - RUNNING AND age since last heartbeat > HEARTBEAT_TIMEOUT_S → runner died
#     mid-job after pickup.
# Pickup grace covers queue/ASG delays before any runner has emitted a heartbeat.
# Heartbeat timeout is intentionally longer than the heartbeat interval so
# transient S3/read delays do not kill a live runner. It is also held above the
# runner queue's visibility timeout plus a re-run's startup cost: a runner that
# dies mid-job leaves its job_task to reappear once the visibility window
# lapses, a fresh runner re-runs it against the same heartbeat/final S3 keys,
# and the re-run's first heartbeat resets last_heartbeat_ts before this timeout
# elapses. A dead runner is thus recovered by SQS redelivery, not by the
# orchestrator; the job fails only when redelivery stops producing heartbeats
# (genuinely stuck, or dead-lettered past the queue's maxReceiveCount). The
# pickup path has no such recovery - an un-received job_task is still queued.
#
# The RUNNING path is two-stage. At HEARTBEAT_STALL_S a silent runner is flagged
# unresponsive - the check says a retry is pending - but the job is not failed;
# only at the longer HEARTBEAT_TIMEOUT_S is it declared dead. The stall stage
# surfaces the loss quickly while the timeout budgets redelivery plus a cold
# runner launch to re-heartbeat first.
HEARTBEAT_INTERVAL_S = int(getattr(Settings, "HEARTBEAT_INTERVAL_S", 30) or 30)
RUNNER_PICKUP_TIMEOUT_S = int(
    getattr(Settings, "RUNNER_PICKUP_TIMEOUT_S", 3600) or 3600
)
HEARTBEAT_STALL_S = int(getattr(Settings, "HEARTBEAT_STALL_S", 300) or 300)
HEARTBEAT_TIMEOUT_S = int(getattr(Settings, "HEARTBEAT_TIMEOUT_S", 900) or 900)

# wait() blocks for this long between S3 sweeps. Kept short so the
# orchestrator reacts quickly to cancel signals and finished jobs (no
# SQS long-poll any more): each non-job chain DAG handoff costs up to one
# interval, so this is the handoff-latency knob. Settings-configurable
# (default 2s) so a project can trade handoff speed against sweep volume
# without forking.
WAIT_POLL_INTERVAL_S = int(getattr(Settings, "WAIT_POLL_INTERVAL_S", 2) or 2)

# Hard cap on how many times one job may be re-run within a single run (per
# run_id / commit; a new push starts a fresh run at 0). A pure defence backstop:
# even if a rerun-request key is never consumed (e.g. a delete failure), a job
# stops being re-dispatched once it hits this many re-runs, so it can never loop
# forever. Generous enough for real manual re-runs.
MAX_RERUNS_PER_JOB = int(getattr(Settings, "MAX_RERUNS_PER_JOB", 5) or 5)


# S3 path segment for the UNTRUSTED data plane (per-job final.json + heartbeat.json
# written by job runners). Nested under the run's trust tier as
# <PRs|REFs>/job-data/<run_id>/... (see _job_data_s3_prefix), so the existing
# PRs/*//REFs/* trust Denys partition it and the runner role never needs a
# standalone job-data grant or write to the trusted runs/ control plane. Must match
# job_runner.JOB_DATA_S3_PREFIX.
JOB_DATA_S3_PREFIX = "job-data"


def _normalize_job_name_for_s3(name):
    """Turn a job name into an S3-safe path segment (mirrors job log path)."""
    return name.replace(" ", "_").replace("/", "_")


def _host_ext(instance_id, pool):
    """The ``ext["host"]`` object describing the machine that produced a Result:
    its EC2 ``instance_id`` and ``pool`` (the runner pool / orchestrator pool,
    which is also the box's component-logs component). Lets a report row link
    straight to the datalake (``component=<pool> AND instance_id=<id>``).

    Returns None when both are empty so nothing is stamped (e.g. local runs)."""
    instance_id = (instance_id or "").strip()
    pool = (pool or "").strip()
    if not instance_id and not pool:
        return None
    return {"instance_id": instance_id, "pool": pool}


def _imds(path, timeout=1.0):
    """Best-effort IMDSv2 GET of ``meta-data/<path>``; "" on any failure (off-box
    local runs, IMDS disabled, tag absent)."""
    import urllib.request

    try:
        token = (
            urllib.request.urlopen(
                urllib.request.Request(
                    "http://169.254.169.254/latest/api/token",
                    method="PUT",
                    headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"},
                ),
                timeout=timeout,
            )
            .read()
            .decode()
        )
        return (
            urllib.request.urlopen(
                urllib.request.Request(
                    f"http://169.254.169.254/latest/meta-data/{path}",
                    headers={"X-aws-ec2-metadata-token": token},
                ),
                timeout=timeout,
            )
            .read()
            .decode()
            .strip()
        )
    except Exception:
        return ""


# Resolved once per process (publish_report runs every loop). "" = not yet read.
_ORCHESTRATOR_POOL = ""


def _orchestrator_pool():
    """The orchestrator's own pool name, read once from the ``praktika_pool``
    IMDS instance tag and cached. The orchestrator runs the checkout's Praktika
    (``runtime_source="."``) but boots from an AMI whose controller launcher does
    not export the pool, so the tag — already on the instance — is the source
    that needs no new AMI. The tag is slug-namespaced (e.g.
    ``praktika-workflow-orchestrator``); strip ``PRAKTIKA_PROJECT_SLUG`` so it
    matches the un-namespaced job-level pool (``runs_on``). "" off-box."""
    global _ORCHESTRATOR_POOL
    if not _ORCHESTRATOR_POOL:
        pool = _imds("tags/instance/praktika_pool")
        slug = (os.environ.get("PRAKTIKA_PROJECT_SLUG") or "").strip()
        if slug and pool.startswith(slug + "-"):
            pool = pool[len(slug) + 1 :]
        _ORCHESTRATOR_POOL = pool
    return _ORCHESTRATOR_POOL


def _build_check_output(result, rc, instance_id="", report_url="", pool="", rerun_count=0):
    """Render a job's Result as the ``output`` dict for a check-run
    completion. ``result`` is a ``praktika.Result`` reconstructed from the
    completion payload (the runner ships it in ``final.json``). ``pool`` is
    the runner pool (the job's ``runs_on``) the job ran on, surfaced so a
    reader can tell which pool/role executed it. Returns None on any failure
    so the caller can fall back to a bodyless completion."""
    try:
        text = result.to_markdown(report_url=report_url)
        # Check API caps output.text at ~64 KB.
        limit = 60_000
        if len(text) > limit:
            text = text[:limit] + "\n\n_… (truncated)_\n"
        dur = f" in {int(result.duration)}s" if result.duration else ""
        if rc != 0 and result.is_ok():
            # The runner process crashed after writing an OK result to disk —
            # OOM, disk-full, SIGKILL, etc. Report ERROR so the summary matches
            # the failure conclusion and the cause is clearly not the job logic.
            displayed_status = "ERROR"
            text = f"Runner process exited with rc={rc} after reporting OK — likely OOM or disk-full.\n\n{text}"
        else:
            displayed_status = result.status
        if displayed_status == "FAIL":
            displayed_status = "FAILED"
        summary = f"**{displayed_status}**{dur}"
        if rerun_count:
            # Backtick the "#N": summary is markdown and a bare #N auto-links to
            # PR/issue N; inline code is not auto-linked.
            summary += f" — 🔁 re-run `#{rerun_count}`"
        if report_url:
            summary += f" — [CI Report]({report_url})"
        details = []
        if instance_id:
            summary += f" — runner `{instance_id}`"
            details.append(f"**Runner instance:** `{instance_id}`")
        if pool:
            summary += f" — pool `{pool}`"
            details.append(f"**Runner pool:** `{pool}`")
        if details:
            text = "\n\n".join(details) + (f"\n\n{text}" if text else "")
        return {"title": displayed_status, "summary": summary, "text": text}
    except Exception as e:
        print(f"  [warn] could not render job Result as MD: {type(e).__name__}: {e}")
        return None


def _result_dict_from_completion(payload, job_name, started_at=None):
    """Extract a job's Result from a ``final.json`` completion payload as a
    plain dict.

    A normal completion carries the runner's serialized Result under
    ``result``. An *infra failure* — the controller died before the job ran
    (e.g. a bad controller-wheel pin that 404s on self-update) — is itself
    reported with a real ERROR ``result`` by current controllers
    (``_write_infra_failure_final``), so it flows through the ``result`` branch
    below like any other completion.

    The ``infra_error`` branch is a **compat shim**: controllers self-update
    from the wheel independently of the orchestrator, so during a rollout (and
    for payloads already written to S3) an older controller may ship
    ``infra_error`` + ``error`` + ``check_output`` with no ``result``. Synthesize
    the same ERROR Result from those fields so ``publish_report`` still emits a
    red report row and ``_build_check_output`` renders the cause — otherwise the
    job has no ``js.result``, its row stays PENDING, and its check completes
    ``failure`` with a stale "QUEUED: dispatched to pool…" body. Can be dropped
    once no pre-``result`` controller remains. Returns a dict, or None when there
    is nothing usable.
    """
    result_dict = payload.get("result")
    if isinstance(result_dict, dict):
        return result_dict
    if payload.get("infra_error"):
        try:
            from ..result import Result

            check_output = payload.get("check_output")
            summary = (
                check_output.get("summary")
                if isinstance(check_output, dict)
                else None
            )
            info = (
                summary
                or payload.get("error")
                or "Runner infrastructure failed before the job started."
            )
            res = Result.create_new(job_name, Result.Status.ERROR, info=info)
            if started_at:
                res.start_time = started_at
            res.duration = 0
            return Result.to_dict(res)
        except Exception as e:
            print(
                f"  [warn] could not synthesize infra-error Result for "
                f"{job_name!r}: {type(e).__name__}: {e}"
            )
    return None


def _is_missing_s3_key_error(exc):
    """Best-effort check for a missing S3 object without importing botocore."""
    if isinstance(exc, KeyError):
        return True
    response = getattr(exc, "response", None)
    if not isinstance(response, dict):
        return False
    error = response.get("Error")
    if not isinstance(error, dict):
        return False
    return str(error.get("Code", "")) in {
        "NoSuchKey",
        "NoSuchBucket",
        "404",
        "NotFound",
    }


def _record_value(record, key, default=None):
    if isinstance(record, dict):
        return record.get(key, default)
    return getattr(record, key, default)


def _queue_for_runs_on(runs_on):
    """First meaningful ``runs_on`` label → ``<project-slug>-<label>`` queue name.

    "self-hosted" is a GitHub-Actions runner-group label with no meaning to the
    praktika engine, so it is skipped — the pool/size label is what maps to a
    queue (e.g. ``["self-hosted", "style-checker-aarch64"]`` →
    ``<slug>-style-checker-aarch64``).
    """
    for label in runs_on or ():
        if label and label != "self-hosted":
            return f"{_queue_prefix()}{label}"
    return None


class JobCheckRun:
    """Per-job GitHub check run.

    Lifecycle: ``queue`` creates the check as ``status=queued`` (shows up in
    the PR UI as pending) at the moment the orchestrator kicks the job,
    ``set_in_progress`` flips it once a runner heartbeat is observed, and
    ``complete`` closes it with a conclusion
    (``success``/``failure``/``skipped``/``neutral``). The orchestrator owns
    all GitHub check transitions; runners only publish heartbeat/final-state
    objects to S3.
    """

    @staticmethod
    def _api(method, url, token, json_body=None):
        import requests

        from .check_run import _resolve_token

        resp = requests.request(
            method,
            url,
            headers={
                "Authorization": f"Bearer {_resolve_token(token)}",
                "Accept": "application/vnd.github+json",
                "X-GitHub-Api-Version": "2022-11-28",
            },
            json=json_body,
            timeout=15,
        )
        resp.raise_for_status()
        return resp.json() if resp.content else {}

    @classmethod
    def queue(cls, token, repo, head_sha, name, output=None, external_id=None):
        body = {"name": name, "head_sha": head_sha, "status": "queued"}
        if output is not None:
            body["output"] = output
        if external_id is not None:
            # Embeds {run_id, job} so a `check_run.rerequested` webhook can
            # identify the exact run and job to re-run — see the lambda's
            # _handle_rerun and JOB_CHECK_EXTERNAL_ID_KIND.
            body["external_id"] = external_id
        data = cls._api(
            "POST",
            f"https://api.github.com/repos/{repo}/check-runs",
            token,
            body,
        )
        return cls(token, repo, data["id"], name)

    @classmethod
    def create_completed(
        cls, token, repo, head_sha, name, conclusion, output=None, details_url=None,
        external_id=None, actions=None,
    ):
        """Create a check run already in its terminal state in one POST.

        Used for jobs that never run (skipped) so the check posts its final
        conclusion directly, rather than the queue()->complete() two-call
        dance that briefly surfaces a pending check before flipping it.

        ``actions`` are per-job check-run action buttons (e.g. "Rerun w/ fresh
        base"); omitted when the caller passes none — see
        ``JobState._completion_actions``, which withholds them on non-PR runs.
        """
        body = {
            "name": name,
            "head_sha": head_sha,
            "status": "completed",
            "conclusion": conclusion,
        }
        if actions:
            body["actions"] = list(actions)
        if output is not None:
            body["output"] = output
        if details_url is not None:
            body["details_url"] = details_url
        if external_id is not None:
            body["external_id"] = external_id
        data = cls._api(
            "POST",
            f"https://api.github.com/repos/{repo}/check-runs",
            token,
            body,
        )
        return cls(token, repo, data["id"], name)

    def __init__(self, token, repo, id, name):
        self.token = token
        self.repo = repo
        self.id = id
        self.name = name

    def set_in_progress(self, output=None, details_url=None):
        body = {"status": "in_progress"}
        if output is not None:
            body["output"] = output
        if details_url is not None:
            body["details_url"] = details_url
        self._api(
            "PATCH",
            f"https://api.github.com/repos/{self.repo}/check-runs/{self.id}",
            self.token,
            body,
        )

    def complete(self, conclusion, output=None, details_url=None, actions=None):
        body = {
            "status": "completed",
            "conclusion": conclusion,
        }
        # Per-job action buttons (e.g. "Rerun w/ fresh base"); omitted when the
        # caller passes none — see JobState._completion_actions (withheld on non-PR
        # runs, where there is no PR head to re-merge against a base).
        if actions:
            body["actions"] = list(actions)
        if output is not None:
            body["output"] = output
        if details_url is not None:
            body["details_url"] = details_url
        self._api(
            "PATCH",
            f"https://api.github.com/repos/{self.repo}/check-runs/{self.id}",
            self.token,
            body,
        )


class JobStatus(Enum):
    PENDING = "pending"  # not yet runnable (deps unresolved)
    READY = "ready"  # all deps resolved, queued for kick
    QUEUED = "queued"  # dispatched to runner pool, awaiting first heartbeat
    RUNNING = "running"  # runner has received the task and emitted heartbeat
    SUCCESS = "success"
    FAILURE = "failure"
    SKIPPED = "skipped"  # didn't need to run — Config Workflow marked the job
    # out (cache hit, not affected by diff, missing opt-in
    # label). Not a failure: outputs are still reachable
    # from S3. SUCCESS-equivalent for dep resolution.
    CANCELLED = "cancelled"  # couldn't run — the run was cancelled (user action,
    # new push) OR an upstream dep failed (cascade).
    # Counts as a failure for workflow-level summary.
    # Maps 1:1 to the Checks API ``cancelled`` conclusion.


_TERMINAL = {
    JobStatus.SUCCESS,
    JobStatus.FAILURE,
    JobStatus.SKIPPED,
    JobStatus.CANCELLED,
}


# Row order for the top-level check's per-job table: most actionable first
# (failures, then in-flight, then waiting), with the "did not really run"
# outcomes last. "error"/"dropped" are not JobState statuses (they are
# Result-level), but are listed so the ordering is stable if they ever surface.
_STATUS_TABLE_ORDER = {
    status: i
    for i, status in enumerate(
        [
            "error",
            "failure",
            "running",
            "queued",
            "ready",
            "pending",
            "success",
            "dropped",
            "cancelled",
            "skipped",
        ]
    )
}


def _job_status_sort_key(js):
    """Sort key placing a job in ``_STATUS_TABLE_ORDER``; unknown statuses sort
    last. ``sorted`` is stable, so jobs sharing a status keep DAG order."""
    return _STATUS_TABLE_ORDER.get(js.status.value, len(_STATUS_TABLE_ORDER))


class JobState:
    """Mutable runtime state for one job in a workflow run."""

    def __init__(self, job, workflow_state=None):
        self.job = job
        self.check = None  # JobCheckRun, created lazily on kick()
        self._workflow_state = workflow_state  # back-ref for SQS dispatch
        self.status = JobStatus.PENDING
        self.rc = None
        # True when the job FAILED but opted out of blocking the pipeline via
        # result.complete_job(do_not_block_pipeline_on_failure=True). Such a
        # failure is advisory: dependents must still run (see get_ready).
        self.non_blocking = False
        self.started_at = None
        self.finished_at = None
        self.filter_reason = None  # set by .skip() when Config Workflow skips it
        # set by .cancel() — why the job never ran (upstream failed / upstream
        # cancelled / run cancelled). publish_report turns it into a DROPPED
        # report row so Finish Workflow doesn't mark it ERROR/NOT_FINALIZED.
        self.cancel_reason = None
        # Cached-job report link for a SKIPPED (cache-hit) row, so publish_report
        # can author the same report row the runner's hook_html.configure used to
        # (retired on the native path). None for filtered/non-cache skips.
        self.skip_details_url = None
        # S3-heartbeat liveness. ``last_heartbeat_ts`` stays None until the
        # orchestrator's sweep first sees a heartbeat file in S3; once seen,
        # the job transitions to RUNNING, the check flips to in_progress, and
        # stale-heartbeat checks apply.
        self.last_heartbeat_ts = None
        self.runner_instance_id = None
        self.last_heartbeat_phase = None
        # SQS ApproximateReceiveCount the runner stamps on each heartbeat. It
        # bumps when a dead runner's job_task is redelivered and re-run; the
        # sweep surfaces the bump as a [RETRY] line and in the check output.
        self.attempt = 1
        # Per-attempt runner identity, for observability: one entry per attempt
        # ({attempt, instance_id, pool, last_phase, outcome}), so a job that ran
        # across several runners records *which* instance each attempt used and
        # how it ended. Ephemeral (NOT snapshotted — like the other heartbeat
        # scalars it is rebuilt from heartbeats); it is folded into the job
        # Result's warnings/info when the job finalizes, and that Result is what
        # persists. See _note_attempt / _attempt_lines.
        self.attempt_history = []
        # Set once the heartbeat gap crosses HEARTBEAT_STALL_S (runner flagged
        # unresponsive, awaiting redelivery); cleared when a fresh heartbeat
        # arrives. Keeps the [STALE] line and check update one-shot per stall.
        self.stale_flagged = False
        # Raw job Result (plain dict) as shipped in the completion payload.
        # Populated by sweep_completions; rendered into the check-run output
        # and retained for AI observation.
        self.result = None
        # How many times this job has been reset by a manual re-run (partial
        # rerun). Surfaced in the check output so a reader can tell a re-run
        # apart from the first attempt; persisted in the run snapshot so it
        # survives a finished-run resume.
        self.rerun_count = 0
        # Wall-clock start (Unix ts) of the current re-run attempt, stamped by
        # apply_rerun and threaded into the job env (RUN_ATTEMPT_STARTED_AT) so
        # test selection pins its CIDB cutoff to the re-run; 0 on first attempt.
        # Persisted in the run snapshot so it survives an orchestrator restart.
        self.run_attempt_started_at = 0.0
        # Job chain re-run: True on the one reset member apply_rerun elects as the
        # chain entry (the earliest); kick() dispatches it. Persisted in the snapshot.
        self.rerun_is_entry = False

    @property
    def name(self):
        return self.job.name

    def effective_pool(self):
        """The pool this job actually ran on (un-namespaced — prefix the project
        slug to get its component-logs component). Mirrors dispatch: a job-chain
        member runs on the chain's effective pool, not its own ``runs_on``
        (`kick`), and the first meaningful label is selected, skipping
        ``self-hosted`` (``_queue_for_runs_on``). So ``["self-hosted",
        "arm-small"]`` → ``arm-small`` and a chained Sleep job → the chain's
        promoted pool, not ``SMALL_ARM``. "" if unresolvable (e.g. local mode)."""
        ws = self._workflow_state
        route = self.job.runs_on
        if ws is not None and getattr(ws, "workflow", None) is not None:
            try:
                head = ws.workflow.job_chain_head_name(self.name)
                if len(ws.workflow.get_job_chain(head)) > 1:
                    route = ws.workflow.job_chain_effective_runs_on(head)
            except Exception:
                pass
        for label in route or ():
            if label and label != "self-hosted":
                return label
        return ""

    def published_result(self):
        """The job's Result as a fresh dict for the workflow report, with the
        orchestrator-owned attempt number projected into ``ext`` as
        ``run_attempt`` (1-based; 1 = first attempt).

        The re-run count lives canonically on the JobState (persisted in the run
        snapshot). Projecting ``run_attempt`` here — the single point report rows
        are built — keeps it consistent across both the live completion path and
        a resume, instead of mutating and persisting a copy of the runner's raw
        result. Returns None when no result is set.
        """
        if not isinstance(self.result, dict):
            return None
        from copy import deepcopy

        pub = deepcopy(self.result)
        ext = pub.get("ext")
        if not isinstance(ext, dict):
            ext = {}
            pub["ext"] = ext
        ext["run_attempt"] = self.rerun_count + 1
        # Stamp the runner that produced this job: instance_id + pool (the
        # effective dispatch pool, which prefixed with the project slug is the
        # runner's component-logs component). Projected here — the single,
        # resume-safe point report rows are built — from the JobState, exactly
        # like run_attempt above. runner_instance_id is persisted in and restored
        # from the run snapshot (save_snapshot / seed_from_snapshot) so a resume
        # keeps the log-lookup key for untouched completed jobs.
        host = _host_ext(self.runner_instance_id, self.effective_pool())
        if host:
            ext["host"] = host
        return pub

    @property
    def _minimal_checks(self):
        """True when per-job check-runs should be posted only for failures.

        Controlled project-wide by ``Settings.JOB_CHECKS_MODE == "minimal"``.
        In minimal mode the queued/in-progress/success/skipped check-runs are
        suppressed to cut GitHub API volume on very large CI; only jobs that end
        in failure get a (single, already-completed) check-run.
        """
        return getattr(Settings, "JOB_CHECKS_MODE", "verbose") == "minimal"

    def _update_check(self, transition):
        """Run a check-run API call; never let it take down the orchestrator."""
        if self.check is None:
            return
        try:
            transition(self.check)
        except Exception as e:
            print(f"  [warn] check update for {self.name!r}: {type(e).__name__}: {e}")

    def _create_check(self, force=False):
        """Queue the GitHub check run (status=queued) — called at kick time.

        ``force`` overrides minimal mode's suppression: a re-run of a job that
        previously posted a (failure) check must go through the full
        queued -> ... -> final lifecycle so its now-possibly-passing outcome
        supersedes the lingering red check for this name (see ``_reset_job``).

        Shows up in the PR as a pending check the moment the orchestrator
        decides to run the job, not back at workflow-start time. The check
        output names the target runner pool so reviewers can tell what
        kind of runner the job was dispatched to (and spot when a job is
        stuck waiting on an empty pool).
        """
        if self.check is not None:
            return
        ws = self._workflow_state
        if ws is None or not ws.can_post_checks:
            return
        if self._minimal_checks and not force:
            # Minimal mode: no queued/in-progress check-run — a per-job check is
            # posted only if the job ends in failure (see finish/fail_dead).
            return
        check_name = f"{ws.workflow.name} / {self.name}"
        runs_on = ", ".join(self.job.runs_on) if self.job.runs_on else "default"
        output = {
            "title": "QUEUED",
            "summary": f"QUEUED: job dispatched to runner pool `{runs_on}`.",
        }
        run_id = getattr(ws, "_run_id", None)
        external_id = (
            _job_check_external_id(run_id, self.name) if run_id else None
        )
        try:
            self.check = JobCheckRun.queue(
                ws._gh_token, ws._repo, ws._head_sha, check_name, output=output,
                external_id=external_id,
            )
        except Exception as e:
            print(
                f"  [warn] could not queue check for {check_name!r}: "
                f"{type(e).__name__}: {e}"
            )

    def _completion_actions(self):
        """Action buttons to attach to this job's terminal check run.

        The only button is "Rerun w/ fresh base", which re-merges the PR head
        against the current base tip — meaningful only on a PR run. A
        push/schedule/dispatch run has no PR head to re-merge, so it gets no
        action buttons (a plain per-job re-run still works via the check's native
        "Re-run" button, which resumes the run on its pinned snapshot).
        """
        ws = getattr(self, "_workflow_state", None)
        ev = (getattr(ws, "_event", None) or {}) if ws is not None else {}
        if ev.get("type") == "pull_request":
            return list(_RERUN_FRESH_BASE_ACTIONS)
        return []

    def _create_completed_check(self, conclusion, output=None, details_url=None):
        """Post the GitHub check run directly in its terminal state.

        For jobs that never run (skipped), this posts the final conclusion in
        a single API call instead of queue()->complete(), which would briefly
        show a pending check before flipping it.
        """
        if self.check is not None:
            return
        ws = self._workflow_state
        if ws is None or not ws.can_post_checks:
            return
        if self._minimal_checks and conclusion != "failure":
            # Minimal mode posts a per-job check-run only for failures; skip
            # terminal non-failure conclusions (e.g. a skipped job).
            return
        check_name = f"{ws.workflow.name} / {self.name}"
        try:
            run_id = getattr(ws, "_run_id", None)
            self.check = JobCheckRun.create_completed(
                ws._gh_token,
                ws._repo,
                ws._head_sha,
                check_name,
                conclusion,
                output=output,
                details_url=details_url,
                external_id=(
                    _job_check_external_id(run_id, self.name) if run_id else None
                ),
                actions=self._completion_actions(),
            )
        except Exception as e:
            print(
                f"  [warn] could not post {conclusion} check for {check_name!r}: "
                f"{type(e).__name__}: {e}"
            )

    def kick(self):
        """Transition READY -> QUEUED, post the pending check, and dispatch
        to the runner.

        Two dispatch paths, one print:
          * local mode → ``_dispatch_local`` runs the job synchronously as a
            subprocess and calls ``finish`` before returning;
          * CI mode  → ``_dispatch`` sends a ``job_task`` to the per-runner
            SQS queue and returns immediately; the runner writes final state
            to S3, which ``wait()`` picks up to drive ``finish``.

        Either way the ``[KICK ]`` line is printed before the dispatch call
        so the local subprocess's own output (and the eventual ``[DONE ]``
        from ``finish``) appears beneath it in chronological order.
        """
        if self.status != JobStatus.READY:
            return
        self.status = JobStatus.QUEUED
        self.started_at = time.time()
        runs_on = ", ".join(self.job.runs_on) if self.job.runs_on else "default"

        # Queue the check run at the moment of kick, so nothing shows up on
        # the PR until the orchestrator actually decides to run the job.
        self._create_check()

        ws = self._workflow_state

        # Job chain dispatch (see docs/job-chains.md). A member is normally
        # run by the chain driver — the runner that picked up an EARLIER member — and
        # must NOT get its own SQS task. But if no earlier member was ever dispatched
        # (e.g. the head was cache/filter-SKIPPED), this member is the chain entry and
        # must be dispatched itself, on the job chain's effective pool, so the runner
        # drives the rest of the chain from here.
        route_runs_on = self.job.runs_on
        if ws is not None and not ws.local_mode:
            head = ws.workflow.job_chain_head_name(self.name)
            chain = ws.workflow.get_job_chain(head)
            if len(chain) > 1:  # this job belongs to a job chain
                idx = chain.index(self.name)
                earlier = chain[:idx]
                driver_dispatched = any(
                    ws.jobs[e].status
                    in (
                        JobStatus.QUEUED,
                        JobStatus.RUNNING,
                        JobStatus.SUCCESS,
                        JobStatus.FAILURE,
                    )
                    for e in earlier
                    if e in ws.jobs
                )
                # A reset member elected as the chain entry (apply_rerun) is dispatched
                # even though earlier members already ran; others stay suppressed.
                is_rerun_entry = self.rerun_is_entry
                if driver_dispatched and not is_rerun_entry:
                    # The chain driver runs this member back-to-back on the shared
                    # runner — there is no queue wait — so show it in_progress right
                    # away instead of flashing a misleading queued/pending check
                    # (members often finish before the first heartbeat lands).
                    # Internal status stays QUEUED so the pickup-timeout still guards
                    # a member the driver never reaches; a heartbeat then flips it to
                    # RUNNING (sweep_liveness) as usual.
                    # All members share one runner, so adopt the chain driver's
                    # instance id (from the nearest earlier member that recorded one)
                    # for the check summary and the member's report row now, rather
                    # than waiting for this member's own first heartbeat.
                    driver_instance = ""
                    for e in reversed(earlier):
                        inst = getattr(ws.jobs.get(e), "runner_instance_id", "") or ""
                        if inst:
                            driver_instance = inst
                            break
                    if driver_instance:
                        self.runner_instance_id = driver_instance
                    summary = (
                        f"RUNNING on runner `{driver_instance}` (job chain)."
                        if driver_instance
                        else "RUNNING: running on the job chain runner."
                    )
                    self._update_check(
                        lambda c, s=summary: c.set_in_progress(
                            output={"title": "RUNNING", "summary": s}
                        )
                    )
                    print(
                        f"[KICK ] {self.name:70s} runs_on={runs_on}  "
                        f"-> (job chain member, run by chain driver)"
                    )
                    return
                # Chain entry: the head, the first member after a cache/filter-skipped
                # head, or the earliest member of a re-run. Dispatch it on the
                # effective pool; the runner drives the rest of the chain from here.
                route_runs_on = ws.workflow.job_chain_effective_runs_on(head)

        target = (
            "local"
            if ws is not None and ws.local_mode
            else _queue_for_runs_on(route_runs_on)
        )
        assert target is not None, (
            f"Job {self.name!r} has no dispatch target: runs_on={route_runs_on!r} "
            f"and orchestrator is not in local mode"
        )

        print(f"[KICK ] {self.name:70s} runs_on={runs_on}  -> {target}")
        ok, reason = ws._dispatch(self, target)
        if not ok:
            # Dispatch failed (e.g. SQS error) — fail the job with a clear
            # message; nothing else will ever drive it forward. The most common
            # cause is a runner pool that has no queue yet (not configured or
            # not deployed), which surfaces as a QueueDoesNotExist error from
            # get_queue_url.
            not_deployed = (
                "QueueDoesNotExist" in reason or "NonExistentQueue" in reason
            )
            if not_deployed:
                summary = (
                    f"Runner pool `{runs_on}` (queue `{target}`) is not "
                    f"configured or not deployed."
                )
            else:
                summary = (
                    f"Failed to dispatch job to runner pool `{runs_on}` "
                    f"(queue `{target}`)."
                )
                if reason:
                    summary += f"\n\nError: {reason}"
            # Stash a synthesized ERROR Result so the orchestrator republishes a
            # proper report row carrying this specific reason. Without it the job
            # has no Result and Finish Workflow stamps the generic NOT_FINALIZED
            # ("script error or CI runner issue"), hiding the real cause.
            self._set_dispatch_failure_result(summary)
            self.finish(
                success=False,
                output={"title": "Dispatch failed", "summary": summary},
            )

    def _set_dispatch_failure_result(self, summary):
        """Build an ERROR Result dict for a job whose dispatch never reached a
        runner, and stash it on ``self.result`` so ``_republish_report`` emits it
        as the job's report row (with the specific dispatch-failure reason)
        instead of the generic ``NOT_FINALIZED``."""
        try:
            from ..result import Result

            res = Result.create_new(self.name, Result.Status.ERROR, info=summary)
            res.start_time = self.started_at
            res.duration = 0
            self.result = Result.to_dict(res)
        except Exception as e:
            print(
                f"  [warn] could not synthesize dispatch-failure Result for "
                f"{self.name!r}: {type(e).__name__}: {e}"
            )

    def finish(self, success=True, output=None, details_url=None, non_blocking=False):
        """Transition in-flight jobs -> SUCCESS/FAILURE and emit a finish line.

        The orchestrator owns the GitHub check lifecycle: runners publish
        final state to S3, and this method completes the check.

        ``non_blocking`` records that a failing job asked not to block the
        pipeline (``do_not_block_pipeline_on_failure``). The job's own status
        stays FAILURE (its check goes red — the process exited non-zero), but
        ``get_ready`` treats it as success-equivalent so dependents still run,
        mirroring the GH-engine ``_pipeline_status`` behavior.
        """
        if self.status not in (JobStatus.QUEUED, JobStatus.RUNNING):
            return
        self.status = JobStatus.SUCCESS if success else JobStatus.FAILURE
        self.non_blocking = bool(non_blocking) and not success
        self.finished_at = time.time()
        self.rc = 0 if success else 1
        if self.check is None and not success and self._minimal_checks:
            # Minimal mode: no queued check-run was created, so post the failure
            # directly in its completed state (single API call). A rerun of a
            # previously-failed job instead gets a fresh full-lifecycle check in
            # _reset_job (its old red check is non-None at reset), so here its
            # check is already set and completes normally via the else branch.
            self._create_completed_check(
                "failure", output=output, details_url=details_url
            )
        else:
            self._update_check(
                lambda c: c.complete(
                    "success" if success else "failure",
                    output=output,
                    details_url=details_url,
                    actions=self._completion_actions(),
                )
            )
        duration = self.finished_at - (self.started_at or self.finished_at)
        tag = "[DONE ]" if success else "[FAIL ]"
        attempt_note = f" (attempt {self.attempt})" if self.attempt > 1 else ""
        print(f"{tag} {self.name:70s} ({duration:.1f}s){attempt_note}")

    def skip(self, reason="", output=None, details_url=None, post_check=False):
        """Transition PENDING -> SKIPPED.

        Used when the job doesn't need to run — Config Workflow marked
        it out (cache hit, not affected by diff, missing opt-in label).
        Not a failure: outputs are still reachable from S3.

        Config Workflow skips request per-job checks so the Checks API shows
        the same job names regardless of whether work ran or was skipped.
        """
        if self.status != JobStatus.PENDING:
            return False
        self.status = JobStatus.SKIPPED
        self.filter_reason = reason
        self.skip_details_url = details_url
        if post_check:
            self._create_completed_check(
                "skipped", output=output, details_url=details_url
            )
        suffix = f" ({reason})" if reason else ""
        print(f"[SKIP ] {self.name:70s}{suffix}")
        return True

    def _note_attempt(self, attempt, instance_id, pool, phase):
        """Record (or refresh) the runner identity for ``attempt``.

        Called on every heartbeat so the orchestrator retains *which* instance
        ran each attempt and its last phase — the scalar ``runner_instance_id``
        is overwritten on each retry and would otherwise lose the lost runner's
        id. Returns the entry so callers can stamp an ``outcome``.
        """
        entry = next(
            (e for e in self.attempt_history if e["attempt"] == attempt), None
        )
        if entry is None:
            entry = {
                "attempt": attempt,
                "instance_id": instance_id or "",
                "pool": pool or "",
                "last_phase": phase or "",
                "outcome": "running",
            }
            self.attempt_history.append(entry)
        else:
            if instance_id:
                entry["instance_id"] = instance_id
            if phase:
                entry["last_phase"] = phase
        return entry

    def _attempt_lines(self, lost_only=False):
        """Human-readable one-liner per attempt (instance + pool + phase +
        outcome), oldest first — e.g. for folding into the job Result.

        ``lost_only`` keeps just the runners this job lost (replaced / dead /
        never started), which is what should surface as a warning on a job that
        is still running or has since succeeded — the current, healthy attempt
        is not a warning. A dead job uses the full list (every attempt failed).
        """
        lines = []
        for e in sorted(self.attempt_history, key=lambda e: e["attempt"]):
            outcome = e.get("outcome") or "running"
            if lost_only and "lost" not in outcome and "never" not in outcome:
                continue
            who = (
                f"runner `{e['instance_id']}`"
                if e.get("instance_id")
                else f"pool `{e['pool']}`"
            )
            phase = f", last phase `{e['last_phase']}`" if e.get("last_phase") else ""
            lines.append(f"Attempt {e['attempt']}: {who}{phase} — {outcome}")
        return lines

    def fail_dead(self, reason):
        """Transition an in-flight job -> FAILURE because it stopped responding.

        Triggered by the orchestrator's heartbeat sweep when the job either
        was not picked up by ``RUNNER_PICKUP_TIMEOUT_S`` or stopped emitting
        heartbeats after pickup. The runner is presumed gone, so the
        orchestrator completes the check itself with ``failure`` — nothing
        else will ever drive the check forward.
        """
        if self.status not in (JobStatus.QUEUED, JobStatus.RUNNING):
            return
        self.status = JobStatus.FAILURE
        self.finished_at = time.time()
        self.rc = 1
        # Synthesize an ERROR Result and stash it on ``self.result`` so the next
        # publish_report overwrites the job's stale RUNNING row with a terminal
        # one. Without this the dead job matches none of publish_report's buckets
        # (not terminal — no result dict; not inflight — no longer RUNNING), so
        # its RUNNING report row is never finalized even though the check is red.
        # The per-attempt history is folded in (info + warnings) so the report
        # and check name every runner the job burned through, not just the last.
        attempt_lines = self._attempt_lines()
        try:
            from ..result import Result

            res = Result.create_new(self.name, Result.Status.ERROR, info=reason)
            res.start_time = self.started_at
            res.duration = self.finished_at - (self.started_at or self.finished_at)
            for line in attempt_lines:
                res.add_warning(line)
            self.result = Result.to_dict(res)
        except Exception as e:
            print(
                f"  [warn] could not synthesize dead Result for {self.name!r}: "
                f"{type(e).__name__}: {e}"
            )
        summary = reason
        text = "\n".join(attempt_lines)
        output = {"title": "ERROR", "summary": summary}
        if text:
            output["text"] = text
        if self.check is None and self._minimal_checks:
            # Minimal mode: no queued check-run was created; post the failure
            # directly in its completed state (single API call).
            self._create_completed_check("failure", output=output)
        else:
            self._update_check(
                lambda c: c.complete(
                    "failure", output=output, actions=self._completion_actions()
                )
            )
        duration = self.finished_at - (self.started_at or self.finished_at)
        print(f"[DEAD ] {self.name:70s} ({duration:.1f}s) {reason}")

    def cancel(self, reason="run cancelled"):
        """Transition pending or in-flight jobs -> CANCELLED.

        Used for two cases that both produce a Checks API ``cancelled``
        conclusion:
          - the run itself was cancelled (``WorkflowState.cancel_unfinished_jobs``
            on a new-push or UI Cancel signal);
          - an upstream dep ended in FAILURE or CANCELLED, so this job
            can't run either (``get_ready`` cascade).
        PENDING jobs have no check-run yet so nothing to patch.
        In-flight jobs have a queued or in-progress check-run; the
        orchestrator completes it here because the runner will never post
        back.
        """
        if self.status not in (
            JobStatus.PENDING,
            JobStatus.QUEUED,
            JobStatus.RUNNING,
        ):
            return
        was_in_flight = self.status in (JobStatus.QUEUED, JobStatus.RUNNING)
        self.status = JobStatus.CANCELLED
        self.cancel_reason = reason
        if was_in_flight:
            self.finished_at = time.time()
            # Pass an explicit output so the terminal check reflects the
            # cancellation instead of keeping the earlier "QUEUED" summary.
            self._update_check(
                lambda c: c.complete(
                    "cancelled",
                    output={"title": "CANCELLED", "summary": f"CANCELLED: {reason}."},
                    actions=self._completion_actions(),
                )
            )
        print(f"[CANCL] {self.name:70s} ({reason})")


class WorkflowState:
    """DAG-aware live state of a workflow run.

    ``event`` (the SQS workflow-trigger body) is stashed so ``JobState.kick``
    can build task messages with the full PR context (repo, pr_number,
    head_sha, head_ref).

    ``gh_token``, ``repo`` and ``head_sha`` are kept so each ``JobState`` can
    queue its own GitHub check run lazily at kick time — nothing is posted
    on the PR until the orchestrator actually decides to run a job.
    """

    def __init__(
        self,
        workflow,
        event=None,
        gh_token=None,
        repo=None,
        head_sha=None,
        run_id=None,
        local_mode=False,
    ):
        self.workflow = workflow
        self.local_mode = local_mode
        self._event = event or {}
        self._gh_token = gh_token
        self._repo = repo
        self._head_sha = head_sha
        # Event timestamp (lambda receive time). Older runs for the same PR
        # are cancelled when a new event with a larger event_ts triggers the
        # queue-scoped `pr/<pr>/cancel-before-<scope>` marker — see
        # sweep_cancel.
        self._event_ts = float(self._event.get("event_ts") or 0.0)
        self._pr_number = self._event.get("pr_number")
        # Unique identifier for this specific orchestrator run — the GitHub
        # check run ID (string), used as the suffix of the per-run S3 prefix.
        # Falls back to a UUID when running without a check (local mode).
        import uuid

        self._run_id = str(run_id) if run_id else str(uuid.uuid4())
        # Last environment.json snapshot published by a finished job. Seeded
        # into every subsequent dispatched task so WORKFLOW_CONFIG (and other
        # job-side additions) flow forward the same way step outputs do in
        # GHA. Later completions overwrite earlier ones — the serialized
        # environment is already cumulative.
        self._environment = None
        # Repo-snapshot fields, pinned ONCE when the Config Workflow completes.
        # They must not be read from the mutable self._environment (overwritten by
        # every job's completion), or a later untrusted PR job could rewrite the
        # snapshot target and point dependent jobs at an attacker-controlled
        # snapshot (it controls both the content-hash key and HEAD==snapshot_sha).
        # Frozen on the first non-empty observation — the Config Workflow is the
        # DAG root, so it is always the first job to report them.
        self._snapshot_sha = ""
        self._repo_snapshot_key = ""
        # Out-of-repo CI config ({slug}-ci-config in SSM), resolved ONCE by the
        # controller at run start and passed via env. Frozen into run state (and
        # state.json) so every job reads the same values instead of re-reading SSM
        # (which could change mid-run), and a resume reuses the original run's
        # config. Empty when no config parameter is set. See praktika/docs/ci-config.md.
        self._ci_config = {}
        self.cancelled = (
            False  # set by sweep_cancel() on cancel-request / cancel-before
        )
        # When True, the DAG driver stops dispatching not-yet-started jobs (jobs
        # already in flight keep running). Set by the orchestrator AI advisor in
        # consolidated drive mode so the in-flight wave drains to a single
        # consult point, then cleared; no effect when the advisor is off.
        self.hold_dispatch = False

        # Authoritative workflow summary held in memory. On the native path the
        # orchestrator is the SOLE writer of the summary (runner pre_run/post_run
        # and _finish_workflow no longer write it), so publish_report owns this
        # copy and plain-overwrites the summary object without re-downloading or
        # versioning it each loop. Seeded by create_initial_report (fresh run) or
        # lazily loaded once on a resume (see publish_report). None until
        # seeded/loaded.
        self._summary_result = None
        # Set when an overwrite of the summary failed (the in-memory copy is
        # already mutated, so the next loop's diff would read "unchanged" and
        # never repair S3) — forces publish_report to retry the overwrite.
        self._summary_dirty = False

        # S3 client used by sweep_liveness, sweep_completions, sweep_cancel,
        # and the orchestrator → runners kill flag. Only created in CI mode;
        # local mode runs jobs synchronously inside `kick` (no S3 needed).
        if not local_mode:
            import boto3

            region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
            self._s3 = boto3.client("s3", region_name=region)
        else:
            self._s3 = None

        # SQS client is still used by ``_dispatch`` for the per-runner-pool
        # job_task queues (`<project-slug>-<label>`). Phase 2b only retired the
        # per-run completions queue.
        self._sqs = None
        self._queue_urls = {}

        # Per-run S3 prefixes, split by TRUST so IAM can express the boundary as
        # a plain prefix scope instead of per-key Deny rules:
        #
        #   runs/<run_id>/…      — TRUSTED control plane. state.json, cancel,
        #                          cancel-request, rerun-request/, resume.lock.
        #                          Written ONLY by the orchestrator and the
        #                          webhook lambda; job runners get read-only here
        #                          (they poll state.json). A compromised job must
        #                          not be able to forge these, since the rerun
        #                          handler trusts state.json (event_type,
        #                          repo_snapshot_key) for its authorization path.
        #   <PRs|REFs>/job-data/<run_id>/<job>/… — UNTRUSTED data plane. final.json
        #                          + heartbeat.json, written by the job runner that
        #                          executes (possibly untrusted PR) code. See
        #                          _final_state_s3_key / _heartbeat_s3_key and the
        #                          mirror in job_runner._member_task.
        #
        # Lambda → orchestrator cancel flows through the control plane: the lambda
        # writes runs/<run_id>/cancel-request (manual UI button) or a queue-scoped
        # pr/<pr>/cancel-before-<scope> marker; sweep_cancel polls both. The
        # orchestrator → runners kill flag at runs/<run_id>/cancel is written by
        # cancel_unfinished_jobs.
        from ..settings import Settings

        self._cancel_s3_bucket = Settings.S3_ARTIFACT_BUCKET
        self._runs_s3_prefix = f"runs/{self._run_id}"
        # Untrusted per-job output is NESTED under the run's trust tier (PRs/ for a
        # PR run, REFs/ for a push/trusted run), so the existing per-pool trust
        # Denys on PRs/* and REFs/* also partition job output: an untrusted pr-*
        # runner cannot write a trusted run's final.json/environment (only PR->PR,
        # which is accepted). The tier mirrors the report prefix
        # (_Environment.get_s3_prefix_static): PRs when there is a pr_number, else
        # REFs. Kept in sync with job_runner._member_task via the job_data_s3_prefix
        # carried on the dispatched task.
        _tier = "PRs" if self._pr_number else "REFs"
        self._job_data_s3_prefix = f"{_tier}/{JOB_DATA_S3_PREFIX}/{self._run_id}"
        self._cancel_s3_key = f"{self._runs_s3_prefix}/cancel"
        self._cancel_request_s3_key = f"{self._runs_s3_prefix}/cancel-request"
        # Persisted DAG snapshot (per-job status/check_id + environment +
        # finalized flag) and the per-run re-run request drop-box. Together they
        # let a re-run reset a job + downstream and be reconciled whether the
        # workflow is still running (live sweep_rerun) or already finished
        # (a fresh orchestrator loads the snapshot). See save_snapshot / sweep_rerun.
        self._state_s3_key = f"{self._runs_s3_prefix}/state.json"
        self._rerun_request_prefix = f"{self._runs_s3_prefix}/rerun-request/"
        queue_name = (os.environ.get("PRAKTIKA_CONTROLLER_QUEUE") or "").strip()
        cancel_scope = "base" if queue_name.endswith("-base") else "default"
        self._pr_cancel_before_s3_key = (
            f"pr/{self._pr_number}/cancel-before-{cancel_scope}"
            if self._pr_number
            else None
        )

        self.jobs = {
            job.name: JobState(job, workflow_state=self) for job in workflow.jobs
        }

        self._levels, job_deps = build_job_dag(workflow)
        self._deps = job_deps
        self._dependents = defaultdict(set)
        for name, deps in job_deps.items():
            for dep in deps:
                self._dependents[dep].add(name)

    @property
    def can_post_checks(self):
        """True iff we have everything needed to open a GitHub check run."""
        return bool(self._gh_token and self._repo and self._head_sha)

    def seed_repo_snapshot(self, snapshot_sha, repo_snapshot_key):
        """Pin the controller-established repo snapshot into run state.

        The controller establishes the run's single commit (the ephemeral PR
        merge, or the plain head), publishes its snapshot, and passes the pinned
        identity to the orchestrator BEFORE praktika is reinstalled from the
        checkout. Seeding it here — before any job is dispatched — makes the
        Config Workflow AND every downstream job restore this exact tree (see
        ``_dispatch``), and freezes the pin so a later untrusted job's relayed
        WORKFLOW_CONFIG cannot redirect it (see ``apply_workflow_config``).

        Idempotent and first-write-wins, mirroring the freeze in
        ``apply_workflow_config``.
        """
        if not self._repo_snapshot_key and snapshot_sha and repo_snapshot_key:
            self._snapshot_sha = snapshot_sha
            self._repo_snapshot_key = repo_snapshot_key

    def seed_ci_config(self, ci_config):
        """Pin the controller-resolved CI config into run state.

        The controller reads {slug}-ci-config from SSM once at run start (trusted
        infra, before any PR code runs) and passes it to the orchestrator via env.
        Seeding it here — before any job is dispatched — freezes it into state.json
        and threads it into every job task, so all jobs of the run (and any resume)
        read one consistent value rather than re-reading SSM. First-write-wins: a
        resume restores the original config via seed_from_snapshot and must not be
        overwritten by a fresh env read."""
        if not self._ci_config and isinstance(ci_config, dict) and ci_config:
            self._ci_config = ci_config

    def override_repo_snapshot(self, snapshot_sha, repo_snapshot_key):
        """Force-replace the pinned snapshot (unlike the first-write-wins
        seed_repo_snapshot). Used only on a fresh-base resume: the controller
        re-merged the PR head against the CURRENT base tip and published a new
        snapshot, so re-dispatched jobs must restore that fresh tree instead of
        the one recorded in the run's state.json. Trusted input (controller env),
        applied after seed_from_snapshot."""
        if snapshot_sha and repo_snapshot_key:
            self._snapshot_sha = snapshot_sha
            self._repo_snapshot_key = repo_snapshot_key

    def apply_workflow_config(self, workflow_config):
        """Apply Config Workflow decisions from the runner environment.

        Config Workflow exposes two skip surfaces:
          - ``filtered_jobs``: ``{job_name: reason}`` for jobs filtered by
            changed files, labels, or other workflow config logic.
          - ``cache_success`` + ``cache_jobs``: jobs whose prior successful
            result can be reused from cache.

        Both must become SKIPPED in the orchestrator DAG. SKIPPED is treated
        as SUCCESS-equivalent by ``get_ready`` because the skipped job's
        outputs are already in S3 from a prior run.

        Unknown job names are ignored so Config Workflow and the orchestrator
        don't have to agree on the exact set of workflow jobs (e.g. a job
        enabled only in the YAML but removed from the Python config).
        """
        if not isinstance(workflow_config, dict):
            return

        # Pin the repo-snapshot target once (see __init__). Freeze on the first
        # non-empty snapshot key — the Config Workflow reports it first — and never
        # accept changes from a later (untrusted) job's relayed WORKFLOW_CONFIG.
        if not self._repo_snapshot_key:
            key = workflow_config.get("repo_snapshot_key") or ""
            if key:
                self._snapshot_sha = workflow_config.get("snapshot_sha") or ""
                self._repo_snapshot_key = key

        filtered = workflow_config.get("filtered_jobs") or {}
        cache_success = workflow_config.get("cache_success") or []
        cache_jobs = workflow_config.get("cache_jobs") or {}
        for name, reason in filtered.items():
            js = self.jobs.get(name)
            if js is None:
                continue
            if js.status != JobStatus.PENDING:
                continue
            reason = reason or "Filtered by Config Workflow"
            output = {
                "title": "SKIPPED",
                "summary": f"SKIPPED: {reason}.",
            }
            js.skip(reason, output=output, post_check=True)

        for name in cache_success:
            if name in filtered:
                continue
            js = self.jobs.get(name)
            if js is None:
                continue
            if js.status != JobStatus.PENDING:
                continue

            reason = "reused from cache"
            details_url = self._cached_job_report_url(name, cache_jobs.get(name))
            output = {
                "title": "SKIPPED",
                "summary": "SKIPPED: reused from cache.",
            }
            if details_url:
                output["summary"] += f" [CI Report]({details_url})"
                output["text"] = f"Reused a successful cached result for `{name}`."
            js.skip(
                reason,
                output=output,
                details_url=details_url,
                post_check=True,
            )

    def _cached_job_report_url(self, job_name, record):
        if not record:
            return None
        sha = _record_value(record, "sha", "")
        if not sha:
            return None
        workflow_name = _record_value(record, "workflow", "") or self.workflow.name
        pr_number = _record_value(record, "pr_number", 0) or 0
        branch = _record_value(record, "branch", "")
        if not pr_number and not branch:
            return None
        try:
            from ..info import Info

            return Info.get_specific_report_url_static(
                pr_number=pr_number,
                branch=branch,
                sha=sha,
                job_name=job_name,
                workflow_name=workflow_name,
            )
        except Exception as e:
            print(
                f"  [warn] could not build cached report URL for {job_name!r}: "
                f"{type(e).__name__}: {e}"
            )
            return None

    # ------------------------------------------------- snapshot & re-run

    def clear_stale_cancel(self):
        """Drop the previous generation's cancel markers before a resume.

        A resume reuses the run's S3 prefix. If the original run was cancelled,
        ``runs/<run_id>/cancel-request`` and the ``runs/<run_id>/cancel`` kill
        flag still sit there — so without this the resumed orchestrator's first
        ``sweep_cancel`` (and the runner-side kill-flag watchdog) would cancel
        the freshly reset job immediately, making a failed job from a cancelled
        workflow impossible to re-run. Also resets the in-memory flag.

        Fails closed: an unexpected S3 error leaves a stale marker behind, which
        the resumed run's first ``sweep_cancel`` would read as a live cancel and
        silently re-kill the reset job. So we **raise** (like the following
        ``save_snapshot(required=True)`` in the resume bootstrap) rather than
        dispatch a run that is doomed to self-cancel — SQS then redelivers the
        resume onto a fresh orchestrator. A missing marker is the success case
        (``delete_object`` is idempotent) and is ignored.
        """
        self.cancelled = False
        if self._s3 is None or self.local_mode:
            return
        for key in (self._cancel_request_s3_key, self._cancel_s3_key):
            try:
                self._s3.delete_object(Bucket=self._cancel_s3_bucket, Key=key)
            except Exception as e:
                if _is_missing_s3_key_error(e):
                    continue
                print(f"  [error] could not clear cancel marker {key}: {e}")
                raise

    def _resume_lock_s3_key(self):
        return f"{self._runs_s3_prefix}/resume.lock"

    def delete_resume_lock(self):
        """Release this run's resume boot-lease (``runs/<run_id>/resume.lock``).

        The lambda claims the lock (atomic conditional create) before enqueuing a
        resume so only one orchestrator is spawned per finished run; the resume
        orchestrator drops it once it has published ``finalized=false`` — from
        there the finalized flag itself is the "a live orchestrator exists"
        signal. Idempotent + best-effort: a missing lock or an S3 error is fine,
        because SQS redelivery re-runs a crashed boot, so the lock needs no TTL.
        """
        if self._s3 is None or self.local_mode:
            return
        try:
            self._s3.delete_object(
                Bucket=self._cancel_s3_bucket, Key=self._resume_lock_s3_key()
            )
        except Exception as e:
            print(f"  [warn] could not delete resume lock: {e}")

    def _ensure_report_env(self):
        """Lazily construct + dump an ``_Environment`` for the orchestrator process
        so the ``_ResultS3`` report helpers can resolve the report S3 prefix.

        Done lazily (on first ``publish_report``, i.e. after workflow matching)
        rather than at startup, so it can't change the env that ``_get_workflows``
        already read. Returns True once a usable env is in place. Best-effort.
        """
        if getattr(self, "_report_env_ok", None) is not None:
            return self._report_env_ok
        self._report_env_ok = False
        if self._s3 is None or self.local_mode:
            return False
        try:
            from .._environment import _Environment

            ev = self._event if isinstance(self._event, dict) else {}
            # The report header carries the head commit subject. The event does
            # not include it, so fall back to the clone the controller runs the
            # orchestrator from (best-effort; blank if git isn't reachable).
            commit_message = ev.get("commit_message", "") or ""
            if not commit_message:
                try:
                    from ..utils import Shell

                    commit_message = (
                        Shell.get_output("git log -1 --pretty=%s HEAD") or ""
                    )
                except Exception:
                    commit_message = ""
            # rendered by html report page
            repo = self._repo or ""
            pr_number = int(self._pr_number or 0)
            sha = self._head_sha or ""
            base_url = f"https://github.com/{repo}" if repo else ""
            change_url = (
                f"{base_url}/pull/{pr_number}" if (base_url and pr_number > 0) else ""
            )
            commit_url = f"{base_url}/commit/{sha}" if (base_url and sha) else ""
            # The workflow report's "Run" link points at this run's own GitHub
            # check run (self._run_id is its check-run id when checks are posted),
            # falling back to the change URL when there is no check to link to.
            from ..info import Info

            run_url = (
                Info.get_check_run_url_static(
                    repo=repo,
                    check_run_id=self._run_id,
                    pr_number=pr_number,
                    sha=sha,
                )
                if (self.can_post_checks and self._run_id)
                else ""
            ) or change_url
            _Environment(
                WORKFLOW_NAME=self.workflow.name,
                JOB_NAME="",
                REPOSITORY=self._repo or "",
                BRANCH=ev.get("head_ref", "") or "",
                SHA=self._head_sha or "",
                PR_NUMBER=int(self._pr_number or 0),
                EVENT_TYPE=ev.get("type", "") or "pull_request",
                EVENT_TIME="",
                JOB_OUTPUT_STREAM="",
                EVENT_FILE_PATH="",
                CHANGE_URL=change_url,
                COMMIT_URL=commit_url,
                COMMIT_MESSAGE=commit_message,
                BASE_BRANCH=ev.get("base_ref", "") or "",
                RUN_ID=str(self._run_id or ""),
                RUN_URL=run_url,
                INSTANCE_TYPE="",
                INSTANCE_ID="",
                INSTANCE_LIFE_CYCLE="",
                PR_BODY="",
                PR_TITLE=ev.get("title", "") or "",
                USER_LOGIN=ev.get("sender", "") or "",
                FORK_NAME=ev.get("head_repo", "") or "",
                PR_LABELS=list(ev.get("labels", []) or []),
            ).dump()
            self._report_env_ok = True
        except Exception as e:
            print(f"  [warn] orchestrator report env setup failed: {e}")
        return self._report_env_ok

    def create_initial_report(self):
        """Create the initial workflow report summary (all jobs PENDING) once, at
        fresh-run start. On the native path the Config job stands down
        (push_pending_ci_report no-ops under ORCHESTRATOR_OWNS_REPORT), so the
        orchestrator is the summary's sole creator: a fresh run version=0-resets
        the per-(PR, sha) summary with a new start_time; a resume never calls this
        and keeps the existing summary with its finished rows. This single
        ownership is what removes the need for a Config-side create-once guard
        and closes the same-sha report-reuse hazard.

        NOT best-effort, unlike publish_report: this is the one-time bootstrap the
        whole run's report depends on, so it RAISES on failure. The caller runs it
        inside the startup-retry block (before any job is dispatched), so a
        transient failure is retried and a hard failure is an infra fault the
        controller safely re-runs on a fresh instance. The early returns below are
        legitimate no-ops (local run / GitHub Actions / report disabled), not
        failures."""
        if self._s3 is None or self.local_mode:
            return
        if not getattr(self.workflow, "enable_report", False):
            return
        if not self._ensure_report_env():
            raise RuntimeError(
                "could not set up orchestrator report env for initial summary"
            )
        from ..hook_html import HtmlRunnerHooks
        from ..result import Result

        HtmlRunnerHooks.create_initial_report(self.workflow)
        # Seed the in-memory authoritative summary from what we just wrote (dumped
        # locally by create_initial_report), so publish_report can re-assert and
        # plain-overwrite it without re-downloading each loop.
        self._summary_result = Result.from_fs(self.workflow.name)

    def publish_report(self):
        """Re-assert completed jobs' rows into the workflow report summary and
        own the usage aggregates.

        The orchestrator is the authoritative source of each job's outcome (it
        reads ``final.json``). A job's report row is otherwise written only by the
        runner's ``post_run``, which runs once — so a destructive summary reset
        (Config's ``version=0`` ``push_pending_ci_report``, which can be duplicated
        across attempts) can wipe a finished job's row with nothing to restore it,
        leaving it PENDING and wrongly marked ``NOT_FINALIZED`` by Finish Workflow.
        Re-asserting each loop restores truth before Finish Workflow reads it.

        Usage (storage/compute/pipeline) is now owned by the orchestrator on the
        native path: it is recomputed from every finished job's Result and SET
        (``replace_usage=True``) each loop — idempotent, so re-publishing can't
        multiply the totals. The runner's ``post_run`` stops contributing usage
        (it still writes rows / report messages, and the CIDB insert still reads
        the totals off the summary). Best-effort — report upkeep never crashes the
        run.
        """
        if self._s3 is None or self.local_mode:
            return
        if not getattr(self.workflow, "enable_report", False):
            return
        terminal = [
            (name, js)
            for name, js in self.jobs.items()
            if isinstance(js.result, dict)
        ]
        skipped = [
            (name, js)
            for name, js in self.jobs.items()
            if js.status == JobStatus.SKIPPED and not isinstance(js.result, dict)
        ]
        # Jobs cascade-cancelled because an upstream dep failed (or the whole run
        # was cancelled) never reach a runner and produce no Result. Publish a
        # DROPPED row for each so Finish Workflow sees a completed outcome instead
        # of marking them ERROR / NOT_FINALIZED ("failed to produce Result").
        cancelled = [
            (name, js)
            for name, js in self.jobs.items()
            if js.status == JobStatus.CANCELLED and not isinstance(js.result, dict)
        ]
        # In-flight jobs (dispatched, no terminal Result yet). Under orchestrator
        # ownership the runner's pre_run no longer writes a RUNNING row, so the
        # orchestrator advances the report row PENDING -> RUNNING here. These are
        # also report-message sources so a re-run's stale warnings/errors get
        # cleared while it re-runs (what pre_run's clear_report_sources did).
        inflight = [
            (name, js)
            for name, js in self.jobs.items()
            if js.status in (JobStatus.QUEUED, JobStatus.RUNNING)
            and not isinstance(js.result, dict)
        ]
        if not terminal and not skipped and not cancelled and not inflight:
            return
        if not self._ensure_report_env():
            return
        try:
            from ..host_metrics import HostMetricsCollector
            from ..info import Info
            from ..result import Result, ResultInfo, _ResultS3
            from ..usage import ComputeUsage, PipelineUtilization, StorageUsage

            # Each job's published view is a fresh dict with rerun_count projected
            # into ext (see JobState.published_result).
            published = [(name, js, js.published_result()) for name, js in terminal]

            # Point each job row's "Run" link at that job's own GitHub check run
            # (the tabbed Checks view under the PR/commit) rather than the runner's
            # default, which on the native path resolves to the PR itself. Only the
            # orchestrator knows each job's check-run id, so it is stamped here.
            for _name, _js, _pub in published:
                if _js.check is None or not _js.check.id:
                    continue
                _ext = _pub.get("ext")
                if not isinstance(_ext, dict):
                    _ext = {}
                    _pub["ext"] = _ext
                _ext["run_url"] = Info.get_check_run_url_static(
                    repo=self._repo,
                    check_run_id=_js.check.id,
                    pr_number=int(self._pr_number or 0),
                    sha=self._head_sha or "",
                )

            # Recompute the FULL usage aggregate from every finished job's Result
            # (idempotent — see docstring). storage_usage + metrics ride in each
            # job's result.ext; compute is derived from its runner + duration.
            # Read these before building rows below: Result.from_dict consumes
            # (mutates) the dict it is handed.
            storage = StorageUsage()
            compute = ComputeUsage()
            pipeline = PipelineUtilization()
            has_pipeline = False
            for name, js, pub in published:
                ext = pub.get("ext") or {}
                su = ext.get("storage_usage")
                if isinstance(su, dict):
                    storage.merge_with(StorageUsage.from_dict(su))
                runner_str = "_".join(js.job.runs_on) if js.job.runs_on else ""
                compute.merge_with(
                    ComputeUsage().set_usage(
                        runner_str, pub.get("duration") or 0, name
                    )
                )
                metrics = ext.get("metrics")
                if metrics and HostMetricsCollector.qualifies(metrics):
                    pipeline.merge_with(PipelineUtilization.from_job_metrics(metrics))
                    has_pipeline = True

            rows = [Result.from_dict(pub) for _, _, pub in published]

            skipped_rows = [
                Result.create_new(
                    name,
                    Result.Status.SKIPPED,
                    [js.skip_details_url] if js.skip_details_url else None,
                    js.filter_reason or "",
                )
                for name, js in skipped
            ]

            def _cancel_info(reason):
                # "upstream failed" / "upstream cancelled" both mean the job was
                # dropped because a prior stage did not succeed.
                if reason and reason.startswith("upstream"):
                    return ResultInfo.DROPPED_DUE_TO_PREVIOUS_FAILURE
                return reason or ResultInfo.DROPPED_DUE_TO_PREVIOUS_FAILURE

            cancelled_rows = [
                Result.create_new(
                    name,
                    Result.Status.DROPPED,
                    info=_cancel_info(js.cancel_reason),
                )
                for name, js in cancelled
            ]

            # RUNNING rows for in-flight jobs. create_new leaves duration None and
            # start_time is the fixed kick time, so the serialized row is stable
            # across loops (no churn / no version bump while the job runs). When
            # the job finishes it moves into `rows` and overwrites this.
            running_rows = []
            for name, js in inflight:
                _r = Result.create_new(name, Result.Status.RUNNING)
                if js.started_at:
                    _r.start_time = js.started_at
                # Surface runners already lost on earlier attempts while the job
                # is still retrying — so a flaky/dying runner shows on the report
                # in real time, not only once the job reaches a terminal state.
                # Stable across loops: the lines only grow as attempts are lost.
                for line in js._attempt_lines(lost_only=True):
                    _r.add_warning(line)
                # Surface the current runner's instance id so the report can offer
                # a live-debug shell (jump-host via the S3 proxy) into the box
                # while the job runs. Stable once the first heartbeat lands; the
                # row disappears when the job leaves RUNNING, so the link goes with
                # it. Absent until the runner first heartbeats.
                if js.runner_instance_id:
                    _r.add_ext_key_value("instance_id", js.runner_instance_id)
                # Also stamp the structured host object, as published_result does
                # for terminal rows, so an in-flight / stuck job is reachable in
                # the datalake (component=<slug>-<pool> AND instance_id) — the
                # case infra debugging most needs. pool is known from dispatch;
                # instance_id fills in once the first heartbeat lands.
                host = _host_ext(js.runner_instance_id, js.effective_pool())
                if host:
                    _r.add_ext_key_value("host", host)
                running_rows.append(_r)

            top_ext = {}
            # Stamp the orchestrator that produced this top-level report: its
            # instance_id (already in the controller env) + pool (from the
            # praktika_pool IMDS tag, see _orchestrator_pool). Prefixed with the
            # project slug the pool is the box's component-logs component, so a
            # reader can jump from the report to the datalake
            # (component=<slug>-<pool> AND instance_id=<id>). Empty on a local
            # run, in which case nothing is stamped.
            orch_host = _host_ext(
                os.environ.get("INSTANCE_ID", ""),
                _orchestrator_pool(),
            )
            if orch_host:
                top_ext["host"] = orch_host
            # Point the top-level "Run" link at this workflow's own GitHub check
            # run. self._run_id IS the top-level check-run id whenever checks are
            # posted (set from CheckRun.start in _orchestrate_single); without a
            # check it is a synthetic uuid, so gate on can_post_checks.
            if self.can_post_checks and self._run_id:
                top_run_url = Info.get_check_run_url_static(
                    repo=self._repo,
                    check_run_id=self._run_id,
                    pr_number=int(self._pr_number or 0),
                    sha=self._head_sha or "",
                )
                if top_run_url:
                    top_ext["run_url"] = top_run_url
            # Finish Workflow used to stamp this when it dropped unfinished
            # jobs; on a cancelled run it no longer runs (get_ready skips it),
            # so the orchestrator marks the report cancelled so the Slack feed
            # and report render it as cancelled rather than merely finished.
            # Set it UNCONDITIONALLY (not only when cancelled): a resume of a
            # cancelled run clears self.cancelled, but the summary loaded from S3
            # still carries is_cancelled=True from the cancelled generation; since
            # top_ext is applied via ext.update(), omitting the key would preserve
            # that stale True and mislabel a now-successful resumed run as
            # cancelled. Writing False overwrites it (False and absent read the
            # same to consumers).
            top_ext["is_cancelled"] = bool(self.cancelled)

            # Aggregate the workflow-level report messages (warnings / errors /
            # notes) from every finished job's Result ext and re-assert them onto
            # the TOP summary. The runner's post_run no longer writes these under
            # ORCHESTRATOR_OWNS_REPORT — the orchestrator owns them, read from each
            # job's final.json (published_result carries the ext). Re-building from
            # the live job set every loop is idempotent; clear_report_sources drops
            # each source's prior top-level entries first so a re-publish (or a
            # job's re-run) can't duplicate them. Messages also remain on each
            # job's own row via its ext, matching Info.add_workflow_warning's
            # "visible at both levels" contract.
            _EXT_KEY_TO_KIND = {"warnings": "warning", "errors": "error", "notes": "note"}
            report_messages = []
            report_sources = set()
            for _name, _js, _pub in published:
                # Clear this job's prior top-level entries unconditionally, even
                # when its current result carries no messages — otherwise a job
                # that emitted a warning on a previous run but now completes clean
                # (and is terminal before any loop sees it as inflight) would leave
                # its stale message on the summary forever. pre_run used to clear
                # the job source unconditionally at job start.
                report_sources.add(_name)
                _ext = _pub.get("ext") or {}
                for _ext_key, _kind in _EXT_KEY_TO_KIND.items():
                    for _entry in _ext.get(_ext_key) or []:
                        if not isinstance(_entry, dict):
                            continue
                        _frm = _entry.get("from") or _name
                        report_messages.append(
                            {"message": _entry.get("message", ""), "kind": _kind, "from": _frm}
                        )
                        report_sources.add(_frm)
            # Clear any stale top-level messages left by a re-run job while it is
            # back in flight (pre_run used to do this). First-run jobs have none,
            # so this is a no-op for them. Also bubble an in-flight job's
            # already-lost runners to the top summary now (same lines on its
            # RUNNING row), so a job still retrying surfaces its runner deaths on
            # the run in real time — parity with the terminal path below.
            for _name, _js in inflight:
                report_sources.add(_name)
                for _line in _js._attempt_lines(lost_only=True):
                    report_messages.append(
                        {"message": _line, "kind": "warning", "from": _name}
                    )

            # Ensure the authoritative summary is in memory. A fresh run seeded it
            # in create_initial_report; a resume (which does not call that) loads
            # it from S3 ONCE here, then owns it in memory from then on.
            if self._summary_result is None:
                _ResultS3.copy_result_from_s3(
                    Result.file_name_static(self.workflow.name)
                )
                self._summary_result = Result.from_fs(self.workflow.name)

            # Single-writer in-memory publish: apply this loop's rows / usage /
            # messages to the in-memory summary and plain-overwrite the summary
            # object only when it changed — no per-loop download, no versioning
            # (the orchestrator is the sole writer on the native path).
            self._summary_dirty = _ResultS3.update_workflow_results_inmem(
                self._summary_result,
                self._summary_dirty,
                new_sub_results=rows + skipped_rows + cancelled_rows + running_rows,
                report_messages=report_messages or None,
                clear_report_sources=sorted(report_sources) or None,
                # Only SET usage when a job actually finished this run; passing
                # zeroed aggregates with replace_usage would wipe existing totals
                # (skipped jobs can be published before any real job completes).
                storage_usage=storage if terminal else None,
                compute_usage=compute if terminal else None,
                pipeline_utilization=(
                    pipeline if (terminal and has_pipeline) else None
                ),
                replace_usage=True,
                top_ext=top_ext or None,
            )
        except Exception as e:
            print(f"  [warn] could not re-publish workflow report: {e}")

    def flush_report(self, attempts=5):
        """Terminal flush of the workflow summary before the driver exits.

        The per-loop dirty flag (``_summary_dirty``) only retries a failed
        overwrite on the *next* publish — but the final publication, once the DAG
        has drained, has no next loop. So if its overwrite failed, retry here a
        bounded number of times; otherwise a transient failure on the terminal
        write would leave S3 stale with no retry. No-op when the last publish
        already landed (the common case) or off the native path. Best-effort.
        """
        if self._s3 is None or self.local_mode:
            return
        for i in range(attempts):
            if not self._summary_dirty:
                return
            self.publish_report()
            if self._summary_dirty:
                time.sleep(min(2**i, 10))
        if self._summary_dirty:
            print(
                "  [warn] workflow summary still dirty after terminal flush retries; "
                "S3 may be stale"
            )

    def attach_debug_logs(self):
        """When praktika_debug is set, upload the orchestrator instance's two logs
        and link them from the TOP-LEVEL workflow result: the bootstrap controller
        log (clone/TOCTOU/resolve, flushed by the controller before launch) and the
        orchestrate process log (teed stdout). Best-effort; runs once at the end."""
        if self._s3 is None or self.local_mode:
            return
        if not (
            Settings.PRAKTIKA_DEBUG or getattr(self.workflow, "praktika_debug", False)
        ):
            return
        if not getattr(self.workflow, "enable_report", False):
            return
        if not self._ensure_report_env():
            return
        try:
            from .._environment import _Environment
            from ..result import _ResultS3
            from ..s3 import S3

            prefix = f"{Settings.S3_REPORT_BUCKET}/{_Environment.get().get_s3_prefix()}"
            links = []
            for fname in ("praktika_controller.log", "praktika_orchestrator.log"):
                local = f"{Settings.TEMP_DIR}/{fname}"
                if not os.path.isfile(local):
                    continue
                url = S3.copy_file_to_s3(
                    local_path=local, s3_path=f"{prefix}/{fname}", text=True
                )
                if url:
                    links.append(url)
            if links:
                _ResultS3.update_workflow_results(
                    workflow_name=self.workflow.name, top_links=links
                )
                print(f"Attached orchestrator debug logs: {links}")
        except Exception as e:
            print(f"  [warn] could not attach orchestrator debug logs: {e}")

    @staticmethod
    def _pipeline_job_counts(job_results):
        """Break the pipeline's jobs down by status for CIDB attributes (mirrors
        Runner._pipeline_job_counts). ``run`` = jobs that actually ran."""
        return {
            "total": len(job_results),
            "run": sum(1 for j in job_results if not (j.is_skipped() or j.is_dropped())),
            "success": sum(1 for j in job_results if j.is_success()),
            "failed": sum(1 for j in job_results if j.is_failure() or j.is_error()),
            "skipped": sum(1 for j in job_results if j.is_skipped()),
            "dropped": sum(1 for j in job_results if j.is_dropped()),
        }

    def run_native_finalizers(self):
        """Run the report-derived side effects that the Finish Workflow runner job
        used to run — GH summary comment, CIDB workflow-usage row, automerge, and
        the Slack feed — from the orchestrator instead.

        On the native path (ORCHESTRATOR_OWNS_REPORT) the runner no longer reads
        the workflow summary for these (its local copy is stale: _finish_workflow
        downloads the summary before producing its own result). The orchestrator
        owns the authoritative summary and, by the time this runs (after the DAG
        incl. Finish Workflow is terminal), holds the finalized report in memory —
        so it is the correct and timely place. Best-effort: a failure here never
        fails the run. No-op off the native path, on a cancelled run, or before
        the summary is seeded.
        """
        if self._s3 is None or self.local_mode:
            return
        if self.cancelled or self._summary_result is None:
            return
        wf = self.workflow
        if not getattr(wf, "enable_report", False):
            return
        if not self._ensure_report_env():
            return

        from ..gh import GH
        from ..gh_auth import GHAuth

        summary = self._summary_result

        if getattr(wf, "enable_gh_summary_comment", False):
            try:
                if GHAuth.auth(wf, no_strict=True):
                    body = GH.ResultSummaryForGH.from_result(summary).to_markdown()
                    if not GH.post_updateable_comment(
                        comment_tags_and_bodies={"summary": body}, only_update=True
                    ):
                        print("ERROR: failed to post CI summary")
            except Exception as e:
                print(f"ERROR: failed to post CI summary: {e}")

        if getattr(wf, "enable_cidb", False):
            self._insert_cidb_workflow_usage(summary)

        if getattr(wf, "enable_automerge", False) and self._pr_number:
            try:
                if GHAuth.auth(wf, no_strict=True):
                    if summary.is_ok():
                        if not GH.merge_pr():
                            print("ERROR: Failed to merge the PR")
                    else:
                        print(f"NOTE: Workflow status [{summary.status}] - do not merge")
            except Exception as e:
                print(f"ERROR: Failed to merge the PR: [{e}]")

        if getattr(wf, "enable_slack_feed", False):
            self._update_slack_feed(summary)

    def _insert_cidb_workflow_usage(self, summary):
        """Write the single workflow-level usage row to each configured result
        exporter (was the final job's ``insert_workflow_usage``). Usage aggregates
        are read off the summary ext, which the orchestrator owns; status /
        job-counts are the finalized DAG."""
        from ..result_export import build_result_exporters
        from ..usage import ComputeUsage, PipelineUtilization, StorageUsage

        exporters = build_result_exporters(self.workflow)
        if not exporters:
            return

        def _coerce(cls, v):
            # On the orchestrator path summary.ext holds the live usage OBJECTS
            # (update_workflow_results_inmem with replace_usage=True), but dicts
            # when read back from fs — accept both (from_dict on an object would
            # raise "argument after ** must be a mapping").
            if isinstance(v, cls):
                return v
            return cls.from_dict(v or {})

        try:
            max_run_attempt = max(
                (int((r.ext or {}).get("run_attempt") or 1) for r in summary.results),
                default=1,
            )
            usage = dict(
                pipeline_utilization=_coerce(
                    PipelineUtilization, summary.ext.get("pipeline_utilization")
                ),
                storage_usage=_coerce(StorageUsage, summary.ext.get("storage_usage")),
                compute_usage=_coerce(ComputeUsage, summary.ext.get("compute_usage")),
                job_counts=self._pipeline_job_counts(summary.results),
                start_time=summary.start_time,
                duration_s=summary.update_duration().duration,
                workflow_status=summary.status,
                run_attempt=max_run_attempt,
            )
        except Exception as e:
            print(f"ERROR: failed to build workflow usage, skipping export: {e}")
            return
        for exporter in exporters:
            ok, note = exporter.is_configured()
            if not ok:
                print(note)
                continue
            try:
                exporter.export_workflow_usage(usage)
            except Exception as e:
                print(
                    f"ERROR: Failed to insert workflow usage into "
                    f"[{exporter.label}]: {e}"
                )

    def _update_slack_feed(self, summary):
        """Push the workflow event to each commit author's Slack timeline (was the
        final job's ``enable_slack_feed`` block)."""
        try:
            from ..event import EventFeed
            from ..info import Info

            info = Info()
            # Authors come from the controller event (fresh runs) or the carried
            # run environment (reruns) — the same source the dispatcher uses at
            # task-build time — not from the orchestrator's report Info(), whose
            # JOB_KV_DATA is empty, which would notify no one.
            restored_env = (
                self._environment if isinstance(self._environment, dict) else {}
            )
            commit_authors = self._event.get("commit_authors") or restored_env.get(
                "COMMIT_AUTHORS", []
            )
            updated_emails = []
            for commit_author in commit_authors:
                try:
                    EventFeed.update(
                        commit_author,
                        summary.to_event(info=info),
                        s3_path=Settings.EVENT_FEED_S3_PATH,
                    )
                    updated_emails.append(commit_author)
                except Exception as e:
                    print(f"ERROR: failed to update events for {commit_author}: {e}")
            if updated_emails:
                EventFeed.notify_slack_users(updated_emails)
        except Exception as e:
            print(f"ERROR: failed to update Slack feed: {e}")

    def save_snapshot(self, finalized=False, required=False):
        """Persist the DAG snapshot to ``runs/<run_id>/state.json``.

        Captures each job's status + reusable check_id and the cumulative
        environment, plus a ``finalized`` flag that doubles as the liveness
        signal the lambda reads to decide running-vs-finished (no GitHub API).
        Cheap PUT; called each loop iteration and at finalize. No-op in local
        mode / without S3.

        ``required=True`` makes the write mandatory: retry hard and **raise** on
        ultimate failure so the caller can abort. Used for the resume's
        pre-dispatch ``finalized=false`` write — if it silently failed, the run's
        stale ``finalized=true`` snapshot would survive and every reset job's
        runner would skip its task via the finalized guard, stalling the resume.
        """
        if self._s3 is None or self.local_mode:
            return
        _event = getattr(self, "_event", None) or {}
        snap = {
            "run_id": self._run_id,
            "workflow_name": self.workflow.name,
            "repo": self._repo,
            "head_sha": self._head_sha,
            "pr_number": self._pr_number,
            "event_ts": self._event_ts,
            # Original GitHub event type ("pull_request"/"push"/"schedule"/
            # "dispatch") and ref, so a re-run (resume) reconstructs the run's
            # real context for every event type instead of assuming a PR. Read by
            # the lambda's rerun handlers and by _orchestrate_resume.
            "event_type": _event.get("type", ""),
            "head_ref": _event.get("head_ref", ""),
            # Push branch head before the push, so a rerun that recomputes
            # changed files can still diff `before..head_sha`.
            "before": _event.get("before", ""),
            # workflow_dispatch inputs (GH_IGNITION) live in a separate per-job
            # file, not the serialized environment, so a resumed dispatch run must
            # re-carry them here or re-dispatched jobs would read defaults via
            # Info.get_workflow_input_value. Empty for events without inputs.
            "inputs": _event.get("inputs") or {},
            "finalized": bool(finalized),
            "updated_at": time.time(),
            "environment": self._environment,
            # Persist the pinned repo-snapshot target so a resumed orchestrator
            # keeps the Config-Workflow-authorized value rather than re-deriving it
            # from the (mutable) environment snapshot.
            "snapshot_sha": self._snapshot_sha,
            "repo_snapshot_key": self._repo_snapshot_key,
            # Frozen CI config so a resumed run reuses the original run's config
            # rather than re-reading SSM (see seed_ci_config).
            "ci_config": self._ci_config,
            "jobs": {
                name: {
                    "status": js.status.value,
                    "check_id": js.check.id if js.check is not None else None,
                    "rc": js.rc,
                    "non_blocking": js.non_blocking,
                    "filter_reason": js.filter_reason,
                    "cancel_reason": js.cancel_reason,
                    "skip_details_url": js.skip_details_url,
                    "rerun_count": js.rerun_count,
                    "run_attempt_started_at": js.run_attempt_started_at,
                    "rerun_is_entry": js.rerun_is_entry,
                    # The runner that produced the terminal result, so a resume
                    # re-publishes untouched completed jobs with their real
                    # host.instance_id (the log-lookup key) instead of "".
                    "runner_instance_id": js.runner_instance_id,
                }
                for name, js in self.jobs.items()
            },
        }
        body = json.dumps(snap).encode("utf-8")
        # The finalized=True write is the sole durable "no live orchestrator"
        # signal the lambda routes re-runs on; if it silently fails, the snapshot
        # stays finalized=false and a later re-run is sent to a dead orchestrator
        # and lost. So retry the terminal write hard. Per-loop writes stay
        # best-effort (the next loop rewrites anyway).
        attempts = 5 if (finalized or required) else 1
        last_err = None
        for attempt in range(attempts):
            try:
                self._s3.put_object(
                    Bucket=self._cancel_s3_bucket,
                    Key=self._state_s3_key,
                    Body=body,
                    ContentType="application/json",
                )
                return
            except Exception as e:
                last_err = e
                if attempt + 1 < attempts:
                    time.sleep(min(2 ** attempt, 10))
        msg = (
            f"could not save state snapshot "
            f"(finalized={finalized}): {type(last_err).__name__}: {last_err}"
        )
        if required:
            raise RuntimeError(msg)
        print(f"  [warn] {msg}")

    def _load_job_result_from_s3(self, name):
        """Read a finished job's serialized Result back from its ``final.json``.

        The snapshot deliberately stores only each job's status/ids (not the
        full Result — it is rewritten every loop and results can be large), so a
        resumed orchestrator has no ``js.result`` for jobs that finished in the
        prior generation. ``publish_report`` recomputes the workflow usage
        aggregate from ``js.result`` of *every* terminal job and SETs it
        (``replace_usage=True``); without this, the first re-run completion would
        overwrite the workflow totals with only the re-run subset. The re-run
        reuses the same run prefix, so terminal jobs' ``final.json`` are still
        present. Best-effort — a missing/unreadable one just leaves that job's
        usage out (no worse than before). Returns the result dict or None.
        """
        if self._s3 is None or self.local_mode:
            return None
        try:
            obj = self._s3.get_object(
                Bucket=self._cancel_s3_bucket, Key=self._final_state_s3_key(name)
            )
            payload = json.loads(obj["Body"].read())
        except Exception:
            return None
        return _result_dict_from_completion(payload, name)

    def seed_from_snapshot(self, snap):
        """Rehydrate job statuses / check handles / environment from a snapshot.

        Used by the resume path so a fresh orchestrator picks up a finished
        run's terminal state instead of starting every job from PENDING. Jobs
        absent from the snapshot stay PENDING.

        Terminal jobs also get their serialized ``result`` reloaded from
        ``final.json`` so ``publish_report`` can re-assert their rows and keep
        the workflow usage aggregate whole across the resume (see
        ``_load_job_result_from_s3``).
        """
        if not isinstance(snap, dict):
            return
        self._environment = snap.get("environment")
        # Restore the pinned merge target directly from the snapshot (do not
        # re-derive from the mutable environment on resume).
        self._snapshot_sha = snap.get("snapshot_sha") or ""
        self._repo_snapshot_key = snap.get("repo_snapshot_key") or ""
        self._ci_config = snap.get("ci_config") or {}
        for name, rec in (snap.get("jobs") or {}).items():
            js = self.jobs.get(name)
            if js is None or not isinstance(rec, dict):
                continue
            try:
                js.status = JobStatus(rec.get("status"))
            except ValueError:
                continue
            js.rc = rec.get("rc")
            js.non_blocking = bool(rec.get("non_blocking"))
            js.filter_reason = rec.get("filter_reason")
            js.cancel_reason = rec.get("cancel_reason")
            js.skip_details_url = rec.get("skip_details_url")
            js.rerun_count = rec.get("rerun_count", 0) or 0
            js.run_attempt_started_at = rec.get("run_attempt_started_at", 0.0) or 0.0
            js.rerun_is_entry = bool(rec.get("rerun_is_entry", False))
            js.runner_instance_id = rec.get("runner_instance_id") or None
            if js.status in _TERMINAL:
                # Raw result from final.json; rerun_count (restored onto
                # js.rerun_count above) is projected into ext at report time by
                # JobState.published_result, so there is nothing to stamp here.
                js.result = self._load_job_result_from_s3(name)
            check_id = rec.get("check_id")
            if check_id and self.can_post_checks:
                check_name = f"{self.workflow.name} / {name}"
                js.check = JobCheckRun(
                    self._gh_token, self._repo, check_id, check_name
                )

    def apply_rerun(self, job_names):
        """Reset the named jobs (and their FAILED/CANCELLED downstream) to
        PENDING so the loop re-drives them. Returns ``(reset_ok, failed)``:
        the set actually reset, and the subset we *tried* to reset but could
        not (``_reset_job`` returned False, e.g. a stale ``final.json`` could
        not be cleared). ``failed`` lets ``sweep_rerun`` retain the request so
        it is retried instead of silently consumed. Jobs that are legitimately
        skipped (already mid-run, or over the re-run cap) are in neither set —
        consuming their request is correct.

        Only failed/cancelled dependents are reset — a re-run is for a failed
        job, whose downstream were cascade-cancelled/failed; dependents that
        succeeded (or passed via a non-blocking upstream failure) are left as-is.
        """
        to_reset = set()
        frontier = []
        for name in job_names:
            if name not in self.jobs or name in to_reset:
                continue
            js = self.jobs[name]
            # Only reset a job that has finished. If it is already PENDING/
            # QUEUED/RUNNING it is mid-(re-)run from an earlier request, so
            # resetting again would double-count rerun_count and re-dispatch —
            # a runaway if a rerun-request key lingers (e.g. delete failed).
            if js.status not in _TERMINAL:
                continue
            # Hard cap: never re-run one job more than MAX_RERUNS_PER_JOB times in
            # a run. A last-resort bound so a stuck rerun-request can't loop
            # forever regardless of the consume/guard logic above.
            if js.rerun_count >= MAX_RERUNS_PER_JOB:
                print(
                    f"[RERUN] skip {name!r}: reached max re-runs "
                    f"({js.rerun_count}/{MAX_RERUNS_PER_JOB})"
                )
                continue
            to_reset.add(name)
            frontier.append(name)
        while frontier:
            cur = frontier.pop()
            for dep in self._dependents.get(cur, ()):
                if dep in to_reset:
                    continue
                d = self.jobs[dep]
                # Re-run failed/cancelled downstream, and also any terminal
                # always_run downstream (e.g. Finish Workflow): those succeed
                # even when a test fails, so unless they re-run their aggregate
                # status — merge-readiness, CIDB writeback, post-hooks — stays
                # stale after a successful re-run of the failed job.
                if d.status in (JobStatus.FAILURE, JobStatus.CANCELLED) or (
                    d.job.always_run and d.status in _TERMINAL
                ):
                    to_reset.add(dep)
                    frontier.append(dep)
        # A member is re-run only once its whole job chain is idle: defer the reset
        # while any member is still non-terminal (return it as `failed` so sweep_rerun
        # retries). Avoids a second driver racing the one still walking the chain.
        deferred = set()
        for head in {self.workflow.job_chain_head_name(n) for n in to_reset}:
            chain = self.workflow.get_job_chain(head)
            if len(chain) <= 1:
                continue  # not a job chain
            if any(
                m in self.jobs and self.jobs[m].status not in _TERMINAL for m in chain
            ):
                deferred |= {m for m in chain if m in to_reset}
        if deferred:
            print(f"[RERUN] deferring {sorted(deferred)}: job chain still running")
            to_reset -= deferred
        # One timestamp for the whole re-run batch so all jobs reset together
        # agree on the test-selection cutoff (mirrors GitHub Actions, where every
        # job in a re-run shares the attempt's run_started_at).
        attempt_started_at = time.time()
        reset_ok = {
            name for name in to_reset if self._reset_job(name, attempt_started_at)
        }
        # Elect one entry per job chain (earliest reset member); kick() dispatches it,
        # the rest are driven by it. _reset_job defaulted the flag to False.
        for head in {self.workflow.job_chain_head_name(n) for n in reset_ok}:
            chain = self.workflow.get_job_chain(head)
            if len(chain) <= 1:
                continue  # not a job chain
            entry = next((m for m in chain if m in reset_ok), None)
            if entry is not None:
                self.jobs[entry].rerun_is_entry = True
        # Whatever we meant to reset but couldn't — _reset_job returned False (stale
        # final.json), or we deferred it behind a live job chain driver — must be
        # retried, not consumed.
        failed = (to_reset - reset_ok) | deferred
        return reset_ok, failed

    def _reset_job(self, name, attempt_started_at):
        """Reset a finished job to PENDING for re-run. Returns True on success.

        Returns False (and leaves the job untouched) if the stale ``final.json``
        could not be removed — redispatching then would let ``sweep_completions``
        immediately finish the new attempt from the *previous* run's completion
        without it ever running. A missing key counts as removed (S3 delete is
        idempotent), so this only fails on a real permission/transient error.
        """
        js = self.jobs[name]
        if self._s3 is not None:
            if not self._delete_run_key(self._final_state_s3_key(name)):
                print(
                    f"  [warn] not resetting {name!r}: stale final.json could not "
                    f"be cleared (would prematurely finish the re-run)"
                )
                return False
            # heartbeat: best-effort — a stale heartbeat only risks a spurious
            # unresponsive flag, not a wrong result.
            try:
                self._s3.delete_object(
                    Bucket=self._cancel_s3_bucket, Key=self._heartbeat_s3_key(name)
                )
            except Exception:
                pass
        js.status = JobStatus.PENDING
        js.rc = None
        js.non_blocking = False
        js.result = None
        js.started_at = None
        js.finished_at = None
        js.last_heartbeat_ts = None
        js.runner_instance_id = None
        js.last_heartbeat_phase = None
        js.attempt = 1
        # Clear the prior run's per-attempt history too: otherwise _note_attempt
        # would reuse attempt-1's stale entry (keeping its `lost` outcome) and a
        # clean re-run would falsely warn that its runner was lost / it re-ran.
        js.attempt_history = []
        js.stale_flagged = False
        js.filter_reason = None
        js.rerun_count += 1
        js.run_attempt_started_at = attempt_started_at
        # Default: not the chain entry. apply_rerun elects exactly one entry per
        # job chain among the members it reset (see below); clearing it here means a
        # member demoted out of entry on a later re-run does not keep a stale True.
        js.rerun_is_entry = False
        # Post a NEW check run for the re-run instead of reusing the old one.
        # GitHub does NOT allow un-completing a check: PATCHing a completed check
        # back to queued/in_progress is silently ignored (status stays
        # `completed`), so a reused check can't show the re-run going
        # queued -> in_progress. Dropping js.check makes kick() -> _create_check
        # POST a fresh check with the same name + external_id {run_id, job}; it
        # goes queued -> in_progress -> final, and GitHub surfaces the latest
        # check per name (the previous same-name check collapses). The next
        # snapshot records the new check_id.
        # In minimal mode a job normally posts no check unless it fails, but a
        # re-run of a job that already has a check (i.e. a prior attempt failed
        # and left a red check for this name) MUST drive a fresh full-lifecycle
        # check — otherwise a now-passing re-run posts nothing and the old
        # failure stays the latest check for this name. In verbose mode a
        # finished job always has a check, so this simply preserves today's
        # behavior.
        had_check = js.check is not None
        js.check = None
        # Post the fresh QUEUED check now, not at kick() time. The target job is
        # kicked immediately, but a reset *downstream* job isn't kicked until its
        # deps finish — so without this its stale failed/cancelled check would
        # linger for the whole re-run. Posting here (same path kick() uses) shows
        # every reset job as pending the moment the re-run is applied; each flips
        # to in_progress when it actually runs. No-op without a GH token.
        js._create_check(force=had_check)
        return True

    def _delete_run_key(self, key):
        """Delete an S3 object; True if removed or already absent, False if the
        delete failed for another reason (e.g. missing DeleteObject permission)."""
        try:
            self._s3.delete_object(Bucket=self._cancel_s3_bucket, Key=key)
            return True
        except Exception as e:
            print(f"  [warn] could not delete {key}: {type(e).__name__}: {e}")
            return False

    def sweep_rerun(self):
        """Apply any pending re-run requests dropped under
        ``runs/<run_id>/rerun-request/`` (lambda writes one per webhook while
        the run is live). Aggregates the job set, resets it, deletes the
        requests (consume-once). Returns True if anything was reset.
        """
        if self._s3 is None or self.local_mode:
            return False
        try:
            resp = self._s3.list_objects_v2(
                Bucket=self._cancel_s3_bucket, Prefix=self._rerun_request_prefix
            )
        except Exception:
            # A list failure here is not read as fatal: sweep_rerun runs every
            # loop iteration (so an in-loop blip retries next pass), and even a
            # request stranded by a failure on the final finalize-handshake
            # sweep self-heals — it stays under runs/<run_id>/rerun-request/ and
            # the next re-run click spawns a resume whose own sweep_rerun
            # consumes it (consume-once). Worst case: the user clicks again.
            return False
        contents = resp.get("Contents", []) or []
        if not contents:
            return False
        jobs = set()
        # (key, [jobs]) per request so a request whose jobs couldn't be reset is
        # retained (retried next sweep) rather than consumed with its peers.
        key_jobs = []
        for obj in contents:
            key = obj["Key"]
            try:
                body = self._s3.get_object(Bucket=self._cancel_s3_bucket, Key=key)[
                    "Body"
                ].read()
            except Exception as e:
                # A key we couldn't read must NOT be deleted — leave it for the
                # next sweep, else its jobs are lost without ever being applied.
                print(f"  [warn] could not read rerun-request {key}: {e}")
                continue
            req_jobs = list(json.loads(body).get("jobs") or [])
            key_jobs.append((key, req_jobs))
            jobs.update(req_jobs)
        reset, failed = self.apply_rerun(list(jobs)) if jobs else (set(), set())
        # Consume each request we read, EXCEPT one whose jobs we tried but failed
        # to reset (_reset_job returned False) — retain it so the next sweep
        # retries. A job legitimately skipped (already mid-run / over the re-run
        # cap) is not in `failed`, so its request is still consumed.
        for key, req_jobs in key_jobs:
            retain = [j for j in req_jobs if j in failed]
            if retain:
                print(f"  [rerun] retaining {key}: could not reset {sorted(set(retain))}")
                continue
            try:
                self._s3.delete_object(Bucket=self._cancel_s3_bucket, Key=key)
            except Exception:
                pass
        if reset:
            print(f"[RERUN] reset {sorted(reset)}")
            self.save_snapshot()
        return bool(reset)

    # ---------------------------------------------------------- liveness

    def _heartbeat_s3_key(self, job_name):
        # Untrusted data plane (job-runner-written); see _job_data_s3_prefix.
        return f"{self._job_data_s3_prefix}/{_normalize_job_name_for_s3(job_name)}/heartbeat.json"

    def _final_state_s3_key(self, job_name):
        # Untrusted data plane (job-runner-written); see _job_data_s3_prefix.
        return (
            f"{self._job_data_s3_prefix}/{_normalize_job_name_for_s3(job_name)}/final.json"
        )

    def sweep_cancel(self):
        """Detect lambda-driven cancel signals on S3.

        Two channels:
          - ``runs/<run_id>/cancel-request`` (manual UI cancel button) —
            lambda writes this on a check_run.requested_action=cancel
            event addressed to a specific run.
          - ``pr/<pr>/cancel-before-<scope>`` carrying ``{ts, head_sha}``
            (new push) — lambda writes this on synchronize. Every still-running
            orchestrator for the same PR and orchestrator scope with
            ``event_ts < ts`` and a different head SHA self-cancels; the
            freshly enqueued run for that same SHA stays alive.

        Both paths set ``state.cancelled = True``; the main loop handles
        that flag exactly once via ``cancel_unfinished_jobs``, so seeing
        the flag again on subsequent sweeps is a no-op.
        """
        if self._s3 is None or self.local_mode or self.cancelled:
            return
        try:
            self._s3.head_object(
                Bucket=self._cancel_s3_bucket, Key=self._cancel_request_s3_key
            )
            print(f"[CANCEL] run {self._run_id} (manual)")
            self.cancelled = True
            return
        except Exception:
            pass  # not present, or transient S3 error — try again next sweep

        if not self._pr_cancel_before_s3_key:
            return
        try:
            obj = self._s3.get_object(
                Bucket=self._cancel_s3_bucket, Key=self._pr_cancel_before_s3_key
            )
            payload = json.loads(obj["Body"].read())
            cancel_before = float(payload.get("ts", 0))
            cancel_sha = str(payload.get("head_sha") or "").strip()
        except Exception:
            return
        current_sha = str(self._event.get("head_sha") or "").strip()
        if cancel_before > self._event_ts > 0 and (
            not cancel_sha or cancel_sha != current_sha
        ):
            print(
                f"[CANCEL] run {self._run_id} (newer event {cancel_before:.0f} > "
                f"event_ts {self._event_ts:.0f})"
            )
            self.cancelled = True

    def sweep_completions(self):
        """Advance in-flight jobs whose ``final.json`` has landed in S3.

        Replaces the SQS ``job_completion`` path: the runner writes
        ``job-data/<run_id>/<job>/final.json`` with ``{rc, environment, ...}``
        on exit; we read it here and call ``js.finish``. ``finish`` is a
        no-op for non-in-flight jobs, so seeing the same file twice (e.g.
        across orchestrator restart) is harmless. No-op in local mode and
        when no job is in flight.
        """
        if self._s3 is None or self.local_mode:
            return
        running = [
            js
            for js in self.jobs.values()
            if js.status in (JobStatus.QUEUED, JobStatus.RUNNING)
        ]
        if not running:
            return
        for js in running:
            key = self._final_state_s3_key(js.name)
            try:
                obj = self._s3.get_object(Bucket=self._cancel_s3_bucket, Key=key)
                payload = json.loads(obj["Body"].read())
            except Exception:
                # Not present yet, or transient S3 error — try again next sweep.
                continue
            rc = int(payload.get("rc", 1))
            env = payload.get("environment")
            if isinstance(env, dict):
                self._environment = env
                wc = env.get("WORKFLOW_CONFIG")
                if isinstance(wc, dict):
                    self.apply_workflow_config(wc)
            details_url = payload.get("details_url")
            if not isinstance(details_url, str):
                details_url = None
            instance_id = payload.get("instance_id")
            if isinstance(instance_id, str) and instance_id.strip():
                js.runner_instance_id = instance_id.strip()
            # The runner ships the raw job Result in the payload (or, on an
            # infra failure before the job ran, an infra-error payload we
            # synthesize an ERROR Result from). Stash it on the JobState for AI
            # observation, then render it into the check-run output here (the
            # orchestrator owns the check lifecycle).
            output = None
            non_blocking = False
            result_dict = _result_dict_from_completion(
                payload, js.name, started_at=js.started_at
            )
            if isinstance(result_dict, dict):
                # wait() runs sweep_completions() before sweep_liveness(), so if a
                # fresh attempt both started and finished between polls its
                # final.json lands here before any liveness sweep saw its
                # heartbeat — the RETRY branch never marked the prior attempt
                # lost, and once this job is terminal the liveness sweep skips it.
                # Close the race here: the instance that produced this result is
                # the survivor, so any earlier attempt on a *different* instance
                # still flagged running/unresponsive is a runner this completion
                # superseded. (Guard on a known completing instance to avoid
                # mislabeling when the payload carried none.)
                completing = js.runner_instance_id
                if completing:
                    for e in js.attempt_history:
                        if (
                            e["outcome"] in ("running", "unresponsive")
                            and e.get("instance_id")
                            and e["instance_id"] != completing
                        ):
                            e["outcome"] = "lost (runner replaced)"
                # If the job burned through earlier runners before this attempt
                # completed, surface each lost runner as a warning on the job
                # Result so the report records *which* instances died, not just
                # the one that finally finished. Same lines the RUNNING row
                # already carried mid-flight; this persists them on the terminal
                # row (and lets publish_report bubble them to the top summary).
                lost_lines = js._attempt_lines(lost_only=True)
                if lost_lines:
                    ext = result_dict.setdefault("ext", {})
                    warnings = ext.setdefault("warnings", [])
                    for line in lost_lines:
                        warnings.append(
                            {"message": line, "from": result_dict.get("name", js.name)}
                        )
                # Stash the runner's raw Result. The orchestrator-authoritative
                # rerun_count is projected into ext at report time by
                # JobState.published_result (single point, survives resume) — not
                # stamped here.
                js.result = result_dict
                try:
                    from copy import deepcopy

                    from ..result import Result

                    # from_dict mutates its argument, so reconstruct from a
                    # copy to keep js.result a plain, serializable dict.
                    result = Result.from_dict(deepcopy(result_dict))
                    # rc alone is not "block the DAG": a job may exit non-zero
                    # yet ask not to block dependents (advisory jobs such as
                    # bugfix validation / coverage). Honor the Result flag.
                    non_blocking = result.do_not_block_pipeline_on_failure()
                    output = _build_check_output(
                        result,
                        rc,
                        instance_id=js.runner_instance_id or "",
                        report_url=details_url or "",
                        pool=js.effective_pool(),
                        rerun_count=js.rerun_count,
                    )
                except Exception as e:
                    print(
                        f"  [warn] could not render Result for {js.name!r}: "
                        f"{type(e).__name__}: {e}"
                    )
            js.finish(
                success=(rc == 0),
                output=output,
                details_url=details_url,
                non_blocking=non_blocking,
            )

    def sweep_liveness(self, now=None):
        """Mark in-flight jobs whose runner stopped responding as FAILURE.

        Reads each in-flight job's ``heartbeat.json`` from S3 and applies
        the two liveness rules (pickup grace + dead threshold). Called from
        ``wait()`` once per loop iteration. No-op in local mode (no S3
        client) and when nothing is in flight.
        """
        if self._s3 is None or self.local_mode:
            return
        running = [
            js
            for js in self.jobs.values()
            if js.status in (JobStatus.QUEUED, JobStatus.RUNNING)
        ]
        if not running:
            return
        now = now if now is not None else time.time()
        for js in running:
            runs_on = ", ".join(js.job.runs_on) if js.job.runs_on else "default"
            runner_pool = runs_on
            key = self._heartbeat_s3_key(js.name)
            heartbeat_missing = False
            try:
                obj = self._s3.get_object(Bucket=self._cancel_s3_bucket, Key=key)
                body = obj["Body"].read()
                hb = json.loads(body)
                ts = float(hb.get("ts", 0))
                if ts > 0:
                    js.last_heartbeat_ts = ts
                    was_stale = js.stale_flagged
                    js.stale_flagged = False
                    phase = str(hb.get("phase") or "").strip()
                    if phase:
                        js.last_heartbeat_phase = phase
                    instance_id = str(hb.get("instance_id") or "").strip()
                    if instance_id:
                        js.runner_instance_id = instance_id
                    attempt = int(hb.get("attempt") or js.attempt)
                    js._note_attempt(attempt, instance_id, runner_pool, phase)
                    runner_note = f" on runner `{instance_id}`" if instance_id else ""
                    if js.status == JobStatus.QUEUED:
                        js.attempt = attempt
                        js.status = JobStatus.RUNNING
                        summary = "RUNNING: runner picked up the job."
                        if instance_id:
                            summary = (
                                f"RUNNING on runner `{instance_id}` in pool "
                                f"`{runner_pool}`."
                            )
                        if phase:
                            summary += f" Phase: `{phase}`."
                        if attempt > 1:
                            summary += f" Attempt {attempt}."
                        output = {"title": "RUNNING", "summary": summary}
                        js._update_check(lambda c, o=output: c.set_in_progress(output=o))
                        duration = now - (js.started_at or now)
                        print(f"[PICK ] {js.name:70s} ({duration:.1f}s)")
                    elif attempt > js.attempt:
                        # A redelivered job_task re-ran on a fresh runner after
                        # the previous one was lost. Surface it rather than let
                        # the check silently ride through the recovery.
                        for e in js.attempt_history:
                            # Convert both running and already-stalled
                            # (unresponsive) prior attempts: the replacement
                            # arriving is proof the earlier runner is gone, and
                            # sweep_completions only persists lost/never outcomes
                            # — so leaving one "unresponsive" would drop its
                            # warning on the common succeed-after-retry path.
                            if e["attempt"] < attempt and e["outcome"] in (
                                "running",
                                "unresponsive",
                            ):
                                e["outcome"] = "lost (runner replaced)"
                        js.attempt = attempt
                        summary = (
                            f"RUNNING: re-running{runner_note} after the previous "
                            f"runner was lost (attempt {attempt})."
                        )
                        output = {"title": "RUNNING", "summary": summary}
                        js._update_check(lambda c, o=output: c.set_in_progress(output=o))
                        duration = now - (js.started_at or now)
                        print(
                            f"[RETRY] {js.name:70s} ({duration:.1f}s) previous runner "
                            f"lost; re-running{runner_note} (attempt {attempt})"
                        )
                    elif was_stale:
                        # Same runner resumed after being flagged unresponsive -
                        # clear the pending-retry note on the check.
                        summary = f"RUNNING{runner_note}: heartbeat resumed."
                        if phase:
                            summary += f" Phase: `{phase}`."
                        output = {"title": "RUNNING", "summary": summary}
                        js._update_check(lambda c, o=output: c.set_in_progress(output=o))
                        duration = now - (js.started_at or now)
                        print(f"[ALIVE] {js.name:70s} ({duration:.1f}s) heartbeat resumed")
            except Exception as e:
                if _is_missing_s3_key_error(e):
                    # Heartbeat file may not exist yet. If pickup grace
                    # expires without ever seeing one, declare the job dead.
                    heartbeat_missing = True
                else:
                    print(
                        f"  [warn] could not read heartbeat for {js.name!r}: "
                        f"{type(e).__name__}: {e}"
                    )
                    continue

            kicked = js.started_at or now
            age_since_kick = now - kicked
            if js.status == JobStatus.QUEUED:
                if heartbeat_missing and age_since_kick > RUNNER_PICKUP_TIMEOUT_S:
                    if not js.attempt_history:
                        js.attempt_history.append(
                            {
                                "attempt": js.attempt,
                                "instance_id": "",
                                "pool": runs_on,
                                "last_phase": "",
                                "outcome": "never started (no heartbeat)",
                            }
                        )
                    js.fail_dead(
                        f"runner pool `{runs_on}` never started job (no heartbeat in "
                        f"{int(age_since_kick)}s, timeout={RUNNER_PICKUP_TIMEOUT_S}s)"
                    )
            elif js.status == JobStatus.RUNNING:
                age_since_hb = now - js.last_heartbeat_ts
                if age_since_hb > HEARTBEAT_TIMEOUT_S:
                    runner = js.runner_instance_id
                    phase = js.last_heartbeat_phase
                    for e in js.attempt_history:
                        if e["attempt"] == js.attempt and e["outcome"] in (
                            "running",
                            "unresponsive",
                        ):
                            e["outcome"] = "lost (no heartbeat)"
                    if runner:
                        reason = f"runner `{runner}` in pool `{runs_on}` stopped heartbeating"
                        if phase:
                            reason += f" during phase `{phase}`"
                        reason += (
                            f" (no heartbeat in {int(age_since_hb)}s, "
                            f"timeout={HEARTBEAT_TIMEOUT_S}s)"
                        )
                    else:
                        reason = (
                            f"runner pool `{runs_on}` died "
                            f"(no heartbeat in {int(age_since_hb)}s, "
                            f"timeout={HEARTBEAT_TIMEOUT_S}s)"
                        )
                    js.fail_dead(reason)
                elif age_since_hb > HEARTBEAT_STALL_S and not js.stale_flagged:
                    js.stale_flagged = True
                    for e in js.attempt_history:
                        if e["attempt"] == js.attempt and e["outcome"] == "running":
                            e["outcome"] = "unresponsive"
                    runner = js.runner_instance_id
                    where = f"runner `{runner}`" if runner else f"pool `{runs_on}`"
                    summary = (
                        f"RUNNING: {where} unresponsive for {int(age_since_hb)}s; "
                        f"awaiting automatic retry (fails at {HEARTBEAT_TIMEOUT_S}s)."
                    )
                    output = {
                        "title": "RUNNING (runner unresponsive)",
                        "summary": summary,
                    }
                    js._update_check(lambda c, o=output: c.set_in_progress(output=o))
                    print(
                        f"[STALE] {js.name:70s} ({int(age_since_hb)}s) {where} "
                        f"unresponsive; awaiting retry"
                    )

    # ---------------------------------------------------------- dispatch

    def _dispatch(self, job_state, queue_name):
        """Send a ``job_task`` message to ``queue_name`` for ``job_state``.

        Returns ``(ok, error)``: ``(True, "")`` on success, ``(False, reason)``
        on any failure (missing boto3, queue doesn't exist, SQS error). On
        failure ``kick()`` fails the job with ``reason`` surfaced on the check —
        nothing else will ever drive it forward.
        """
        # Repo-snapshot mode: the controller establishes the run's single commit
        # (the ephemeral PR merge or the plain head) and publishes its snapshot
        # before praktika is reinstalled; the orchestrator pins it once via
        # seed_repo_snapshot before the first dispatch (see _orchestrate_single).
        # Read from immutable state here — NOT from the mutable self._environment —
        # so a later untrusted job cannot redirect dependent jobs. Non-empty for
        # EVERY job including the Config Workflow, so all of them (Config included)
        # restore this exact tree; the Config job then only verifies it. Empty only
        # when repo snapshots are disabled, where jobs clone the head as before.
        snapshot_sha = self._snapshot_sha
        repo_snapshot_key = self._repo_snapshot_key

        # A rerun's Lambda event carries neither of these, but seed_from_snapshot
        # restored the original run's environment — fall back to it so rerun jobs see
        # the same authors/history as the original run instead of empty. Fresh runs
        # carry them on the event, which wins.
        restored_env = self._environment if isinstance(self._environment, dict) else {}
        commit_authors = self._event.get("commit_authors") or restored_env.get(
            "COMMIT_AUTHORS", []
        )
        base_git_history = self._event.get("base_git_history") or restored_env.get(
            "BASE_GIT_HISTORY", []
        )

        task = {
            "type": "job_task",
            "event_type": self._event.get("type", ""),
            "repo": self._event.get("repo", ""),
            "head_repo": self._event.get("head_repo", ""),
            "pr_number": self._event.get("pr_number"),
            "head_sha": self._event.get("head_sha", ""),
            # Push branch head before this push, so the job computing changed
            # files can diff `before..head_sha` (a push may add several commits).
            "before": self._event.get("before", ""),
            "snapshot_sha": snapshot_sha,
            "repo_snapshot_key": repo_snapshot_key,
            # Frozen out-of-repo CI config, read once by the controller and pinned
            # into run state; every job reads it from here, not from SSM.
            "ci_config": self._ci_config,
            # When set, the controller uploads its full per-job log next to
            # final.json and the job result links to it (Settings.PRAKTIKA_DEBUG or
            # the workflow's praktika_debug). Distinct from the runner's "debug"
            # flag, which appends --debug to the job command.
            "praktika_debug": bool(
                Settings.PRAKTIKA_DEBUG
                or getattr(self.workflow, "praktika_debug", False)
            ),
            "head_ref": self._event.get("head_ref", ""),
            "base_ref": self._event.get("base_ref", ""),
            # PR branch-head commit subject + author(s), captured by the controller
            # before the ephemeral merge. Carried so a job restoring the history-free
            # merge snapshot still reports the branch head, not the merge commit.
            "commit_message": self._event.get("commit_message", ""),
            "commit_authors": commit_authors,
            # Base-branch commit SHAs from the PR merge-base back (newest first),
            # computed by the controller from its real history so jobs restoring the
            # history-free snapshot can still read them via Info.base_git_history.
            "base_git_history": base_git_history,
            "sender": self._event.get("sender", ""),
            "title": self._event.get("title", ""),
            "labels": self._event.get("labels", []),
            "draft": bool(self._event.get("draft", False)),
            "workflow_name": self.workflow.name,
            "job_name": job_state.name,
            "always_run": bool(job_state.job.always_run),
            "runs_on": list(job_state.job.runs_on) if job_state.job.runs_on else [],
            "cancel_s3_bucket": self._cancel_s3_bucket,
            "cancel_s3_key": self._cancel_s3_key,
            # Lets the runner skip a task whose run has already finalized (an
            # orchestrator that has finished won't consume the result) — a guard
            # against stale/redundant dispatches running pointless work.
            "state_s3_key": self._state_s3_key,
            "heartbeat_s3_bucket": self._cancel_s3_bucket,
            "heartbeat_s3_key": self._heartbeat_s3_key(job_state.name),
            "heartbeat_interval_s": HEARTBEAT_INTERVAL_S,
            "final_state_s3_bucket": self._cancel_s3_bucket,
            "final_state_s3_key": self._final_state_s3_key(job_state.name),
            # Tier-nested untrusted data-plane base (PRs/|REFs//job-data/<run_id>);
            # job_runner._member_task builds per-member keys from it so a chain's
            # members land under the same trust tier the orchestrator reads.
            "job_data_s3_prefix": self._job_data_s3_prefix,
            "check_run_id": job_state.check.id if job_state.check else None,
            "rerun_count": job_state.rerun_count,
            "run_attempt_started_at": job_state.run_attempt_started_at,
            # The orchestrator run_id (S3 run prefix). Lets the Config job's
            # report-summary create-once guard tell a duplicate Config attempt
            # *within this run* (reuse the summary) from a fresh run reusing the
            # same PR/sha report key (must refresh the stale summary).
            "run_id": self._run_id,
            # workflow_dispatch inputs carried from the trigger event so native
            # jobs can read them via Info.get_workflow_input_value (GH_IGNITION
            # dispatch). Empty for events without inputs.
            "inputs": self._event.get("inputs") or {},
            "environment": self._environment,
        }

        if self.local_mode:
            return self._dispatch_local(job_state, task), ""

        try:
            if self._sqs is None:
                import boto3

                region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
                self._sqs = boto3.client("sqs", region_name=region)

            url = self._queue_urls.get(queue_name)
            if url is None:
                url = self._sqs.get_queue_url(QueueName=queue_name)["QueueUrl"]
                self._queue_urls[queue_name] = url

            self._sqs.send_message(QueueUrl=url, MessageBody=json.dumps(task))
            return True, ""
        except Exception as e:
            reason = f"{type(e).__name__}: {e}"
            print(
                f"  [warn] dispatch of {job_state.name!r} to {queue_name!r} failed: "
                f"{reason}"
            )
            return False, reason

    def _dispatch_local(self, job_state, task):
        """Run the job synchronously as a subprocess.

        After the child exits, snapshot ``environment.json`` and store it as
        ``self._environment`` so downstream jobs in the same local run inherit
        whatever the upstream job wrote (most importantly ``WORKFLOW_CONFIG``
        from Config Workflow). In SQS mode this hand-off goes through the
        ``job_completion`` message that ``wait()`` consumes; locally there is
        no message round-trip, so we read the file directly — same result.
        """
        import subprocess
        from ..settings import Settings

        task_file = os.path.join(
            Settings.TEMP_DIR, f"task_{job_state.name.replace(' ', '_')}.json"
        )
        os.makedirs(Settings.TEMP_DIR, exist_ok=True)
        with open(task_file, "w") as f:
            json.dump(task, f, indent=2)

        env = {**os.environ, "PRAKTIKA_LOCAL_RUN": "1"}
        result = subprocess.run(["praktika", "orchestrate", "job", task_file], env=env)

        env_path = os.path.join(Settings.TEMP_DIR, "environment.json")
        if os.path.isfile(env_path):
            try:
                with open(env_path, "r", encoding="utf-8") as f:
                    env_snapshot = json.load(f)
                self._environment = env_snapshot
                wc = env_snapshot.get("WORKFLOW_CONFIG")
                if isinstance(wc, dict):
                    self.apply_workflow_config(wc)
            except Exception as e:
                print(f"  [warn] could not read env snapshot from {env_path}: {e}")

        job_state.finish(success=(result.returncode == 0))
        return True

    # ------------------------------------------------------------ lifecycle

    def not_finished(self):
        """True while any job is still pending / ready / running."""
        return any(j.status not in _TERMINAL for j in self.jobs.values())

    def get_ready(self):
        """Promote PENDING jobs whose deps are resolved -> READY and return them.

        Normal jobs:
          - any dep in blocking FAILURE or CANCELLED ⇒ cascade this job to
            CANCELLED (upstream failed / upstream cancelled, this can't proceed);
          - every dep in SUCCESS, SKIPPED, or non-blocking FAILURE ⇒ promote to
            READY. SKIPPED outputs still exist in S3 from a prior run, and a
            non-blocking FAILURE (do_not_block_pipeline_on_failure) is advisory —
            both are SUCCESS-equivalent for dep resolution.

        ``always_run`` jobs (Finish Workflow is the only one
        today) promote to READY once every dep reaches *any* terminal
        state, regardless of success/failure/skip/cancel. That's how the
        post-run jobs (CIDB writeback, merge-ready check, Slack notify)
        fire even when the DAG failed.

        The one exception is a *cancelled* run: there is nothing to finalize
        on a runner. The orchestrator already owns the report summary and
        completes the top-level check as ``cancelled`` (see
        REPORT_OWNERSHIP.md), and running post_hooks / CIDB / merge-ready for
        a cancelled run is unwanted. On a cancelled run ``cancel_unfinished_jobs``
        has already CANCELLED every unfinished job including Finish Workflow, so
        it never reaches here PENDING; the SKIP below is a defensive fallback
        for the narrow window before that sweep runs.
        """
        ready = []
        for name, js in self.jobs.items():
            if js.status != JobStatus.PENDING:
                continue
            deps = [self.jobs[d] for d in self._deps.get(name, ())]
            if js.job.always_run:
                if all(d.status in _TERMINAL for d in deps):
                    if self.cancelled:
                        js.skip(reason="run cancelled")
                    else:
                        js.status = JobStatus.READY
                        ready.append(js)
                continue
            # A dep that FAILED but is non_blocking (do_not_block_pipeline_on_failure)
            # counts as success-equivalent for dependency resolution: its failure is
            # advisory, so it must neither cancel dependents nor hold them back. A job
            # chain predecessor is an ordinary (cascading) dep: a member's blocking
            # failure cancels the rest of its chain (fail-stop pipeline).
            if any(
                d.status == JobStatus.FAILURE and not getattr(d, "non_blocking", False)
                for d in deps
            ):
                js.cancel(reason="upstream failed")
                continue
            if any(d.status == JobStatus.CANCELLED for d in deps):
                js.cancel(reason="upstream cancelled")
                continue
            if all(
                d.status in (JobStatus.SUCCESS, JobStatus.SKIPPED)
                or (d.status == JobStatus.FAILURE and getattr(d, "non_blocking", False))
                for d in deps
            ):
                js.status = JobStatus.READY
                ready.append(js)
        return ready

    def cancel_unfinished_jobs(self):
        """When a cancel signal arrives mid-run, mark every unfinished job —
        PENDING, QUEUED, or RUNNING — CANCELLED, **including** ``always_run``
        post-run jobs (Finish Workflow).

        On a cancelled run there is nothing to finalize on a runner: the
        orchestrator owns the report summary and completes the top-level check
        as ``cancelled`` (see REPORT_OWNERSHIP.md), so Finish Workflow / CIDB
        writeback / merge-ready are all unwanted. Cancelling Finish Workflow
        here — rather than relying on ``get_ready`` to SKIP it — keeps teardown
        self-contained: the DAG reaches a terminal state and the drive loop
        exits even while dispatch is held. That matters because an AI
        ``cancel_and_patch`` / ``cancel_run`` decision sets ``state.cancelled``
        but leaves ``hold_dispatch`` set (see ai/__init__.py), which gates
        ``get_ready`` off entirely — so if finalizing Finish Workflow depended
        on ``get_ready``, the run would spin forever with Finish Workflow stuck
        PENDING (orphaned orchestrator holding its SQS message in-flight).

        In-flight jobs that are cancelled here had their task already
        dispatched to a runner. The cancel flag written to S3 signals those
        runners to tear down; the eventual final state (if it still arrives)
        will be ignored because finish() only accepts in-flight states. The flag
        is only written when a *real* runner job (not ``always_run``) was live —
        Finish Workflow runs in-process on the orchestrator, never on a runner.
        """
        has_running = any(
            js.status in (JobStatus.QUEUED, JobStatus.RUNNING) and not js.job.always_run
            for js in self.jobs.values()
        )
        for js in self.jobs.values():
            if js.status in (JobStatus.PENDING, JobStatus.QUEUED, JobStatus.RUNNING):
                js.cancel(reason="run cancelled")
        if has_running and self._s3 is not None:
            try:
                self._s3.put_object(
                    Bucket=self._cancel_s3_bucket,
                    Key=self._cancel_s3_key,
                    Body=b"cancelled",
                )
                print(
                    f"  [cancel] wrote s3://{self._cancel_s3_bucket}/{self._cancel_s3_key}"
                )
            except Exception as e:
                print(f"  [warn] could not write cancel flag: {type(e).__name__}: {e}")

    def wait(self):
        """Block briefly, then sweep S3 for heartbeats / final state / cancel.

        Local mode dispatched the job synchronously inside ``kick`` and the
        job is already in a terminal state by the time we get here; nothing
        to wait on. In CI mode there is no SQS queue any more (phase 2b
        retired the per-run completions queue): wait() simply sleeps for
        ``WAIT_POLL_INTERVAL_S`` and then sweeps the three S3 channels.
        Liveness, completion, and cancel all live under
        ``runs/<run_id>/`` (cancel-by-event-ts also reads
        ``pr/<pr>/cancel-before-<scope>``).
        """
        if self._s3 is None or self.local_mode:
            return

        # Only block if there are still dispatched jobs in-flight.
        if not any(
            js.status in (JobStatus.QUEUED, JobStatus.RUNNING)
            for js in self.jobs.values()
        ):
            return

        time.sleep(WAIT_POLL_INTERVAL_S)
        self.sweep_cancel()
        self.sweep_completions()
        self.sweep_liveness()

    def cleanup(self):
        """End-of-run hook.

        Phase 2b retired the per-run SQS queue, so this is now a no-op.
        Per-run S3 objects — control under ``runs/<run_id>/`` (cancel flags,
        state) and per-job output under ``job-data/<run_id>/`` (heartbeats,
        final states) — are intentionally left in place: they are useful for
        debugging and small enough to be cleaned up by the bucket's lifecycle
        policy rather than by the orchestrator at end of run.
        """
        return

    # ------------------------------------------------------------ reporting

    def print_plan(self):
        """Print the static execution plan (levels + dependencies)."""
        total_jobs = sum(len(lv) for lv in self._levels)
        print(f"\n{'=' * 80}")
        print(f"Execution plan for workflow [{self.workflow.name}]")
        print(f"Total jobs: {total_jobs}, Execution levels: {len(self._levels)}")
        print(f"{'=' * 80}")
        for i, level in enumerate(self._levels):
            print(f"\n--- Level {i} ({len(level)} jobs, parallel) ---")
            for name in level:
                job = self.jobs[name].job
                deps = self._deps.get(name, set())
                runs_on = ", ".join(job.runs_on) if job.runs_on else "default"
                dep_str = f" <- [{', '.join(sorted(deps))}]" if deps else ""
                provides_str = (
                    f" -> [{', '.join(job.provides)}]" if job.provides else ""
                )
                print(f"  {name}")
                print(f"    runner: {runs_on}{dep_str}{provides_str}")
        print(f"\n{'=' * 80}\n")

    def print_summary(self):
        """Print a per-status count of jobs at end of run."""
        counts = defaultdict(int)
        for js in self.jobs.values():
            counts[js.status] += 1
        total = sum(counts.values())
        print(f"\n{'=' * 80}")
        print(f"Workflow [{self.workflow.name}] finished — {total} jobs total")
        for status in JobStatus:
            if counts[status]:
                print(f"  {status.value:10s} {counts[status]}")
        print(f"{'=' * 80}\n")

    def any_failed(self):
        """True if any job ended in a non-success terminal state that
        indicates something actually went wrong.

        FAILURE: the job ran and exited non-zero.
        CANCELLED: the run was cancelled, or an upstream failed and this
        job couldn't run.

        SKIPPED does *not* count here — a skipped job was a deliberate
        decision by Config Workflow ("not affected by this diff" / "cache
        hit"), its outputs are already in S3, the run is healthy.
        """
        return any(
            js.status in (JobStatus.FAILURE, JobStatus.CANCELLED)
            for js in self.jobs.values()
        )

    # ------------------------------------------------------------ markdown

    def md_status_summary(self):
        """One-line summary for the top-level check's `output.summary`/`title`.

        While the run is in flight jobs roll up into three buckets: running
        (dispatched to a runner or executing), pending (still waiting on deps
        or a free runner), and finished (any terminal outcome), e.g.
        "1 running, 3 pending, 2 finished". Once every job is terminal the
        running/pending counts are always 0, so the finished bucket is instead
        broken down by outcome — failed (failure/cancelled/error), success and
        skipped, e.g. "2 failed, 11 success, 1 skipped". Retried /
        runner-unresponsive jobs are appended as notes."""
        running = pending = 0
        failed = success = skipped = 0
        for js in self.jobs.values():
            if js.status in _TERMINAL:
                if js.status == JobStatus.SUCCESS:
                    success += 1
                elif js.status == JobStatus.SKIPPED:
                    skipped += 1
                else:  # FAILURE / CANCELLED (and any error) count as failed
                    failed += 1
            elif js.status in (JobStatus.RUNNING, JobStatus.QUEUED):
                running += 1
            else:  # PENDING, READY — not yet dispatched
                pending += 1
        if not self.jobs:
            summary = "no jobs"
        elif running == 0 and pending == 0:
            # Terminal: running/pending are always 0, so breaking the finished
            # bucket down by outcome is the only informative view.
            bits = []
            if failed:
                bits.append(f"{failed} failed")
            if success:
                bits.append(f"{success} success")
            if skipped:
                bits.append(f"{skipped} skipped")
            summary = ", ".join(bits) or "no jobs"
        else:
            finished = failed + success + skipped
            summary = f"{running} running, {pending} pending, {finished} finished"
        retried = sum(1 for js in self.jobs.values() if js.attempt > 1)
        unresponsive = sum(1 for js in self.jobs.values() if js.stale_flagged)
        notes = []
        if retried:
            notes.append(f"{retried} retried")
        if unresponsive:
            notes.append(f"{unresponsive} runner-unresponsive")
        if notes:
            summary += " (" + ", ".join(notes) + ")"
        return summary

    def md_status(self):
        """Markdown snapshot of the current run state for the top-level
        workflow check's `output.text`. Designed to be re-rendered every
        time the state changes — the orchestrator PATCHes the check with
        this on every loop iteration, so the PR UI tracks progress live."""
        event = self._event
        sha = (self._head_sha or "")[:12]
        lines = []
        lines.append(
            f"**Event:** `{event.get('type', '')}.{event.get('action', '')}`  "
        )
        if sha:
            lines.append(f"**SHA:** `{sha}`  ")
        pr = event.get("pr_number")
        if pr:
            lines.append(f"**PR:** #{pr}  ")
        lines.append("")
        lines.append(f"**Status:** {self.md_status_summary()}")
        lines.append("")
        lines.append("| Job | Status | Duration | Notes |")
        lines.append("|---|---|---|---|")
        now = time.time()
        for js in sorted(self.jobs.values(), key=_job_status_sort_key):
            if js.started_at:
                end = js.finished_at or now
                dur = f"{int(end - js.started_at)}s"
            else:
                dur = "—"
            note_bits = []
            if js.attempt > 1:
                note_bits.append(f"attempt {js.attempt}")
            if js.stale_flagged:
                note_bits.append("runner unresponsive")
            note = ", ".join(note_bits) or "—"
            lines.append(f"| `{js.name}` | {js.status.value} | {dur} | {note} |")
        return "\n".join(lines)

    def status_signature(self):
        """Stable fingerprint of everything ``md_status`` / ``md_status_summary``
        render EXCEPT the elapsed-duration column, which advances every poll
        (it is computed from ``time.time()``). The top-level check uses this to
        skip a PATCH when nothing material changed — hashing the rendered text
        directly would never match, since the durations tick every 10s.

        Keep in sync with ``md_status``: if a new rendered field can change
        mid-run (status, attempt, stale flag, cancellation), include it here."""
        parts = ["cancelled" if self.cancelled else ""]
        for js in self.jobs.values():
            parts.append(
                f"{js.name}\x1f{js.status.value}\x1f{js.attempt}\x1f{int(js.stale_flagged)}"
            )
        return "\x1e".join(parts)
