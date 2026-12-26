import hashlib
import json
import os
import re
import sys
import time
from collections import defaultdict, deque

from ..mangle import _get_artifact_to_providing_job_map, _get_workflows
from ..settings import Settings
from ..workflow import Workflow


# Map SQS event types to Workflow.Event values
_EVENT_MAP = {
    "pull_request": Workflow.Event.PULL_REQUEST,
    "push": Workflow.Event.PUSH,
    # Fired by a GH_IGNITION workflow's ignition job via the gh-trigger lambda.
    # Both carry the branch in head_ref, but unlike push they do NOT filter on
    # wf.branches (see find_workflows_for_event) — workflow_name pins the workflow.
    "schedule": Workflow.Event.SCHEDULE,
    "dispatch": Workflow.Event.DISPATCH,
}

# Event types whose message carries the target branch in `head_ref`. push filters
# on `wf.branches`; schedule/dispatch only use it for log context (not filtering).
_HEAD_REF_EVENTS = ("push", "schedule", "dispatch")


def _branch_matches(branch, patterns):
    """Check if branch matches any of the patterns (exact or regex)."""
    for pattern in patterns:
        if pattern == branch:
            return True
        if re.fullmatch(pattern, branch):
            return True
    return False


def _current_orchestrator_filter() -> str:
    explicit = (os.environ.get("PRAKTIKA_ORCHESTRATOR_FILTER") or "").strip()
    if explicit:
        return explicit

    queue_name = (os.environ.get("PRAKTIKA_CONTROLLER_QUEUE") or "").strip()
    if queue_name.endswith("-base"):
        return "base"
    return "default"


def find_workflows_for_event(event, workflow_name=None, _load_errors_out=None):
    """Find all workflows matching the trigger event. Returns empty list if no match.

    ``_load_errors_out``: optional list; workflow files that fail to import are
    skipped (so one broken file can't crash the whole scan) and appended here as
    ``(filename, error)`` so the caller can surface them (e.g. a GitHub check)."""
    # Two distinct sources of a name, kept separate on purpose:
    #  - explicit_name: the trusted CLI selector (`orchestrate --name`). It also
    #    bypasses pool (orchestrator_filter) routing, since an operator targeting
    #    a workflow means "run it here".
    #  - event_name: carried by an ignition message (schedule/dispatch). It only
    #    selects which workflow to consider; it must NOT bypass pool routing, or a
    #    message to the default pool could pull a base-pool workflow onto the
    #    wrong capacity/IAM boundary.
    explicit_name = (workflow_name or "").strip()
    event_name = (event.get("workflow_name") or "").strip()
    name_filter = explicit_name or event_name
    event_type = event.get("type", "")
    workflow_event = _EVENT_MAP.get(event_type)
    if not workflow_event:
        print(f"No workflow event mapping for trigger type [{event_type}]")
        return []

    # Ignition messages always name exactly one workflow; without a name a
    # schedule/dispatch would fan out to every such workflow, so require it.
    if event_type in ("schedule", "dispatch") and not name_filter:
        print(f"Ignition event [{event_type}] carries no workflow_name; skipping")
        return []

    if event_type == "pull_request":
        branch = event.get("base_ref", "")
    elif event_type in _HEAD_REF_EVENTS:
        branch = event.get("head_ref", "")
    else:
        branch = ""

    matched = []
    orchestrator_filter = _current_orchestrator_filter()
    for wf in _get_workflows(_load_errors_out=_load_errors_out):
        if name_filter and wf.name != name_filter:
            continue
        if wf.engine == Workflow.Engine.GH_ACTIONS:
            continue
        workflow_filter = (getattr(wf, "orchestrator_filter", "") or "default").strip()
        # Only a trusted explicit --name bypasses pool routing; an event-carried
        # name still has to match the pool the orchestrator instance serves.
        if not explicit_name and workflow_filter != orchestrator_filter:
            print(
                f"Skip workflow [{wf.name}] for orchestrator filter "
                f"[{orchestrator_filter}] (workflow requires [{workflow_filter}])"
            )
            continue
        if wf.event != workflow_event:
            continue
        if event_type == "pull_request" and wf.base_branches:
            if _branch_matches(branch, wf.base_branches):
                matched.append(wf)
        elif event_type == "push" and wf.branches:
            if _branch_matches(branch, wf.branches):
                matched.append(wf)
        elif event_type in ("schedule", "dispatch"):
            # workflow_name (required above) already pins the exact workflow; the
            # ref it runs on is whatever the trigger used. wf.branches is ignored
            # here on purpose: GitHub cron only ever fires on the default branch
            # (so a pin can never exclude a cron run), and a manual "Run workflow"
            # dispatch is meant to work from any branch. A branches pin would only
            # ever block dispatch, never guard cron, so it has no useful effect.
            matched.append(wf)

    if not matched:
        name_hint = f" name [{name_filter}]" if name_filter else ""
        print(
            f"No workflow found for event [{workflow_event}] "
            f"branch [{branch}]{name_hint}"
        )
    return matched


def build_job_dag(workflow):
    """Build the dependency DAG for a workflow's jobs.

    Returns (levels, job_deps) where:
      - levels: list of lists, each inner list is a set of jobs that can run in parallel
      - job_deps: dict mapping job name -> set of job names it depends on
    """
    jobs_by_name = {job.name: job for job in workflow.jobs}
    artifact_provider = _get_artifact_to_providing_job_map(workflow)

    # Build adjacency: job_name -> set of predecessor job names
    job_deps = defaultdict(set)
    for job in workflow.jobs:
        # Hard deps: requires -> find the providing job
        for req in job.requires:
            if req in artifact_provider:
                job_deps[job.name].add(artifact_provider[req])
            elif req in jobs_by_name:
                # requires can also reference job names directly (for report artifacts)
                job_deps[job.name].add(req)
        # Ordering deps
        for dep_name in job.run_after:
            if dep_name in jobs_by_name:
                job_deps[job.name].add(dep_name)
        # Job chain sequential edge: a member runs after its predecessor on the
        # same runner, so the predecessor must complete first. This keeps the
        # topological levels and the cancellation cascade correct (a failed/dead
        # head cancels the rest of its chain). The validator already rejects any
        # cycle this introduces. See docs/job-chains.md.
        attached_to = getattr(job, "attached_to", "")
        if attached_to and attached_to in jobs_by_name:
            job_deps[job.name].add(attached_to)
        # Ensure every job appears in the dict
        job_deps.setdefault(job.name, set())

    # Topological sort by levels (Kahn's algorithm)
    in_degree = {name: len(deps) for name, deps in job_deps.items()}
    # Reverse: who depends on me
    dependents = defaultdict(set)
    for name, deps in job_deps.items():
        for dep in deps:
            dependents[dep].add(name)

    levels = []
    ready = deque(sorted(n for n, d in in_degree.items() if d == 0))
    visited = set()

    while ready:
        level = list(ready)
        levels.append(level)
        ready.clear()
        for name in level:
            visited.add(name)
            for succ in sorted(dependents[name]):
                in_degree[succ] -= 1
                if in_degree[succ] == 0:
                    ready.append(succ)

    # Check for cycles
    if len(visited) != len(jobs_by_name):
        missing = set(jobs_by_name) - visited
        print(f"WARNING: dependency cycle detected, unreachable jobs: {missing}")

    return levels, dict(job_deps)


def print_execution_plan(workflow, levels, job_deps):
    """Print a human-readable execution plan."""
    jobs_by_name = {job.name: job for job in workflow.jobs}
    total_jobs = sum(len(lv) for lv in levels)

    print(f"\n{'='*80}")
    print(f"Execution plan for workflow [{workflow.name}]")
    print(f"Total jobs: {total_jobs}, Execution levels: {len(levels)}")
    print(f"{'='*80}")

    for i, level in enumerate(levels):
        print(f"\n--- Level {i} ({len(level)} jobs, parallel) ---")
        for name in level:
            job = jobs_by_name[name]
            deps = job_deps.get(name, set())
            runs_on = ", ".join(job.runs_on) if job.runs_on else "default"
            dep_str = f" <- [{', '.join(sorted(deps))}]" if deps else ""
            provides_str = f" -> [{', '.join(job.provides)}]" if job.provides else ""
            attached_to = getattr(job, "attached_to", "")
            job_chain_str = f" (job chain: attached to [{attached_to}])" if attached_to else ""
            print(f"  {name}{job_chain_str}")
            print(f"    runner: {runs_on}{dep_str}{provides_str}")

    print(f"\n{'='*80}\n")


# Exit code the orchestrator returns when it could NOT run the workflow at all
# (startup/infra failure: bad AI provider, plan build couldn't reach S3/GH, …).
# Distinct from rc=1 (the DAG ran and jobs legitimately failed) so the
# controller can tell a retryable infra fault apart from a real red build and
# replace the instance + retry only for the former. Kept well clear of the
# small exit codes tools use for ordinary failures.
INFRA_EXIT_CODE = 100


def _current_instance_id():
    return (os.environ.get("INSTANCE_ID") or "").strip()


def _current_attempt():
    """The cross-instance attempt label (e.g. ``2/3``) the controller passes in
    via ``PRAKTIKA_ATTEMPT`` so retries on fresh orchestrators are visible on
    the check. Empty when running outside the controller."""
    return (os.environ.get("PRAKTIKA_ATTEMPT") or "").strip()


def _parse_ci_config_env():
    """The out-of-repo CI config the controller resolved once from SSM and passed
    via ``PRAKTIKA_CI_CONFIG`` (JSON object). Best-effort: unset / non-JSON /
    non-object yields ``{}`` so the config stays optional (see ci-config.md)."""
    raw = (os.environ.get("PRAKTIKA_CI_CONFIG") or "").strip()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _is_retry_attempt(attempt):
    """True only when ``attempt`` ("N/M") is a genuine infra retry (N > 1).

    The first attempt (``1/M``) is the normal case and just clutters the check;
    more importantly a re-run resume is always a fresh orchestrator at ``1/M``,
    so surfacing it there reads as the attempt counter "resetting" next to the
    re-run marker. Show it only when a redelivery actually happened."""
    try:
        return int(attempt.split("/", 1)[0]) > 1
    except (ValueError, IndexError, AttributeError):
        return bool(attempt)


def _check_output(workflow, state, error=None, report_url=None, phase=None, is_rerun=False, throttle=None):
    """Assemble a Check API `output` dict (title, summary, text) from the
    live ``WorkflowState``. Called on every PATCH so the top-level check's
    Markdown body tracks the current per-job table.

    ``phase`` is a coarse lifecycle label (``starting``/``ai_setup``/
    ``planning``/``running``/``finalizing``) surfaced alongside the
    orchestrator instance id so a stuck or failed run shows *where* it got to,
    not just that it is in progress. ``attempt`` (e.g. ``2/3``) makes
    cross-instance infra retries visible. ``is_rerun`` marks the check as
    triggered by a manual re-run (``check_run``/``check_suite.rerequested``)
    rather than a fresh push/PR event."""
    instance_id = _current_instance_id()
    attempt = _current_attempt()
    # Only surface the attempt counter on a genuine infra retry (N > 1); a plain
    # "1/3" is noise and, on a re-run resume (always a fresh 1/3 orchestrator),
    # looks like the counter reset next to the 🔁 re-run marker.
    show_attempt = attempt and _is_retry_attempt(attempt)
    if workflow is None:
        summary = "No workflow matched this event"
        if instance_id:
            summary += f" — orchestrator `{instance_id}`"
        return {
            "title": "No workflow",
            "summary": summary,
            "text": (
                f"**Orchestrator instance:** `{instance_id}`"
                if instance_id
                else ""
            ),
        }
    # `output.title` is the one line GitHub renders inline next to the check in
    # the PR's checks box (the check's `name` is the bold label). Carry the live
    # job-count rollup here so running/pending/finished shows without opening the
    # check; `output.summary` keeps the same text plus the links/markers below.
    if error is not None:
        summary = f"Orchestrator failed: {error}"
        title = "Orchestrator failed"
    elif state is None:
        summary = f"`{workflow.name}` — {phase}" if phase else f"Planning `{workflow.name}`"
        title = phase or "Planning"
    elif state.cancelled:
        summary = f"Cancelled — {state.md_status_summary()}"
        title = f"Cancelled — {state.md_status_summary()}"
    else:
        summary = state.md_status_summary()
        title = summary
    # A capacity throttle is the headline state while a run is held before its
    # first dispatch — lead with it so the PR shows *why* nothing has started.
    # Prefix the title too: it is what renders inline in the checks box, so the
    # throttle reason must lead there, not just in the detail-page summary.
    if throttle:
        summary = f"⏳ {throttle} — {summary}"
        title = f"⏳ {throttle} — {title}"
    if is_rerun:
        summary += " — 🔁 re-run"
    if report_url:
        summary += f" — [CI Report]({report_url})"
    if show_attempt:
        summary += f" — attempt {attempt}"
    if instance_id:
        summary += f" — orchestrator `{instance_id}`"
    header_bits = []
    if is_rerun:
        header_bits.append("**Trigger:** re-run")
    if instance_id:
        header_bits.append(f"**Orchestrator instance:** `{instance_id}`")
    if show_attempt:
        header_bits.append(f"**Attempt:** `{attempt}`")
    if phase:
        header_bits.append(f"**Phase:** `{phase}`")
    header = " — ".join(header_bits)
    text = state.md_status() if state is not None else ""
    if throttle:
        text = f"### ⏳ CI capacity throttle\n\n{throttle}" + (f"\n\n{text}" if text else "")
    if header:
        text = header + (f"\n\n{text}" if text else "")
    if error is not None:
        text += f"\n\n### Error\n\n```\n{error}\n```"
    # Check API caps output.text at ~64 KB.
    limit = 60_000
    if len(text) > limit:
        text = text[:limit] + "\n\n... (truncated)\n"
    return {"title": title, "summary": summary, "text": text}


def _patch_top_check(check, workflow, state, error=None, details_url=None, phase=None, is_rerun=False, throttle=None, force=False):
    """PATCH the top-level workflow check with the current Markdown snapshot.

    Rate-limit aware: unless ``force`` is set, the PATCH is suppressed when no
    material state changed since the last PATCH, or when fewer than
    ``TOP_CHECK_MIN_PATCH_INTERVAL_S`` seconds have elapsed since it. The DAG
    loop re-evaluates every WAIT_POLL_INTERVAL_S, so a change that goes quiet
    still flushes on the first poll after the interval; the terminal
    ``complete()`` is a separate call, so the final state is always accurate.

    Change detection hashes a *stable* signature (phase/throttle/error/URL plus
    ``state.status_signature()``), NOT the rendered body: the body embeds each
    running job's live elapsed duration, which ticks every poll, so hashing it
    would never match and would defeat the dominant change-detection saving.

    Wrapped in try/except: a stuck GitHub API call must not kill the
    orchestration loop. The error is reported but otherwise swallowed.
    """
    if check is None:
        return
    output = _check_output(
        workflow, state, error=error, report_url=details_url, phase=phase, is_rerun=is_rerun, throttle=throttle
    )
    state_sig = state.status_signature() if state is not None else ""
    sig = hashlib.sha256(
        "\x00".join(
            (str(phase), str(is_rerun), str(throttle), str(error), str(details_url), state_sig)
        ).encode("utf-8", "replace")
    ).hexdigest()
    now = time.monotonic()
    if not force:
        last_sig = getattr(check, "_last_patch_sig", None)
        last_ts = getattr(check, "_last_patch_ts", None)
        min_interval = getattr(Settings, "TOP_CHECK_MIN_PATCH_INTERVAL_S", 20)
        if sig == last_sig:
            return  # nothing changed since the last PATCH
        if last_ts is not None and (now - last_ts) < min_interval:
            return  # changed, but too soon; a later poll re-evaluates and flushes
    try:
        check.update(output=output, details_url=details_url)
    except Exception as e:
        print(f"  [warn] top-level check PATCH failed: {type(e).__name__}: {e}")
        return
    # Update the baseline after every successful PATCH, including forced ones:
    # a forced PATCH (startup phases, the "running" transition) advances the
    # dedup signature and throttle window so the next regular poll doesn't
    # immediately re-PATCH the same state nor skip the interval.
    check._last_patch_sig = sig
    check._last_patch_ts = now


def orchestrate(
    event,
    check=None,
    gh_token=None,
    run_id=None,
    ci=True,
    workflow_name=None,
    bootstrap_check_id=None,
):
    """Tee the orchestrator's stdout to ci/tmp/praktika_orchestrator.log (CI only)
    so praktika_debug can attach it to the top-level result, then delegate.

    stdout only — stderr is left on fd 2 for the controller's error pipe /
    INFRA_EXIT_CODE detection. Local (ci=False) runs are not teed (no buffering,
    per the impl docstring).
    """
    args = (event, check, gh_token, run_id, ci, workflow_name, bootstrap_check_id)
    if not ci:
        return _orchestrate_event(*args)
    orch_log = f"{Settings.TEMP_DIR}/praktika_orchestrator.log"
    log_file = None
    try:
        os.makedirs(os.path.dirname(orch_log) or ".", exist_ok=True)
        log_file = open(orch_log, "w", buffering=1)
    except Exception as e:
        print(f"  [warn] could not open orchestrator log file: {e}")
    if log_file is None:
        return _orchestrate_event(*args)
    from ..runner import _TeeStream

    original_stdout = sys.stdout
    sys.stdout = _TeeStream(original_stdout, log_file)
    try:
        return _orchestrate_event(*args)
    finally:
        sys.stdout = original_stdout
        try:
            log_file.close()
        except Exception:
            pass


def _orchestrate_event(
    event,
    check=None,
    gh_token=None,
    run_id=None,
    ci=True,
    workflow_name=None,
    bootstrap_check_id=None,
):
    """Single orchestrator entry-point used by both the SQS runner and the CLI.

    Finds all workflows matching ``event`` and runs them sequentially. Each
    matched workflow gets its own GitHub check run (named after the workflow).

    ``ci=False``: local/dry-run mode — no GH auth, no check runs, no buffering.

    Returns the process exit code (0 on success, 1 if any orchestration crashed).
    """
    print(
        f"Trigger event: {event.get('type')}.{event.get('action', '')} "
        f"repo={event.get('repo', '')} sender={event.get('sender', '')}"
    )

    if ci and gh_token is None:
        # The orchestrator loop outlives a single installation token (~1h),
        # so we hand the check-run code a self-refreshing provider rather
        # than a string snapshot. Mint eagerly here so a misconfigured
        # secret fails fast (before we open any check runs); subsequent
        # API calls go through the provider and pick up fresh tokens
        # transparently as the cached one nears expiry.
        from ..gh_auth import GHTokenProvider
        try:
            provider = GHTokenProvider()
            provider.get()  # eager mint to surface auth errors here
            gh_token = provider
        except Exception as e:
            raise RuntimeError(f"Failed to mint GH token for CI orchestration: {e}") from e

    # A finished-workflow re-run resumes an existing run in place: reopen the
    # same top-level check, reload the persisted DAG snapshot, reset the target
    # job + downstream, and re-drive. Distinct from a fresh trigger, which
    # builds the DAG from scratch.
    if event.get("type") == "rerun":
        return _orchestrate_resume(event, gh_token=gh_token, ci=ci)

    # The controller opens a bootstrap check run *before* the (slow) clone so
    # the PR shows CI immediately and an interrupted clone still leaves a
    # signal. Adopt it here now that the workflow name is known, instead of
    # opening a fresh check.
    if check is None and ci and gh_token and bootstrap_check_id:
        from .check_run import CheckRun

        check = CheckRun(gh_token, event.get("repo", ""), bootstrap_check_id, "CI")

    load_errors: list = []
    workflows = find_workflows_for_event(
        event, workflow_name=workflow_name, _load_errors_out=load_errors
    )
    # A workflow file that fails to import is skipped (so one broken file can't
    # crash the whole scan), but the skip must not be silent — a developer whose
    # workflow didn't run needs to see why. Surface each failed file as its own
    # completed "failure" check on the PR head, independent of whether other
    # workflows matched (typical cause: a pool pinned to an older baked praktika
    # importing a workflow that uses a newer feature). See mangle._get_workflows.
    if load_errors and ci and gh_token:
        head_sha = event.get("head_sha", "")
        repo = event.get("repo", "")
        if head_sha and repo:
            from .check_run import CheckRun

            for filename, err in load_errors:
                try:
                    # start() opens the check (in_progress), complete() flips it to
                    # the terminal failure — CheckRun has no one-shot create helper.
                    # No Cancel action: there's nothing running to cancel.
                    CheckRun.start(
                        gh_token,
                        repo,
                        head_sha,
                        f"Workflow load error: {filename}",
                        with_cancel_action=False,
                    ).complete(
                        "failure",
                        output={
                            "title": "Workflow failed to load",
                            "summary": (
                                f"`ci/workflows/{filename}` could not be imported and "
                                f"was skipped, so any workflow it defines did not run:\n\n"
                                f"```\n{err}\n```\n\n"
                                f"This usually means this orchestrator's praktika is "
                                f"older than a feature the workflow uses."
                            ),
                        },
                    )
                except Exception as e:
                    print(f"  [warn] could not post workflow-load-error check: {e}")

    if not workflows:
        # A genuine no-match is neutral; but if workflow files failed to import
        # (load_errors) the bootstrap check must not close green/neutral — the
        # per-file "Workflow load error" checks above already show red, and this
        # completes (never leaves in_progress) the adopted bootstrap check too.
        print("No matching workflows, exiting")
        if check is not None:
            conclusion = "failure" if load_errors else "neutral"
            try:
                check.complete(conclusion, output=_check_output(None, None))
            except Exception:
                print(f"Failed to complete check run: {check}", file=sys.stderr)
        return 0

    print(f"Matched {len(workflows)} workflow(s): {[wf.name for wf in workflows]}")

    # TODO: run only ONE workflow per orchestrator and parallelize distinct
    # workflows across orchestrator instances (dispatch one message per
    # matched workflow). Today an event can match several workflows and we run
    # them sequentially in a single process, which is why a single process
    # exit code has to stand in for all of them — hence the severity-collapse
    # `overall_rc` hack below. Once each workflow has its own message + check +
    # instance, this loop and the collapse go away. See README roadmap.
    #
    # Until then: highest severity wins so an infra failure (INFRA_EXIT_CODE)
    # in any workflow outranks an ordinary failure (1) — the controller then
    # retries the whole event on a fresh instance. 0 < 1 < INFRA_EXIT_CODE.
    overall_rc = 0
    for i, workflow in enumerate(workflows):
        rc = _orchestrate_single(
            workflow,
            event,
            gh_token=gh_token,
            local_mode=not ci,
            # Only the first workflow adopts the single bootstrap check; any
            # further matched workflows open their own named checks.
            existing_check=check if i == 0 else None,
        )
        overall_rc = max(overall_rc, rc)
    return overall_rc


def _drive_dag(state, check, workflow, event, advisor, report_url, is_rerun):
    """Run the DAG to completion: get_ready -> kick -> wait, snapshotting each
    iteration and applying any live re-run requests.

    A re-run request (``sweep_rerun``) resets a failed job + its failed
    downstream back to PENDING, so the loop naturally re-drives them. Before
    finalizing, one last ``sweep_rerun`` closes the window where a request lands
    just as the DAG drains — if it resets anything, we keep going.
    """
    # Write an initial snapshot BEFORE the first kick() posts any per-job check,
    # so a check can never exist without a backing state.json. This closes the
    # window the lambda's rerun classifier would otherwise have to guess through:
    # a fast job can complete (and be rerequested) before the loop's
    # end-of-iteration save_snapshot, and without this the rerun would find no
    # snapshot and fall back to the unreliable pull_requests association to pick
    # PR vs non-PR. The snapshot carries event_type, so classification is always
    # authoritative. Cheap PUT; the loop rewrites it each iteration anyway. No-op
    # in local mode / without S3.
    state.save_snapshot()
    cancel_handled = False
    # Log the poll cadence once here instead of printing a line every loop. This
    # one knob governs both handoff paths: the orchestrator's sleep between S3
    # sweeps here, and the runner-side job chain external-dep stall poll.
    from .state import WAIT_POLL_INTERVAL_S

    print(f"Poll interval (orchestrator sweep + runner job chain stall): {WAIT_POLL_INTERVAL_S}s")
    while True:
        while state.not_finished():
            if state.sweep_rerun():
                _patch_top_check(check, workflow, state, phase="running", details_url=report_url, is_rerun=is_rerun)
            if state.cancelled and not cancel_handled:
                state.cancel_unfinished_jobs()
                cancel_handled = True
            # The AI advisor (consolidated drive mode) can hold dispatch after a
            # failure so the in-flight wave drains to a single consult point;
            # jobs already running continue, but no new ones start until it
            # clears the hold. No effect when the advisor is off.
            if not getattr(state, "hold_dispatch", False):
                for job in state.get_ready():
                    job.kick()
            state.wait()
            state.save_snapshot()
            # Re-assert completed jobs into the workflow report summary so a
            # destructive summary reset can't leave a finished job PENDING (and
            # get it wrongly marked NOT_FINALIZED by Finish Workflow). Runs each
            # loop so it also corrects the summary while Finish Workflow itself is
            # running. See orchestrator/REPORT_OWNERSHIP.md.
            state.publish_report()
            if advisor is not None:
                advisor.on_workflow_update(state, event)
            _patch_top_check(check, workflow, state, phase="running", details_url=report_url, is_rerun=is_rerun)
        # DAG drained — there is no next loop to carry a pending overwrite, so flush
        # the summary now (bounded retry if the last publish's overwrite failed)
        # before marking the snapshot finalized. Otherwise a failed terminal write
        # would leave S3 stale with no retry.
        state.flush_report()
        # Report-derived side effects (GH summary comment, CIDB workflow-usage,
        # automerge, Slack) run HERE — while the run is still live, before
        # finalized=true is written — so automerge etc. cannot execute
        # concurrently with a newly accepted resume (the lambda only spawns a
        # resume once it reads finalized=true). This mirrors the pre-change flow,
        # where these ran inside the Finish Workflow job before the orchestrator
        # marked the run finalized. Shared by fresh runs and resumes.
        state.run_native_finalizers()
        # Finalize handshake (closes the P2 finish race): publish
        # finalized=true FIRST, then recheck for a re-run request. The lambda
        # writes its rerun-request BEFORE reading finalized, so any request this
        # sweep can't see must have been written after a lambda read of
        # finalized=false — i.e. the lambda saw us still running and this live
        # sweep already owns it; and any request whose lambda read finalized=true
        # spawns a fresh resume. Either way nothing is stranded. (A click landing
        # in the tiny finalized-true→sweep window can both re-drive here AND spawn
        # a resume — a rare redundant run, never a lost one.)
        state.save_snapshot(finalized=True)
        if state.sweep_rerun():
            state.save_snapshot()  # un-finalize: we are driving again
            _patch_top_check(check, workflow, state, phase="running", details_url=report_url, is_rerun=is_rerun)
            continue
        break


def _orchestrate_single(workflow, event, gh_token=None, local_mode=False, existing_check=None):
    """Run one workflow: open a check run, execute the DAG, close the check.

    Returns 0 on success, 1 on crash.
    """
    from .check_run import CheckRun

    repo = event.get("repo", "")
    head_sha = event.get("head_sha", "")
    # Manual re-runs arrive as check_run/check_suite.rerequested (the lambda
    # normalizes both to action="rerequested"); surface that on the check body.
    is_rerun = event.get("action", "") == "rerequested"

    report_url = None
    if workflow.enable_report:
        from ..info import Info
        report_url = Info.get_specific_report_url_static(
            pr_number=event.get("pr_number") or 0,
            branch=event.get("head_ref", ""),
            sha=head_sha,
            job_name="",
            workflow_name=workflow.name,
        )

    check = None
    if gh_token:
        try:
            if existing_check is not None:
                # Adopt the controller's pre-clone bootstrap check: rename it
                # to this workflow and reuse the same check-run id.
                check = existing_check.retitle(workflow.name, details_url=report_url)
            else:
                check = CheckRun.start(gh_token, repo, head_sha, workflow.name, details_url=report_url)
        except Exception as e:
            raise RuntimeError(
                f"Failed to open initial check run for [{workflow.name}]: {e}"
            ) from e

    run_id = str(check.id) if check is not None else None

    print(f"Matched workflow [{workflow.name}] with {len(workflow.jobs)} jobs")

    from .ai import AIAssist
    from .state import WorkflowState

    # The top-level check body is rendered from `state.md_status()` (a live
    # per-job table) by `_check_output`, not from this stream — so we print
    # straight to stdout. Lets the user (or `journalctl -fu praktika-controller`)
    # see progress in real time, especially important when the loop hangs.
    #
    # Everything past the opened check runs under one try/finally so the check
    # is ALWAYS finalized with an explicit, phase-tagged error — a crash here
    # (e.g. a bad AI provider, see PR #130) must never leave the check stuck
    # `in_progress`. `phase` records how far we got and is surfaced on the
    # check itself next to the orchestrator instance id.
    phase = "starting"
    advisor = None
    state = None
    error = None
    # Whether we got past startup into the DAG. A failure before this is an
    # infra/startup fault (no jobs dispatched yet) and is safe for the
    # controller to retry on a fresh instance; a failure after it is not
    # (jobs are already running) and is reported as an ordinary failure.
    dag_started = False
    _patch_top_check(check, workflow, None, phase=phase, details_url=report_url, is_rerun=is_rerun, force=True)
    try:
        # Startup (AI advisor + workflow plan build) talks to S3/GH and can
        # hit transient infra errors; retry it a bounded number of times.
        # The job loop below is NOT retried — once jobs are dispatched a
        # restart would double-run them.
        attempts = max(1, getattr(Settings, "MAX_RETRIES_ORCHESTRATOR", 3))
        for attempt in range(1, attempts + 1):
            try:
                phase = "ai_setup"
                _patch_top_check(check, workflow, None, phase=phase, details_url=report_url, is_rerun=is_rerun, force=True)
                # None when AI orchestration is disabled (the default) or the
                # configured provider can't be resolved — the loop is unchanged.
                # The patcher lets a cancel_and_patch decision land a fix. In CI
                # it commits+pushes to the PR branch; locally it applies to the
                # working tree only (no push) so a local run can produce the
                # patch for inspection. None keeps the decision advisory.
                if local_mode:
                    patcher = _make_local_patcher()
                elif gh_token:
                    patcher = _make_ai_patcher(
                        repo, event.get("head_ref", ""), head_sha, gh_token
                    )
                else:
                    patcher = None
                # The "AI Assist [Workflow]" check mirrors the
                # orchestrator AI observations and decisions
                # decisions (CI only; created lazily on the first consultation).
                ai_check = (
                    _make_ai_check_updater(gh_token, repo, head_sha, workflow.name)
                    if not local_mode
                    else None
                )
                advisor = AIAssist.maybe_create(
                    event=event, run_id=run_id, local_mode=local_mode,
                    patcher=patcher, ai_check=ai_check, workflow_config=workflow,
                )

                phase = "planning"
                _patch_top_check(check, workflow, None, phase=phase, details_url=report_url, is_rerun=is_rerun, force=True)
                state = WorkflowState(
                    workflow,
                    event=event,
                    gh_token=gh_token,
                    repo=event.get("repo", ""),
                    head_sha=event.get("head_sha", ""),
                    run_id=run_id,
                    local_mode=local_mode,
                )
                # The controller established the run's single commit (ephemeral PR
                # merge or plain head), published its snapshot, and passed the
                # pinned identity via env before praktika was reinstalled. Seed it
                # BEFORE the first dispatch so the Config Workflow and every
                # downstream job restore this exact tree and the DAG matches.
                state.seed_repo_snapshot(
                    os.environ.get("PRAKTIKA_SNAPSHOT_SHA", "").strip(),
                    os.environ.get("PRAKTIKA_REPO_SNAPSHOT_KEY", "").strip(),
                )
                # Freeze the out-of-repo CI config the controller resolved once
                # (from SSM) into run state, so every job reads it from the task
                # rather than re-reading SSM. See praktika/docs/ci-config.md.
                state.seed_ci_config(_parse_ci_config_env())
                state.print_plan()
                # Native path: the orchestrator owns the workflow report. Create
                # the initial summary (all jobs PENDING) here, once, at fresh-run
                # start — the Config job's push_pending_ci_report no-ops under
                # ORCHESTRATOR_OWNS_REPORT, and a resume (_orchestrate_resume)
                # deliberately does NOT recreate it. Inside the retry block and
                # before any job is dispatched: a transient failure is retried,
                # and a hard failure is an infra fault the controller re-runs on a
                # fresh instance (nothing dispatched yet).
                state.create_initial_report()
                break
            except Exception as e:
                # Discard any partial startup state before retrying.
                if advisor is not None:
                    try:
                        advisor.finalize(None)
                    except Exception:
                        pass
                advisor = None
                state = None
                print(
                    f"[infra] orchestrator startup attempt {attempt}/{attempts} "
                    f"failed in phase [{phase}]: {type(e).__name__}: {e}"
                )
                if attempt >= attempts:
                    raise
                _patch_top_check(
                    check, workflow, None,
                    phase=f"{phase} — retry {attempt + 1}/{attempts}",
                    details_url=report_url,
                    is_rerun=is_rerun,
                    force=True,
                )
                time.sleep(min(2 ** attempt, 30))

        # CI capacity throttle: before dispatching any job, hold the whole
        # workflow while any runner pool it uses is at max capacity, so a
        # saturated pool's queue doesn't grow an ever-longer backlog. Runs
        # before dag_started (nothing dispatched yet, so a failure here is still
        # a safe infra retry) and surfaces the held state on the top check.
        # Skipped in local mode: a local run executes jobs itself (no runner
        # pools), so a production snapshot must not block it.
        if not local_mode:
            phase = "throttled"
            from .throttle import wait_for_capacity

            def _on_throttle(message, _saturated):
                _patch_top_check(
                    check, workflow, state, phase=phase,
                    details_url=report_url, is_rerun=is_rerun, throttle=message,
                )

            # Pass state so the hold observes cancellation (manual cancel / newer
            # push): it sets state.cancelled, and _drive_dag then cancels the
            # unfinished jobs before its first dispatch instead of kicking them.
            wait_for_capacity(workflow, on_throttle=_on_throttle, state=state)

        phase = "running"
        dag_started = True
        _patch_top_check(check, workflow, state, phase=phase, details_url=report_url, is_rerun=is_rerun, force=True)
        if advisor is not None:
            advisor.on_run_start(state, event)

        _drive_dag(state, check, workflow, event, advisor, report_url, is_rerun)
        state.print_summary()
    except Exception as e:
        error = f"[phase: {phase}] {type(e).__name__}: {e}"
        print(f"\n\nError: {error}")
    finally:
        phase = "finalizing"
        if advisor is not None:
            advisor.finalize(state)
        if state is not None:
            state.cleanup()
            # Persist the terminal snapshot with finalized=True — the lambda
            # reads this flag to route a re-run to a fresh orchestrator (resume)
            # instead of a live one. required=True: this is the sole durable
            # "no live orchestrator" signal, so if it can't land after retries
            # we must NOT exit as if finalized (that would route every later
            # re-run to a dead orchestrator). Raising here escapes to run() →
            # INFRA_EXIT_CODE → the controller re-drives on a fresh instance
            # (which re-reads the terminal snapshot and finalizes once S3 is
            # back). Ordinary mid-loop writes stay best-effort.
            state.save_snapshot(finalized=True, required=True)
            # praktika_debug: attach the orchestrator instance's controller +
            # orchestrate logs to the top-level result (best-effort).
            state.attach_debug_logs()

    if check is not None:
        if error is not None:
            conclusion = "failure"
        elif state is not None and state.cancelled:
            conclusion = "cancelled"
        else:
            conclusion = "neutral"
        try:
            check.complete(
                conclusion,
                output=_check_output(
                    workflow, state, error=error, report_url=report_url, phase=phase, is_rerun=is_rerun
                ),
                details_url=report_url,
            )
        except Exception:
            print(f"Failed to complete check run: {check}", file=sys.stderr)

    if error is None:
        return 0
    # Startup/infra failure (workflow never ran) → retryable on a fresh
    # instance; a crash once the DAG was running is an ordinary failure.
    return 1 if dag_started else INFRA_EXIT_CODE


def _orchestrate_resume(event, gh_token=None, ci=True):
    """Resume a finished run to re-run a failed job (+ its failed downstream).

    Reopens the *existing* top-level check (run_id), reloads the persisted DAG
    snapshot so every other job keeps its terminal state, resets the requested
    jobs to PENDING, and re-drives the loop. Returns an exit code (0/1).
    """
    from .check_run import CheckRun
    from .state import WorkflowState, load_run_snapshot
    from ..mangle import _get_workflows

    run_id = str(event.get("run_id") or "")
    rerun_jobs = list(event.get("rerun_jobs") or [])
    repo = event.get("repo", "")
    head_sha = event.get("head_sha", "")
    if not run_id:
        print("Resume: missing run_id, nothing to do")
        return 1

    snap = load_run_snapshot(run_id)
    if not snap:
        print(f"Resume: no state snapshot for run {run_id}; cannot resume")
        return 1

    # The lambda routes on type="rerun"; re-shape the event back to the run's
    # ORIGINAL workflow event type so every downstream consumer (the per-job
    # task's event_type, _build_ci_environment, the report env, CIDB) classifies
    # this resume exactly as the first run was:
    #   - a PR as a PR — _build_ci_environment keys fork-trust off FORK_NAME, and
    #     a run whose snapshot carries no environment would otherwise look
    #     internal (FORK_NAME == REPOSITORY) and drop PR metadata. The lambda
    #     carries head_repo/labels/draft on the message for exactly this. See
    #     review #18.
    #   - a push/schedule/dispatch as its real type — so push-only steps (image
    #     publishing), FORK_NAME, and CIDB records stay correct instead of being
    #     mislabeled as a PR.
    # Prefer the type the lambda carried on the message, then the snapshot, then
    # pull_request for runs that predate event_type being persisted.
    event = dict(event)
    event["type"] = event.get("event_type") or snap.get("event_type") or "pull_request"
    # Restore the push `before` sha so a push rerun that recomputes changed
    # files can diff `before..head_sha` (see state.py snapshot / per-job task).
    event["before"] = event.get("before") or snap.get("before") or ""
    workflow_name = snap.get("workflow_name", "")
    workflow = next((wf for wf in _get_workflows() if wf.name == workflow_name), None)
    if workflow is None:
        print(f"Resume: workflow {workflow_name!r} not found for run {run_id}")
        return 1

    report_url = None
    if workflow.enable_report:
        from ..info import Info
        report_url = Info.get_specific_report_url_static(
            pr_number=event.get("pr_number") or 0,
            branch=event.get("head_ref", ""),
            sha=head_sha,
            job_name="",
            workflow_name=workflow.name,
        )

    # Reopen the same top-level check (reuse run_id) and flip it back to
    # in_progress; retitle() PATCHes status=in_progress and re-attaches Cancel.
    #
    # LIMITATION: GitHub won't un-complete a completed check run — this PATCH
    # returns 200 but the status stays `completed` (only output updates). So on a
    # finished-run resume the top-level check does not visibly return to
    # in_progress; it keeps its prior conclusion while the re-run executes.
    # Showing a real in_progress phase would require posting a NEW top-level
    # check run for the resume (decoupled from run_id, which stays the S3 prefix).
    # See PROTOCOL.md "Partial re-run".
    check = None
    if gh_token:
        try:
            check = CheckRun(gh_token, repo, int(run_id), workflow.name)
            check.retitle(workflow.name, details_url=report_url)
        except Exception as e:
            print(f"Resume: could not reopen top-level check {run_id}: {e}")
            check = None

    state = WorkflowState(
        workflow,
        event=event,
        gh_token=gh_token,
        repo=repo,
        head_sha=head_sha,
        run_id=run_id,
        local_mode=not ci,
    )
    state.seed_from_snapshot(snap)
    # Fresh-base resume: the controller re-merged this PR's head against the
    # CURRENT base tip and published a new snapshot, handing its identity via env.
    # Override the snapshot loaded from state.json so re-dispatched jobs restore the
    # fresh tree. Only when the controller actually re-merged (fresh_base on the
    # event + the new snapshot present in env); a plain resume reuses state.json.
    if event.get("fresh_base"):
        state.override_repo_snapshot(
            os.environ.get("PRAKTIKA_SNAPSHOT_SHA", "").strip(),
            os.environ.get("PRAKTIKA_REPO_SNAPSHOT_KEY", "").strip(),
        )
    # Clear the previous generation's cancel markers first — a resume reuses the
    # run prefix, and a stale cancel-request/kill-flag from a cancelled original
    # run would otherwise cancel the reset job on the first sweep.
    state.clear_stale_cancel()
    # Apply the requested re-run set (from the message) plus any live requests
    # that piled up in S3 (consume-once), then persist the reset state.
    reset, failed = state.apply_rerun(rerun_jobs)
    state.sweep_rerun()
    if failed:
        # No S3 request to retain here (these came in the event message), so a
        # failed reset is dropped for this attempt — surface it. A redelivery or
        # another click re-drives them.
        print(f"Resume: run {run_id} could not reset {sorted(failed)}")
    print(f"Resume: run {run_id} re-running {sorted(reset)}")
    # This finalized=false write MUST land before we dispatch: it clears the
    # run's stale finalized=true snapshot, without which every reset job's runner
    # would skip its task via the finalized guard. Fail as INFRA (retry on a
    # fresh orchestrator) rather than dispatch jobs that will be skipped.
    state.save_snapshot(required=True)
    # Boot done: the finalized=false snapshot above is now the "live orchestrator
    # exists" signal, so release the boot-lease. Deleted only AFTER that write, so
    # there is never a window where the lock is gone yet finalized is still true
    # (which would let a concurrent click spawn a second resume on this run).
    state.delete_resume_lock()

    advisor = None  # advisory AI is not resumed for a targeted re-run
    error = None
    try:
        _drive_dag(state, check, workflow, event, advisor, report_url, is_rerun=True)
        state.print_summary()
    except Exception as e:
        error = f"{type(e).__name__}: {e}"
        print(f"\n\nError: {error}")
    finally:
        state.cleanup()
        state.save_snapshot(finalized=True)
        state.delete_resume_lock()  # insurance if the post-boot delete failed

    if check is not None:
        conclusion = "failure" if error else ("cancelled" if state.cancelled else "neutral")
        try:
            check.complete(
                conclusion,
                output=_check_output(
                    workflow, state, error=error, report_url=report_url,
                    phase="finalizing", is_rerun=True,
                ),
                details_url=report_url,
            )
        except Exception:
            print(f"Failed to complete check run: {check}", file=sys.stderr)

    return 0 if error is None else 1


def _git_output(*args):
    import subprocess
    r = subprocess.run(["git"] + list(args), capture_output=True, text=True)
    return r.stdout.strip() if r.returncode == 0 else ""


def _resolve_gh_token(gh_token):
    """Return the token *string* from either a raw token or a GHTokenProvider.

    In CI the orchestrator passes a self-refreshing ``GHTokenProvider`` (not a
    str) as ``gh_token`` — call ``.get()`` to mint/refresh the current token;
    a plain string passes through. Resolved fresh at push time so a long run
    never uses an expired token.
    """
    getter = getattr(gh_token, "get", None)
    return getter() if callable(getter) else gh_token


def _make_ai_check_updater(gh_token, repo, head_sha, workflow_name):
    """Build the ``updater(status, summary_md)`` the AI advisor mirrors to.

    Returns a callable that maintains a dedicated
    **AI Assist [Workflow Name]** GitHub check: ``status="in_progress"``
    while an observation is out to the model, ``"neutral"`` once the turn
    lands. The check run is created **lazily on first use** (the first model
    consultation), so green runs never show one. Returns None when there's
    nothing to authenticate with.
    """
    if not (gh_token and repo and head_sha):
        return None
    from .check_run import CheckRun

    state = {"check": None}
    title = f"AI Assist [{workflow_name}]"

    def update(status, summary):
        out = {"title": title, "summary": summary}
        if state["check"] is None:
            state["check"] = CheckRun.start(
                gh_token, repo, head_sha, title, with_cancel_action=False
            )
        if status == "in_progress":
            state["check"].update(status="in_progress", output=out)
        else:
            state["check"].update(status="completed", conclusion="neutral", output=out)

    return update


def _make_ai_patcher(repo, head_ref, head_sha, gh_token):
    """Build the ``patcher(files, message) -> commit_sha`` the advisor calls to
    land a ``cancel_and_patch`` fix.

    Creates the commit through GitHub's **Git Data API** (blob → tree → commit →
    ref update) with the installation token, so GitHub attributes it to the
    **app bot** that mints the token and marks it **verified** — no author
    identity to configure. The new file contents are read from the working tree
    (already written by ``_apply_edits``).

    Scope is **same-repo PR branches**, fast-forward only: it reads the branch
    ref and proceeds only when ``head_ref`` exists on ``repo`` at ``head_sha``.
    A missing ref means a fork PR; a moved ref (or a non-fast-forward on the
    final ref update, ``force=false``) means human-takeover — both return ``""``
    and the decision stays advisory. Returns None (no patcher) when inputs to
    authenticate are missing.

    ``gh_token`` may be a raw token or a ``GHTokenProvider``; it is resolved to a
    string per call (see ``_resolve_gh_token``).
    """
    if not (repo and head_ref and head_sha and gh_token):
        return None

    import os

    import requests

    api = "https://api.github.com"

    def _patch(files, message):
        token = _resolve_gh_token(gh_token)
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }

        def _req(method, path, **kw):
            return requests.request(
                method, f"{api}{path}", headers=headers, timeout=20, **kw
            )

        # Same-repo + fast-forward guard: branch must exist on repo at head_sha.
        r = _req("GET", f"/repos/{repo}/git/ref/heads/{head_ref}")
        if r.status_code == 404:
            print(f"[AI   ] patch skipped: {head_ref} not on {repo} (fork PR?)")
            return ""
        r.raise_for_status()
        remote_sha = r.json().get("object", {}).get("sha", "")
        if remote_sha != head_sha:
            print(
                f"[AI   ] patch skipped: {head_ref} moved past {head_sha[:12]} "
                f"on {repo} (human takeover)"
            )
            return ""

        # Base tree of the current head commit.
        r = _req("GET", f"/repos/{repo}/git/commits/{head_sha}")
        r.raise_for_status()
        base_tree = r.json()["tree"]["sha"]

        # One blob per changed file (new content from the working tree).
        tree = []
        for rel in files:
            with open(rel, "r", encoding="utf-8") as f:
                content = f.read()
            r = _req(
                "POST", f"/repos/{repo}/git/blobs",
                json={"content": content, "encoding": "utf-8"},
            )
            r.raise_for_status()
            mode = "100755" if os.access(rel, os.X_OK) else "100644"
            tree.append({"path": rel, "mode": mode, "type": "blob", "sha": r.json()["sha"]})

        r = _req(
            "POST", f"/repos/{repo}/git/trees",
            json={"base_tree": base_tree, "tree": tree},
        )
        r.raise_for_status()
        tree_sha = r.json()["sha"]

        # No author/committer → GitHub stamps the app bot and signs (verified).
        r = _req(
            "POST", f"/repos/{repo}/git/commits",
            json={"message": message, "tree": tree_sha, "parents": [head_sha]},
        )
        r.raise_for_status()
        commit_sha = r.json()["sha"]

        # Fast-forward the branch ref (force=false → 422 if it advanced).
        r = _req(
            "PATCH", f"/repos/{repo}/git/refs/heads/{head_ref}",
            json={"sha": commit_sha, "force": False},
        )
        if r.status_code == 422:
            print(f"[AI   ] patch skipped: {head_ref} advanced mid-patch (not fast-forward)")
            return ""
        r.raise_for_status()
        return commit_sha

    return _patch


def _build_event(args):
    """Build a trigger event dict from CLI args + current git state."""
    import re
    import subprocess

    repo = args.repo
    if not repo:
        remote = _git_output("remote", "get-url", "origin")
        m = re.search(r"github\.com[:/](.+?)(?:\.git)?$", remote)
        repo = m.group(1) if m else ""

    head_sha = args.head_sha or _git_output("rev-parse", "HEAD")
    head_ref = args.head_ref or _git_output("branch", "--show-current")
    sender = args.sender or _git_output("config", "user.name")

    pr_number = args.pr_number
    if pr_number is None:
        r = subprocess.run(
            ["gh", "pr", "view", "--json", "number", "-q", ".number"],
            capture_output=True, text=True,
        )
        try:
            pr_number = int(r.stdout.strip()) if r.returncode == 0 else 0
        except ValueError:
            pr_number = 0

    event = {
        "type": args.event_type,
        "action": "synchronize",
        "repo": repo,
        "head_repo": repo,
        "head_sha": head_sha,
        "head_ref": head_ref,
        "base_ref": args.base_ref,
        "pr_number": pr_number,
        "sender": sender,
        "title": "",
        "draft": False,
        "labels": [],
    }
    print(
        f"Event: {event['type']}.{event['action']} "
        f"PR#{event['pr_number']} [{event['head_ref']} -> {event['base_ref']}] "
        f"sha={event['head_sha'][:12] if event['head_sha'] else ''}"
    )
    return event


def _coerce_setting(raw):
    """Coerce a CLI string into bool/int/float/str for a Settings override."""
    low = raw.strip().lower()
    if low in ("true", "yes", "on"):
        return True
    if low in ("false", "no", "off"):
        return False
    try:
        return int(raw)
    except ValueError:
        pass
    try:
        return float(raw)
    except ValueError:
        pass
    return raw


def _apply_settings_overrides(pairs):
    """Apply ``KEY=VALUE`` CLI overrides onto the live ``Settings`` instance.

    Keys are Settings attribute names exactly as in the config (e.g.
    ``AWS_REGION=eu-north-1``). Unknown keys are still set — Settings is a
    plain object and readers use ``getattr`` — so a typo silently does nothing
    rather than erroring; the printed line is the receipt.
    """
    if not pairs:
        return
    from praktika.settings import Settings

    for item in pairs:
        if "=" not in item:
            print(f"[settings] ignoring malformed override {item!r} (need KEY=VALUE)")
            continue
        key, _, raw = item.partition("=")
        key = key.strip()
        value = _coerce_setting(raw)
        setattr(Settings, key, value)
        print(f"[settings] override {key} = {value!r}")


def _make_local_patcher():
    """Patcher for local runs: `cancel_and_patch` edits are already written to
    the working tree by `_apply_edits`; here we just report them and skip the
    commit/push, so a local run *gets the patch* (inspect with `git diff`) and
    still exercises the full record + cancel flow. Returns a non-empty marker so
    the advisor treats it as applied."""
    def _patch(files, message):
        print("[AI   ] LOCAL patch applied to working tree (not committed/pushed):")
        for f in files:
            print(f"          {f}")
        print("        proposed commit message:")
        for line in message.splitlines():
            print(f"          | {line}")
        print("        inspect with `git diff`; undo with `git checkout -- .`")
        return "local-dryrun"

    return _patch


def run(event_file=None, args=None):
    """CLI entry-point (``praktika orchestrate workflow [event.json]``)."""
    _apply_settings_overrides(getattr(args, "settings", None))
    if event_file:
        with open(event_file) as f:
            event = json.load(f)
    else:
        event = _build_event(args)
    ci = getattr(args, "ci", False)
    workflow_name = getattr(args, "name", None)
    bootstrap_check_id = os.environ.get("PRAKTIKA_BOOTSTRAP_CHECK_RUN_ID", "").strip() or None
    try:
        rc = orchestrate(
            event,
            ci=ci,
            workflow_name=workflow_name,
            bootstrap_check_id=bootstrap_check_id,
        )
    except Exception:
        import traceback

        traceback.print_exc()
        # An exception escaping orchestrate means we never ran the workflow
        # (token mint, routing, …) — an infra failure the controller can retry
        # on a fresh instance, not an ordinary red build.
        sys.exit(INFRA_EXIT_CODE)
    sys.exit(rc)
