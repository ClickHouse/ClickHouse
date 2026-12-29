from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Union

from . import Artifact, Job
from .docker import Docker
from .secret import Secret
from .utils import Utils


class Workflow:
    class Event:
        PULL_REQUEST = "pull_request"
        PUSH = "push"
        SCHEDULE = "schedule"
        DISPATCH = "dispatch"
        MERGE_QUEUE = "merge_queue"

    class Engine:
        PRAKTIKA = "praktika"
        GH_ACTIONS = "GHActions"
        # A thin GitHub Actions "ignition" workflow is generated whose only job
        # signs a trigger and POSTs it to the gh-trigger lambda; the real DAG
        # then runs on the Praktika engine. Lets a SCHEDULE/DISPATCH workflow use
        # GitHub for cron timing and the manual "Run workflow" UI button while
        # doing no real work on GitHub-hosted runners.
        GH_IGNITION = "GHIgnition"

        @classmethod
        def is_native(cls, engine) -> bool:
            """True if the workflow's real DAG runs on the Praktika (native)
            engine. GH_IGNITION only adds a thin GitHub trigger workflow; its jobs
            execute natively, so it behaves like PRAKTIKA for execution,
            reporting, and the S3 repo snapshot."""
            return engine in (cls.PRAKTIKA, cls.GH_IGNITION)

    class AIAssist:
        class DriveMode:
            # Consult the advisor the moment a job fails (fast, per-failure, sees
            # each failure in isolation).
            EAGER = "eager"
            # On a failure, stop dispatching not-yet-started jobs, let the
            # in-flight wave drain, then consult once over the whole failure set
            # (holistic — the model can correlate failures with a shared root
            # cause and fix them in a single patch).
            CONSOLIDATED = "consolidated"

        @dataclass
        class Config:
            # Master switch. False means the orchestrator behaves exactly as if
            # no AI advisor existed for this workflow.
            enabled: bool = False
            # Provider selector: registered name ("mock", "anthropic",
            # "bedrock"), a custom AIProvider subclass, or a ready provider
            # instance attached directly by the workflow.
            provider: object = "mock"
            # Provider-specific model/runtime target. Empty means "use the
            # provider's default model".
            model: str = ""
            # Optional cumulative per-PR token cap (input + output). 0 disables
            # the cap.
            pr_token_cap: int = 0
            # Optional cap on how many CI runs one AI round may span. 0 disables
            # the cap.
            max_rounds: int = 0
            # Job names (or globs) the advisor must never evaluate: a failure in
            # one of these never opens a round or consults the model (e.g. an
            # advisory allow_failure job like "Code Review"). They still appear
            # in the advisor's full-DAG context, just never as a trigger.
            # None (the default) means no exclusion filter.
            exclude_jobs: Optional[List[str]] = None
            # Job names (or globs) the advisor is allowed to evaluate: a failure
            # only triggers the advisor when the job name matches one of these.
            # None (the default) means no allow filter (every job is eligible).
            # An empty list means nothing is allowed — the advisor never triggers.
            # Applied together with exclude_jobs: a job must match allow_jobs AND
            # not match exclude_jobs to trigger.
            allow_jobs: Optional[List[str]] = None
            # Extra project-specific guidance appended to the advisor's system
            # prompt, keyed by job-name glob: {job_name_glob: guidance}. The
            # "*" key applies to every consult; any other glob applies only when
            # a job whose name matches it is part of the consult — so per-job
            # steering (e.g. "Code Review": how to weigh review findings,
            # "*Test*": when to patch an outdated test) only costs prompt budget
            # on the consults it's relevant to. None/empty adds nothing. A plain
            # string is accepted for back-compat and treated as {"*": text}.
            extra_prompt: Optional[Dict[str, str]] = None
            # Repo-relative path to a file whose contents are appended to the
            # system prompt as always-on ("*") guidance — lets global guidance
            # live as a versioned file in the repo instead of inline. Read
            # best-effort from the checkout; a missing/unreadable file is
            # ignored. When both are set, the inline "*" entry comes first, then
            # the file contents.
            extra_prompt_file: str = ""
            # When the advisor consults on failures — see AIAssist.DriveMode.
            # "eager" (default) consults per failure as it lands; "consolidated"
            # holds dispatch of not-yet-started jobs on a failure, drains the
            # in-flight wave, then consults once over the whole failure set.
            drive_mode: str = "eager"

    @dataclass
    class Config:
        """
        branches - List of branch names or patterns, for push trigger only
        base_branches - List of base branches (target branch), for pull_request trigger only
        """

        name: str
        event: str
        jobs: List[Job.Config]
        engine: str = "praktika"
        branches: List[str] = field(default_factory=list)
        base_branches: List[str] = field(default_factory=list)
        artifacts: List[Artifact.Config] = field(default_factory=list)
        dockers: List[Docker.Config] = field(default_factory=list)
        secrets: List[Secret.Config] = field(default_factory=list)
        enable_job_filtering_by_changes: bool = False
        enable_cache: bool = False
        enable_report: bool = False
        # When true (or when Settings.PRAKTIKA_DEBUG is set), the
        # praktika-controller's full per-job log is attached to each job's result
        # for debugging (native engine only).
        praktika_debug: bool = False
        # do a best effort to merge the PR if all jobs are successful
        enable_automerge: bool = False
        enable_merge_ready_status: bool = False
        enable_gh_summary_comment: bool = False
        # GitHub Actions engine only: post commit statuses for failed jobs.
        # Ignored (no-op) on the Praktika engine, which always publishes
        # workflow/job status via the GitHub Checks API.
        enable_commit_status_on_failure: bool = False
        enable_cidb: bool = False
        # Emit `queue: max` so pending runs queue (up to 100) instead of coalescing to the latest.
        enable_concurrency_queue: bool = False
        cron_schedules: List[str] = field(default_factory=list)
        inputs: List["Workflow.Config.InputConfig"] = field(default_factory=list)
        pre_hooks: List[Union[str, callable]] = field(default_factory=list)
        workflow_filter_hooks: List[callable] = field(default_factory=list)
        post_hooks: List[str] = field(default_factory=list)
        # If the Docker images specified in .dockers are intended to be built in a different workflow,
        #   their build process in this workflow can be disabled by setting this to True.
        disable_dockers_build: bool = False
        # If Docker images built for multiple platforms and merging them into a single manifest is required in this workflow
        enable_dockers_manifest_merge: bool = False
        # If latest tag shpuld be added for merged docker manifest, enable with .enable_dockers_manifest_merge
        set_latest_for_docker_merged_manifest: bool = False
        # if enabled, Finish job will fetch open gh issues and match failed tests with them
        enable_open_issues_check: bool = False
        # If enabled, CI events will be accumulated and stored, allowing users to subscribe to notifications via the Slack Praktika app
        enable_slack_feed: bool = False
        # Per-workflow orchestrator AI configuration. ``None`` disables it.
        ai_assist: Optional["Workflow.AIAssist.Config"] = None
        # Optional orchestrator routing tag. Empty means the default/non-base
        # orchestrator pool. Workflows tagged "base" are only picked up by the
        # base orchestrator pool.
        orchestrator_filter: str = ""
        # Optional runner label override for Praktika-native jobs such as
        # Config Workflow and Finish Workflow.
        native_job_runs_on: List[str] = field(default_factory=list)
        # Optional timeout (seconds) override for the Praktika-native Config
        # Workflow job, for a workflow whose .pre_hooks legitimately wait longer
        # than the default allows. 0 keeps the default.
        config_job_timeout: int = 0
        # Simple mode: the job is not required to dump a Result and praktika
        # derives the job outcome purely from the script exit code
        # (0 -> OK, non-zero -> FAIL). Setup-env / pre-run failures and
        # timeouts still produce ERROR — those are infra failures, not job
        # outcomes. For richer reporting (sub-results, per-test cases, custom
        # info, links, files), the job should produce its own Result via the
        # Result API instead of relying on this flag.
        enable_exit_code_result: bool = False
        # Job aliases for easy job reference with `praktika run job_alias --test TEST_NAME` in local environment
        job_aliases: Dict[str, str] = field(default_factory=dict)
        # Backward-compatible extension bucket for future workflow-level knobs.
        ext: Dict[str, Any] = field(default_factory=dict)
        # If set, every runs_on label across user-defined and Praktika-injected
        # jobs is prefixed with this string, except "self-hosted".
        runs_on_label_prefix: str = ""
        # Override the dispatch and schedule `concurrency.group`; empty keeps `${{ github.workflow }}`.
        concurrency_group: str = ""
        # If set, GHAuth mints the GitHub token for this workflow's jobs by
        # invoking this AWS Lambda instead of Settings.GH_AUTH_LAMBDA_NAME. Lets
        # a workflow control its token's permission scope - e.g. a more
        # permissive token for the master push and the merge queue.
        gh_auth_lambda_name: str = ""

        def is_event_pull_request(self):
            return self.event == Workflow.Event.PULL_REQUEST

        def is_event_push(self):
            return self.event == Workflow.Event.PUSH

        def is_event_schedule(self):
            return self.event == Workflow.Event.SCHEDULE

        def is_event_dispatch(self):
            return self.event == Workflow.Event.DISPATCH

        def get_job(self, name):
            jobs = self.find_jobs(name)
            if not jobs:
                Utils.raise_with_error(
                    f"Failed to find job [{name}], workflow [{self.name}]"
                )
                assert len(jobs) == 1
            return jobs[0]

        def find_jobs(self, name, lazy=False):
            if self.job_aliases and name in self.job_aliases:
                print(
                    f"NOTE: job alias [{name}] refers to job [{self.job_aliases[name]}]"
                )
                name = self.job_aliases[name]
            name = str(name)
            res = []
            for job in self.jobs:
                if lazy:
                    tokens = name.lower().split("*")
                    match = True
                    for token in tokens:
                        if token in job.name.lower():
                            continue
                        else:
                            match = False
                            break
                    if match:
                        res.append(job)
                    if name.lower() == job.name.lower():
                        # exact match - consider it as requested job
                        return [job]
                else:
                    if job.name == name:
                        res.append(job)
            return res

        def _jobs_by_name(self):
            return {job.name: job for job in self.jobs}

        def is_job_chain_member(self, job_name) -> bool:
            """True if this job is attached to a predecessor (a non-head job chain
            member that the orchestrator must not dispatch on its own — its head's
            runner runs it). See docs/job-chains.md."""
            jobs = self.find_jobs(job_name)
            return bool(jobs and getattr(jobs[0], "attached_to", ""))

        def job_chain_head_name(self, job_name) -> str:
            """Follow attach_to links up to the head of the chain. Returns
            `job_name` itself when it is not attached to anything (a head or a
            standalone job)."""
            jobs_by_name = self._jobs_by_name()
            cur = str(job_name)
            seen = set()
            while cur in jobs_by_name and getattr(jobs_by_name[cur], "attached_to", ""):
                if cur in seen:
                    break  # defensive: cycle (validator forbids it)
                seen.add(cur)
                cur = jobs_by_name[cur].attached_to
            return cur

        def is_job_chain_head(self, job_name) -> bool:
            """True if this job is the head of a job chain (not attached to anything
            itself, and at least one job attaches to it). The head is dispatched;
            its runner runs the whole chain. See docs/job-chains.md."""
            if self.is_job_chain_member(job_name):
                return False
            return len(self.get_job_chain(job_name)) > 1

        def get_job_chain(self, head_name) -> List[str]:
            """Ordered job names [head, m2, ..., mN] for the chain starting at
            `head_name`; just [head_name] if nothing attaches to it."""
            successor = {
                job.attached_to: job.name
                for job in self.jobs
                if getattr(job, "attached_to", "")
            }
            chain = [str(head_name)]
            cur = str(head_name)
            seen = {cur}
            while cur in successor:
                cur = successor[cur]
                if cur in seen:
                    break  # defensive: cycle (validator forbids it)
                seen.add(cur)
                chain.append(cur)
            return chain

        def get_job_chains(self) -> List[List[str]]:
            """All job chains as ordered job-name lists [head, ..., tail].
            Only chains with at least one attachment are returned (a standalone
            job is not a job chain)."""
            jobs_by_name = self._jobs_by_name()
            successor = {
                job.attached_to: job.name
                for job in self.jobs
                if getattr(job, "attached_to", "")
            }
            chains = []
            for head in successor:
                head_job = jobs_by_name.get(head)
                if head_job is None or getattr(head_job, "attached_to", ""):
                    continue  # not a head (middle of a chain, or unknown)
                chains.append(self.get_job_chain(head))
            return chains

        def job_chain_effective_runs_on(self, head_name) -> List[str]:
            """The runs_on the whole job chain runs on: the last member (in chain
            order) with promote_runs_on=True, else the head's runs_on."""
            jobs_by_name = self._jobs_by_name()
            effective = jobs_by_name[str(head_name)].runs_on
            for nm in self.get_job_chain(head_name):
                if getattr(jobs_by_name[nm], "promote_runs_on", False):
                    effective = jobs_by_name[nm].runs_on
            return effective

        def get_secret(self, name) -> Optional[Secret.Config]:
            name = str(name)
            names = []
            for secret in self.secrets:
                if secret.name == name:
                    return secret
                names.append(secret.name)
            message = (
                f"Failed to find secret [{name}] in workflow [{self.name}]. "
                f"Available workflow secrets: [{names}]"
            )
            print(f"ERROR: {message}")
            raise RuntimeError(message)

        def _enabled_workflow_config(self):
            from .settings import Settings

            return (
                self.enable_cache
                or self.enable_report
                or self.dockers
                or self.enable_merge_ready_status
                or self.pre_hooks
                # The repo snapshot is built by the Config Workflow, so a native
                # workflow needs one injected even if it enables nothing else.
                or (
                    Workflow.Engine.is_native(self.engine)
                    and Settings.ENABLE_S3_REPO_SNAPSHOT
                )
                # Submodule cache is prepared by the Config Workflow too; inject
                # one when any job needs submodules so the archive and
                # submodule_cache_hash exist for downstream restore, even if the
                # workflow enables nothing else.
                or (
                    Settings.ENABLE_SUBMODULE_CACHE
                    and any(job.needs_submodules for job in self.jobs)
                )
            )

        @dataclass
        class InputConfig:
            name: str
            description: str
            is_required: bool
            default_value: str
            options: Optional[List] = None
            is_boolean: bool = False
