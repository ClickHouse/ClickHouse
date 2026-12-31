import copy
import json
import os
from dataclasses import dataclass, field
from pathlib import PurePosixPath
from typing import Any, List, Optional

from . import Artifact
from .utils import Shell, Utils


class Job:
    @dataclass
    class CacheDigestConfig:
        include_paths: List[str] = field(default_factory=list)
        exclude_paths: List[str] = field(default_factory=list)
        # set to true if any submodule affects the job
        # (except submodules under exclude_paths)
        # a submodule listed in include_paths affects the job regardless of this flag
        with_git_submodules: bool = False

        def is_excluded(self, path: str) -> bool:
            path = os.path.normpath(path)
            for exclude in self.exclude_paths:
                exclude_norm = os.path.normpath(exclude)
                if path == exclude_norm or path.startswith(exclude_norm + os.sep):
                    return True
            return False

        def is_affected_by_submodule(self, submodule_path: str) -> bool:
            if self.is_excluded(submodule_path):
                return False
            if self.with_git_submodules:
                return True
            submodule_path = os.path.normpath(submodule_path)
            return any(
                os.path.normpath(include) == submodule_path
                for include in self.include_paths
            )

    @dataclass
    class ParamSet:
        parameter: Optional[Any] = None
        runs_on: Optional[List[str]] = None
        provides: Optional[List[str]] = None
        requires: Optional[List[str]] = None
        timeout: Optional[int] = None
        command: Optional[str] = None

    @dataclass
    class Config:
        # Job Name
        name: str

        # Machine's label to run job on. For instance [ubuntu-latest] for free gh runner
        runs_on: List[str]

        # Job Run Command
        command: str

        # Hard dependencies: Artifact.Config.name or Job.Config.name.
        # Artifacts are downloaded; for job names the artifact report is
        # downloaded. Dependencies affect job digest and filtering.
        requires: List[str] = field(default_factory=list)

        # Ordering-only dependencies (job names). The listed jobs will run
        # before this one, but nothing is downloaded and they do not affect
        # the job digest or cache key.
        run_after: List[str] = field(default_factory=list)

        # What job provides
        #   May be only `Artifact.Config.name`
        provides: List[str] = field(default_factory=list)

        timeout: int = 5 * 3600

        timeout_shell_cleanup: Optional[str] = None

        digest_config: Optional["Job.CacheDigestConfig"] = None

        run_in_docker: str = ""

        always_run: bool = False

        # If True, the job failure does not block PR merge, but the job
        # is still shown as failed in the CI report.
        allow_failure: bool = False

        # If True, the job failure is hidden entirely: the CI report shows
        # green status and the job does not block PR merge. Use for
        # experimental jobs that are not yet stable enough to be enforced.
        force_success: bool = False

        # GitHub Actions engine only: post this job as a commit status.
        # Ignored (no-op) on the Praktika engine, which always publishes
        # workflow/job status via the GitHub Checks API.
        enable_commit_status: bool = False

        enable_gh_auth: bool = False

        # If set, `GHAuth` mints this job's GitHub token by invoking this AWS
        # Lambda, overriding both `Workflow.Config.gh_auth_lambda_name` and the
        # global `Settings.GH_AUTH_LAMBDA_NAME`. Lets a single job opt into a
        # different (e.g. more privileged) token scope than the rest of its
        # workflow. The runner role must be granted `lambda:InvokeFunction` on
        # the named Lambda.
        gh_auth_lambda_name: str = ""
        # Job-level `concurrency.group` with `queue: max`: jobs of any workflow with the same group run one at a time, none is cancelled.
        concurrency_group: str = ""

        # If False, `actions/checkout` is generated with
        # `persist-credentials: false`, so the workflow token is not written
        # into the local git config (`http.<server>/.extraheader`). Set it for
        # a job that runs untrusted code in the checkout and must not leave a
        # GitHub credential within its reach; its plain `git fetch` runs
        # unauthenticated, and anything privileged has to mint its own token
        # with an explicit `GHAuth.auth(...)` call after the untrusted code
        # has run. `enable_gh_auth` is refused together with this flag: it
        # authenticates `gh` in the runner before the job command starts and
        # would hand the untrusted code the very credential this flag keeps
        # out of its reach.
        checkout_persist_credentials: bool = True

        # If a job Result contains multiple sub-results, and only a specific sub-result should be sent to CIDB, set its name here.
        result_name_for_cidb: str = ""

        parameter: Any = None

        # Per-job secrets (exported only for this job, not all jobs in the workflow)
        secrets: list = field(default_factory=list)

        # If True, runner.py restores the submodule cache from S3 before the job starts
        needs_submodules: bool = False

        # List of commands to call before job starts
        pre_hooks: List[str] = field(default_factory=list)

        # List of commands to call after job completes
        post_hooks: List[str] = field(default_factory=list)

        # Job chain: name of the job this one is attached to (its predecessor in
        # the chain). A job chain is a chain of jobs pinned to a single runner and
        # run back-to-back with no cleanup in between. Empty = not attached.
        # Native engines only (not GH_ACTIONS). See docs/job-chains.md.
        attached_to: str = ""

        # Job chain: if True, this member promotes its own `runs_on` as the whole
        # job chain's runner. The last promoted member in chain order wins; if no
        # member promotes, the head's `runs_on` is used.
        promote_runs_on: bool = False

        # Job chain: additional (job_name, attach_to_name, promote_runs_on) links
        # declared by this member's `attach_to(...)` call for predecessors earlier
        # than the immediate one (a multi-level prefix). They let the whole
        # predecessor chain, including Praktika-native jobs (Config/Docker) that
        # aren't in `jobs` and can't call attach_to() themselves, be configured
        # from a single member. Applied to the mangled workflow by mangle.py once
        # the native jobs exist. Empty for a plain single-predecessor attach.
        job_chain_links: List[tuple] = field(default_factory=list)

        # Free-form per-job extension bag for opt-in behaviours the framework reads
        # but that are not worth a dedicated field. Recognised keys:
        #   "allow_oom_process_re": a regex (or list of regexes) matched against the comm of
        #     each OOM-killed process; when every job-relevant OOM victim matches,
        #     the runner keeps the job's own verdict instead of promoting it to
        #     ERROR. `True`/"*" tolerates any process. For jobs that expect a
        #     cgroup OOM (e.g. sanitizer fuzzers whose shadow memory blows the
        #     cgroup independently of the server's own limit).
        ext: dict = field(default_factory=dict)

        def __post_init__(self):
            # `enable_gh_auth` pre-authenticates `gh` before the job command
            # starts, which recreates exactly the credential exposure that
            # `checkout_persist_credentials=False` exists to prevent.
            assert self.checkout_persist_credentials or not self.enable_gh_auth, (
                f"Job [{self.name}]: checkout_persist_credentials=False keeps "
                f"GitHub credentials away from the untrusted code the job runs, "
                f"and enable_gh_auth=True would hand them right back by "
                f"pre-authenticating gh before the job starts; mint a token "
                f"with an explicit GHAuth.auth(...) call after the untrusted "
                f"phase instead"
            )

        def parametrize(self, *param_sets: "Job.ParamSet"):
            res = []
            for param_set in param_sets:
                obj = copy.deepcopy(self)
                assert (
                    not obj.provides
                ), "Job.Config.provides must be empty for parametrized jobs"
                if param_set.command:
                    obj.command = param_set.command
                if param_set.parameter:
                    obj.parameter = param_set.parameter
                    if not param_set.command:
                        obj.command = obj.command.format(PARAMETER=param_set.parameter)
                if param_set.runs_on:
                    obj.runs_on = param_set.runs_on
                if param_set.timeout:
                    obj.timeout = param_set.timeout
                if param_set.provides:
                    assert (
                        not obj.provides
                    ), "Job.Config.provides must be empty for parametrized jobs"
                    obj.provides = param_set.provides
                if param_set.requires:
                    assert (
                        not obj.requires
                    ), "Job.Config.requires and parametrize(requires=...) are both set"
                    obj.requires = param_set.requires
                obj.name = obj.get_job_name_with_parameter()
                res.append(obj)
            return res

        def get_job_name_with_parameter(self):
            name, parameter, runs_on = self.name, self.parameter, self.runs_on
            res = name
            name_params = []
            if parameter:
                if isinstance(parameter, list) or isinstance(parameter, dict):
                    name_params.append(json.dumps(parameter))
                else:
                    name_params.append(parameter)
            elif runs_on:
                assert isinstance(runs_on, list)
                name_params.append(json.dumps(runs_on))
            else:
                assert False
            if name_params:
                name_params = [str(param) for param in name_params]
                res += f" ({', '.join(name_params)})"

            self.name = res
            return res

        def __repr__(self):
            return self.name

        def copy(self):
            """
            To create an instant copy of a job config used in multiple workflows
            :return: Job.Config
            """
            return copy.deepcopy(self)

        def set_name(self, name):
            res = copy.deepcopy(self)
            res.name = name
            return res

        def set_requires(self, job, reset=False):
            res = copy.deepcopy(self)
            if not (isinstance(job, list) or isinstance(job, tuple)):
                job = [job]
            if reset:
                res.requires = []
            for job_ in job:
                if isinstance(job_, str):
                    res.requires.append(job_)
                elif isinstance(job_, Job.Config):
                    res.requires.append(job_.name)
                else:
                    Utils.raise_with_error(f"Invalid dependency type [{job_}]")
            return res

        def set_run_after(self, job, reset=False):
            res = copy.deepcopy(self)
            if not (isinstance(job, list) or isinstance(job, tuple)):
                job = [job]
            if reset:
                res.run_after = []
            for job_ in job:
                if isinstance(job_, str):
                    res.run_after.append(job_)
                elif isinstance(job_, Job.Config):
                    res.run_after.append(job_.name)
                else:
                    Utils.raise_with_error(f"Invalid dependency type [{job_}]")
            return res

        def attach_to(self, job, promote_runs_on=False):
            """
            Attach this job to `job` so both run on the same runner, back-to-back,
            with no cleanup in between (a "job chain"). This one call can configure
            the whole predecessor chain from a single member — including
            Praktika-native jobs (Config Workflow, the Docker builds) that are
            injected during mangle and so can't call attach_to() themselves.

            `job` — this job's predecessor(s). A single Job.Config/name is the
            immediate predecessor. An ordered LIST [head, ..., immediate_pred] also
            wires the earlier links (prefix[i] attaches to prefix[i-1]), so a
            member can pull native predecessors in front of it, e.g.
            attach_to(["Config Workflow", "Dockers Build (arm)"]) ->
            Config -> Docker -> self.

            `promote_runs_on=True` promotes this member's `runs_on` as the whole
            job chain's runner; the last promoted member in chain order wins, and if
            no member promotes the head's `runs_on` is used.

            A job chain is a single trust domain: members share one home / `gh`
            credential store with no cleanup between them, so once any member sets
            `enable_gh_auth=True` every later member can use that token. Only chain
            members you'd grant the same GitHub credentials (accepted limitation —
            see docs/job-chains.md).

            Native engines only (not GH_ACTIONS). See docs/job-chains.md.
            """

            def _name(j):
                if isinstance(j, Job.Config):
                    return j.name
                if isinstance(j, str):
                    return j
                Utils.raise_with_error(f"Invalid attach_to target [{j}]")

            res = copy.deepcopy(self)
            preds = [_name(j) for j in (job if isinstance(job, list) else [job])]
            if not preds:
                Utils.raise_with_error(f"Job [{res.name}]: attach_to needs a target")
            # The immediate predecessor is the last element; earlier ones form an
            # ordered prefix chained among themselves.
            res.attached_to = preds[-1]
            res.promote_runs_on = promote_runs_on
            links = list(res.job_chain_links)
            for i in range(1, len(preds)):
                links.append((preds[i], preds[i - 1], False))
            res.job_chain_links = links
            return res

        def set_provides(self, artifact_name, reset=False):
            res = copy.deepcopy(self)
            if not (
                isinstance(artifact_name, list) or isinstance(artifact_name, tuple)
            ):
                artifact_name = [artifact_name]
            if reset:
                res.provides = []
            for artifact_name_ in artifact_name:
                if isinstance(artifact_name_, str):
                    res.provides.append(artifact_name_)
                elif isinstance(artifact_name_, Artifact.Config):
                    res.provides.append(artifact_name_.name)
                else:
                    Utils.raise_with_error(
                        f"Invalid artifact type {type(artifact_name_)} for [{artifact_name_}]"
                    )
            return res

        def set_runs_on(self, runs_on):
            res = copy.deepcopy(self)
            res.runs_on = runs_on
            return res

        def set_command(self, command):
            res = copy.deepcopy(self)
            res.command = command
            return res

        def unset_provides(self, artifact_keyword):
            """
            removes artifact matching artifact_keyword
            :param artifact_keyword:
            :return: copied and modified Job.Config instance
            """
            res = copy.deepcopy(self)
            provides_res = []
            for artifact in res.provides:
                if artifact_keyword.lower() not in artifact.lower():
                    provides_res.append(artifact)
            res.provides = provides_res
            return res

        def set_allow_failure(self, value=True):
            res = copy.deepcopy(self)
            res.allow_failure = value
            return res

        def set_allow_merge_on_failure(self, value=True):
            return self.set_allow_failure(value)

        def set_post_hooks(self, post_hooks):
            res = copy.deepcopy(self)
            res.post_hooks = post_hooks
            return res

        def set_digest_config(self, digest_config):
            res = copy.deepcopy(self)
            res.digest_config = digest_config
            return res

        def set_timeout(self, timeout):
            res = copy.deepcopy(self)
            res.timeout = timeout
            return res

        @staticmethod
        def get_job(job_configs, job_name):
            for job in job_configs:
                if job.name == job_name:
                    return job
            raise RuntimeError(f"Failed to find job [{job_name}] in [{job_configs}]")

        def get_docker_image_name(self):
            return self.run_in_docker.split("+")[0] if self.run_in_docker else ""

        def is_affected_by(self, changed_files: List[str]) -> bool:
            if changed_files is None:
                return True
            if len(changed_files) == 0:
                return False
            if not self.digest_config:
                return True
            normalized_files = [os.path.normpath(f) for f in changed_files]

            # Check all other include/exclude logic
            for file in normalized_files:
                # Check if excluded
                for exclude in self.digest_config.exclude_paths:
                    exclude_norm = os.path.normpath(exclude)
                    if file == exclude_norm or file.startswith(exclude_norm + os.sep):
                        break
                else:
                    # Check if included
                    for include in self.digest_config.include_paths:
                        include_norm = os.path.normpath(include)
                        if PurePosixPath("/" + file).match(
                            "/" + include_norm
                        ) or file.startswith(include_norm + os.sep):
                            return True

            # Optionally check for submodule changes
            if self.digest_config.with_git_submodules:
                try:
                    if not hasattr(Job.Config, "_submodule_paths_cache"):
                        Job.Config._submodule_paths_cache = Shell.get_output(
                            command="git config --file .gitmodules --get-regexp path | awk '{print $2}'",
                            verbose=True,
                        )
                    if any(
                        file in Job.Config._submodule_paths_cache
                        and not self.digest_config.is_excluded(file)
                        for file in normalized_files
                    ):
                        return True
                except Exception as e:
                    print(f"Warning: failed to check git submodules: {e}")

            return False
