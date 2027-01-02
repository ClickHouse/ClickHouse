import dataclasses
import datetime
import glob
import hashlib
import json
import os
import re
import shlex
import site
import shutil
import tempfile
import sys
import textwrap
import threading
import traceback
from pathlib import Path, PurePosixPath
from typing import Optional, Set
from urllib.parse import unquote, urlparse

from ._environment import _Environment
from .artifact import Artifact
from .digest import Digest
from .docker import (  # noqa: F401  - re-exported: the pull policy moved to docker.py
    _IMAGE_PULL_RETRIES,
    _IMAGE_PULL_RETRY_ERRORS,
    _IMAGE_PULL_TIMEOUT_S,
    Docker,
)
from .event import EventFeed
from .gh import GH
from .gh_auth import GHAuth
from .hook_cache import CacheRunnerHooks
from .hook_html import HtmlRunnerHooks
from .host_metrics import HostMetricsCollector
from .info import Info
from .native_jobs import _check_and_link_open_issues, _is_praktika_job
from .result import Result, ResultInfo
from .runtime import RunConfig
from .s3 import S3
from .settings import Settings
from .usage import ComputeUsage, PipelineUtilization, StorageUsage
from .utils import Shell, TeePopen, Utils
from .workflow import Workflow

_WRAP_WIDTH = 160
_TIMESTAMP_INDENT = len(
    datetime.datetime(2000, 1, 1).strftime("[%Y-%m-%d %H:%M:%S] ")
)


def _job_python_env() -> dict:
    env = os.environ.copy()

    # The native-job subprocess (``python3 -m praktika.native_jobs ...``) must
    # import the SAME praktika that is running right now. Under the PYTHONPATH
    # runtime model the controller runs praktika straight from the checkout with
    # no per-task install (see venv_manager.resolve_praktika_runtime), so the base
    # venv's site-packages can hold a STALE leftover copy. Anchor on the executing
    # package's root (the parent of this ``praktika/`` package) and put it first,
    # so the native job resolves to the same tree as its parent runner rather than
    # the installed copy. When praktika itself runs from site-packages this root is
    # already site-packages, so it is a no-op in that mode.
    runtime_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

    # Keep the runtime environment ahead of the checkout. Jobs reference their
    # config as ``ci.*`` modules, so only the repo root ("."; the parent of the
    # ``ci`` package) belongs on PYTHONPATH — NOT "./ci". Putting "./ci" on the
    # path makes a bare ``import praktika`` resolve to the repo's vendored
    # ``ci/praktika`` copy (often stale) instead of the installed package. This
    # matches the GH Actions path (see yaml_generator: ``export PYTHONPATH=.``).
    site_paths = []
    if hasattr(site, "getsitepackages"):
        site_paths.extend(site.getsitepackages())
    if hasattr(site, "getusersitepackages"):
        site_paths.append(site.getusersitepackages())

    pythonpath_entries = [runtime_root]
    for entry in site_paths:
        if entry and entry not in pythonpath_entries:
            pythonpath_entries.append(entry)

    if "." not in pythonpath_entries:
        pythonpath_entries.append(".")

    for entry in (env.get("PYTHONPATH") or "").split(os.pathsep):
        if not entry:
            continue
        if entry not in pythonpath_entries:
            pythonpath_entries.append(entry)
    env["PYTHONPATH"] = os.pathsep.join(pythonpath_entries)
    env["PYTHONSAFEPATH"] = "1"
    return env


def _praktika_package_dir() -> str:
    # Use the installed package location, not the checkout root. In a
    # production runner this points at the system path that contains the
    # praktika package the host is actually using.
    return str(Path(__file__).resolve().parent)


def _staged_praktika_package_dir() -> str:
    package_dir = Path(_praktika_package_dir())
    stage_root = Path("/private/tmp") if sys.platform == "darwin" else Path(tempfile.gettempdir())
    stage_root = stage_root / "praktika-docker-packages"
    stage_root.mkdir(parents=True, exist_ok=True)

    # Keep the staged path stable per installed package location and a coarse
    # content freshness signal so repeated job runs reuse the same mirror.
    package_stat = package_dir.stat()
    cache_key = hashlib.sha1(
        f"{package_dir.resolve().as_posix()}:{package_stat.st_mtime_ns}".encode()
    ).hexdigest()[:16]
    staged_site_packages = stage_root / f"site-packages-{cache_key}"
    staged_package = staged_site_packages / "praktika"
    if not staged_package.exists():
        staged_site_packages.mkdir(parents=True, exist_ok=True)
        shutil.copytree(package_dir, staged_package)
    return str(staged_site_packages)


def _should_post_commit_status(workflow):
    return not Workflow.Engine.is_native(workflow.engine)


class _TimestampedStream:
    """Prepends a [YYYY-MM-DD HH:MM:SS] timestamp to each output line."""

    def __init__(self, stream):
        self._stream = stream
        self._at_line_start = True

    def write(self, data):
        if not data:
            return
        parts = data.split("\n")
        for i, part in enumerate(parts):
            is_last = i == len(parts) - 1
            if self._at_line_start and part:
                ts = datetime.datetime.now().strftime("[%Y-%m-%d %H:%M:%S] ")
                self._stream.write(ts + part)
            elif part:
                self._stream.write(part)
            if not is_last:
                self._stream.write("\n")
                self._at_line_start = True
            else:
                self._at_line_start = not part

    def flush(self):
        self._stream.flush()

    def __getattr__(self, name):
        return getattr(self._stream, name)


class _TeeStream:
    """Writes to a terminal stream (with line wrapping) and a log file (without wrapping)."""

    def __init__(self, terminal, log, subsequent_indent=0):
        self._terminal = terminal
        self._log = log
        self._subsequent_indent = " " * subsequent_indent
        self._at_line_start = True

    def write(self, data):
        if not data:
            return
        self._log.write(data)
        parts = data.split("\n")
        for i, part in enumerate(parts):
            is_last = i == len(parts) - 1
            if self._at_line_start and part:
                self._terminal.write(
                    textwrap.fill(
                        part,
                        width=_WRAP_WIDTH,
                        subsequent_indent=self._subsequent_indent,
                        break_long_words=False,
                        break_on_hyphens=False,
                        expand_tabs=False,
                        replace_whitespace=False,
                        drop_whitespace=False,
                    )
                )
            elif part:
                self._terminal.write(part)
            if not is_last:
                self._terminal.write("\n")
                self._at_line_start = True
            else:
                self._at_line_start = not part

    def flush(self):
        self._terminal.flush()
        self._log.flush()

    def __getattr__(self, name):
        return getattr(self._terminal, name)


class _BackgroundImagePull:
    """Pulls the job image while the pre-run downloads artifacts and restores submodules."""

    def __init__(self, image):
        self.image = image
        self.retries = []
        # Daemon: a job that fails before its run does not wait for an image it never uses.
        self._thread = threading.Thread(target=self._pull, name="image-pull", daemon=True)
        self._thread.start()

    def _pull(self):
        # A present image needs no registry. Non-fatal: local-only images have no pull.
        if not Shell.check(f"docker image inspect {self.image}", verbose=False):
            Docker.pull_image(self.image, on_retry=lambda *retry: self.retries.append(retry))

    def wait(self):
        self._thread.join()
        return self.retries


class Runner:
    # The reason for a failed pre-run, reported instead of the generic error when set.
    _pre_run_error = None

    @staticmethod
    def generate_local_run_environment(workflow, job, pr=None, sha=None, branch=None):
        print("WARNING: Generate dummy env for local test")
        Shell.check(f"mkdir -p {Settings.TEMP_DIR}", strict=True)
        os.environ["JOB_NAME"] = job.name
        os.environ["CHECK_NAME"] = job.name
        assert (bool(pr) ^ bool(branch)) or (not pr and not branch)
        pr = pr or -1
        if branch:
            pr = 0
        digest_dockers = {}
        for docker in workflow.dockers:
            digest_dockers[docker.name] = Digest().calc_docker_digest(
                docker, workflow.dockers
            )
        workflow_config = RunConfig(
            name=workflow.name,
            digest_jobs={},
            digest_dockers=digest_dockers,
            sha="",
            cache_success=[],
            cache_success_base64=[],
            cache_artifacts={},
            cache_jobs={},
            filtered_jobs={},
            submodule_cache_hash="",
            custom_data={},
        )
        # Extract repository name from git remote (format: owner/repo)
        repo_url = Shell.get_output("git config --get remote.origin.url")
        repo_name = ""
        if repo_url:
            repo_name = GH._repo_name_from_git_remote_url(repo_url)

        _Environment(
            WORKFLOW_NAME=workflow.name,
            JOB_NAME=job.name,
            REPOSITORY=repo_name,
            BRANCH=branch,
            SHA=sha or Shell.get_output("git rev-parse HEAD"),
            PR_NUMBER=pr if not branch else 0,
            EVENT_TYPE=workflow.event,
            JOB_OUTPUT_STREAM="",
            EVENT_FILE_PATH="",
            CHANGE_URL="",
            COMMIT_URL="",
            BASE_BRANCH="",
            RUN_URL="",
            RUN_ID="",
            INSTANCE_ID="",
            INSTANCE_TYPE="",
            INSTANCE_LIFE_CYCLE="",
            LOCAL_RUN=True,
            WORKFLOW_START_TIME=Utils.timestamp(),
            PR_BODY="",
            PR_TITLE="",
            USER_LOGIN="",
            FORK_NAME="",
            PR_LABELS=[],
            EVENT_TIME="",
            WORKFLOW_CONFIG=workflow_config,
            # Mirror _setup_env: a job body may read its own configuration (e.g. to
            # derive an output filename from `provides`), which is None here otherwise.
            JOB_CONFIG=job,
        ).dump()

        # TODO: push change-filtering is not wired up. GH.get_changed_file_statuses()
        # already supports the push range (it reads PUSH_BEFORE_SHA and walks
        # before..head via _get_push_file_statuses), but this store step is gated to
        # pr > 0, so native push Config jobs reach check_affected_jobs() with no
        # changed_files in JOB_KV_DATA and fail open — every job runs instead of
        # filtering on before..head_sha. To enable, also fetch/store statuses when
        # info.is_push_event and PUSH_BEFORE_SHA is set.
        if pr and pr > 0:
            changed_file_statuses = GH.get_changed_file_statuses()
            if changed_file_statuses is not None:
                info = Info()
                changed_files = GH.changed_files_from_statuses(changed_file_statuses)
                added_files = GH.added_files_from_statuses(changed_file_statuses)
                print(
                    f"Storing {len(changed_file_statuses)} changed file statuses in JOB_KV_DATA"
                )
                info.store_kv_data("changed_file_statuses", changed_file_statuses)
                print(f"Storing {len(changed_files)} changed files in JOB_KV_DATA")
                info.store_kv_data("changed_files", changed_files)
                print(f"Storing {len(added_files)} added files in JOB_KV_DATA")
                info.store_kv_data("added_files", added_files)
            else:
                print("WARNING: Failed to fetch changed file metadata for PR")

        Result.create_from(name=job.name, status=Result.Status.PENDING).dump()

    def _setup_env(self, _workflow, job):
        # source env file to write data into fs (workflow config json, workflow status json)
        Shell.check(f". {Settings.ENV_SETUP_SCRIPT}", verbose=True, strict=True)

        # parse the same env script and apply envs from python so that this process sees them
        with open(Settings.ENV_SETUP_SCRIPT, "r") as f:
            content = f.read()
        export_pattern = re.compile(
            r"export (\w+)=\$\(cat<<\'EOF\'\n(.*?)EOF\n\)", re.DOTALL
        )
        matches = export_pattern.findall(content)
        for key, value in matches:
            value = value.strip()
            os.environ[key] = value
            print(f"Set environment variable {key}.")

        if (
            job.name == Settings.CI_CONFIG_JOB_NAME
            or _workflow.jobs[0].name != Settings.CI_CONFIG_JOB_NAME
        ):
            # Settings.CI_CONFIG_JOB_NAME initializes the workflow environment by reading it
            # directly from the GitHub context. For workflows without this config job, each
            # job reads the environment from the GitHub context independently.
            print("Read GH Environment from GH context")
            env = _Environment.from_env()
        else:
            print("Read GH Environment from workflow data")
            env = _Environment.from_workflow_data()
        env.JOB_KV_DATA_BASE_KEYS = list(env.JOB_KV_DATA.keys())
        env.JOB_NAME = job.name
        os.environ["JOB_NAME"] = job.name
        os.environ["CHECK_NAME"] = job.name
        env.JOB_CONFIG = job
        env.dump()
        print(env)

        return 0

    @staticmethod
    def _last_upload_names(s3_dir, provided_by) -> Optional[Set[str]]:
        """File names of the provider's last upload to s3_dir, None if its report is unreadable.

        Uploads never delete, so s3_dir also holds files of the provider's earlier runs.
        """
        report_name = f"artifact_report_{Utils.normalize_string(provided_by)}.json"
        with tempfile.TemporaryDirectory() as tmp_dir:
            if not S3.copy_file_from_s3(
                s3_path=f"{s3_dir}{report_name}", local_path=tmp_dir, no_strict=True
            ):
                return None
            try:
                with open(Path(tmp_dir) / report_name, "r", encoding="utf-8") as f:
                    urls = json.load(f)["build_urls"]
            except (OSError, ValueError, KeyError, TypeError):
                return None
        if not isinstance(urls, list) or not all(isinstance(u, str) for u in urls):
            return None
        return {unquote(PurePosixPath(urlparse(u).path).name) for u in urls}

    def _pre_run(self, workflow, job, local_job_run=False):
        if job.name == Settings.CI_CONFIG_JOB_NAME:
            GH.print_actions_debug_info()
        # --ignore-submodules=dirty: skip the nested per-submodule work-tree scan
        # (159 submodules / ~700k files in this repo), which added 40-75s to each
        # build job's state note. Still reports every superproject change and any
        # submodule whose checked-out commit moved; nothing parses these notes.
        dirty = (
            Shell.get_output(
                "git status --short --ignore-submodules=dirty", verbose=False
            )
            or ""
        )
        if dirty:
            print(f"NOTE: Dirty repo state before job start:\n{dirty}")
        else:
            print("NOTE: Repo state is clean before job start")
        env = _Environment.get()

        # Job chain: announce that this job runs as part of a chain pinned to one
        # runner with a shared, un-cleaned ci/tmp. Logged once per member at its
        # start (each member runs as its own `praktika orchestrate job`).
        # See docs/job-chains.md.
        job_chain = workflow.get_job_chain(
            workflow.job_chain_head_name(job.name)
        )
        if len(job_chain) > 1:
            role = "head" if workflow.is_job_chain_head(job.name) else "member"
            print(
                f"NOTE: job [{job.name}] is a job chain {role} "
                f"(chain: {' -> '.join(job_chain)}); runs on the head's "
                f"runner with a shared ci/tmp and no cleanup between members"
            )

        result = Result(
            name=job.name,
            status=Result.Status.RUNNING,
            start_time=Utils.timestamp(),
        )
        if env.WORKFLOW_JOB_DATA:
            result.add_ext_key_value("run_url", Info().get_job_url())
        result.dump()

        if not local_job_run:
            if workflow.enable_report and job.name != Settings.CI_CONFIG_JOB_NAME:
                print("Update Job and Workflow Report")
                HtmlRunnerHooks.pre_run(workflow, job)

        if job.requires and not _is_praktika_job(job.name):
            print("Download required artifacts")
            required_artifacts = []
            job_names_with_provides = {
                j.name for j in workflow.jobs if j.provides
            }
            for requires_artifact_name in job.requires:
                for artifact in workflow.artifacts:
                    if (
                        artifact.name == requires_artifact_name
                        and artifact.type == Artifact.Type.S3
                    ):
                        required_artifacts.append(artifact)
                        break
                else:
                    if requires_artifact_name in job_names_with_provides:
                        print(
                            f"Artifact report for [{requires_artifact_name}] will be downloaded"
                        )
                        required_artifacts.append(
                            Artifact.Config(
                                name=requires_artifact_name,
                                type=Artifact.Type.PHONY,
                                path=f"artifact_report_{Utils.normalize_string(requires_artifact_name)}.json",
                                _provided_by=requires_artifact_name,
                            )
                        )

            print(f"--- Job requires s3 artifacts [{required_artifacts}]")
            if workflow.enable_cache:
                prefixes = CacheRunnerHooks.pre_run(
                    _job=job, _workflow=workflow, _required_artifacts=required_artifacts
                )
            else:
                prefixes = [env.get_s3_prefix()] * len(required_artifacts)
            missing_artifacts = []
            # Job chain: an artifact produced by an EARLIER member of this job's
            # job chain that ACTUALLY RAN on this runner was generated in the shared,
            # un-cleaned ci/tmp (same runner, no clean between members), so it is
            # already on local disk at the path the producing job wrote it. Skip the
            # download entirely — there is NO S3 fallback for such artifacts: it is
            # the consuming job script's responsibility to read it from its known
            # workspace location rather than from INPUT_DIR.
            #
            # A predecessor that did NOT run here — cache/filter-skipped, or ran on a
            # different runner before an infra-resume on a fresh ci/tmp — has its
            # output only in S3 and must still download. The chain driver records the
            # members it ran in `job_chain_ran.json`. See docs/job-chains.md.
            idx = job_chain.index(job.name) if job.name in job_chain else 0
            job_chain_predecessors = set(job_chain[:idx])
            job_chain_ran = set()
            if job_chain_predecessors:
                ran_path = Path(Settings.TEMP_DIR) / "job_chain_ran.json"
                if ran_path.is_file():
                    try:
                        with open(ran_path, "r", encoding="utf-8") as f:
                            job_chain_ran = set(json.load(f) or [])
                    except Exception:
                        job_chain_ran = set()
            for artifact, prefix in zip(required_artifacts, prefixes):
                if (
                    artifact._provided_by in job_chain_predecessors
                    and artifact._provided_by in job_chain_ran
                ):
                    print(
                        f"NOTE: artifact [{artifact.name}] is provided by job chain "
                        f"member [{artifact._provided_by}] which ran on this runner — "
                        f"already materialized in the workspace; skipping download "
                        f"(the job script reads it from its workspace location)"
                    )
                    continue
                if artifact.compress_zst:
                    assert not isinstance(
                        artifact.path, (tuple, list)
                    ), "Not yes supported for compressed artifacts"
                    # Do not mutate the shared Artifact.Config.path: multiple chain
                    # members/jobs can consume the same artifact object, and mutating
                    # it again would append ".zst" a second time (double suffix,
                    # wrong S3 key).
                    download_path = f"{Path(artifact.path).name}.zst"
                else:
                    download_path = artifact.path

                if isinstance(download_path, (tuple, list)):
                    artifact_paths = download_path
                else:
                    artifact_paths = [download_path]

                for artifact_path in artifact_paths:
                    if "*" in artifact_path:
                        s3_path = f"{Settings.S3_ARTIFACT_BUCKET}/{prefix}/{Utils.normalize_string(artifact._provided_by)}/"
                        include_pattern = Path(artifact_path).name
                        assert "*" in include_pattern
                        names = self._last_upload_names(
                            s3_path, artifact._provided_by
                        )
                        if names is None:
                            print(
                                f"ERROR: no readable artifact report for [{artifact._provided_by}] at [{s3_path}]"
                            )
                            downloaded = False
                        else:
                            matched = sorted(
                                n for n in names if Path(n).match(include_pattern)
                            )
                            downloaded = bool(matched) and all(
                                S3.copy_file_from_s3(
                                    s3_path=s3_path + n,
                                    local_path=Settings.INPUT_DIR,
                                )
                                for n in matched
                            )
                    else:
                        s3_path = f"{Settings.S3_ARTIFACT_BUCKET}/{prefix}/{Utils.normalize_string(artifact._provided_by)}/{Path(artifact_path).name}"
                        downloaded = S3.copy_file_from_s3(
                            s3_path=s3_path,
                            local_path=Settings.INPUT_DIR,
                        )
                    if not downloaded:
                        # A missing artifact report is tolerated: its consumers check
                        # whether the file exists. A missing build artifact means the
                        # providing job did not finish (e.g. its runner was lost), and
                        # running the job without it only fails later with a misleading
                        # error, so fail the pre-run right away.
                        if artifact.type == Artifact.Type.S3 and not artifact.optional:
                            missing_artifacts.append(
                                f"[{artifact.name}] from [{artifact._provided_by}] at [{s3_path}]"
                            )
                        continue

                    if artifact.compress_zst:
                        Utils.decompress_file(Path(Settings.INPUT_DIR) / artifact_path)

            if missing_artifacts:
                self._pre_run_error = (
                    "Required artifacts are not found in S3, the job that provides them"
                    " probably did not finish: " + ", ".join(missing_artifacts)
                )
                print(f"ERROR: {self._pre_run_error}")
                return 1

        if not local_job_run and job.needs_submodules and Settings.ENABLE_SUBMODULE_CACHE:
            self._restore_submodule_cache()

        return 0

    @staticmethod
    def _job_docker_image(job):
        name = job.run_in_docker.split("+")[0]
        if ":" in name:
            return name
        tag = RunConfig.from_workflow_data().digest_dockers[name]
        if Utils.is_arm():
            return f"{name}:{tag}_arm"
        if Utils.is_amd():
            return f"{name}:{tag}_amd"
        raise RuntimeError("Unsupported CPU architecture")

    @staticmethod
    def _restore_submodule_cache():
        try:
            wf_config = RunConfig.from_workflow_data()
            cache_hash = wf_config.submodule_cache_hash
            if not cache_hash:
                print("NOTE: No submodule cache hash in workflow config, skipping restore")
                return
            s3_path = f"{Settings.CACHE_S3_PATH}/submodules/{cache_hash}.tar.zst"
            local_archive = f"{Settings.TEMP_DIR}/submodules_{cache_hash}.tar.zst"
            print(f"Restoring submodule cache: {s3_path}")
            S3.copy_file_from_s3(s3_path=s3_path, local_path=local_archive, no_strict=True)
            if Path(local_archive).exists():
                if Shell.check(
                    f"zstd -d {local_archive} --stdout | tar -xf - -C .",
                    verbose=True,
                ):
                    Shell.check(f"rm -f {local_archive}")
                    print("Submodule cache restored successfully")
                else:
                    print("WARNING: Submodule cache extraction failed, cleaning up")
                    Shell.check("rm -rf .git/modules")
                    Shell.check(f"rm -f {local_archive}")
            else:
                print("WARNING: Submodule cache download failed, will clone from GitHub")
        except Exception as e:
            print(f"WARNING: Submodule cache restore failed: {e}, will clone from GitHub")
            traceback.print_exc()

    # Signature left when the host docker daemon dies mid-run: the daemon
    # connection is canceled while the main test container is still running, so
    # the container returns exit 125 and the job is truncated with all
    # already-executed tests OK. This is a runner-host infra event, so the job
    # should be re-run on a fresh runner rather than reddening the merge check.
    #
    # Require the cancellation-specific conjunction, NOT any single fragment: a
    # deterministic docker-connectivity regression such as
    # "Cannot connect to the Docker daemon at unix:///var/run/docker.sock" also
    # exits 125 and leaves the result unfinished, but is a real regression that
    # must surface rather than being retried forever. Both markers together only
    # appear when a live container's daemon connection is torn down mid-run.
    _DOCKER_DAEMON_DEATH_LOG_SIGNATURES = (
        "Error waiting for container: Canceled",
        "grpc: the client connection is closing",
    )

    @classmethod
    def _is_docker_daemon_death(cls, exit_code, log_tail):
        if exit_code != 125 or not log_tail:
            return False
        return all(sig in log_tail for sig in cls._DOCKER_DAEMON_DEATH_LOG_SIGNATURES)

    @classmethod
    def _label_infra_on_docker_daemon_death(
        cls, result, exit_code, log_tail, timeout_exceeded
    ):
        """Label a truncated daemon-death run infra. Returns True if labeled."""
        if timeout_exceeded or not cls._is_docker_daemon_death(exit_code, log_tail):
            return False
        print(
            "NOTE: job truncated by a docker daemon failure - "
            "labeling as infrastructure error for auto-retry"
        )
        # Append the bare label string rather than the dict `set_label` stores:
        # every reader of `ext["labels"]` accepts the string form.
        labels = result.ext.setdefault("labels", [])
        if Result.Label.INFRA not in labels:
            labels.append(Result.Label.INFRA)
        return True

    @classmethod
    def _finalize_job_result(
        cls, job, process, exit_code, host_metrics, enable_exit_code_result=False
    ):
        """Read the job result, classify a failed run, and persist it."""
        result = Result.from_fs(job.name)
        if host_metrics:
            result.add_ext_key_value("metrics", host_metrics)
            # Flag over/under-utilized runners, but not for skipped jobs -
            # they did no real work, so their metrics are meaningless.
            if not result.is_skipped():
                for label, hint in HostMetricsCollector.classify(host_metrics):
                    result.set_label(label, hint=hint)
            if host_metrics.get("oom_kill"):
                oom_should_fail = cls._attach_oom_evidence(
                    result,
                    int(host_metrics["oom_kill"]),
                    allow_oom_process_re=(getattr(job, "ext", None) or {}).get("allow_oom_process_re"),
                )
                # A job-relevant OOM kill fails the job, regardless of exit code:
                # "exit 0 despite an OOM" is exactly the silent failure we're
                # surfacing (an OK Result may have been persisted before a
                # teardown OOM, or a wrapper may swallow an OOM-killed worker).
                # The exit-code block below is a no-op once a Result
                # is_completed(), so force it here. Preserve an already-failed
                # status; promote OK / still-running to ERROR. (oom_kill is the
                # machine-wide /proc/vmstat counter, so a memory-cgroup kill of
                # an unrelated co-tenant - e.g. a host security sensor hitting
                # its own cgroup limit - still bumps it; _attach_oom_evidence
                # reads the kernel log and returns False for such kills so they
                # are surfaced as a warning without failing the job.) A job that
                # declares ext["allow_oom_process_re"] and whose every OOM victim matches it
                # keeps its own verdict (see _attach_oom_evidence).
                if oom_should_fail and (not result.is_completed() or result.is_ok()):
                    result.set_status(Result.Status.ERROR)
        if exit_code != 0:
            if not result.is_completed():
                # Read the tail up front so a docker daemon death (exit 125 +
                # torn-down-connection signatures) is classified as infra BEFORE
                # the simple exit-code path. Otherwise enable_exit_code_result
                # workflows record it as a plain FAIL and never auto-retry.
                latest_log = process.get_latest_log(max_lines=20)
                if (
                    not process.timeout_exceeded
                    and enable_exit_code_result
                    and not cls._is_docker_daemon_death(exit_code, latest_log)
                ):
                    # Simple mode: the workflow opted out of an explicit Result,
                    # so a clean non-zero exit is a job-level FAIL, not an
                    # infra-level ERROR/KILLED. Timeouts still classify as ERROR.
                    info = f"Job exited with code [{exit_code}]"
                    print(f"NOTE: {info}")
                    result.set_status(Result.Status.FAIL).set_info(info)
                else:
                    if process.timeout_exceeded:
                        print(
                            f"WARNING: Job timed out: [{job.name}], timeout [{job.timeout}], exit code [{exit_code}]"
                        )
                        result.add_error(ResultInfo.TIMEOUT)
                    elif result.is_running():
                        info = f"Job killed, exit code [{exit_code}]"
                        print(f"ERROR: {info}")
                        result.add_error(info)
                    else:
                        info = (
                            f"Invalid status [{result.status}] for exit code [{exit_code}]"
                        )
                        print(f"ERROR: {info}")
                        result.add_error(info)
                    result.set_status(Result.Status.ERROR)
                    result.set_info(latest_log)
                    # Must run before the dump below, or the label never reaches the
                    # result JSON that retry_infra_failures.yml reads.
                    cls._label_infra_on_docker_daemon_death(
                        result, exit_code, latest_log, process.timeout_exceeded
                    )
        result.dump()
        return result

    @staticmethod
    def _oom_kill_is_job_relevant(kernel_log):
        """Decide whether an OOM kill seen in the kernel log should fail the job.

        ``/proc/vmstat`` ``oom_kill`` is a machine-wide counter: it is bumped by
        an OOM kill in *any* memory cgroup, including a co-tenant host agent that
        hit its own cgroup limit and has nothing to do with the job. A memory
        cgroup (``constraint=CONSTRAINT_MEMCG``) kill whose victim cgroup/task
        matches ``Settings.HOST_METRICS_OOM_IGNORE_CGROUPS`` is treated as such a
        co-tenant and does not fail the job. Any kill that is not clearly a
        co-tenant - a global OOM (``CONSTRAINT_NONE``), a job-cgroup kill, or an
        unparseable line - is job-relevant, keeping the fail-closed default.
        """
        ignore = [c for c in (Settings.HOST_METRICS_OOM_IGNORE_CGROUPS or []) if c]
        if not ignore:
            return True
        oom_lines = [ln for ln in kernel_log.splitlines() if "oom-kill:constraint=" in ln]
        if not oom_lines:
            # Counter fired but the kernel log is missing/unparseable (e.g. no
            # journalctl access): fail closed, we cannot prove it was a co-tenant.
            return True
        for line in oom_lines:
            if "constraint=CONSTRAINT_MEMCG" not in line:
                return True  # a global/host OOM affects the job too
            if not any(token in line for token in ignore):
                return True  # a memcg kill we do not recognize as a co-tenant
        return False  # every OOM kill was an ignored co-tenant cgroup

    @staticmethod
    def _oom_victim_comms(kernel_log):
        """The comm (process) names the kernel OOM killer took, from both the
        ``oom-kill:...,task=<comm>`` and ``Killed process N (<comm>)`` lines."""
        comms = set()
        for line in kernel_log.splitlines():
            m = re.search(r"\btask=([^,\s]+)", line)
            if m:
                comms.add(m.group(1))
            m = re.search(r"Killed process\s+\d+\s+\(([^)]+)\)", line)
            if m:
                comms.add(m.group(1))
        return comms

    @staticmethod
    def _oom_all_victims_allowed(comms, allow_oom_process_re):
        """True if every OOM victim comm is tolerated by ``allow_oom_process_re`` (a regex,
        a list of regexes, or ``True``/``"*"`` for any). Fails closed on no
        identifiable victim or an unparseable pattern."""
        if not comms:
            return False
        if allow_oom_process_re is True or allow_oom_process_re == "*":
            return True
        patterns = allow_oom_process_re if isinstance(allow_oom_process_re, (list, tuple)) else [allow_oom_process_re]
        compiled = []
        for p in patterns:
            try:
                compiled.append(re.compile(p))
            except re.error:
                return False
        return all(any(rx.search(c) for rx in compiled) for c in comms)

    @classmethod
    def _attach_oom_evidence(cls, result, oom_kill_count, allow_oom_process_re=None):
        """Surface a kernel OOM kill that fired during the job.

        The host-metrics collector saw ``/proc/vmstat`` ``oom_kill`` increase
        during the run, i.e. the kernel OOM killer took a process (commonly why
        a job is killed or the box goes dark). Add a warning naming it — with
        the peak RAM from the metrics summary and the kernel's "Killed process"
        line — and attach the recent kernel log so the report explains the
        death without a separate journal/CloudWatch query. All best-effort:
        ``journalctl -k`` needs root (the controller runs the job-runner as
        root) and a journald backend; a miss just omits the attachment.

        Returns ``True`` if the kill should fail the job, ``False`` if it was an
        unrelated co-tenant (see ``_oom_kill_is_job_relevant``) or every victim is
        tolerated by the job's ``allow_oom_process_re`` pattern.
        """
        try:
            metrics = (result.ext or {}).get("metrics") or {}
        except Exception:
            metrics = {}
        peak = ""
        try:
            peaks = metrics.get("peaks") or {}
            if peaks.get("mem_gb") and metrics.get("mem_total_gb"):
                peak = f" Peak RAM {peaks['mem_gb']}/{metrics['mem_total_gb']} GB."
        except Exception:
            peak = ""
        # Scope the kernel-log scan to THIS job's run. journalctl -k returns the
        # recent kernel ring, which on a quiet runner can span hours and still hold
        # a PRIOR job's OOM; _oom_kill_is_job_relevant treats any non-ignored line
        # it sees as current, so without a lower bound an earlier job's real OOM
        # could fail a job whose only new kill was an ignored co-tenant. The metrics
        # collector stamps the counter-baseline time (oom_kill_since_ts) at job
        # start; bound --since to it (realtime epoch, same clock as journald).
        since_ts = metrics.get("oom_kill_since_ts")
        # Not both: with `--since`, older systemd takes the oldest `-n` lines, not the newest.
        window = f"--since @{int(since_ts)}" if since_ts else "-n 2000"
        kernel_log = ""
        try:
            kernel_log = (
                Shell.get_output(f"journalctl -k --no-pager {window} 2>/dev/null")
                or ""
            )
        except Exception:
            kernel_log = ""
        killed = ""
        for line in kernel_log.splitlines():
            if "Killed process" in line:
                killed = line.split("Killed process", 1)[1].strip()
        job_relevant = cls._oom_kill_is_job_relevant(kernel_log)
        tolerated = bool(
            job_relevant
            and allow_oom_process_re
            and cls._oom_all_victims_allowed(
                cls._oom_victim_comms(kernel_log), allow_oom_process_re
            )
        )
        if not job_relevant:
            msg = (
                f"Kernel OOM killer fired {oom_kill_count}x during this job in an "
                f"unrelated co-tenant cgroup — not counted as a job failure."
                f"{peak}" + (f" Killed process {killed}." if killed else "")
            )
        elif tolerated:
            msg = (
                f"Kernel OOM killer fired {oom_kill_count}x during this job; every "
                f"victim matches the job's allow_oom_process_re, so the job's own verdict "
                f"stands.{peak}" + (f" Killed process {killed}." if killed else "")
            )
        else:
            msg = (
                f"Runner OOM: the kernel OOM killer fired {oom_kill_count}x during "
                f"this job — likely why it was killed or went unresponsive."
                f"{peak}" + (f" Killed process {killed}." if killed else "")
            )
        result.add_warning(msg)
        print(f"WARNING: {msg}")
        if kernel_log:
            try:
                oom_file = f"{Settings.TEMP_DIR}/oom_kernel.log"
                # TEMP_DIR (./ci/tmp) sits inside the checkout that is mounted
                # writable into the job container, so job code can pre-plant a
                # symlink at this predictable path. This write runs host-side as
                # root AFTER the job has exited, so there is no live process to
                # race: unlink whatever is there (removes a symlink without
                # following it) and create exclusively with O_NOFOLLOW, so a
                # re-appearing symlink aborts the write instead of being chased
                # into an arbitrary host file.
                try:
                    os.unlink(oom_file)
                except FileNotFoundError:
                    pass
                fd = os.open(
                    oom_file,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                    0o644,
                )
                with os.fdopen(fd, "w", encoding="utf8") as f:
                    f.write(kernel_log + "\n")
                result.set_files([oom_file], strict=False)
            except OSError as e:
                print(f"WARNING: could not write OOM kernel log: {e}")
        return job_relevant and not tolerated

    def _run(
        self,
        workflow,
        job,
        docker="",
        no_docker=False,
        param=None,
        test="",
        count=None,
        debug=False,
        path="",
        path_1="",
        workers=None,
        image_pull=None,
    ):
        # re-set envs for local run
        env = _Environment.get()
        env.JOB_NAME = job.name
        env.dump()
        preserve_stdio = sys.stdout.isatty() and sys.stdin.isatty()
        if preserve_stdio:
            print("WARNING: Preserving stdio")

        # work around for old clickhouse jobs
        os.environ["PRAKTIKA"] = "1"
        if env.WORKFLOW_CONFIG:
            try:
                os.environ["DOCKER_TAG"] = json.dumps(
                    RunConfig.from_workflow_data().digest_dockers
                )
            except Exception as e:
                traceback.print_exc()
                print(f"WARNING: Failed to set DOCKER_TAG, ex [{e}]")

        if param:
            if not isinstance(param, str):
                Utils.raise_with_error(
                    f"Custom param for local tests must be of type str, got [{type(param)}]"
                )

        if job.enable_gh_auth:
            if not GHAuth.auth(workflow, job=job, no_strict=True):
                Utils.raise_with_error("GH auth failed - required by job")

        print("INFO: disk status before running a job:")
        Shell.run("df -h")
        timeout_shell_cleanup = job.timeout_shell_cleanup
        if job.run_in_docker and not no_docker:
            Shell.run("docker system df")
            job.run_in_docker, docker_settings = (
                job.run_in_docker.split("+")[0],
                job.run_in_docker.split("+")[1:],
            )
            from_root = "root" in docker_settings
            settings = [s for s in docker_settings if s.startswith("-")]
            if ":" in job.run_in_docker:
                print(
                    f"WARNING: Job [{job.name}] use custom docker image with a tag - praktika won't control docker version"
                )
            docker = docker or self._job_docker_image(job)
            current_dir = os.getcwd()
            # Derive a stable container name from the worktree path and job name
            # so that different jobs (or the same job in different worktrees)
            # never share a name, while the name is deterministic enough to
            # allow cleanup of stale containers from previous runs.
            container_name = (
                "praktika_"
                + hashlib.sha1(
                    (Path(current_dir).resolve().as_posix() + ":" + job.name).encode()
                ).hexdigest()[:12]
            )
            if not timeout_shell_cleanup:
                timeout_shell_cleanup = f"docker rm -f {container_name}"
            for setting in settings:
                if setting.startswith("--volume"):
                    volume = setting.removeprefix("--volume=").split(":")[0]
                    if not Path(volume).exists():
                        print(
                            "WARNING: Create mount dir point in advance to have the same owner"
                        )
                        Shell.check(f"mkdir -p {volume}", verbose=True, strict=True)
                elif setting.startswith("--workdir"):
                    print(
                        f"NOTE: Job [{job.name}] use custom workdir - praktika won't control workdir"
                    )
            if Shell.check(
                f"docker ps --format '{{{{.Names}}}}' | grep -qx {container_name}",
                verbose=False,
            ):
                raise RuntimeError(
                    f"Docker container '{container_name}' is already running. "
                    f"Another instance of job [{job.name}] may be active in this worktree."
                )
            if Shell.check(
                f"docker ps -a --format '{{{{.Names}}}}' | grep -qx {container_name}",
                verbose=False,
            ):
                print(
                    f"Found stopped container '{container_name}' from a previous run — removing it"
                )
                if not Shell.check(f"docker rm {container_name}", verbose=True):
                    raise RuntimeError(
                        f"Failed to remove stopped container '{container_name}'"
                    )
            if job.enable_gh_auth:
                # pass gh auth seamlessly into the docker container
                gh_mount = "--volume ~/.config/gh:/ghconfig -e GH_CONFIG_DIR=/ghconfig"
            else:
                gh_mount = ""
            # enable tty mode & interactive for docker if we have real tty
            tty = ""
            if preserve_stdio:
                tty = "-it"

            # mount extra paths provided via --path_X  if they are outside current directory
            extra_mounts = ""
            for p_ in [path, path_1]:
                if p_ and Path(p_).exists() and p_.startswith("/"):
                    extra_mounts += f" --volume {p_}:{p_}"

            # PRAKTIKA_HOST_WORKDIR overrides the host-side path used in
            # --volume for the checkout mount. Two main use cases:
            #   1. Point the mount at an arbitrary host directory.
            #   2. Docker-in-Docker: the inner Docker daemon needs the real
            #      host path (not the outer container's CWD) so the job
            #      container can see the host checkout and ci/ tree.
            # When unset, defaults to the current directory.
            staged_package_dir = _staged_praktika_package_dir()
            host_dir = os.environ.get("PRAKTIKA_HOST_WORKDIR", "./")
            host_dir_q = shlex.quote(host_dir)
            package_dir_q = shlex.quote(staged_package_dir)
            current_dir_q = shlex.quote(current_dir)
            # PYTHONPATH must carry BOTH: the staged Praktika package dir (so a
            # bare `import praktika` resolves to the installed copy, not the
            # repo's vendored ci/praktika) AND the checkout root (so the repo's
            # own `ci.*` modules are importable). Staged dir first so Praktika
            # always wins; the checkout root is the container workdir mount.
            container_pythonpath_q = shlex.quote(
                f"{staged_package_dir}:{current_dir}"
            )

            # Rewrite relative host paths in user-supplied --volume settings
            # so that they resolve correctly when PRAKTIKA_HOST_WORKDIR is set
            # (e.g. in Docker-in-Docker scenarios).
            if host_dir != "./":
                rewritten_settings = []
                for s in settings:
                    if s.startswith("--volume="):
                        vol_arg = s.removeprefix("--volume=")
                        src, sep, rest = vol_arg.partition(":")
                        if src == ".":
                            src = host_dir.rstrip("/")
                        elif src.startswith("./"):
                            src = host_dir.rstrip("/") + src[1:]
                        s = f"--volume={src}{sep}{rest}"
                    rewritten_settings.append(s)
                settings = rewritten_settings

            local_env_flag = f"--env-file {self.LOCAL_ENV_FILE}" if Path(self.LOCAL_ENV_FILE).exists() else ""
            cmd = f"docker run {tty} --rm --name {container_name} {'--user $(id -u):$(id -g)' if not from_root else ''} -e PYTHONUNBUFFERED=1 -e PYTHONSAFEPATH=1 -e PYTHONPATH={container_pythonpath_q} {local_env_flag} --volume {host_dir_q}:{current_dir_q} --volume {package_dir_q}:{package_dir_q} {extra_mounts} {gh_mount} --workdir={current_dir_q} {' '.join(settings)} {docker} {job.command}"
        else:
            cmd = job.command
        job_env = _job_python_env()

        if param:
            print(f"Custom --param [{param}] will be passed to job's script")
            cmd += f" --param {param}"
        if test:
            print(f"Custom --test [{test}] will be passed to job's script")
            cmd += f" --test {test}"
        if count is not None:
            print(f"Custom --count [{count}] will be passed to job's script")
            cmd += f" --count {count}"
        if debug:
            print("Custom --debug will be passed to job's script")
            cmd += " --debug"
        if path:
            print(f"Custom --path [{path}] will be passed to job's script")
            cmd += f" --path {path}"
        if path_1:
            print(f"Custom --path_1 [{path_1}] will be passed to job's script")
            cmd += f" --path_1 {path_1}"
        if workers is not None:
            print(f"Custom --workers [{workers}] will be passed to job's script")
            cmd += f" --workers {workers}"
        print(f"--- Run command [{cmd}]")

        if job.run_in_docker and not no_docker:
            # Retry the pull `docker run` would otherwise do implicitly and only once.
            # Bounded per attempt: job.timeout only starts with TeePopen below.
            # Normally the pre-run already kicked this off in the background; start
            # one here only if it is missing or was for a different image.
            if not image_pull or image_pull.image != docker:
                image_pull = _BackgroundImagePull(docker)
            for matched, attempt, attempts in image_pull.wait():
                # `env` is this frame's object and nothing dumps it after this
                # point, so the message survives. Info() would read a second
                # copy from disk, which a later stale dump can silently drop.
                env.add_workflow_warning(
                    f"Job image pull failed with [{matched}] and was retried "
                    f"({attempt}/{attempts}): {docker}"
                )

        # Sample whole-VM CPU/RAM usage in the background for the duration of the
        # job (see HostMetricsCollector). Runs on the host, so metrics cover the
        # whole VM even when the job itself runs inside Docker.
        host_metrics_collector = HostMetricsCollector().start()
        try:
            with TeePopen(
                cmd,
                env=job_env,
                timeout=job.timeout,
                preserve_stdio=preserve_stdio,
                timeout_shell_cleanup=timeout_shell_cleanup,
            ) as process:
                Utils.timestamp()

                exit_code = process.wait()
                host_metrics = host_metrics_collector.stop()

                # When running Docker containers as root (non-rootless mode), any files
                # created by the job will be owned by root.  Fix ownership here, before
                # reading the result file or writing the host-side result, so that the
                # host user can open them without a PermissionError.
                if job.run_in_docker and not no_docker and from_root:
                    print("--- Fixing file ownership after running docker as root")
                    uid = os.getuid()
                    gid = os.getgid()
                    chown_cmd = f"docker run --rm --user root --volume {host_dir_q}:{current_dir} --workdir={current_dir} {docker} chown -R {uid}:{gid} {Settings.TEMP_DIR}"
                    if Shell.run(chown_cmd) != 0:
                        # The docker daemon can go away together with the job container.
                        Shell.run(f"sudo -n chown -R {uid}:{gid} {Settings.TEMP_DIR}")

                result = self._finalize_job_result(
                    job,
                    process,
                    exit_code,
                    host_metrics,
                    workflow.enable_exit_code_result,
                )
                if (
                    result.is_ok()
                    and result.is_completed_by_job()
                    and not process.timeout_exceeded
                    and self._is_docker_daemon_death(
                        exit_code, process.get_latest_log(max_lines=20)
                    )
                ):
                    # `complete_job` exits 0 on an OK verdict; the CLI lost that exit code with the daemon.
                    print(
                        "NOTE: docker daemon went away after the job completed - keep its result"
                    )
                    result.set_label(
                        "docker_daemon_death",
                        hint=f"Docker daemon went away after the job completed, exit code [{exit_code}]",
                    ).dump()
                    exit_code = 0
        finally:
            # Idempotent: a no-op if stop() already ran above; guarantees the
            # sampling thread is always joined even if TeePopen raised.
            host_metrics_collector.stop()

        return exit_code

    def _get_result_object(
        self, job, setup_env_exit_code, prerun_exit_code, run_exit_code,
        enable_exit_code_result=False,
    ) -> Result:
        result_exist = Result.exist(job.name)

        if setup_env_exit_code != 0:
            print(f"ERROR: {ResultInfo.SETUP_ENV_JOB_FAILED}")
            Result(
                name=job.name,
                status=Result.Status.ERROR,
                start_time=Utils.timestamp(),
                duration=0.0,
            ).add_error(ResultInfo.SETUP_ENV_JOB_FAILED).dump()
        elif prerun_exit_code != 0:
            print(f"ERROR: {ResultInfo.PRE_JOB_FAILED}")
            Result(
                name=job.name,
                status=Result.Status.ERROR,
                start_time=Utils.timestamp(),
                duration=0.0,
            ).add_error(self._pre_run_error or ResultInfo.PRE_JOB_FAILED).dump()
        elif not result_exist:
            if enable_exit_code_result:
                status = Result.Status.OK if run_exit_code == 0 else Result.Status.FAIL
                print(
                    f"NOTE: no Result on disk; synthesizing [{status}] from exit code [{run_exit_code}]"
                )
                synthesized = Result(
                    name=job.name,
                    start_time=Utils.timestamp(),
                    duration=None,
                    status=status,
                )
                if run_exit_code != 0:
                    synthesized.set_info(f"Job exited with code [{run_exit_code}]")
                synthesized.dump()
            else:
                print(f"ERROR: {ResultInfo.NOT_FOUND_IMPOSSIBLE}")
                Result(
                    name=job.name,
                    start_time=Utils.timestamp(),
                    duration=None,
                    status=Result.Status.ERROR,
                ).add_error(ResultInfo.NOT_FOUND_IMPOSSIBLE).dump()

        try:
            result = Result.from_fs(job.name)
        except Exception as e:  # json.decoder.JSONDecodeError
            print(f"ERROR: Failed to read Result json from fs, ex: [{e}]")
            traceback.print_exc()
            result = Result.create_from(
                status=Result.Status.ERROR,
                info=f"Failed to read Result json, ex: [{e}]",
            ).dump()

        # The result just loaded is this job's result (from_fs is keyed by
        # job.name — the normalized filename can collide even when the name the
        # job's script wrote differs). The workflow report keys each job's row by
        # exact name, so a mismatched top-level name would never update the row,
        # leaving it stuck RUNNING even though the job's check goes green. Reset
        # it to the authoritative job name.
        if result.name != job.name:
            result.name = job.name
            result.dump()

        if not result.is_completed():
            if enable_exit_code_result:
                status = Result.Status.OK if run_exit_code == 0 else Result.Status.FAIL
                print(
                    f"NOTE: Result not finalized by job; synthesizing [{status}] from exit code [{run_exit_code}]"
                )
                result.set_status(status)
                if run_exit_code != 0:
                    result.set_info(f"Job exited with code [{run_exit_code}]")
                result.dump()
            else:
                print(f"ERROR: {ResultInfo.KILLED}")
                result.add_error(ResultInfo.KILLED).set_status(Result.Status.ERROR).dump()

        if result.is_error() and result.get_on_error_hook():
            print(f"--- Run on_error_hook [{result.get_on_error_hook()}]")
            # Add hook timeout once it's needed
            Shell.check(result.get_on_error_hook(), verbose=True)

        result.update_duration()
        result.set_files([Settings.RUN_LOG], strict=False)
        if job.force_success and not result.is_ok():
            print("NOTE: Job has force_success=True - overriding status to OK")
            result.set_status(Result.Status.OK)
        return result

    @staticmethod
    def _pipeline_status(result) -> str:
        """The GH Actions `pipeline_status` output for a finished job.

        These are GH Actions output values matched by workflow YAML conditions,
        not Result.Status values - they must stay lowercase "success"/"failure".
        A "failure" skips the job's whole transitive downstream closure.
        `hook_html` decides whether to mark dependees `DROPPED` from the same
        flag and must reach the same verdict as this function.
        """
        if not result.is_ok() and not result.do_not_block_pipeline_on_failure():
            return "failure"
        return "success"

    @staticmethod
    def _pipeline_job_counts(job_results) -> dict:
        """Break the pipeline's jobs down by status for CIDB attributes.

        ``run`` counts jobs that actually ran (neither skipped nor dropped).
        """
        return {
            "total": len(job_results),
            "run": sum(
                1 for j in job_results if not (j.is_skipped() or j.is_dropped())
            ),
            "success": sum(1 for j in job_results if j.is_success()),
            "failed": sum(1 for j in job_results if j.is_failure() or j.is_error()),
            "skipped": sum(1 for j in job_results if j.is_skipped()),
            "dropped": sum(1 for j in job_results if j.is_dropped()),
        }

    @staticmethod
    def _skip_missing_optional_artifact(artifact, artifact_path) -> bool:
        """Whether a providing artifact that matched no file may be skipped."""
        if artifact.optional:
            print(
                f"WARNING: optional artifact [{artifact.name}:{artifact_path}] "
                f"produced no file - skipping upload"
            )
            return True
        return False

    def _post_run(
        self, result, workflow, job, run_exit_code,
    ) -> bool:
        env = _Environment.get()
        is_ok = True

        is_final_job = job.name == Settings.FINISH_WORKFLOW_JOB_NAME
        is_initial_job = job.name == Settings.CI_CONFIG_JOB_NAME
        # On the native path the orchestrator owns the workflow summary and the
        # runner is no longer a writer of it; post_run does not download it
        # either (see HtmlRunnerHooks.post_run). The summary is materialized
        # locally only for the final job (by _finish_workflow), so the
        # summary-consuming steps below run only for the final job here. Off the
        # native path (GHA) they keep their original per-job behavior.
        native_report = env.ORCHESTRATOR_OWNS_REPORT

        if run_exit_code == 0 or result.do_not_block_pipeline_on_failure():
            providing_artifacts = []
            if job.provides and workflow.artifacts:
                for provides_artifact_name in job.provides:
                    for artifact in workflow.artifacts:
                        if (
                            artifact.name == provides_artifact_name
                            and artifact.type == Artifact.Type.S3
                        ):
                            providing_artifacts.append(artifact)
            if providing_artifacts:
                print(f"Job provides s3 artifacts [{providing_artifacts}]")
                artifact_links = []
                s3_path = f"{Settings.S3_ARTIFACT_BUCKET}/{env.get_s3_prefix()}/{Utils.normalize_string(env.JOB_NAME)}"
                # Every object uploaded to the artifact bucket must carry a
                # "retention" tag: S3 lifecycle filters cannot match "objects
                # without a tag", so untagged objects would be covered by no
                # rule. Default to short retention; per-artifact tags (e.g.
                # retention=long) override on the "retention" key.
                default_tags = {"retention": "default"}
                for artifact in providing_artifacts:
                    if artifact.compress_zst:
                        if isinstance(artifact.path, (tuple, list)):
                            Utils.raise_with_error(
                                "TODO: list of paths is not supported with compress = True"
                            )
                        if "*" in artifact.path:
                            Utils.raise_with_error(
                                "TODO: globe is not supported with compress = True"
                            )
                        print(f"Compress artifact file [{artifact.path}]")
                        artifact.path = Utils.compress_zst(artifact.path)

                    if isinstance(artifact.path, (tuple, list)):
                        artifact_paths = artifact.path
                    else:
                        artifact_paths = [artifact.path]
                    for artifact_path in artifact_paths:
                        try:
                            matched = glob.glob(artifact_path)
                            if not matched:
                                if self._skip_missing_optional_artifact(
                                    artifact, artifact_path
                                ):
                                    continue
                                raise FileNotFoundError(
                                    f"Artifact {artifact_path} not found"
                                )
                            Shell.check(f"ls -l {artifact_path}", verbose=True)
                            tags = {**default_tags, **(artifact.ext.get("tags") or {})}
                            for file_path in matched:
                                link = S3.copy_file_to_s3(
                                    s3_path=s3_path,
                                    local_path=file_path,
                                    tags=tags,
                                )
                                result.set_link(link)
                                artifact_links.append(link)
                        except Exception as e:
                            error = f"Failed to upload artifact [{artifact.name}:{artifact_path}], ex [{e}]"
                            print(f"ERROR: {error}")
                            env.add_workflow_error(error)
                            result.set_status(Result.Status.ERROR)
                            is_ok = False
                # Written even when empty: consumers take the report as the list of
                # this run's files, so an older report must not survive.
                artifact_report = {"build_urls": artifact_links}
                print(f"Artifact report will be uploaded: [{artifact_report}]")
                artifact_report_file = f"{Settings.TEMP_DIR}/artifact_report_{Utils.normalize_string(env.JOB_NAME)}.json"
                with open(artifact_report_file, "w", encoding="utf-8") as f:
                    json.dump(artifact_report, f)
                link = S3.copy_file_to_s3(
                    s3_path=s3_path,
                    local_path=artifact_report_file,
                    tags=default_tags,
                )
                result.set_link(link)

        # run after post hooks as they might modify workflow kv data
        base_keys = set(env.JOB_KV_DATA_BASE_KEYS or [])
        job_outputs = {
            k: v for k, v in env.JOB_KV_DATA.items() if k not in base_keys
        }
        print(f"Job's output: [{list(job_outputs.keys())}]")
        if is_initial_job:
            output = dataclasses.asdict(env)
            output["pipeline_status"] = "success"
            output["PR_BODY"] = ""
            output["PR_TITLE"] = ""
            output["COMMIT_MESSAGE"] = ""
            output["JOB_KV_DATA"] = Utils.to_base64(json.dumps(env.JOB_KV_DATA))
        else:
            output = job_outputs
        # JOB_OUTPUT_STREAM is GitHub Actions' $GITHUB_OUTPUT; it is empty in
        # praktika-native (SQS) mode. Only write it when set, otherwise open("")
        # raises FileNotFoundError and fails the job in _post_run.
        if env.JOB_OUTPUT_STREAM:
            with open(env.JOB_OUTPUT_STREAM, "a", encoding="utf8") as f:
                print(
                    f"data={json.dumps(output)}",
                    file=f,
                )

        # Before the CIDB insert: it serializes result.info eagerly, so a
        # traceback lifted afterwards lands in the report but not in CIDB.
        if env.TRACEBACKS:
            result.set_info("===\n" + "---\n".join(env.TRACEBACKS))

        # The exporter that inserted the job rows and can build the per-test
        # statistics link (the internal CIDB today); None if none did.
        stats_exporter = None
        if workflow.enable_cidb:
            from .result_export import build_result_exporters

            for exporter in build_result_exporters(workflow):
                ok, note = exporter.is_configured()
                if not ok:
                    # Clear, non-fatal message instead of a cryptic
                    # "Failed to find secret []" from get_secret("").
                    print(note)
                    continue
                print(f"Insert results to [{exporter.label}]")
                try:
                    exporter.export_job_result(result, job.result_name_for_cidb)
                    if stats_exporter is None and exporter.supports_stats_link():
                        stats_exporter = exporter
                except Exception as ex:
                    # Best-effort: a down/misconfigured result-export destination
                    # must not fail the job — one of several destinations may be
                    # unavailable (e.g. external DB not yet provisioned).
                    traceback.print_exc()
                    print(
                        f"WARNING: failed to insert results into [{exporter.label}], "
                        f"exception [{ex}]"
                    )

            try:
                test_cases_result = result.get_sub_result_by_name(
                    name=job.result_name_for_cidb
                )
                if test_cases_result and not test_cases_result.is_ok() and stats_exporter:
                    for test_case_result in test_cases_result.results:
                        if not test_case_result.is_ok():
                            test_case_result.set_label(
                                Result.Label.CIDB,
                                link=stats_exporter.get_stats_link(
                                    test_case_result, job, env
                                ),
                            )
                    result.dump()
            except Exception as ex:
                traceback.print_exc()
                print(
                    f"WARNING: failed to set CIDB label for test cases, "
                    f"exception [{ex}]"
                )

        result.dump()

        # always in the end
        if workflow.enable_cache:
            print("Run CI cache hook")
            if result.is_ok() and not result.do_not_cache():
                CacheRunnerHooks.post_run(workflow, job)

        if workflow.enable_open_issues_check:
            # should be done before HtmlRunnerHooks.post_run(workflow, job)
            #   to upload updated job and workflow results to S3
            try:
                if is_final_job and not native_report:
                    # Non-native: re-check the whole workflow in the final job as
                    # some new issues may appear.
                    workflow_result = Result.from_fs(workflow.name)
                    _check_and_link_open_issues(workflow_result, job_name="")
                elif not is_final_job:
                    # Per-job check — issues live in real jobs. On the native path
                    # this is the only open-issues path: the orchestrator owns the
                    # summary and does not need a final-job workflow re-check.
                    _check_and_link_open_issues(result, job_name=job.name)
            except Exception as e:
                print(f"ERROR: failed to check open issues: {e}")
                traceback.print_exc()
                if is_final_job:
                    env.add_workflow_error(ResultInfo.OPEN_ISSUES_CHECK_ERROR)

        info = Info()
        report_url = info.get_job_report_url(latest=False)

        if _should_post_commit_status(workflow) and (
            workflow.enable_commit_status_on_failure
            and not result.is_ok()
            or job.enable_commit_status
        ):
            if GHAuth.auth(workflow, no_strict=True):
                if not GH.post_commit_status(
                    name=job.name,
                    status=result.status,
                    description=result.info.splitlines()[0] if result.info else "",
                    url=report_url,
                ):
                    env.add_workflow_error(
                        "Failed to post GH commit status for the job"
                    )
                    print("ERROR: Failed to post commit status for the job")

        # Always run report generation at the end to finalize workflow status with latest job result
        if workflow.enable_report:
            print("Run html report hook")
            status_updated = HtmlRunnerHooks.post_run(workflow, job)
            if status_updated and _should_post_commit_status(workflow):
                print(f"Update GH commit status [{result.name}]: [{status_updated}]")
                if GHAuth.auth(workflow, no_strict=True):
                    GH.post_commit_status(
                        name=workflow.name,
                        status=status_updated,
                        description="",
                        url=Info().get_report_url(latest=False),
                    )

            # Off the native path the final job inserts the workflow-usage row and
            # the consumers below read the summary for it. On the native path the
            # orchestrator does all of this (run_native_finalizers), so the runner
            # neither reads nor consumes the summary — reading it for a non-final
            # job would also raise FileNotFoundError (it is never downloaded).
            workflow_result = None
            if not native_report:
                workflow_result = Result.from_fs(workflow.name)
            if is_final_job and workflow.enable_cidb and not native_report:
                # run after HtmlRunnerHooks.post_run(), when the workflow Result
                # has up-to-date storage/compute/pipeline-utilization data. All
                # three are written as a single workflow-level summary row into
                # the `attributes` JSON column, to each configured exporter.
                # Highest per-job attempt in the pipeline (1-based; 1 = no job was
                # re-run). Marks a usage row whose storage/compute totals reflect
                # re-run attempts rather than a single clean pass — the
                # orchestrator stamps each job's attempt into its result ext.
                from .result_export import build_result_exporters

                def _coerce(cls, v):
                    # ext may hold a dict (fs) or a live usage object; accept both.
                    return v if isinstance(v, cls) else cls.from_dict(v or {})

                try:
                    max_run_attempt = max(
                        (
                            int((r.ext or {}).get("run_attempt") or 1)
                            for r in workflow_result.results
                        ),
                        default=1,
                    )
                    usage = dict(
                        pipeline_utilization=_coerce(
                            PipelineUtilization,
                            workflow_result.ext.get("pipeline_utilization"),
                        ),
                        storage_usage=_coerce(
                            StorageUsage, workflow_result.ext.get("storage_usage")
                        ),
                        compute_usage=_coerce(
                            ComputeUsage, workflow_result.ext.get("compute_usage")
                        ),
                        job_counts=self._pipeline_job_counts(workflow_result.results),
                        start_time=workflow_result.start_time,
                        duration_s=workflow_result.update_duration().duration,
                        workflow_status=workflow_result.status,
                        run_attempt=max_run_attempt,
                    )
                except Exception as e:
                    print(f"WARNING: failed to build workflow usage: {e}")
                    usage = None
                for exporter in build_result_exporters(workflow) if usage else []:
                    ok, note = exporter.is_configured()
                    if not ok:
                        print(note)
                        continue
                    try:
                        exporter.export_workflow_usage(usage)
                    except Exception as e:
                        print(
                            f"WARNING: failed to insert workflow usage into "
                            f"[{exporter.label}]: {e}"
                        )

        # On the native path the orchestrator posts the summary comment
        # (run_native_finalizers); off it, the runner does, per the original
        # per-job / final-job triggers.
        if workflow.enable_gh_summary_comment and not native_report and (
            is_final_job or not result.is_ok()
        ) and GHAuth.auth(workflow, no_strict=True):
            workflow_result = Result.from_fs(workflow.name)
            try:
                summary_body = GH.ResultSummaryForGH.from_result(
                    workflow_result
                ).to_markdown()
                if not GH.post_updateable_comment(
                    comment_tags_and_bodies={"summary": summary_body},
                    only_update=True,
                ):
                    print("ERROR: failed to post CI summary")
            except Exception as e:
                print(f"ERROR: failed to post CI summary, ex: {e}")
                traceback.print_exc()

        if workflow.enable_report:
            # to make it visible in GH Actions annotations
            print(f"::notice ::Job report: {report_url}")

        if (
            workflow.enable_automerge
            and is_final_job
            and not native_report
            and workflow.is_event_pull_request()
        ):
            try:
                GHAuth.auth(workflow, no_strict=True)
                workflow_result = Result.from_fs(workflow.name)
                if workflow_result.is_ok():
                    if not GH.merge_pr():
                        print("ERROR: Failed to merge the PR")
                else:
                    print(
                        f"NOTE: Workflow status [{workflow_result.status}] - do not merge"
                    )
            except Exception as e:
                print(f"ERROR: Failed to merge the PR: [{e}]")
                traceback.print_exc()

        # finally, set the status flag for GH Actions
        pipeline_status = self._pipeline_status(result)
        # Empty in praktika-native mode (see the JOB_OUTPUT_STREAM note above).
        if env.JOB_OUTPUT_STREAM:
            with open(env.JOB_OUTPUT_STREAM, "a", encoding="utf8") as f:
                print(
                    f"pipeline_status={pipeline_status}",
                    file=f,
                )

        # Send Slack notifications after workflow status is finalized by
        # HtmlRunnerHooks.post_run(). On the native path the orchestrator owns the
        # feed (run_native_finalizers); off it, the runner does.
        if workflow.enable_slack_feed and not native_report and (
            is_final_job or is_initial_job or not result.is_ok()
        ):
            updated_emails = []
            commit_authors = info.get_kv_data("commit_authors")
            for commit_author in commit_authors:
                try:
                    EventFeed.update(
                        commit_author,
                        workflow_result.to_event(info=info),
                        s3_path=Settings.EVENT_FEED_S3_PATH,
                    )
                    updated_emails.append(commit_author)
                except Exception as e:
                    traceback.print_exc()
                    print(f"ERROR: failed to update events for {commit_author}: {e}")

            # Invoke Lambda once with all successfully updated emails
            if updated_emails:
                try:
                    EventFeed.notify_slack_users(updated_emails)
                except Exception as e:
                    traceback.print_exc()
                    print(f"ERROR: failed to notify Slack users: {e}")

        # --ignore-submodules=dirty: see _pre_run. This after-job note is a job's
        # last step, so the scan directly delayed every job that depends on it.
        dirty = (
            Shell.get_output(
                "git status --short --ignore-submodules=dirty", verbose=False
            )
            or ""
        )
        if dirty:
            print(f"NOTE: Dirty repo state after job:\n{dirty}")
        else:
            print("NOTE: Repo state is clean after job")

        return is_ok

    LOCAL_ENV_FILE = "ci/local.env"

    @classmethod
    def _load_local_env(cls):
        """Load environment variables from a gitignored local env file (KEY=VALUE format)."""
        try:
            with open(cls.LOCAL_ENV_FILE) as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue
                    if "=" in line:
                        key, _, value = line.partition("=")
                        os.environ[key.strip()] = value.strip()
        except FileNotFoundError:
            pass

    @staticmethod
    def _parse_workflow_inputs(workflow_input):
        """Parse comma-separated `name=value` pairs from --workflow-input.

        Splits on `,` then on the first `=`, so values may themselves contain
        `=`. Whitespace around names and values is stripped. Entries without
        an `=` are skipped with a warning.
        """
        inputs = {}
        for pair in workflow_input.split(","):
            if "=" in pair:
                name, _, value = pair.partition("=")
                name = name.strip()
                if not name:
                    print(
                        f"WARNING: Skipping --workflow-input entry [{pair}] with empty name"
                    )
                    continue
                inputs[name] = value.strip()
            else:
                print(
                    f"WARNING: Skipping malformed --workflow-input entry [{pair}] (expected name=value)"
                )
        return inputs

    def run(
        self,
        workflow,
        job,
        docker="",
        local_job_run=False,
        local_orchestrator_run=False,
        no_docker=False,
        param=None,
        test="",
        pr=None,
        sha=None,
        branch=None,
        count=None,
        debug=False,
        path="",
        path_1="",
        workers=None,
        timestamp=False,
        workflow_input=None,
    ):
        """Execute one job — public entry. Tees stdout/stderr to
        ``Settings.RUN_LOG`` so every engine (GHA, orchestrator) gets the
        same job log file without having to wire up the redirect itself.
        """
        log_dir = os.path.dirname(Settings.RUN_LOG)
        if log_dir:
            os.makedirs(log_dir, exist_ok=True)
        original_stdout = sys.stdout
        original_stderr = sys.stderr
        log_file = open(Settings.RUN_LOG, "w", buffering=1)
        try:
            tee = _TeeStream(
                original_stdout,
                log_file,
                subsequent_indent=_TIMESTAMP_INDENT if timestamp else 0,
            )
            sys.stdout = _TimestampedStream(tee) if timestamp else tee
            sys.stderr = sys.stdout
            # Emit the runtime version now that the tee is live, so it is in the
            # uploaded job.log (RUN_LOG) too — not just the controller log. The
            # earlier run_job print (before this tee, so it misses RUN_LOG) is
            # kept because it still fires on an early crash before run() is ever
            # reached; a duplicate line in the controller log is fine.
            try:
                from .version import current_praktika_version

                print(f"Praktika runtime version: {current_praktika_version()}")
            except Exception as e:  # noqa: BLE001
                print(f"Praktika runtime version: unknown ({type(e).__name__}: {e})")
            return self._run_one(
                workflow=workflow,
                job=job,
                docker=docker,
                local_job_run=local_job_run,
                local_orchestrator_run=local_orchestrator_run,
                no_docker=no_docker,
                param=param,
                test=test,
                pr=pr,
                sha=sha,
                branch=branch,
                count=count,
                debug=debug,
                path=path,
                path_1=path_1,
                workers=workers,
                workflow_input=workflow_input,
            )
        finally:
            sys.stdout = original_stdout
            sys.stderr = original_stderr
            log_file.close()

    def _run_one(
        self,
        workflow,
        job,
        docker="",
        local_job_run=False,
        local_orchestrator_run=False,
        no_docker=False,
        param=None,
        test="",
        pr=None,
        sha=None,
        branch=None,
        count=None,
        debug=False,
        path="",
        path_1="",
        workers=None,
        workflow_input=None,
    ):
        """Execute one job.

        Three modes, controlled by the two ``local_*`` flags:

          * ``local_job_run=True`` — `praktika run` dev sandbox used by
            project (job) developers. Generates a dummy local environment
            and runs the job command. Skips hooks, skips pre/post-run
            scaffolding entirely. Artifact download stays available via
            the legacy ``--pr/--branch + --sha`` escape hatch.
          * ``local_orchestrator_run=True`` — orchestrator-dispatched local
            run for CI developers in this project. Full pipeline against
            the local-fs S3 backend: pre-run, post-run, hooks, artifact
            upload/download, the lot.
          * both False — real CI (GitHub Actions or orchestrator on EC2).
            Full pipeline.

        The two local flags are mutually exclusive.
        """
        assert not (
            local_job_run and local_orchestrator_run
        ), "local_job_run and local_orchestrator_run are mutually exclusive"

        self._load_local_env()

        if workflow_input:
            # `workflow_input` is either the `--workflow-input` CLI string
            # ("name=value,..."), or a ready dict of inputs passed programmatically
            # by the orchestrator (GH_IGNITION dispatch, from the trigger message).
            inputs = (
                workflow_input
                if isinstance(workflow_input, dict)
                else self._parse_workflow_inputs(workflow_input)
            )
            Info.set_workflow_inputs(inputs)
            print(f"Workflow inputs set: {inputs}")
        elif local_job_run or local_orchestrator_run:
            # No inputs given — clear any stale file from a previous local run so
            # Info.get_workflow_input_value does not return old values. In CI the
            # YAML-generated heredoc has already written the real dispatch inputs
            # before Runner.run is invoked.
            Info.set_workflow_inputs({})

        res = True
        post_res = True
        result = None
        setup_env_code = -10
        prerun_code = -10
        run_code = -10

        if local_orchestrator_run:
            # Orchestrator (CI or local) has already dumped environment.json;
            # nothing to do here.
            setup_env_code = 0
        elif local_job_run:
            self.generate_local_run_environment(
                workflow, job, pr=pr, sha=sha, branch=branch
            )
        else:
            print(
                f"\n\n=== Setup env script [{job.name}], workflow [{workflow.name}] ==="
            )
            try:
                setup_env_code = self._setup_env(workflow, job)
                # Source the bash script and capture the environment variables
                res = setup_env_code == 0
                if not res:
                    print(
                        f"ERROR: Setup env script failed with exit code [{setup_env_code}]"
                    )
            except Exception as e:
                print(f"ERROR: Setup env script failed with exception [{e}]")
                traceback.print_exc()
                Info().store_traceback()
            print("=== Setup env finished ===\n\n")

        image_pull = None
        # Pre-run dumps the running Result and pulls required artifacts from S3.
        # The dev-sandbox path skips it unless the user passed the legacy
        # ``--pr/--branch + --sha`` escape hatch to wire up artifact download.
        if res and (not local_job_run or ((pr or branch) and sha)):
            res = False
            print(f"=== Pre run script [{job.name}], workflow [{workflow.name}] ===")
            try:
                if job.run_in_docker and not no_docker:
                    image_pull = _BackgroundImagePull(docker or self._job_docker_image(job))
                prerun_code = self._pre_run(workflow, job, local_job_run=local_job_run)
                res = prerun_code == 0
                if not res:
                    print(f"ERROR: Pre-run failed with exit code [{prerun_code}]")
            except Exception as e:
                print(f"ERROR: Pre-run script failed with exception [{e}]")
                traceback.print_exc()
                Info().store_traceback()
            print("=== Pre run finished ===\n\n")

        prehook_result = None
        if res and not local_job_run and job.pre_hooks:
            print(f"=== Pre-hooks [{job.name}], workflow [{workflow.name}] ===")
            sw_ = Utils.Stopwatch()
            results_ = []
            for check in job.pre_hooks:
                if callable(check):
                    name = check.__name__
                else:
                    name = str(check)
                # Run hooks with the job python env so PYTHONPATH carries the
                # checkout root ("."), letting hooks import the repo's `ci.*`
                # modules (they otherwise inherit an env without it and fail
                # with ModuleNotFoundError: No module named 'ci').
                results_.append(
                    Result.from_commands_run(
                        name=name, command=check, env=_job_python_env()
                    )
                )
            prehook_result = Result.create_from(
                name="Pre Hooks",
                results=results_,
                stopwatch=sw_,
                with_info_from_results=True,
            )

        if res:
            print(f"=== Run script [{job.name}], workflow [{workflow.name}] ===")
            run_code = None
            try:
                run_code = self._run(
                    workflow,
                    job,
                    docker=docker,
                    no_docker=no_docker,
                    param=param,
                    test=test,
                    count=count,
                    debug=debug,
                    path=path,
                    path_1=path_1,
                    workers=workers,
                    image_pull=image_pull,
                )
                res = run_code == 0
                if not res:
                    print(f"ERROR: Run failed with exit code [{run_code}]")
            except Exception as e:
                print(f"ERROR: Run script failed with exception [{e}]")
                traceback.print_exc()
                Info().store_traceback()
                res = False

            result = Result.from_fs(job.name)
            if not res and result.is_ok():
                # TODO: It happens due to invalid timeout handling (forceful termination by timeout does not work) - fix
                result.set_status(Result.Status.ERROR).set_info(
                    f"Job got terminated with an error, exit code [{run_code}]"
                ).dump()

            print("=== Run script finished ===\n\n")

        # Post-run wraps up the Result, runs job post_hooks, and uploads
        # provides=[...] artifacts so downstream jobs can consume them. Only
        # the dev-sandbox path opts out — orchestrator-local and CI both need
        # the full hand-off.
        if not local_job_run:
            result = self._get_result_object(
                job, setup_env_code, prerun_code, run_code,
                enable_exit_code_result=workflow.enable_exit_code_result,
            )

            if prehook_result:
                result.results.append(prehook_result)
            if job.post_hooks:
                print(f"=== Post hooks [{job.name}], workflow [{workflow.name}] ===")
                sw_ = Utils.Stopwatch()
                results_ = []
                for check in job.post_hooks:
                    if callable(check):
                        name = check.__name__
                    else:
                        name = str(check)
                    # Run hooks with the job python env so PYTHONPATH carries the
                    # checkout root ("."), letting hooks import the repo's `ci.*`
                    # modules (they otherwise inherit an env without it and fail
                    # with ModuleNotFoundError: No module named 'ci').
                    results_.append(
                        Result.from_commands_run(
                            name=name, command=check, env=_job_python_env()
                        )
                    )
                result.results.append(
                    Result.create_from(
                        name="Post Hooks",
                        results=results_,
                        stopwatch=sw_,
                        with_info_from_results=True,
                    )
                )
                print("=== Post hooks finished ===")

            print(f"=== Post run script [{job.name}], workflow [{workflow.name}] ===")
            post_res = self._post_run(
                result, workflow, job, run_code
            )
            print("=== Post run script finished ===")

        # After the post hooks, so the numbers describe the disk the next job inherits.
        print("INFO: disk status after running a job:")
        Shell.run("df -h")

        if not post_res or result is None or (not result.is_ok() and not job.force_success):
            sys.exit(1)
