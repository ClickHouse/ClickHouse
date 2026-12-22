import dataclasses
import importlib.util
from pathlib import Path
from typing import Dict, Iterable, List, Optional


@dataclasses.dataclass
class _Settings:
    PROJECT_SLUG: str = ""

    ######################################
    #    Pipeline generation settings    #
    ######################################
    MAIN_BRANCH = "main"
    CI_PATH = "./ci"
    WORKFLOW_PATH_PREFIX: str = "./.github/workflows"
    WORKFLOWS_DIRECTORY: str = f"{CI_PATH}/workflows"
    SETTINGS_DIRECTORY: str = "./ci/settings"
    CI_CONFIG_JOB_NAME = "Config Workflow"

    # Enables a single job (DOCKER_BUILD_MANIFEST_JOB_NAME) for building all platforms and merge
    ENABLE_MULTIPLATFORM_DOCKER_IN_ONE_JOB = False
    DOCKER_BUILD_ARM_LINUX_JOB_NAME = "Dockers Build (arm)"
    DOCKER_BUILD_AMD_LINUX_JOB_NAME = "Dockers Build (amd)"
    DOCKER_BUILD_AMD_LINUX_AND_MERGE_JOB_NAME = "Dockers Build and Merge (amd)"
    DOCKER_BUILD_MANIFEST_JOB_NAME = "Dockers Build (multiplatform manifest)"
    DOCKER_MERGE_RUNS_ON: Optional[List[str]] = None
    DOCKER_BUILD_ARM_RUNS_ON: Optional[List[str]] = None
    DOCKER_BUILD_AMD_RUNS_ON: Optional[List[str]] = None

    FINISH_WORKFLOW_JOB_NAME = "Finish Workflow"
    READY_FOR_MERGE_CUSTOM_STATUS_NAME = ""
    # Base URL of the status badges (`<name>.svg` and `<name>-dark.svg`) in PR comments; empty: bold text.
    # `{ref}` in it is the commit of a PR that changes the files under its rest, otherwise MAIN_BRANCH.
    GH_STATUS_BADGE_URL = ""
    CI_CONFIG_RUNS_ON: Optional[List[str]] = None
    VALIDATE_FILE_PATHS: bool = True
    DISABLED_WORKFLOWS: Optional[List[str]] = None
    ENABLED_WORKFLOWS: Optional[List[str]] = None
    DEFAULT_LOCAL_TEST_WORKFLOW: str = ""

    ######################################
    #    Runtime Settings                #
    ######################################
    MAX_RETRIES_S3 = 3
    MAX_RETRIES_GH = 3
    # PR label that bypasses all job filtering (filter hooks, changed-file
    # filtering and cache lookup) to force a full rerun of every job.
    CI_FORCE_ALL_LABEL: str = "ci-force-all"
    # How many times the orchestrator retries its startup (AI advisor +
    # workflow plan build) on an infra error before giving up and finalizing
    # the check as failed. The job loop itself is never retried.
    MAX_RETRIES_ORCHESTRATOR = 3
    # Runner controller heartbeat write interval, in seconds. Each runner
    # writes heartbeat.json for its current job at this cadence.
    HEARTBEAT_INTERVAL_S = 30
    # Maximum time, in seconds, a dispatched job may stay QUEUED without any
    # runner heartbeat. This covers SQS wait time, ASG scale-out, EC2 boot,
    # controller startup, and the runner's first task pickup.
    RUNNER_PICKUP_TIMEOUT_S = 3600
    # First stage of RUNNING liveness: after this long without a heartbeat the
    # runner is flagged unresponsive and the check says a retry is pending, but
    # the job is NOT failed. Surfaces a lost runner quickly (well before the
    # hard timeout) without turning a recoverable blip into a red check.
    HEARTBEAT_STALL_S = 300
    # Hard timeout: a RUNNING job silent this long is declared dead. Held well
    # above the runner queue's visibility timeout so a runner that dies mid-job
    # is recovered by redelivery first: the job_task reappears once the
    # visibility window lapses (up to visibility_timeout later), a fresh runner
    # - cold-launched by the autoscaler if the pool is empty - picks it up, and
    # its first heartbeat (written at pickup, before checkout) resets the clock
    # before this timeout. The gap above visibility_timeout budgets that
    # redelivery plus a cold ASG launch and boot.
    HEARTBEAT_TIMEOUT_S = 900

    ######################################
    #   S3 (artifact storage) settings   #
    ######################################
    S3_ARTIFACT_BUCKET: str = ""

    ######################################
    #        CI workspace settings       #
    ######################################
    TEMP_DIR: str = "./ci/tmp"
    # TODO: remove if using temp dir for in and out is ok
    OUTPUT_DIR: str = f"{TEMP_DIR}"
    INPUT_DIR: str = f"{TEMP_DIR}"
    PYTHON_INTERPRETER: str = "python3"
    PYTHON_PACKET_MANAGER: str = "pip3"
    ENVIRONMENT_VAR_FILE: str = f"{TEMP_DIR}/environment.json"
    RUN_LOG: str = f"{TEMP_DIR}/job.log"
    # Global toggle. When true (or a workflow sets praktika_debug), the
    # praktika-controller's full per-job log is attached to the job result.
    PRAKTIKA_DEBUG: bool = False

    SECRET_GH_APP: str = "gh-app"

    ######################################
    #      Host metrics (CPU/RAM)        #
    ######################################
    # Sample whole-VM CPU and RAM usage in the background while a job runs and
    # store a decimated timeline in Result.ext["metrics"] (rendered in json.html).
    HOST_METRICS_ENABLED: bool = True
    # Reporting/window interval: one aggregated point (avg + peak) is emitted and
    # written per window, so the timeline stays ~1 point / this-many-seconds
    # regardless of the fine cadence.
    HOST_METRICS_SAMPLE_INTERVAL_SEC: float = 5.0
    # Fine sampling cadence: /proc is read this often within each reporting window
    # so short bursts are captured as the window's peak instead of being averaged
    # away. Must be <= the reporting interval.
    HOST_METRICS_FINE_INTERVAL_SEC: float = 1.0
    # Upper bound on points kept per series after min/max decimation, so the
    # payload injected into the Result stays small regardless of job duration.
    HOST_METRICS_MAX_POINTS: int = 400
    HOST_METRICS_FILE: str = f"{TEMP_DIR}/host_metrics.jsonl"
    # Filesystem whose used% is tracked as the "disk" series. Defaults to the
    # working directory, i.e. the disk the job actually writes to.
    HOST_METRICS_DISK_PATH: str = "."
    # Jobs are labelled over/under-utilized only when they ran at least this
    # long OR ran on a host with more than HOST_METRICS_MIN_LABEL_MEM_GB of RAM;
    # short jobs on small runners are too noisy and not worth right-sizing.
    HOST_METRICS_MIN_LABEL_DURATION_SEC: int = 1800
    HOST_METRICS_MIN_LABEL_MEM_GB: int = 15
    GH_AUTH_LAMBDA_NAME: str = ""
    GH_AUTH_LAMBDA_REGION: str = ""

    ENV_SETUP_SCRIPT: str = f"{TEMP_DIR}/praktika_setup_env.sh"
    WORKFLOW_JOB_FILE: str = f"{TEMP_DIR}/workflow_job.json"
    WORKFLOW_STATUS_FILE: str = f"{TEMP_DIR}/workflow_status.json"
    WORKFLOW_INPUTS_FILE: str = f"{TEMP_DIR}/workflow_inputs.json"
    ARTIFACT_URLS_FILE: str = f"{TEMP_DIR}/artifact_urls.json"

    ######################################
    #        CI Cache settings           #
    ######################################
    # If enabled, Config Workflow creates a content-addressed .git/modules/ archive
    # in S3. Jobs with needs_submodules=True download it instead of cloning from GitHub.
    ENABLE_SUBMODULE_CACHE: bool = False
    # If enabled, submodule clones authenticate with the App installation token
    # (required for private submodules); otherwise they run anonymously.
    ENABLE_SUBMODULE_CLONE_AUTH: bool = False
    # If enabled, Config Workflow snapshots the whole repo state once and publishes
    # it to S3 (repo-snapshots/v1/{PRs,REFs}/<sha256>.tar.zst); every downstream job
    # restores it instead of cloning from GitHub.
    ENABLE_S3_REPO_SNAPSHOT: bool = False
    # For pull_request runs (requires ENABLE_S3_REPO_SNAPSHOT), snapshot the
    # ephemeral merge of the PR head into the target-branch tip (GitHub Actions
    # style) instead of the plain head. No-op for push (always a head snapshot).
    ENABLE_PR_EPHEMERAL_MERGE_COMMIT: bool = False
    # Sticky merge base (ephemeral-merge mode, PR only). When > 0, a new run reuses
    # the previous run's pinned target-branch commit if it started within this many
    # hours of the PR's previous run — keeping the digest cache warm across rapid
    # iterations. 0 disables it (always merge against the live tip).
    STICKY_MERGE_BASE_HOURS: float = 0

    # v2: records carry the producing workflow event, used as the reuse trust
    # signal instead of the branch (see CacheRunnerHooks.configure).
    CACHE_VERSION: int = 2
    CACHE_DIGEST_LEN: int = 20
    CACHE_S3_PATH: str = ""
    CACHE_LOCAL_PATH: str = f"{TEMP_DIR}/ci_cache"

    ######################################
    #        Report settings             #
    ######################################
    S3_REPORT_BUCKET: str = ""
    # Optional: upstream report bucket to merge issue catalogs from (e.g. "clickhouse-test-reports")
    S3_UPSTREAM_REPORT_BUCKET: str = ""
    HTML_PAGE_FILE: str = "./ci/praktika/praktika.html"
    S3_BUCKET_TO_HTTP_ENDPOINT: Optional[Dict[str, str]] = None
    TEXT_CONTENT_EXTENSIONS: Iterable[str] = frozenset([".txt", ".log"])
    # Compress if text file size exceeds this threshold (in MB, 0 - disable compression)
    COMPRESS_THRESHOLD_MB: int = 0

    SECRET_DOCKER_REGISTRY: str = ""
    DOCKERHUB_USERNAME: str = ""
    DOCKERHUB_SECRET: str = ""
    DOCKER_LAYER_COMPRESSION: str = "zstd"
    DOCKER_LAYER_COMPRESSION_LEVEL: int = 3

    ######################################
    #        CI DB Settings              #
    ######################################
    # SSM/secret name holding a JSON connection blob:
    #   {"url": "http://host:8123", "user": null, "password": null}
    # Auto-published by Components.CIDBCluster.deploy() for CIDB
    # instances praktika manages. Null/empty user+password means "send no
    # auth header" — runners rely on the server-side <no_password/> ACL
    # gated by VPC CIDR.
    SECRET_CI_DB_CONNECTION: str = ""
    CI_DB_DB_NAME = ""
    CI_DB_TABLE_NAME = ""
    KEEPER_STRESS_METRICS_DB_NAME = "keeper_stress_tests"
    KEEPER_STRESS_METRICS_TABLE_NAME = "keeper_metrics_ts"
    CI_DB_INSERT_TIMEOUT_SEC = 20
    CI_DB_QUERY_TIMEOUT_SEC = 60

    # to post links for reading statistics in html report (with read-only user)
    CI_DB_READ_USER: str = ""
    CI_DB_READ_URL: str = ""

    # Substrings to classify test failures. Used to generate helper queries for checking failure history.
    # Not required to cover all failures, but recommended to maximize coverage.
    # Choose values wisely to effectively differentiate between different failure types.
    TEST_FAILURE_PATTERNS: Optional[List[str]] = None

    ######################################
    #        Infrastructure Settings     #
    ######################################
    CLOUD_INFRASTRUCTURE_CONFIG_PATH: str = "./ci/infrastructure/projects.py"
    AWS_REGION: str = ""
    AWS_ACCOUNT_ID: str = ""
    AWS_PROFILE: str = ""
    # S3 path for Slack feed events storage (format: bucket/prefix)
    # Used by EventFeed and FeedSubscription for PR notification subscriptions
    EVENT_FEED_S3_PATH: str = ""
    # Optional prebaked base venv name shared by both workflow and job sides.
    # The selected env is expected to already contain praktika.
    PRAKTIKA_BASE_VENV: str = ""


_USER_DEFINED_SETTINGS = [
    "PROJECT_SLUG",
    "PRAKTIKA_DEBUG",
    "ENABLE_S3_REPO_SNAPSHOT",
    "ENABLE_PR_EPHEMERAL_MERGE_COMMIT",
    "STICKY_MERGE_BASE_HOURS",
    "S3_ARTIFACT_BUCKET",
    "CACHE_S3_PATH",
    "S3_REPORT_BUCKET",
    "S3_UPSTREAM_REPORT_BUCKET",
    "CLOUD_INFRASTRUCTURE_CONFIG_PATH",
    "EVENT_FEED_S3_PATH",
    "AWS_REGION",
    "AWS_ACCOUNT_ID",
    "AWS_PROFILE",
    "S3_BUCKET_TO_HTTP_ENDPOINT",
    "TEXT_CONTENT_EXTENSIONS",
    "TEMP_DIR",
    "OUTPUT_DIR",
    "INPUT_DIR",
    "CI_CONFIG_RUNS_ON",
    "DOCKER_MERGE_RUNS_ON",
    "DOCKER_BUILD_ARM_RUNS_ON",
    "DOCKER_BUILD_AMD_RUNS_ON",
    "ENABLE_MULTIPLATFORM_DOCKER_IN_ONE_JOB",
    "CI_CONFIG_JOB_NAME",
    "GH_STATUS_BADGE_URL",
    "PYTHON_INTERPRETER",
    "PYTHON_PACKET_MANAGER",
    "MAX_RETRIES_S3",
    "MAX_RETRIES_GH",
    "MAX_RETRIES_ORCHESTRATOR",
    "HEARTBEAT_INTERVAL_S",
    "RUNNER_PICKUP_TIMEOUT_S",
    "HEARTBEAT_STALL_S",
    "HEARTBEAT_TIMEOUT_S",
    "DEAD_JOB_MAX_REDISPATCH",
    "VALIDATE_FILE_PATHS",
    "SECRET_DOCKER_REGISTRY",
    "DOCKERHUB_USERNAME",
    "DOCKERHUB_SECRET",
    "DOCKER_LAYER_COMPRESSION",
    "DOCKER_LAYER_COMPRESSION_LEVEL",
    "READY_FOR_MERGE_CUSTOM_STATUS_NAME",
    "SECRET_CI_DB_CONNECTION",
    "CI_DB_DB_NAME",
    "CI_DB_TABLE_NAME",
    "KEEPER_STRESS_METRICS_DB_NAME",
    "KEEPER_STRESS_METRICS_TABLE_NAME",
    "CI_DB_INSERT_TIMEOUT_SEC",
    "GH_AUTH_LAMBDA_NAME",
    "GH_AUTH_LAMBDA_REGION",
    "MAIN_BRANCH",
    "DISABLED_WORKFLOWS",
    "ENABLED_WORKFLOWS",
    "DEFAULT_LOCAL_TEST_WORKFLOW",
    "COMPRESS_THRESHOLD_MB",
    "ENABLE_SUBMODULE_CACHE",
    "ENABLE_SUBMODULE_CLONE_AUTH",
    "CI_DB_READ_USER",
    "CI_DB_READ_URL",
    "TEST_FAILURE_PATTERNS",
    "PRAKTIKA_BASE_VENV",
    "HOST_METRICS_ENABLED",
    "HOST_METRICS_SAMPLE_INTERVAL_SEC",
    "HOST_METRICS_FINE_INTERVAL_SEC",
    "HOST_METRICS_MAX_POINTS",
    "HOST_METRICS_FILE",
    "HOST_METRICS_DISK_PATH",
    "HOST_METRICS_MIN_LABEL_DURATION_SEC",
    "HOST_METRICS_MIN_LABEL_MEM_GB",
]


def _load_settings_module(path: Path, res: "_Settings") -> None:
    spec = importlib.util.spec_from_file_location(path.stem, path)
    assert spec and spec.loader
    foo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(foo)
    for setting in _USER_DEFINED_SETTINGS:
        try:
            res.__setattr__(setting, getattr(foo, setting))
        except AttributeError:
            pass


def _get_settings() -> _Settings:
    res = _Settings()
    settings_dir = Path(_Settings.SETTINGS_DIRECTORY)

    # Primary settings file
    primary = settings_dir / "settings.py"
    if primary.is_file():
        _load_settings_module(primary, res)

    # Optional override files, applied in sorted order
    for override in sorted(settings_dir.glob("*_overrides.py")):
        _load_settings_module(override, res)

    return res


class GHRunners:
    ubuntu = "ubuntu-latest"


Settings = _get_settings()
