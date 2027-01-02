PROJECT_NAME = "ClickHouse"
PROJECT_SLUG = "clickhouse"
MAIN_BRANCH = "master"
PRAKTIKA_BASE_VENV = "praktika-runtime-0.0.1"

S3_BUCKET_NAME = "clickhouse-builds"
S3_REPORT_BUCKET_NAME = "clickhouse-test-reports"
S3_BUCKET_HTTP_ENDPOINT = "clickhouse-builds.s3.amazonaws.com"
S3_REPORT_BUCKET_HTTP_ENDPOINT = "s3.amazonaws.com/clickhouse-test-reports"

class RunnerLabels:
    AMD_TINY = ["self-hosted", "amd-tiny"]
    ARM_TINY = ["self-hosted", "arm-tiny"]
    AMD_SMALL_CI_SERVICE = ["self-hosted", "amd-small-ci-service"]
    ARM_SMALL_CI_SERVICE = ["self-hosted", "arm-small-ci-service"]


MAIN_BRANCH = "master"
S3_ARTIFACT_BUCKET = S3_BUCKET_NAME
S3_REPORT_BUCKET = S3_REPORT_BUCKET_NAME
CI_CONFIG_RUNS_ON = RunnerLabels.ARM_TINY

ENABLE_MULTIPLATFORM_DOCKER_IN_ONE_JOB = False
DOCKER_MERGE_RUNS_ON = RunnerLabels.AMD_SMALL_CI_SERVICE
DOCKER_BUILD_ARM_RUNS_ON = RunnerLabels.ARM_SMALL_CI_SERVICE
DOCKER_BUILD_AMD_RUNS_ON = RunnerLabels.AMD_SMALL_CI_SERVICE

CACHE_S3_PATH = f"{S3_BUCKET_NAME}/ci_ch_cache"
ENABLE_SUBMODULE_CACHE = True
ENABLE_S3_REPO_SNAPSHOT = True
ENABLE_PR_EPHEMERAL_MERGE_COMMIT = True
S3_REPORT_BUCKET = S3_REPORT_BUCKET_NAME
S3_BUCKET_TO_HTTP_ENDPOINT = {
    S3_BUCKET_NAME: S3_BUCKET_HTTP_ENDPOINT,
    S3_REPORT_BUCKET_NAME: S3_REPORT_BUCKET_HTTP_ENDPOINT,
}
COMPRESS_THRESHOLD_MB = 32
TEXT_CONTENT_EXTENSIONS = [
    ".txt",
    ".log",
    ".err",
    ".out",
    ".tsv",
    ".csv",
    ".json",
    ".jsonl",
]

# Single JSON secret used by praktika docker login: {"username":..., "password":...}
SECRET_DOCKER_REGISTRY = "clickhouse-dockerhub-registry"

CI_DB_DB_NAME = "default"
CI_DB_TABLE_NAME = "checks"

# Keeper stress test metrics storage (project-specific, see tests/stress/keeper)
KEEPER_STRESS_METRICS_DB_NAME = "keeper_stress_tests"
KEEPER_STRESS_METRICS_TABLE_NAME = "keeper_metrics_ts"
# Single JSON connection secret used by praktika CIDB:
# {"url": ..., "user": ..., "password": ...}
SECRET_CI_DB_CONNECTION = "clickhouse-test-stat-connection"

# Export job results to the legacy `checks` schema (CI_DB_TABLE_NAME above),
# connecting via SECRET_CI_DB_CONNECTION. A bare `legacy_cidb` entry inherits
# those CI_DB_* / SECRET_CI_DB_CONNECTION settings. Plain string so this file
# stays import-free (the controller reads it without praktika installed).
RESULT_EXPORT = ["legacy_cidb"]

GH_AUTH_LAMBDA_NAME = f"{PROJECT_SLUG}-gh-token"
GH_AUTH_LAMBDA_REGION: str = "us-east-1"

INSTALL_PYTHON_REQS_FOR_NATIVE_JOBS = ""

# Native-engine per-job GitHub check runs: post a per-job check-run ONLY for jobs
# that fail; passing/skipped/queued/in-progress jobs post none. The full per-job
# table still renders in the top-level workflow check. Cuts GitHub check-run API
# calls sharply on our large CI (hundreds of jobs per run).
JOB_CHECKS_MODE = "minimal"

# Minimum gap between two PATCHes of the top-level workflow check. Raised from the
# 20s default to coalesce top-level check updates and further cut GitHub API calls
# on large runs; terminal transitions bypass it, so completion still lands promptly.
TOP_CHECK_MIN_PATCH_INTERVAL_S = 60

DISABLED_WORKFLOWS = [
    # ""
]

DEFAULT_LOCAL_TEST_WORKFLOW = "pull_request.py"
READY_FOR_MERGE_CUSTOM_STATUS_NAME = "Mergeable Check"
GH_STATUS_BADGE_URL = "https://raw.githubusercontent.com/ClickHouse/ClickHouse/{ref}/ci/assets/badges"

CI_DB_READ_USER = "play"
CI_DB_READ_URL = "https://xy8c38q4lw.us-east-2.aws.clickhouse-staging.com"

EVENT_FEED_S3_PATH = "clickhouse-test-reports-private/slack_feed"

# SSM parameter with the Slack bot token for CI notifications (`Slack` poster).
SECRET_SLACK_BOT_TOKEN = "praktika_slack_app_token"

# Report viewer page kept outside the vendored ci/praktika so this copy can
# diverge from praktika's and is not clobbered by framework syncs.
HTML_PAGE_FILE = "./ci/assets/praktika.html"
# Object name the report viewer page is uploaded under and referenced by in
# report URLs (the praktika default is report.html).
HTML_PAGE_NAME = "praktika.html"

AWS_REGION = "us-east-1"
AWS_PROFILE = "default"

# Substrings used to classify and categorize test failures based on error output.
# Use the following query to find test failures NOT covered by current patterns:
# WITH ['Timeout', 'AssertionError', 'E   assert', 'E   Exception', 'E   NameError', 'Connection refused', 'UnboundLocalError', 'AttributeError', 'Too many retry attempts', 'E   FileNotFoundError', 'E   RuntimeError', 'Connection has been closed', 'E   Failed', 'E   ValueError', 'E   KeyError', 'InternalError', 'syntax error', 'E   TypeError', 'E   OSError', 'Code:', 'ClientError', 'QueryRuntimeException', 'Max retries exceeded with url', 'UnicodeDecodeError', 'Py4JError', 'ConnectionLoss', 'Connection reset by peer', 'Exception:', 'Failure:', 'ExistsError', 'ConnectionError', 'Client Error', 'Errno']
# AS reasons
# SELECT test_context_raw
# FROM checks
# WHERE match(test_name, '^test_')
#   AND test_context_raw != ''
#   AND test_status = 'FAIL'
#   AND check_name LIKE 'Integration%'
#   AND check_start_time > now() - INTERVAL 3 MONTH
#   AND NOT arrayExists(
#         r -> positionCaseInsensitive(ifNull(test_context_raw, ''), r) > 0,
#         reasons
#       )
# LIMIT 100;
TEST_FAILURE_PATTERNS = [
    # Common Functional tests failures
    "Timeout",
    "having stderror",
    "result differs with reference",
    "return code",
    "Test runs too long",
    "having exception in stdout",
    "server died",
    "liveness check failed",
    "Test internal error:",
    # Common Integration tests failures
    "AssertionError",
    "E   assert",
    "E   Exception",
    "E   NameError",
    "Connection refused",
    "UnboundLocalError",
    "AttributeError",
    "Too many retry attempts",
    "E   FileNotFoundError",
    "E   RuntimeError",
    "Connection has been closed",
    "E   Failed",
    "E   ValueError",
    "E   KeyError",
    "InternalError",
    "syntax error",
    "E   TypeError",
    "E   OSError",
    "Code:",
    "ClientError",
    "QueryRuntimeException",
    "Max retries exceeded with url",
    "UnicodeDecodeError",
    "Py4JError",
    "ConnectionLoss",
    "Connection reset by peer",
    "Exception:",
    "Failure:",
    "ExistsError",
    "ConnectionError",
    "Client Error",
    "Errno",
]
