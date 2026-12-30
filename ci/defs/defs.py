import re

from praktika import Artifact, Docker, Secret
from praktika.utils import MetaClasses, Utils

# i.e. "ClickHouse/ci/tmp"
TEMP_DIR = f"{Utils.cwd()}/ci/tmp"  # == _Settings.TEMP_DIR != env_helper.TEMP_PATH

SYNC = "CH Inc sync"

GH_AUTH_TRUSTED_LAMBDA_NAME = "mint-token-trusted-lambda-terraform"

# `contents: write` token
GH_AUTH_WRITE_LAMBDA_NAME = "clickhouse-gh-token"

S3_BUCKET_NAME = "clickhouse-builds"
S3_REPORT_BUCKET_NAME = "clickhouse-test-reports"
S3_BUCKET_HTTP_ENDPOINT = "clickhouse-builds.s3.amazonaws.com"
S3_REPORT_BUCKET_HTTP_ENDPOINT = "s3.amazonaws.com/clickhouse-test-reports"


class RunnerLabels:
    AMD_LARGE = ["self-hosted", "amd-large"]
    ARM_LARGE = ["self-hosted", "arm-large"]
    ARM_LARGE_STORAGE = ["self-hosted", "arm-large-storage"]
    AMD_MEDIUM = ["self-hosted", "amd-medium"]
    ARM_MEDIUM = ["self-hosted", "arm-medium"]
    AMD_MEDIUM_CPU = ["self-hosted", "amd-medium-cpu"]
    ARM_MEDIUM_CPU = ["self-hosted", "arm-medium-cpu"]
    AMD_MEDIUM_MEM = ["self-hosted", "amd-medium-mem"]
    ARM_MEDIUM_MEM = ["self-hosted", "arm-medium-mem"]
    ARM_MEDIUM_STORAGE = ["self-hosted", "arm-medium-storage"]
    AMD_SMALL = ["self-hosted", "amd-small"]
    ARM_SMALL = ["self-hosted", "arm-small"]
    AMD_SMALL_CI_SERVICE = ["self-hosted", "amd-small-ci-service"]
    ARM_SMALL_CI_SERVICE = ["self-hosted", "arm-small-ci-service"]
    AMD_SMALL_MEM = ["self-hosted", "amd-small-mem"]
    ARM_SMALL_MEM = ["self-hosted", "arm-small-mem"]
    MACOS_ARM_SMALL = ["self-hosted", "macos-m2"]
    AMD_TINY = ["self-hosted", "amd-tiny"]
    ARM_TINY = ["self-hosted", "arm-tiny"]
    ARM_SMALL_REVIEW = ["self-hosted", "arm-small-review"]
    RELEASE_RUNNER = ["self-hosted", "release-runner"]


class CIFiles:
    UNIT_TESTS_RESULTS = f"{TEMP_DIR}/unit_tests_result.json"
    UNIT_TESTS_BIN = f"{TEMP_DIR}/build/src/unit_tests_dbms"


BASE_BRANCH = "master"

NIGHTLY_PERF_BATCH_JOBS = [f"{b}/4" for b in range(1, 5)]
# {"<test>.xml": "N/4" | "<extra_job>" | "skip"}, see tests/performance/README.md. Balanced by the ARM wall times of 2026-10-22.
NIGHTLY_PERF_PLACEMENT = {
    "arrow_flight_loopback.xml": "1/4",
    "encodings_hits.xml": "1/4",
    "formats_hits_read.xml": "1/4",
    "join_algorithms_sf10.xml": "1/4",
    "json_bluesky.xml": "1/4",
    "projections_hits.xml": "1/4",
    "skip_index_minmax_set_hits.xml": "1/4",
    "analyzer_large_queries.xml": "2/4",
    "external_sort_hits.xml": "2/4",
    "iceberg_suite_local_tpcds_sf100.xml": "2/4",
    "parquet_pushdown_long.xml": "2/4",
    "tpch_sf100.xml": "2/4",
    "tpcds_sf100.xml": "3/4",
    "external_aggregation_hits.xml": "4/4",
    "formats_hits_write.xml": "4/4",
    "iceberg_compaction.xml": "4/4",
    "iceberg_deletes_scale.xml": "4/4",
    "iceberg_rest_catalog.xml": "4/4",
    "iceberg_scale_manifests.xml": "4/4",
    "iceberg_time_travel_evolution.xml": "4/4",
    "iceberg_write_scale.xml": "4/4",
    "insert_async_dedup.xml": "4/4",
    "lakes_cross_format.xml": "4/4",
    "merges_optimize_final.xml": "4/4",
    "mutations_big_table.xml": "4/4",
    "parquet_s3_read.xml": "4/4",
    "partitions_many.xml": "4/4",
    "query_shapes_hits.xml": "4/4",
    "vector_index_laion.xml": "4/4",
}
assert all(j in NIGHTLY_PERF_BATCH_JOBS or re.fullmatch("[a-z0-9_]+", j) for j in NIGHTLY_PERF_PLACEMENT.values()), NIGHTLY_PERF_PLACEMENT

azure_secret = Secret.Config(
    name="azure_connection_string",
    type=Secret.Type.AWS_SSM_PARAMETER,
    region="us-east-1",
)

SECRETS = [
    Secret.Config(
        name="clickhouse-dockerhub-registry",
        type=Secret.Type.AWS_SSM_PARAMETER,
        region="us-east-1",
    ),
    Secret.Config(
        name="clickhouse-test-stat-connection",
        type=Secret.Type.AWS_SSM_PARAMETER,
        region="us-east-1",
    ),
    azure_secret,
    Secret.Config(
        name="/github-app/clickhouse-gh.clickhouse-app-id",
        type=Secret.Type.AWS_SSM_SECRET,
        region="us-east-1",
    ),
    Secret.Config(
        name="/github-app/clickhouse-gh.clickhouse-app-key",
        type=Secret.Type.AWS_SSM_SECRET,
        region="us-east-1",
    ),
    Secret.Config(
        name="/github-app/clickhouse-gh.installation_id",
        type=Secret.Type.AWS_SSM_SECRET,
        region="us-east-1",
    ),
]

# Push-only secrets: consumed by the loom code.refresh pre_hook, which runs
# only in MasterCI and ReleaseBranchCI. Kept out of the shared SECRETS list
# so untrusted lanes (pull_request, backport) never register them and PR
# code cannot resolve the loom writer token via Info.get_secret.
LOOM_SECRETS = [
    Secret.Config(
        name="loom-url",
        type=Secret.Type.AWS_SSM_PARAMETER,
        region="us-east-1",
    ),
    Secret.Config(
        name="loom-ci-token",
        type=Secret.Type.AWS_SSM_PARAMETER,
        region="us-east-1",
    ),
]

# In-region AWS Ubuntu mirror. Canonical's archive.ubuntu.com (amd64) /
# ports.ubuntu.com (arm64) are frequently unreachable over IPv4 from the runners
# and have no IPv6 route; the in-region mirror is reachable and fast. Passed as
# build args to the Ubuntu-based images, whose Dockerfiles keep canonical
# defaults so local builds are unchanged.
APT_MIRROR_BUILD_ARGS = {
    "apt_archive": "http://us-east-1.ec2.archive.ubuntu.com",
    "apt_ports_archive": "http://us-east-1.ec2.ports.ubuntu.com",
}

DOCKERS = [
    Docker.Config(
        name="clickhouse/style-test",
        path="./ci/docker/style-test",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
        build_args=APT_MIRROR_BUILD_ARGS,
    ),
    Docker.Config(
        name="clickhouse/fasttest",
        path="./ci/docker/fasttest",
        platforms=Docker.Platforms.arm_amd,
        depends_on=["clickhouse/cctools"],
        build_args=APT_MIRROR_BUILD_ARGS,
    ),
    Docker.Config(
        name="clickhouse/binary-builder",
        path="./ci/docker/binary-builder",
        platforms=Docker.Platforms.arm_amd,
        depends_on=["clickhouse/fasttest", "clickhouse/cctools"],
    ),
    Docker.Config(
        name="clickhouse/clang-tidy-builder",
        path="./ci/docker/clang-tidy-builder",
        platforms=[Docker.Platforms.ARM],
        depends_on=["clickhouse/binary-builder"],
    ),
    Docker.Config(
        name="clickhouse/wasm-builder",
        path="./ci/docker/wasm-builder",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/stateless-test",
        path="./ci/docker/stateless-test",
        platforms=Docker.Platforms.arm_amd,
        depends_on=["clickhouse/test-base", "clickhouse/cctools"],
    ),
    Docker.Config(
        name="clickhouse/cctools",
        path="./ci/docker/cctools",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
        build_args=APT_MIRROR_BUILD_ARGS,
    ),
    Docker.Config(
        name="clickhouse/utils",
        path="./ci/docker/utils",
        platforms=[Docker.Platforms.AMD],
        depends_on=["clickhouse/fasttest"],
    ),
    Docker.Config(
        name="clickhouse/test-base",
        path="./ci/docker/test-base",
        platforms=Docker.Platforms.arm_amd,
        depends_on=["clickhouse/cctools"],
        build_args=APT_MIRROR_BUILD_ARGS,
    ),
    Docker.Config(
        name="clickhouse/stress-test",
        path="./ci/docker/stress-test",
        platforms=Docker.Platforms.arm_amd,
        depends_on=["clickhouse/stateless-test"],
    ),
    Docker.Config(
        name="clickhouse/fuzzer",
        path="./ci/docker/fuzzer",
        platforms=Docker.Platforms.arm_amd,
        depends_on=["clickhouse/test-base"],
    ),
    Docker.Config(
        name="clickhouse/performance-comparison",
        path="./ci/docker/performance-comparison",
        platforms=Docker.Platforms.arm_amd,
        depends_on=["clickhouse/test-base", "clickhouse/cctools"],
    ),
    Docker.Config(
        name="clickhouse/keeper-jepsen-test",
        path="./ci/docker/keeper-jepsen-test",
        platforms=Docker.Platforms.arm_amd,
        depends_on=["clickhouse/test-base"],
    ),
    Docker.Config(
        name="clickhouse/server-jepsen-test",
        path="./ci/docker/server-jepsen-test",
        platforms=Docker.Platforms.arm_amd,
        depends_on=["clickhouse/test-base"],
    ),
    Docker.Config(
        name="clickhouse/integration-test",
        path="./ci/docker/integration/base",
        platforms=Docker.Platforms.arm_amd,
        depends_on=["clickhouse/test-base", "clickhouse/cctools"],
    ),
    Docker.Config(
        name="clickhouse/integration-tests-runner",
        path="./ci/docker/integration/runner",
        platforms=Docker.Platforms.arm_amd,
        depends_on=["clickhouse/test-base", "clickhouse/cctools"],
    ),
    Docker.Config(
        name="clickhouse/integration-test-with-unity-catalog",
        path="./ci/docker/integration/clickhouse_with_unity_catalog",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/integration-test-with-hms",
        path="./ci/docker/integration/clickhouse_with_hms_catalog",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/integration-helper",
        path="./ci/docker/integration/helper_container",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/kerberos-kdc",
        path="./ci/docker/integration/kerberos_kdc",
        platforms=[Docker.Platforms.AMD],
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/test-mysql80",
        path="./ci/docker/integration/mysql80",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/test-mysql57",
        path="./ci/docker/integration/mysql57",
        platforms=Docker.Platforms.AMD,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/mysql-golang-client",
        path="./ci/docker/integration/mysql_golang_client",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/mysql-java-client",
        path="./ci/docker/integration/mysql_java_client",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/mysql-js-client",
        path="./ci/docker/integration/mysql_js_client",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/arrowflight-server-test",
        path="./ci/docker/integration/arrowflight",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/dotnet-client",
        path="./ci/docker/integration/dotnet_client",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/mysql-php-client",
        path="./ci/docker/integration/mysql_php_client",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/nginx-dav",
        path="./ci/docker/integration/nginx_dav",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/postgresql-java-client",
        path="./ci/docker/integration/postgresql_java_client",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
        build_args=APT_MIRROR_BUILD_ARGS,
    ),
    Docker.Config(
        name="clickhouse/python-bottle",
        path="./ci/docker/integration/resolver",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/s3-proxy",
        path="./ci/docker/integration/s3_proxy",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/docs-builder",
        path="./ci/docker/docs-builder",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/install-deb-test",
        path="./ci/docker/install/deb",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
        build_args=APT_MIRROR_BUILD_ARGS,
    ),
    Docker.Config(
        name="clickhouse/install-rpm-test",
        path="./ci/docker/install/rpm",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
    ),
    Docker.Config(
        name="clickhouse/sqlancer-test",
        path="./ci/docker/sqlancer-test",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
        build_args=APT_MIRROR_BUILD_ARGS,
    ),
    Docker.Config(
        name="clickhouse/mysql_dotnet_client",
        path="./ci/docker/integration/mysql_dotnet_client",
        platforms=Docker.Platforms.arm_amd,
        depends_on=[],
        build_args=APT_MIRROR_BUILD_ARGS,
    ),
]


class BuildTypes(metaclass=MetaClasses.WithIter):
    AMD_DEBUG = "amd_debug"
    AMD_RELEASE = "amd_release"
    # The release builds of master made exactly like a PR release build (MasterCI
    # only, see PERFORMANCE_REFERENCE_TO_RELEASE in build_clickhouse.py). Their
    # server binary is the reference of the PR performance comparison, and as
    # master builds they also fill the shared sccache that PR builds read.
    AMD_RELEASE_PERFORMANCE_REFERENCE = "amd_release_performance_reference"
    AMD_BINARY = "amd_binary"
    AMD_ASAN_UBSAN = "amd_asan_ubsan"
    AMD_TSAN = "amd_tsan"
    AMD_MSAN = "amd_msan"
    ARM_RELEASE = "arm_release"
    ARM_RELEASE_PERFORMANCE_REFERENCE = "arm_release_performance_reference"
    ARM_DEBUG = "arm_debug"
    ARM_ASAN_UBSAN = "arm_asan_ubsan"
    ARM_TSAN = "arm_tsan"
    ARM_MSAN = "arm_msan"
    LLVM_COVERAGE_BUILD = "llvm_coverage_build"
    PER_TEST_COVERAGE = "amd_llvm_coverage_per_test"
    AMD_COVERAGE = "amd_coverage"
    ARM_BINARY = "arm_binary"
    AMD_TIDY = "amd_tidy"
    ARM_TIDY = "arm_tidy"
    # The limited clang-tidy check. Configured exactly like `arm_tidy`, but
    # instead of running clang-tidy over the whole tree it analyzes only the
    # translation units the change touches, which is what makes it fast enough
    # to be part of the merge queue.
    # See ci/jobs/scripts/clang_tidy_changed_files.py.
    ARM_TIDY_CHANGED_FILES = "arm_tidy_changed_files"
    # The checks of the fields of AST classes on the lines a pull request
    # changes. Configured exactly like `arm_tidy`.
    # See ci/jobs/scripts/clang_tidy_ast_ownership.py.
    ARM_TIDY_AST_OWNERSHIP = "arm_tidy_ast_ownership"
    # The checks of `[[maybe_unused]]` on parameters, on the lines a pull
    # request changes. Configured exactly like `arm_tidy`.
    # See ci/jobs/scripts/clang_tidy_maybe_unused.py.
    ARM_TIDY_MAYBE_UNUSED = "arm_tidy_maybe_unused"
    AMD_DARWIN = "amd_darwin"
    ARM_DARWIN = "arm_darwin"
    # Cross-build for Windows (mingw-w64). It links a native PE `clickhouse.exe`, runs it under
    # Wine and publishes it. The port is not finished. See
    # docs/resources/develop-contribute/build/build-cross-windows.mdx.
    AMD_WINDOWS = "amd_windows"
    ARM_V80COMPAT = "arm_v80compat"
    AMD_FREEBSD = "amd_freebsd"
    AMD_ILLUMOS = "amd_illumos"
    PPC64LE = "ppc64le"
    AMD_COMPAT = "amd_compat"
    RISCV64 = "riscv64"
    S390X = "s390x"
    LOONGARCH64 = "loongarch64"
    # WebAssembly (wasm64, through Emscripten). Experimental: the multicall `clickhouse`
    # binary builds, and `clickhouse local` runs under Node.js >= 24 and in browsers.
    # The CI job pins the binary target (see build_clickhouse.py).
    WASM64 = "wasm64"
    # The standalone WebAssembly build of just the SQL parser (`utils/wasm-parser`), for a
    # browser. A CMake project of its own rather than a target of this tree, with its own
    # toolchain and its own job script - see `build_wasm_parser.py`.
    WASM_PARSER = "wasm_parser"
    ARM_FUZZERS = "arm_fuzzers"
    AMD_CFI = "amd_cfi"


class JobNames:
    DOCKER_BUILDS_ARM = "Dockers build (arm)"
    DOCKER_BUILDS_AMD = "Dockers build (amd)"
    STYLE_CHECK = "Style check"
    CODE_REVIEW = "Code Review"
    SET_SYNC_STATUS = "Set sync status"
    FAST_TEST = "Fast test"
    LIBCXX_EXTERNAL_THREADING = "Libcxx external threading tests"
    CLANG_TIDY_CHANGED_FILES = "Clang-tidy (changed files)"
    AST_OWNERSHIP_CHANGED_LINES = "AST ownership (changed lines)"
    MAYBE_UNUSED_CHANGED_LINES = "Maybe unused (changed lines)"
    BUILD = "Build"
    UNITTEST = "Unit tests"
    STATELESS = "Stateless tests"
    STATEFUL = "Stateful tests"
    INTEGRATION = "Integration tests"
    STRESS = "Stress test"
    UPGRADE = "Upgrade check"
    PERFORMANCE = "Performance Comparison"
    COMPATIBILITY = "Compatibility check"
    SIGN_MACOS = "Sign macOS binary"
    DOCS_MINTLIFY = "Docs check (Mintlify)"
    DOCS_EXAMPLES = "Docs examples"
    CLICKBENCH = "ClickBench"
    DOCKER_SERVER = "Docker server image"
    DOCKER_KEEPER = "Docker keeper image"
    SQL_TEST = "SQLTest"
    SQL_LOGIC_TEST = "SQLLogic test"
    SQL_STORM_TEST = "SQLStorm test"
    SQLANCER = "SQLancer"
    # No "++": the job name becomes the GitHub Actions job id via
    # Utils.normalize_string, and '+' is not a valid id character.
    SQLANCER_PP = "SQLancerPP"
    DATALAKE_FUZZER = "Data lake fuzzer"
    LLVM_COVERAGE = "LLVM Coverage"
    PROMQL_COMPLIANCE = "PromQL Compliance"
    BUILD_PROFILE_DIFF = "Build profile diff"
    INSTALL_TEST = "Install packages"
    ASTFUZZER = "AST fuzzer"
    LACASADELDOLOR = "La Casa Del Dolor"
    BUILDOCKER = "BuildDockers"
    BUGFIX_VALIDATE = "Bugfix validation"
    # Per-arch bugfix validation jobs. Each runs the new/modified test on
    # master HEAD and on the PR, and reports one of three top-level statuses:
    #   * `OK`     : bug reproduced on master HEAD AND fixed on PR (validated)
    #   * `SKIPPED`: bug did not reproduce on master HEAD on this arch
    #                (no-repro: another arch can still validate)
    #   * `ERROR`  : infrastructure error / inconclusive run (no signal)
    # The runners (`ci/jobs/functional_tests.py`,
    # `ci/jobs/integration_test_job.py`) propagate `SKIPPED` to the top-level
    # `R` directly so the post-hook does not treat the no-repro case as
    # validated; see `invert_bugfix_validation_status`.
    # Per-arch jobs are configured with `allow_failure=True` so a genuine
    # `ERROR` (sanitizer assert, OOM, runner termination) does not block PR
    # merge on its own. The merge-blocking decision is made by the
    # `new_tests_check.py` post-hook, which uses strict `is_success` (`OK` or
    # `XFAIL`); `SKIPPED`/`ERROR`/`FAIL` per-arch jobs do NOT count as a
    # validation. The bug is considered validated as long as AT LEAST ONE
    # per-arch job is strict-success.
    BUGFIX_VALIDATE_FT_AMD = "Bugfix validation (functional tests, amd64)"
    BUGFIX_VALIDATE_FT_ARM = "Bugfix validation (functional tests, aarch64)"
    BUGFIX_VALIDATE_IT_AMD = "Bugfix validation (integration tests, amd64)"
    BUGFIX_VALIDATE_IT_ARM = "Bugfix validation (integration tests, aarch64)"
    # Unit-test (gtest) bugfix validation. Unlike the functional/integration
    # validators above, this is a single ARM-only job: it builds a merge-base
    # "before" `unit_tests_dbms` (ARM ASan+UBSan) in-job and reports
    # `OK`/`XFAIL`/`FAIL` directly, so it is not part of the per-arch
    # aggregation in `new_tests_check.py`.
    BUGFIX_VALIDATE_UT = "Bugfix validation (unit tests)"
    JEPSEN_KEEPER = "ClickHouse Keeper Jepsen"
    JEPSEN_SERVER = "ClickHouse Server Jepsen"
    LIBFUZZER_TEST = "libFuzzer tests"
    LIBFUZZER_CORPUS_MINIMIZATION = "libFuzzer corpus minimization"
    PARSER_MEMORY_CHECK = "Parser memory check"
    STORAGE_MEMORY_CHECK = "Storage memory check"
    BUILD_TOOLCHAIN = "Build Toolchain (PGO, BOLT)"
    UPDATE_TOOLCHAIN_DOCKERFILE = "Update Toolchain Dockerfile"
    COLLECT_CLICKHOUSE_PROFILES = "Collect ClickHouse Profiles (PGO, BOLT)"


class ToolSet:
    COMPILER_C = "clang-23"
    COMPILER_CPP = "clang++-23"

    COMPILER_CACHE = "sccache"
    COMPILER_CACHE_LEGACY = "sccache"


class ArtifactNames:
    CH_AMD_DEBUG = "CH_AMD_DEBUG"
    CH_AMD_LLVM_COVERAGE_BUILD = (
        "CH_AMD_LLVM_COVERAGE_BUILD"  # build with LLVM coverage enabled
    )
    CH_AMD_PER_TEST_COVERAGE_BUILD = (
        "CH_AMD_PER_TEST_COVERAGE_BUILD"  # build with LLVM coverage + per-test depth instrumentation
    )
    LLVM_COVERAGE_FILE = "LLVM_COVERAGE_FILE"  # .profdata file
    LLVM_COVERAGE_INFO_FILE = "LLVM_COVERAGE_INFO_FILE"  # .info file generated from .profdata, used for debugging coverage results
    CH_AMD_RELEASE = "CH_AMD_RELEASE"
    CH_AMD_RELEASE_PERFORMANCE_REFERENCE = "CH_AMD_RELEASE_PERFORMANCE_REFERENCE"
    CH_AMD_ASAN_UBSAN = "CH_AMD_ASAN_UBSAN"
    CH_AMD_TSAN = "CH_AMD_TSAN"
    CH_AMD_MSAN = "CH_AMD_MSAN"
    CH_AMD_BINARY = "CH_AMD_BINARY"
    CH_ARM_RELEASE = "CH_ARM_RELEASE"
    CH_ARM_RELEASE_PERFORMANCE_REFERENCE = "CH_ARM_RELEASE_PERFORMANCE_REFERENCE"
    CH_ARM_DEBUG = "CH_ARM_DEBUG"
    CH_ARM_ASAN_UBSAN = "CH_ARM_ASAN_UBSAN"
    CH_ARM_TSAN = "CH_ARM_TSAN"
    CH_ARM_MSAN = "CH_ARM_MSAN"

    CH_COV_BIN = "CH_COV_BIN"
    CH_ARM_BINARY = "CH_ARM_BIN"
    CH_TIDY_BIN = "CH_TIDY_BIN"
    CH_AMD_DARWIN_BIN = "CH_AMD_DARWIN_BIN"
    CH_ARM_DARWIN_BIN = "CH_ARM_DARWIN_BIN"
    CH_AMD_DARWIN_PLAIN = "CH_AMD_DARWIN_PLAIN"
    CH_ARM_DARWIN_PLAIN = "CH_ARM_DARWIN_PLAIN"
    CH_AMD_DARWIN_SIGNED = "CH_AMD_DARWIN_SIGNED"
    CH_ARM_DARWIN_SIGNED = "CH_ARM_DARWIN_SIGNED"
    CH_ARM_V80COMPAT = "CH_ARMV80C_DARWIN_BIN"
    CH_AMD_FREEBSD = "CH_ARM_FREEBSD_BIN"
    CH_AMD_ILLUMOS = "CH_AMD_ILLUMOS_BIN"
    CH_AMD_WINDOWS = "CH_AMD_WINDOWS_BIN"
    CH_PPC64LE = "CH_PPC64LE_BIN"
    CH_AMD_COMPAT = "CH_AMD_COMPAT_BIN"
    CH_RISCV64 = "CH_RISCV64_BIN"
    CH_S390X = "CH_S390X_BIN"
    CH_LOONGARCH64 = "CH_LOONGARCH64_BIN"
    CH_WASM64 = "CH_WASM64_BIN"
    CH_WASM_PARSER = "CH_WASM_PARSER_BIN"

    FAST_TEST = "FAST_TEST"

    UNITTEST_ARM_DEBUG = "UNITTEST_ARM_DEBUG"
    UNITTEST_ARM_ASAN_UBSAN = "UNITTEST_ARM_ASAN_UBSAN"
    UNITTEST_ARM_TSAN = "UNITTEST_ARM_TSAN"
    UNITTEST_AMD_MSAN = "UNITTEST_AMD_MSAN"
    UNITTEST_LLVM_COVERAGE = "UNITTEST_LLVM_COVERAGE"

    WYRD_UNITTEST_ARM_DEBUG = "WYRD_UNITTEST_ARM_DEBUG"
    WYRD_UNITTEST_ARM_ASAN_UBSAN = "WYRD_UNITTEST_ARM_ASAN_UBSAN"
    WYRD_UNITTEST_ARM_TSAN = "WYRD_UNITTEST_ARM_TSAN"
    WYRD_UNITTEST_AMD_MSAN = "WYRD_UNITTEST_AMD_MSAN"

    # Packages are built for the release builds only - they are what gets published, and
    # everything else in CI runs from the `CH_*` binary.
    DEB_AMD_RELEASE = "DEB_AMD_RELEASE"
    DEB_ARM_RELEASE = "DEB_ARM_RELEASE"

    RPM_AMD_RELEASE = "RPM_AMD_RELEASE"
    RPM_ARM_RELEASE = "RPM_ARM_RELEASE"

    TGZ_AMD_RELEASE = "TGZ_AMD_RELEASE"
    TGZ_ARM_RELEASE = "TGZ_ARM_RELEASE"

    ARM_FUZZERS = "ARM_FUZZERS"
    FUZZERS_CORPUS = "FUZZERS_CORPUS"
    CLICKHOUSE_EXAMPLES = "CLICKHOUSE_EXAMPLES"

    TOOLCHAIN_PGO_BOLT_AMD = "TOOLCHAIN_PGO_BOLT_AMD"
    TOOLCHAIN_PGO_BOLT_ARM = "TOOLCHAIN_PGO_BOLT_ARM"
    CH_AMD_CFI = "CH_AMD_CFI"

    CLICKHOUSE_PGO_PROFILE_AMD = "CLICKHOUSE_PGO_PROFILE_AMD"
    CLICKHOUSE_PGO_PROFILE_ARM = "CLICKHOUSE_PGO_PROFILE_ARM"
    CLICKHOUSE_BOLT_PROFILE_AMD = "CLICKHOUSE_BOLT_PROFILE_AMD"
    CLICKHOUSE_BOLT_PROFILE_ARM = "CLICKHOUSE_BOLT_PROFILE_ARM"


LLVM_FT_NUM_BATCHES = 3
LLVM_IT_NUM_BATCHES = 8
# Batch count of the ASan integration-test flavor, which runs the whole integration suite
# on `AMD_MEDIUM` with three xdist workers against a two-hour pytest `--session-timeout`.
#
# Eight, not six: the suite measures about 112000 test-seconds, so six batches put the heaviest
# shard at 119.7 of the 120 available minutes - no margin at all, however well they are
# balanced - and this flavor, when it still carried the old-analyzer flag, timed out 133 times
# in the three weeks after it went to six. Eight brings the heaviest shard to 82 minutes, 68%
# of the budget.
#
# Batches are the right lever rather than a longer timeout: the aggregate compute is unchanged,
# since the work is the same and only the parallelism differs, so the only cost is one more
# per-batch setup - and the job gets its answer 25% sooner.
#
# To re-measure, score the packing of `get_optimal_test_batch` against per-module
# `sum(test_duration_ms)` from CIDB rather than against its own `TEST_DURATIONS` table - that
# table currently sums to 97000 test-seconds against a measured 112000, so it reports every
# shard as evenly packed while the measured spread across six is 1.24.
ASAN_IT_NUM_BATCHES = 8
# The s3 + DBReplicated parallel variant runs the whole stateless suite un-batched
# and is the slowest job in CI (main run alone ~1h40m-2h10m under coverage
# instrumentation). It is split into batches so each shard finishes well inside
# the runner lease and is not torn down mid-job.
LLVM_FT_S3_DB_REPL_NUM_BATCHES = 3
# The sequential counterpart is lighter than the parallel variant but still slow
# enough to benefit from being split, so it gets its own (smaller) batch count.
LLVM_FT_S3_DB_REPL_SEQUENTIAL_NUM_BATCHES = 2
# The ParallelReplicas and AsyncInsert s3 variants run the whole stateless
# suite, but only their parallel flavors come close to the job timeout, so only
# those two are batched; the sequential ones stay un-batched.
LLVM_FT_S3_PARALLEL_NUM_BATCHES = 2
LLVM_FT_ARTIFACTS_LIST = [
    # default.profdata files for 3 batches from Stateless(Functional) tests
    ArtifactNames.LLVM_COVERAGE_FILE + f"_ft_{batch}"
    for total_batches in (LLVM_FT_NUM_BATCHES,)
    for batch in range(1, total_batches + 1)
]

LLVM_FT_ARTIFACTS_LIST += [
    # default.profdata files for batches from Functional tests with S3 + DBReplicated, parallel execution
    ArtifactNames.LLVM_COVERAGE_FILE + f"_ft_s3_db_repl_parallel_{batch}"
    for total_batches in (LLVM_FT_S3_DB_REPL_NUM_BATCHES,)
    for batch in range(1, total_batches + 1)
]

LLVM_FT_ARTIFACTS_LIST += [
    # default.profdata files for batches from Functional tests with S3 + DBReplicated, sequential execution
    ArtifactNames.LLVM_COVERAGE_FILE + f"_ft_s3_db_repl_sequential_{batch}"
    for total_batches in (LLVM_FT_S3_DB_REPL_SEQUENTIAL_NUM_BATCHES,)
    for batch in range(1, total_batches + 1)
]

LLVM_FT_ARTIFACTS_LIST += [
    # default.profdata files for batches from Functional tests with ParallelReplicas/AsyncInsert + S3, parallel execution
    ArtifactNames.LLVM_COVERAGE_FILE + f"_ft_s3{flavor}_parallel_{batch}"
    for flavor in ("", "_async")
    for total_batches in (LLVM_FT_S3_PARALLEL_NUM_BATCHES,)
    for batch in range(1, total_batches + 1)
]

LLVM_FT_ARTIFACTS_LIST += [
    # default.profdata files for jobs from Functional tests with ParallelReplicas/AsyncInsert + S3, sequential execution
    ArtifactNames.LLVM_COVERAGE_FILE + "_ft_s3_sequential",
    ArtifactNames.LLVM_COVERAGE_FILE + "_ft_s3_async_sequential",
]

LLVM_IT_ARTIFACTS_LIST = [
    # default.profdata files for the batches from Integration tests
    ArtifactNames.LLVM_COVERAGE_FILE + f"_it_{batch}"
    for total_batches in (LLVM_IT_NUM_BATCHES,)
    for batch in range(1, total_batches + 1)
]

LLVM_ARTIFACTS_LIST = (
    LLVM_FT_ARTIFACTS_LIST + LLVM_IT_ARTIFACTS_LIST + [ArtifactNames.LLVM_COVERAGE_FILE]
)

BINARIES_WITH_LONG_RETENTION = [
    ArtifactNames.CH_AMD_DEBUG,
    ArtifactNames.CH_AMD_RELEASE,
    ArtifactNames.CH_AMD_ASAN_UBSAN,
    ArtifactNames.CH_AMD_TSAN,
    ArtifactNames.CH_AMD_MSAN,
    ArtifactNames.CH_ARM_RELEASE,
    ArtifactNames.CH_ARM_DEBUG,
    ArtifactNames.CH_ARM_ASAN_UBSAN,
    ArtifactNames.CH_ARM_TSAN,
    ArtifactNames.CH_ARM_MSAN,
]


def with_long_retention_tags(artifacts):
    """Tag the long-retention binaries among `artifacts`, leaving the rest as is.

    The tags feed the job digest, so workflows sharing a build cache entry have to
    apply the same ones. They cannot overwrite each other's uploads: the S3 prefix
    carries the workflow and the job name as well as the branch and the commit.
    """
    return [
        artifact.add_tags({"retention": "long"})
        if artifact.name in BINARIES_WITH_LONG_RETENTION
        else artifact
        for artifact in artifacts
    ]


class ArtifactConfigs:
    clickhouse_binaries = Artifact.Config(
        name="...",
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/build/programs/self-extracting/clickhouse",
    ).parametrize(
        names=[
            ArtifactNames.CH_AMD_DEBUG,
            ArtifactNames.CH_AMD_LLVM_COVERAGE_BUILD,
            ArtifactNames.CH_AMD_PER_TEST_COVERAGE_BUILD,
            ArtifactNames.CH_AMD_RELEASE,
            ArtifactNames.CH_AMD_ASAN_UBSAN,
            ArtifactNames.CH_AMD_TSAN,
            ArtifactNames.CH_AMD_MSAN,
            ArtifactNames.CH_ARM_RELEASE,
            ArtifactNames.CH_ARM_DEBUG,
            ArtifactNames.CH_ARM_ASAN_UBSAN,
            ArtifactNames.CH_ARM_TSAN,
            ArtifactNames.CH_ARM_MSAN,
            ArtifactNames.CH_COV_BIN,
            ArtifactNames.CH_TIDY_BIN,
            ArtifactNames.CH_AMD_DARWIN_BIN,
            ArtifactNames.CH_ARM_DARWIN_BIN,
            ArtifactNames.CH_ARM_V80COMPAT,
            ArtifactNames.CH_AMD_FREEBSD,
            ArtifactNames.CH_PPC64LE,
            ArtifactNames.CH_AMD_COMPAT,
            ArtifactNames.CH_RISCV64,
            ArtifactNames.CH_S390X,
            ArtifactNames.CH_LOONGARCH64,
            ArtifactNames.CH_AMD_CFI,
        ]
    )
    clickhouse_binaries.append(
        Artifact.Config(
            name=ArtifactNames.CH_AMD_ILLUMOS,
            type=Artifact.Type.S3,
            path=f"{TEMP_DIR}/build/programs/stripped/bin/clickhouse",
            compress_zst=True,
        )
    )
    # The self-extracting `clickhouse.exe`, as for the other platforms: it is meant to be
    # downloaded and run on a Windows machine, which has nothing to decompress a `.zst` file with.
    # It replaces itself with the program on the first run. There is no stripped variant.
    clickhouse_binaries.append(
        Artifact.Config(
            name=ArtifactNames.CH_AMD_WINDOWS,
            type=Artifact.Type.S3,
            path=f"{TEMP_DIR}/build/programs/self-extracting/clickhouse.exe",
        )
    )
    # Built by MasterCI only, hence not part of the shared `clickhouse_binaries`.
    clickhouse_performance_reference_binaries = Artifact.Config(
        name="...",
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/build/programs/self-extracting/clickhouse",
    ).parametrize(
        names=[
            ArtifactNames.CH_AMD_RELEASE_PERFORMANCE_REFERENCE,
            ArtifactNames.CH_ARM_RELEASE_PERFORMANCE_REFERENCE,
        ]
    )
    clickhouse_darwin_plain_binaries = Artifact.Config(
        name="...",
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/build/programs/clickhouse",
        compress_zst=True,
    ).parametrize(
        names=[
            ArtifactNames.CH_AMD_DARWIN_PLAIN,
            ArtifactNames.CH_ARM_DARWIN_PLAIN,
        ]
    )
    clickhouse_darwin_signed_zips = Artifact.Config(
        name="...",
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/clickhouse-macos.zip",
    ).parametrize(
        names=[
            ArtifactNames.CH_AMD_DARWIN_SIGNED,
            ArtifactNames.CH_ARM_DARWIN_SIGNED,
        ]
    )
    llvm_profdata_file = Artifact.Config(
        name="...",
        type=Artifact.Type.S3,
        path=[
            "./*.profdata",
        ],
        # The coverage merge (llvm-profdata) runs non-blocking and can produce no
        # .profdata (e.g. it crashes on a corrupt .profraw). A missing batch is
        # tolerated by the downstream LLVM Coverage aggregation, which globs
        # whatever .profdata files exist, so a missing file must not redden a
        # coverage job whose tests all passed. Marking the artifact optional lets
        # the runner skip a missing file with a warning instead of erroring.
        optional=True,
    ).parametrize(names=LLVM_ARTIFACTS_LIST)

    llvm_coverage_info_file = Artifact.Config(
        name=ArtifactNames.LLVM_COVERAGE_INFO_FILE,
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/llvm_coverage.info",
        # The LLVM Coverage job deliberately publishes no .info when its
        # measurement is incomplete (a shard profile is missing or corrupt), so
        # that "an .info exists for a commit" means "that commit's measurement
        # merged every shard". The diff gate walks master ancestors and uses the
        # first commit with an .info as its baseline, so withholding the file is
        # what keeps incomplete master runs out of the baseline series. A missing
        # file must therefore not redden the job that skipped on purpose.
        optional=True,
    )
    clickhouse_debians = Artifact.Config(
        name="*",
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/*.deb",
    ).parametrize(
        names=[
            ArtifactNames.DEB_AMD_RELEASE,
            ArtifactNames.DEB_ARM_RELEASE,
        ]
    )
    clickhouse_rpms = Artifact.Config(
        name="*",
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/*.rpm",
    ).parametrize(
        names=[
            ArtifactNames.RPM_AMD_RELEASE,
            ArtifactNames.RPM_ARM_RELEASE,
        ]
    )
    clickhouse_tgzs = Artifact.Config(
        name="*",
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/*64.tgz*",
    ).parametrize(
        names=[
            ArtifactNames.TGZ_AMD_RELEASE,
            ArtifactNames.TGZ_ARM_RELEASE,
        ]
    )
    unittests_binaries = [
        *Artifact.Config(
            name="...",
            type=Artifact.Type.S3,
            path=f"{TEMP_DIR}/build/src/unit_tests_dbms",
            compress_zst=True,
        ).parametrize(
            names=[
                ArtifactNames.UNITTEST_ARM_DEBUG,
                ArtifactNames.UNITTEST_ARM_ASAN_UBSAN,
                ArtifactNames.UNITTEST_ARM_TSAN,
                ArtifactNames.UNITTEST_AMD_MSAN,
                ArtifactNames.UNITTEST_LLVM_COVERAGE,
            ]
        ),
        *Artifact.Config(
            name="...",
            type=Artifact.Type.S3,
            path=f"{TEMP_DIR}/build/src/unit_tests_wyrd",
            compress_zst=True,
        ).parametrize(
            names=[
                ArtifactNames.WYRD_UNITTEST_ARM_DEBUG,
                ArtifactNames.WYRD_UNITTEST_ARM_ASAN_UBSAN,
                ArtifactNames.WYRD_UNITTEST_ARM_TSAN,
                ArtifactNames.WYRD_UNITTEST_AMD_MSAN,
            ]
        ),
    ]
    # `emcc` emits a pair: the WebAssembly module and the JavaScript that instantiates it
    # (memory setup, syscalls, the Web Workers backing pthreads).
    clickhouse_wasm = Artifact.Config(
        name=ArtifactNames.CH_WASM64,
        type=Artifact.Type.S3,
        path=[
            f"{TEMP_DIR}/build/programs/clickhouse.js",
            f"{TEMP_DIR}/build/programs/clickhouse.wasm",
        ],
    )
    # The two configurations of the standalone SQL parser that `Build (wasm_parser)` publishes:
    # everything, and the smallest build the project offers (no formatting, no access management).
    # No JavaScript sidecar, unlike the Emscripten build above - the module is a WASI reactor, and
    # the consumer supplies the preview1 imports. See utils/wasm-parser/README.md.
    wasm_parser = Artifact.Config(
        name=ArtifactNames.CH_WASM_PARSER,
        type=Artifact.Type.S3,
        path=[
            f"{TEMP_DIR}/build/parser.wasm",
            f"{TEMP_DIR}/build/parser-no-formatting-no-dcl.wasm",
        ],
    )
    fuzzers = Artifact.Config(
        name=ArtifactNames.ARM_FUZZERS,
        type=Artifact.Type.S3,
        path=[
            f"{TEMP_DIR}/build/programs/*_fuzzer",
            f"{TEMP_DIR}/build/programs/clickhouse-fuzzers",
            f"{TEMP_DIR}/build/programs/clickhouse-fuzzers.list",
            f"{TEMP_DIR}/build/programs/*_fuzzer.options",
            f"{TEMP_DIR}/build/programs/*.dict",
        ],
    )
    fuzzers_corpus = Artifact.Config(
        name=ArtifactNames.FUZZERS_CORPUS,
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/build/programs/*_seed_corpus.zip",
    )
    clickhouse_examples = Artifact.Config(
        name=ArtifactNames.CLICKHOUSE_EXAMPLES,
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/build/src/Examples/clickhouse-examples",
    )
    toolchain_pgo_bolt_amd = Artifact.Config(
        name=ArtifactNames.TOOLCHAIN_PGO_BOLT_AMD,
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/clang-pgo-bolt.tar.zst",
    )
    toolchain_pgo_bolt_arm = Artifact.Config(
        name=ArtifactNames.TOOLCHAIN_PGO_BOLT_ARM,
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/clang-pgo-bolt.tar.zst",
    )
    clickhouse_pgo_profile_amd = Artifact.Config(
        name=ArtifactNames.CLICKHOUSE_PGO_PROFILE_AMD,
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/clickhouse-pgo.profdata.zst",
    )
    clickhouse_pgo_profile_arm = Artifact.Config(
        name=ArtifactNames.CLICKHOUSE_PGO_PROFILE_ARM,
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/clickhouse-pgo.profdata.zst",
    )
    clickhouse_bolt_profile_amd = Artifact.Config(
        name=ArtifactNames.CLICKHOUSE_BOLT_PROFILE_AMD,
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/clickhouse-bolt.fdata.zst",
    )
    clickhouse_bolt_profile_arm = Artifact.Config(
        name=ArtifactNames.CLICKHOUSE_BOLT_PROFILE_ARM,
        type=Artifact.Type.S3,
        path=f"{TEMP_DIR}/clickhouse-bolt.fdata.zst",
    )
