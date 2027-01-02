import os

from praktika import Job
from praktika.settings import Settings
from praktika.utils import Utils

from ci.defs.functional_test_selection import targeted_variants
from ci.jobs.scripts.test_selection_config import SELECTION_CONFIG

from ci.defs.defs import (
    ASAN_IT_NUM_BATCHES,
    GH_AUTH_WRITE_LAMBDA_NAME,
    LLVM_ARTIFACTS_LIST,
    LLVM_FT_NUM_BATCHES,
    LLVM_FT_S3_DB_REPL_NUM_BATCHES,
    LLVM_FT_S3_DB_REPL_SEQUENTIAL_NUM_BATCHES,
    LLVM_FT_S3_PARALLEL_NUM_BATCHES,
    LLVM_IT_NUM_BATCHES,
    NIGHTLY_PERF_BATCH_JOBS,
    NIGHTLY_PERF_PLACEMENT,
    ArtifactNames,
    BuildTypes,
    JobNames,
    RunnerLabels,
)
LIMITED_MEM = Utils.physical_memory() - 2 * 1024**3
# Keeper stress spins nested Docker inside the integration-tests-runner container.
# Using nearly all host RAM for the outer container can starve the host runner
# and lead to "runner lost communication". Reserve a larger margin on the host
# by capping Keeper to ~70% of physical memory.
# Whole GiB: docker_in_docker.sh compares it with the page-granular memory.max.
KEEPER_DIND_MEM = Utils.physical_memory() * 70 // 100 // 1024**3 * 1024**3

# Integration tests run a nested Docker daemon, so `docker_in_docker.sh` splits the job's
# `--memory` into capped cgroup leaves. `/init`'s cap is a ceiling rather than a share, so the
# caps can sum above the job limit.

# Not a leaf: headroom for the pages faulted before delegation, which stay charged to the
# cgroup root and can be neither migrated nor reclaimed (measured up to ~147 MiB).
INTEGRATION_DIND_ROOT_RESERVE = 1 * 1024**3
# Everything not charged to `/docker`: pytest, its xdist workers, the post-teardown steps, and the
# per-test subprocesses - `helpers/cluster.py` runs each node's `clickhouse-client` and
# `helpers/iceberg_utils.py` runs Spark's `local` driver on the host, not in a container.
#
# A flat floor rather than the third of the job limit this used to take, because the share was
# claiming memory `/docker` cannot do without. Measured over 58 integration jobs on the 61.78 GiB
# runner: `/docker` peaks at its cap in every single one, while `/init` peaks at 20.8 GiB
# (median) against this reserve and `/dockerd` at 18.3 GiB against its 2 GiB one, and the job
# cgroup never breaches - the two overruns are page cache (the log archiving here, the image
# layers there) and reclaim gives them back. `/docker` is the opposite: read off a kernel OOM
# report, its 40.35 GiB charge is anonymous memory against 753664 bytes of cache, so not one page
# of it is reclaimable and its cap is the only one that binds. Sizing the unreclaimable leaf last
# is what put `Container memory budget exceeded (/docker)` on nearly every run of the ASan+UBSan
# shards.
INTEGRATION_DIND_INIT_RESERVE = 8 * 1024**3
# Holds dockerd, containerd and one containerd-shim per nested container, so it scales with
# concurrency rather than staying at the daemon's own footprint. An absolute floor, never a
# fraction of the job limit: too small and the daemons cannot boot at all.
INTEGRATION_DIND_DAEMON_RESERVE = 2 * 1024**3


def dind_containment_env(job_mem):
    """`run_in_docker` flags that make `docker_in_docker.sh` split `job_mem` into capped cgroup leaves."""
    # What the nested test containers may collectively use. Also bounds xdist worker concurrency, so
    # scheduling and containment agree on one number. Clamped at zero because a negative reads to
    # `docker_in_docker.sh`'s validator as a malformed variable rather than a host too small.
    nested_budget = max(
        job_mem
        - INTEGRATION_DIND_ROOT_RESERVE
        - INTEGRATION_DIND_INIT_RESERVE
        - INTEGRATION_DIND_DAEMON_RESERVE,
        0,
    )
    # `/init`'s ceiling, not its share: its peak is one test's host-side client fan-out plus the page
    # cache of the logs it reads and archives, and neither is bounded by the reserve above. It
    # overlaps `/docker`, so this cap alone is within the job limit but the three together are not -
    # which is what lets the reserve shrink without `/init` losing any room it actually uses.
    init_limit = max(
        job_mem - INTEGRATION_DIND_ROOT_RESERVE - INTEGRATION_DIND_DAEMON_RESERVE,
        INTEGRATION_DIND_INIT_RESERVE,
    )
    # `/dockerd`'s ceiling, not its share, for the same reason `/init` has one: an image pull writes
    # every layer through this leaf, so the leaf also holds that page cache, and a dirty page cannot be
    # reclaimed until its writeback completes. The reserve stays the daemons' own anon footprint, which
    # is what the other leaves must leave room for. Overlaps `/docker` exactly as `/init` does.
    daemon_limit = max(
        job_mem - INTEGRATION_DIND_ROOT_RESERVE - INTEGRATION_DIND_INIT_RESERVE,
        INTEGRATION_DIND_DAEMON_RESERVE,
    )
    return (
        "+--env=CI_DIND_REQUIRE_CGROUP_CONTAINMENT=1"
        f"+--env=CI_DIND_JOB_MEM={job_mem}"
        f"+--env=CI_DIND_ROOT_RESERVE={INTEGRATION_DIND_ROOT_RESERVE}"
        f"+--env=CI_DIND_INIT_RESERVE={INTEGRATION_DIND_INIT_RESERVE}"
        f"+--env=CI_DIND_INIT_LIMIT={init_limit}"
        f"+--env=CI_DIND_DAEMON_RESERVE={INTEGRATION_DIND_DAEMON_RESERVE}"
        f"+--env=CI_DIND_DAEMON_LIMIT={daemon_limit}"
        f"+--env=CI_DIND_NESTED_BUDGET={nested_budget}"
    )


integration_dind_env = dind_containment_env(LIMITED_MEM)

# The command is part of every build job digest, and the digest is computed on the host
# of the Config Workflow, not on the build host. Runners of the same instance type differ
# by a few memory pages, so the exact value made the same build get different digests in
# different runs (and missed the cache). Whole GiB is stable across such hosts.
BINARY_DOCKER_MEM = Utils.physical_memory() // 1024**3 * 1024**3

# Only a pull request against the default branch of the public repository runs
# without host networking; every other context keeps it. Read the trigger from the
# environment directly: this module is imported during workflow discovery, before the
# praktika environment is resolvable.
HOST_NETWORK = (
    ""
    if (
        os.getenv("GITHUB_REPOSITORY") == "ClickHouse/ClickHouse"
        and os.getenv("GITHUB_BASE_REF") == Settings.MAIN_BRANCH
    )
    else "+--network=host"
)

# Pre-hook (runs on the host, which has AWS access) that fetches the CI Logs cluster
# credentials and writes them into the checkout, so a job whose container has no AWS
# access can still configure its system-log export. See fetch_ci_logs_credentials.py.
CI_LOGS_CREDENTIALS_HOOK = (
    "python3 ./ci/jobs/scripts/job_hooks/fetch_ci_logs_credentials.py"
)

# Post-hook (runs on the host, which has AWS access) that inserts the performance
# shard's results into CIDB from the manifest the job wrote. The job container has
# no AWS access to the CIDB write secret, and the dashboard gate no longer waits
# for the upload, so the insert happens here, after the job. See perf_cidb_upload_hook.py.
PERF_CIDB_UPLOAD_HOOK = "python3 ./ci/jobs/scripts/job_hooks/perf_cidb_upload_hook.py"

# Post-hook that posts a Slack alert when the job is not OK. For scheduled jobs in workflows
# with `enable_cidb=False`, whose failures are recorded nowhere else.
CI_BUDDY_ALERT_HOOK = "python3 ./ci/jobs/scripts/job_hooks/ci_buddy_alert_hook.py"

# Pre-hook (runs on the host, which has AWS access) that runs the PR performance
# test selection where the privileged CIDB connection is reachable, and hands the
# result to the in-docker job, which has no AWS access. See perf_select_tests_hook.py.
PERF_SELECT_TESTS_HOOK = "python3 ./ci/jobs/scripts/job_hooks/perf_select_tests_hook.py"

# Host-side targeted test selection: runs the CIDB/GitHub-backed selection on
# the runner (where the CIDB secret is reachable) and hands the result to the
# in-docker job, so the job never resolves the secret. A no-op for every job
# that is not a targeted check.
SELECT_TESTS_HOOK = "python3 ./ci/jobs/scripts/job_hooks/select_tests_hook.py"
CI_TESTS_SLICE_HOOK = "python3 ./ci/jobs/scripts/job_hooks/ci_tests_slice_hook.py"

BINARY_DOCKER_COMMAND = (
    f"clickhouse/binary-builder{HOST_NETWORK}"
    f"+--memory={BINARY_DOCKER_MEM * 95 // 100}"
    f"+--memory-reservation={BINARY_DOCKER_MEM * 9 // 10}"
    f"+--volume=.:/ClickHouse"
)

if Utils.is_arm():
    docker_sock_mount = "--volume=/var/run:/run/host:ro"
else:
    docker_sock_mount = "--volume=/run:/run/host:ro"

# Submodules with test data only. They do not affect the builds, so a bump of them must not rebuild the binaries.
test_data_submodules = [
    "./contrib/arrow-testing",
    "./contrib/parquet-testing",
]

build_digest_config = Job.CacheDigestConfig(
    include_paths=[
        "./src",
        "./contrib/",
        "./.gitmodules",
        "./CMakeLists.txt",
        "./PreLoad.cmake",
        "./cmake",
        "./base",
        "./programs",
        "./ci/jobs/build_clickhouse.py",
        "./ci/jobs/scripts/relocation_headroom.py",
        "./ci/jobs/scripts/qemu_smoke.py",
        "./ci/jobs/scripts/job_hooks/build_master_head_hook.py",
        "./ci/jobs/scripts/job_hooks/build_profile_hook.py",
        "./ci/jobs/scripts/log_cluster.py",
        "./utils/prepare-time-trace/prepare-time-trace.sh",
        "./utils/CMakeLists.txt",
        "./utils/compact-symbols",
        "./utils/startup-symbol-order",
        # The build job also assembles the deb, rpm and tgz packages, so changes to
        # their definitions and to the packaging script have to schedule a rebuild.
        "./packages",
        "./utils/list-licenses",
        "./utils/self-extracting-executable",
        # `Build (amd_windows)` builds and runs the Windows self-tests.
        "./utils/windows-selftest",
    ],
    exclude_paths=test_data_submodules,
    with_git_submodules=True,
)

# Inputs of one special build that the shared build digest does not cover (see JobConfigs.special_build_jobs).
special_build_digest_paths = {
    BuildTypes.ARM_FUZZERS: ["./tests/fuzz/", "./tests/queries/0_stateless/"],
    # emcc runs every compilation of this build through the wrapper (see build_clickhouse.py)
    BuildTypes.WASM64: ["./ci/jobs/scripts/emcc_sccache.sh"],
}

fast_test_digest_config = Job.CacheDigestConfig(
    include_paths=[
        "./ci/jobs/fast_test.py",
        "./ci/jobs/scripts/clickhouse_proc.py",
        "./ci/jobs/scripts/server_cleanup.py",
        "./tests/queries/0_stateless/",
        "./tests/config/",
        "./tests/clickhouse-test",
        "./src",
        "./contrib/",
        "./.gitmodules",
        "./CMakeLists.txt",
        "./PreLoad.cmake",
        "./cmake",
        "./base",
        "./programs",
    ],
)

# The Avro Rust tests read the `.avro` files of the repository (the functional tests' data, the
# Iceberg/Paimon corpora and the fuzzer seed corpora) as their corpus, so a change to them is
# a change to the tests' input.
avro_rust_tests_digest_config = Job.CacheDigestConfig(
    include_paths=[
        "./ci/jobs/avro_rust_tests.py",
        "./contrib/avro-rust-cmake",
        "./contrib/Cargo.toml",
        "./contrib/Cargo.lock",
        "./contrib/rust-contrib-workspace/Cargo.toml",
        "./contrib/rust_vendor",
        # Cargo loads the whole workspace of `contrib/Cargo.toml`, so the job also builds the path
        # dependencies of its other members, which come from these submodules.
        "./contrib/pcodec",
        "./contrib/wasmtime",
        "./contrib/delta-kernel-rs",
        "./contrib/chdig",
        "./.gitmodules",
        "./tests/fuzz",
        "./tests/queries/0_stateless/data_avro",
        "./tests/queries/0_stateless/data_lake_corpus",
        "./tests/queries/0_stateless/data_minio",
    ],
)

# The Darwin fast test additionally consumes its wrapper script, so changes to it
# must schedule the job (the shared digest above does not cover it).
darwin_fast_test_digest_config = Job.CacheDigestConfig(
    include_paths=fast_test_digest_config.include_paths
    + [
        "./ci/jobs/scripts/fast_test_darwin.sh",
        "./ci/jobs/tart_fast_test_job.py",
        "./ci/jobs/scripts/darwin_tart.py",
        "./ci/jobs/scripts/job_hooks/darwin_tart_cleanup_hook.py",
    ],
)

# The clang-tidy builds also depend on the clang-tidy configuration, which is not an input of the other builds.
tidy_build_digest_config = Job.CacheDigestConfig(
    include_paths=build_digest_config.include_paths + ["./.clang-tidy"],
    exclude_paths=build_digest_config.exclude_paths,
    with_git_submodules=True,
)

# The limited clang-tidy check is configured exactly like the full tidy build, so
# it shares the build digest, and adds the files that decide what it reports or
# whether it runs: its own selection logic, the config-time skip in
# `filter_job.py`, the definitions of the job and of the merge-queue workflow,
# and the clang-tidy configuration itself. These are the
# `TIDY_CONFIG_PATHS` of `clang_tidy_changed_files.py` that the build digest does
# not already cover, so a change to any of them is validated on the merge-group
# state instead of reusing an older result.
tidy_changed_files_digest_config = Job.CacheDigestConfig(
    include_paths=build_digest_config.include_paths
    + [
        "./ci/jobs/scripts/clang_tidy_changed_files.py",
        "./ci/jobs/scripts/workflow_hooks/filter_job.py",
        "./ci/jobs/scripts/workflow_hooks/store_data.py",
        "./ci/praktika/gh.py",
        "./ci/praktika/info.py",
        "./ci/defs/defs.py",
        "./ci/defs/job_configs.py",
        "./ci/workflows/merge_queue.py",
        "./.github/workflows/merge_queue.yml",
        "./.clang-tidy",
        # An analyzed root the build digest does not cover.
        "./utils",
    ],
    with_git_submodules=True,
)

TIDY_SHARDS = 4

# Jobs that share the tests of `fast_test_qemu.py` between them.
FAST_TEST_QEMU_BATCHES = 2

common_build_job_config = Job.Config(
    name=JobNames.BUILD,
    runs_on=[],  # from parametrize()
    requires=[],
    command='python3 ./ci/jobs/build_clickhouse.py --build-type "{PARAMETER}"',
    run_in_docker=BINARY_DOCKER_COMMAND,
    timeout=3600 * 4,
    digest_config=build_digest_config,
    needs_submodules=True,
)

common_ft_job_config = Job.Config(
    pre_hooks=[CI_LOGS_CREDENTIALS_HOOK, SELECT_TESTS_HOOK, CI_TESTS_SLICE_HOOK],
    name=JobNames.STATELESS,
    runs_on=[],  # from parametrize
    command='python3 ./ci/jobs/functional_tests.py --options "{PARAMETER}"',
    # some tests can be flaky due to very slow disks - use tmpfs for temporary ClickHouse files
    # --cap-add=SYS_PTRACE for gdb in docker
    # `ci_tests.slice` is mounted rw at its host path, so `/proc/self/cgroup` paths resolve for clickhouse-test --memory-limit
    # --ulimit nofile is raised so that azurite-rs (the in-process Azure Blob
    # Storage emulator) does not run out of file descriptors under parallel load
    run_in_docker=f"clickhouse/stateless-test+--memory={LIMITED_MEM}+--cgroupns=host+--cgroup-parent=ci_tests.slice+--volume=/sys/fs/cgroup/ci_tests.slice:/sys/fs/cgroup/ci_tests.slice:rw+--cap-add=SYS_PTRACE+--security-opt seccomp=unconfined+--ulimit nofile=1048576:1048576+--tmpfs /tmp/clickhouse:mode=1777+--volume=./ci/tmp/var/lib/clickhouse:/var/lib/clickhouse+--volume=./ci/tmp/etc/clickhouse-client:/etc/clickhouse-client+--volume=./ci/tmp/etc/clickhouse-server:/etc/clickhouse-server+--volume=./ci/tmp/etc/clickhouse-server1:/etc/clickhouse-server1+--volume=./ci/tmp/etc/clickhouse-server2:/etc/clickhouse-server2+--volume=./ci/tmp/var/log:/var/log+root",
    digest_config=Job.CacheDigestConfig(
        include_paths=[
            "./ci/jobs/functional_tests.py",
            "./ci/jobs/scripts/clickhouse_proc.py",
            "./ci/jobs/scripts/seaweedfs_service.py",
            # clickhouse_proc.py's "No such key" check runs this script, and so does
            # check_logs_for_critical_errors in tests/docker_scripts/stress_tests.lib.
            "./ci/jobs/scripts/s3_key_lifecycle.py",
            "./ci/jobs/scripts/log_cluster.py",
            "./ci/jobs/scripts/server_cleanup.py",
            "./ci/jobs/scripts/functional_tests_results.py",
            "./ci/jobs/scripts/log_export.py",
            # `find_tests.py` selects which tests this job runs, so the digest
            # must cover it.
            "./ci/jobs/scripts/find_tests.py",
            # The pre-hook runs that selection host-side; its result decides
            # which tests this job runs.
            "./ci/jobs/scripts/job_hooks/select_tests_hook.py",
            "./ci/jobs/scripts/job_hooks/ci_tests_slice_hook.py",
            # The selector modules decide which tests a targeted job runs.
            "./ci/jobs/scripts/coverage_selection.py",
            "./ci/jobs/scripts/test_selection_config.py",
            "./ci/jobs/scripts/test_selection_manifest.py",
            # The pre-hook runs this selector self-test before its live queries,
            # so a change to it must schedule the job (see Targeting.SELECTION_SOURCES).
            "./ci/jobs/scripts/test_selection_smoke.py",
            "./ci/defs/functional_test_selection.py",
            # `find_tests.py` selects the targeted tests from CIDB and reads
            # `Info`, so both modules decide which tests this job runs.
            "./ci/praktika/cidb.py",
            "./ci/praktika/info.py",
            "./ci/jobs/scripts/functional_tests/setup_log_cluster.sh",
            "./tests/queries",
            # The tests read the test data from these submodules.
            *test_data_submodules,
            "./tests/clickhouse-test",
            "./tests/config",
            "./tests/*.txt",
            "./ci/docker/stateless-test",
            "./ci/jobs/scripts/functional_tests/setup_seaweedfs.sh",
        ],
    ),
    result_name_for_cidb="Tests",
    timeout=int(3600 * 2.5),
)

common_unit_test_job_config = Job.Config(
    name=JobNames.UNITTEST,
    runs_on=[],  # from parametrize()
    command="python3 ./ci/jobs/unit_tests_job.py --gtest_filter=-FunctionsStress.*",
    run_in_docker="clickhouse/test-base+--security-opt seccomp=unconfined",
    digest_config=Job.CacheDigestConfig(
        include_paths=[
            "./ci/jobs/unit_tests_job.py",
            "./src/Functions/tests/gtest_functions_stress.cpp",
        ],
    ),
)

common_stress_job_config = Job.Config(
    pre_hooks=[CI_LOGS_CREDENTIALS_HOOK],
    name=JobNames.STRESS,
    runs_on=[],  # from parametrize()
    command="python3 ./ci/jobs/stress_job.py",
    digest_config=Job.CacheDigestConfig(
        include_paths=[
            "./tests/queries/0_stateless/",
            "./ci/jobs/stress_job.py",
            # stress_runner.sh drives the log export through clickhouse_proc.py
            "./ci/jobs/scripts/clickhouse_proc.py",
            "./ci/jobs/scripts/s3_key_lifecycle.py",
            "./ci/jobs/scripts/log_cluster.py",
            "./ci/jobs/scripts/functional_tests/setup_log_cluster.sh",
            "./ci/jobs/scripts/stress/stress.py",
            "./tests/clickhouse-test",
            # Runs the tests over the protocols other than native, see `clickhouse-test --protocols`.
            "./tests/protocol_client.py",
            "./utils/grpc-client/pb2",
            "./tests/config",
            "./tests/*.txt",
            "./tests/docker_scripts/",
            "./ci/docker/stress-test",
            "./ci/jobs/scripts/log_parser.py",
            # `stress_runner.sh` exports the system logs through
            # `clickhouse_proc.py logs_export_*`. The `ci_logs_sender` user is
            # covered by `./tests/config` above.
            "./ci/jobs/scripts/log_export.py",
            "./ci/jobs/scripts/functional_tests/setup_log_cluster.sh",
            # The tests read the test data from these submodules.
            *test_data_submodules,
        ],
    ),
    timeout=3600 * 3,
)
common_integration_test_job_config = Job.Config(
    pre_hooks=[CI_LOGS_CREDENTIALS_HOOK, SELECT_TESTS_HOOK],
    name=JobNames.INTEGRATION,
    runs_on=[],  # from parametrize
    command="python3 ./ci/jobs/integration_test_job.py --options '{PARAMETER}'",
    digest_config=Job.CacheDigestConfig(
        include_paths=[
            "./ci/jobs/integration_test_job.py",
            "./ci/jobs/scripts/integration_tests_configs.py",
            "./ci/jobs/scripts/integration_coverage_export.py",
            "./ci/jobs/scripts/job_hooks/fetch_ci_logs_credentials.py",
            "./ci/jobs/scripts/log_export.py",
            # The selector modules decide which tests a targeted job runs.
            "./ci/jobs/scripts/find_tests.py",
            # The pre-hook runs that selection host-side; its result decides
            # which tests this job runs.
            "./ci/jobs/scripts/job_hooks/select_tests_hook.py",
            "./ci/jobs/scripts/coverage_selection.py",
            "./ci/jobs/scripts/test_selection_config.py",
            "./ci/jobs/scripts/test_selection_manifest.py",
            # The pre-hook runs this selector self-test before its live queries,
            # so a change to it must schedule the job (see Targeting.SELECTION_SOURCES).
            "./ci/jobs/scripts/test_selection_smoke.py",
            "./ci/praktika/cidb.py",
            "./ci/praktika/info.py",
            "./ci/jobs/scripts/job_hooks/promql_compliance_upload_hook.py",
            "./ci/jobs/scripts/job_hooks/promql_compliance_s3.py",
            "./ci/jobs/promql_compliance_job.py",
            "./ci/jobs/scripts/job_hooks/promql_compliance_comment_hook.py",
            "./tests/integration/",
            # The gRPC tests import these through symlinks.
            "./utils/grpc-client/pb2",
            "./ci/docker/integration",
            "./ci/jobs/scripts/docker_in_docker.sh",
            "./ci/jobs/scripts/prefetch-integration-test-images",
        ],
    ),
    # `--privileged`: the nested `dockerd` mounts overlayfs, sets iptables rules and writes cgroups.
    # Under `--cgroupns=host` the nested daemon parents its containers at the host's `/docker`,
    # a sibling of this cgroup, so `--memory` bounds only the harness. Explicit because the
    # daemon default is configurable and `host` would silently restore that leak.
    run_in_docker=f"clickhouse/integration-tests-runner+root+--memory={LIMITED_MEM}+--privileged+--dns-search='.'+--security-opt seccomp=unconfined+--cap-add=SYS_PTRACE+{docker_sock_mount}+--volume=clickhouse_integration_tests_volume:/var/lib/docker+--cgroupns=private+--ulimit nofile=262144:262144{integration_dind_env}",
    post_hooks=[
        "python3 ci/jobs/scripts/job_hooks/docker_volume_clean_up_hook.py",
        "python3 ci/jobs/scripts/job_hooks/promql_compliance_upload_hook.py",
    ],
)


# Cross-compiled builds that pull requests do not run: the merge queue builds them once per
# merge instead of on every PR commit, and master builds them on every commit. Over
# 2026-09-15 to 2026-11-14 each of them was the only failing build in 0 to 12 PRs (25 in
# total, about 3 a week), while they cost about $2.4 per PR commit together.
# `Build (arm_darwin)` stays in pull requests because `Fast test (arm_darwin)` needs its binary,
# and so do `Build (wasm64)` (the only Emscripten build, 14 PRs) and `Build (arm_fuzzers)` (66 PRs).
MERGE_QUEUE_SPECIAL_BUILD_TYPES = (
    BuildTypes.AMD_DARWIN,
    BuildTypes.ARM_V80COMPAT,
    BuildTypes.AMD_FREEBSD,
    BuildTypes.AMD_ILLUMOS,
    BuildTypes.PPC64LE,
    BuildTypes.AMD_COMPAT,
    BuildTypes.RISCV64,
    BuildTypes.S390X,
    BuildTypes.LOONGARCH64,
)


class JobConfigs:
    style_check = Job.Config(
        name=JobNames.STYLE_CHECK,
        runs_on=RunnerLabels.ARM_TINY,
        command="python3 ./ci/jobs/check_style.py",
        run_in_docker="clickhouse/style-test",
    )
    code_review = Job.Config(
        name=JobNames.CODE_REVIEW,
        runs_on=RunnerLabels.ARM_SMALL_REVIEW,
        command="python3 ./ci/jobs/codex_review_job.py",
        # Not allow_failure: a red review (unresolved blocking threads, or the AI
        # review itself failing) must turn `Mergeable Check` red, so a PR cannot be
        # merged without a passing review. The job still fails open at the pipeline
        # level on an infrastructure error (`do_not_block_pipeline_on_failure` in
        # `codex_review_job.py`), so the build/test matrix keeps running.
        enable_gh_auth=True,
        # needs permissions to resolve review comments
        gh_auth_lambda_name=GH_AUTH_WRITE_LAMBDA_NAME,
    )
    # Posts the `CH Inc sync` awaiting marker once `Style check` and `Code Review` pass.
    # Wired into the `PR` workflow only (see pull_request.py), as it is the only workflow
    # whose changes are synced to the private repository.
    set_sync_status_job = Job.Config(
        name=JobNames.SET_SYNC_STATUS,
        runs_on=RunnerLabels.ARM_TINY,
        command="python3 ./ci/jobs/set_sync_status_job.py",
        enable_gh_auth=True,
    )
    fast_test = Job.Config(
        name=JobNames.FAST_TEST,
        runs_on=RunnerLabels.ARM_LARGE,
        command="python3 ./ci/jobs/fast_test.py",
        run_in_docker=f"clickhouse/fasttest{HOST_NETWORK}+--volume=./ci/tmp/var/lib/clickhouse:/var/lib/clickhouse+--volume=./ci/tmp/etc/clickhouse-client:/etc/clickhouse-client+--volume=./ci/tmp/etc/clickhouse-server:/etc/clickhouse-server+--volume=./ci/tmp/var/log:/var/log+--volume=.:/ClickHouse",
        digest_config=fast_test_digest_config,
        result_name_for_cidb="Tests",
        needs_submodules=True,
    )
    # The Rust regression suite of the Avro decoder. The server build links only the staticlib and no
    # other job runs `cargo test`, so without this job the crate's tests are never executed. Runs in the
    # `fasttest` image, which carries the pinned Rust toolchain, and needs only the vendored crates
    # (`contrib/rust_vendor`) and the workspace's path dependencies (`contrib/pcodec`, `contrib/wasmtime`),
    # not a ClickHouse build.
    avro_rust_tests = Job.Config(
        name=JobNames.AVRO_RUST_TESTS,
        runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        command="python3 ./ci/jobs/avro_rust_tests.py",
        run_in_docker=f"clickhouse/fasttest{HOST_NETWORK}",
        digest_config=avro_rust_tests_digest_config,
        timeout=3600,
        needs_submodules=True,
    )
    libcxx_external_threading_jobs = Job.Config(
        name=JobNames.LIBCXX_EXTERNAL_THREADING,
        runs_on=[],
        command="python3 ./ci/jobs/libcxx_external_threading_job.py {PARAMETER}",
        run_in_docker="clickhouse/fasttest+--security-opt seccomp=unconfined",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/libcxx_external_threading_job.py",
                "./ci/jobs/fast_test.py",
                "./base/libcxx-external-threading",
                "./contrib/llvm-project",
                "./contrib/libcxx-cmake",
                "./contrib/libcxxabi-cmake",
                "./contrib/silk",
                "./contrib/silk-cmake",
                "./cmake/cxx.cmake",
            ],
        ),
        needs_submodules=True,
    ).parametrize(
        Job.ParamSet(parameter="release", runs_on=RunnerLabels.ARM_MEDIUM),
        Job.ParamSet(parameter="tsan", runs_on=RunnerLabels.AMD_MEDIUM),
        Job.ParamSet(parameter="asan", runs_on=RunnerLabels.AMD_MEDIUM),
    )
    # The fast test runs in a throwaway Tart VM; the first run on a host builds the image.
    darwin_fast_test_jobs = Job.Config(
        name="Fast test",
        runs_on=None,  # from parametrize()
        command="python3 ./ci/jobs/tart_fast_test_job.py",
        digest_config=darwin_fast_test_digest_config,
        result_name_for_cidb="Tests",
        timeout=3600,
        post_hooks=["python3 ./ci/jobs/scripts/job_hooks/darwin_tart_cleanup_hook.py"],
    ).parametrize(
        Job.ParamSet(
            parameter=BuildTypes.ARM_DARWIN,
            runs_on=RunnerLabels.MACOS_ARM_SMALL,
            requires=[ArtifactNames.CH_ARM_DARWIN_BIN],
        ),
    )
    # The tests of the Fast test against servers of the big-endian s390x build, which run
    # under QEMU user-mode emulation, with the native tools of the release build. Master only:
    # pull requests do not build s390x. See `fast_test_qemu.py`.
    fast_test_qemu_jobs = Job.Config(
        name=JobNames.FAST_TEST,
        runs_on=[],  # from parametrize()
        command="",  # from parametrize()
        # `binary-builder` has the emulator (as for `qemu_smoke.py`) and the s390x C library.
        # Every server runs in namespaces of its own, which needs root in a privileged container.
        run_in_docker="clickhouse/binary-builder+--privileged+root",
        digest_config=Job.CacheDigestConfig(
            include_paths=fast_test_digest_config.include_paths
            + [
                "./ci/jobs/fast_test_qemu.py",
                "./ci/jobs/scripts/functional_tests_results.py",
                "./tests/s390x_blacklist.txt",
            ],
        ),
        result_name_for_cidb="Tests",
        timeout=int(3600 * 3.5),
    ).parametrize(
        *[
            Job.ParamSet(
                parameter=f"{BuildTypes.S390X}, qemu, {batch}/{FAST_TEST_QEMU_BATCHES}",
                command=f"python3 ./ci/jobs/fast_test_qemu.py --batch {batch}/{FAST_TEST_QEMU_BATCHES}",
                runs_on=RunnerLabels.ARM_LARGE,
                requires=[ArtifactNames.CH_S390X, ArtifactNames.DEB_ARM_RELEASE],
            )
            for batch in range(1, FAST_TEST_QEMU_BATCHES + 1)
        ]
    )
    # The clang-tidy build does not link anything, so its object files are split
    # across independent shards, see `write_tidy_shard_targets` in `build_clickhouse.py`.
    tidy_build_arm_jobs = common_build_job_config.set_digest_config(tidy_build_digest_config).parametrize(
        *[
            Job.ParamSet(
                parameter=f"{BuildTypes.ARM_TIDY}, {i}/{TIDY_SHARDS}",
                command=f'python3 ./ci/jobs/build_clickhouse.py --build-type "{BuildTypes.ARM_TIDY}" --shard {i}/{TIDY_SHARDS}',
                provides=[],
                runs_on=RunnerLabels.ARM_MEDIUM_CPU,
            )
            for i in range(1, TIDY_SHARDS + 1)
        ]
    )
    tidy_build_amd_jobs = common_build_job_config.set_digest_config(tidy_build_digest_config).parametrize(
        Job.ParamSet(
            parameter=BuildTypes.AMD_TIDY,
            provides=[],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
    )
    # The merge queue's clang-tidy gate. The full tidy build above walks the whole
    # tree and takes hours, which is why the merge queue cannot run it - and why a
    # pull request that was green on its own can still break clang-tidy on
    # `master` once it is merged on top of later changes. This job runs clang-tidy
    # only on the translation units the change touches and reports only the
    # diagnostics in the changed files, which keeps it cheap and keeps a
    # pre-existing diagnostic in a widely included header from blocking the queue.
    # It is a `build_clickhouse.py` build type because it needs that job's
    # checkout, version and cmake steps verbatim - the tidy cmake configuration is
    # what makes its diagnostics the same ones the full check reports.
    tidy_changed_files_job = Job.Config(
        name=JobNames.CLANG_TIDY_CHANGED_FILES,
        runs_on=RunnerLabels.ARM_LARGE,
        command=f'python3 ./ci/jobs/build_clickhouse.py --build-type "{BuildTypes.ARM_TIDY_CHANGED_FILES}"',
        run_in_docker=BINARY_DOCKER_COMMAND,
        timeout=3600 * 2,
        digest_config=tidy_changed_files_digest_config,
        needs_submodules=True,
    )
    build_jobs = common_build_job_config.set_post_hooks(
        post_hooks=[
            "python3 ./ci/jobs/scripts/job_hooks/build_master_head_hook.py",
            "python3 ./ci/jobs/scripts/job_hooks/build_profile_hook.py",
        ],
    ).parametrize(
        Job.ParamSet(
            parameter=BuildTypes.AMD_DEBUG,
            provides=[ArtifactNames.CH_AMD_DEBUG],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.AMD_ASAN_UBSAN,
            provides=[ArtifactNames.CH_AMD_ASAN_UBSAN],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.AMD_TSAN,
            provides=[ArtifactNames.CH_AMD_TSAN],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.AMD_MSAN,
            provides=[
                ArtifactNames.CH_AMD_MSAN,
                ArtifactNames.UNITTEST_AMD_MSAN,
                ArtifactNames.WYRD_UNITTEST_AMD_MSAN,
            ],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.ARM_DEBUG,
            provides=[
                ArtifactNames.CH_ARM_DEBUG,
                ArtifactNames.UNITTEST_ARM_DEBUG,
                ArtifactNames.WYRD_UNITTEST_ARM_DEBUG,
            ],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.ARM_ASAN_UBSAN,
            provides=[
                ArtifactNames.CH_ARM_ASAN_UBSAN,
                ArtifactNames.UNITTEST_ARM_ASAN_UBSAN,
                ArtifactNames.WYRD_UNITTEST_ARM_ASAN_UBSAN,
            ],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.ARM_TSAN,
            provides=[
                ArtifactNames.CH_ARM_TSAN,
                ArtifactNames.UNITTEST_ARM_TSAN,
                ArtifactNames.WYRD_UNITTEST_ARM_TSAN,
            ],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.ARM_MSAN,
            provides=[ArtifactNames.CH_ARM_MSAN],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
    )
    # `clickhouse-examples` (the parser and storage memory profilers of the memory checks) is
    # built by `arm_debug`, which links without ThinLTO: the ThinLTO backend of a second binary
    # over the same 10-12k modules would cost the `arm_release` build 140-220 CPU-minutes. The
    # examples only need to run (they exercise server behavior), so a debug build serves them.
    # Only the workflows that run the memory checks (PR and MasterCI, which provides their
    # master baseline) take this list.
    build_jobs_with_examples = [
        job.set_command(f"{job.command} --build-examples").set_provides(
            ArtifactNames.CLICKHOUSE_EXAMPLES
        )
        if f"({BuildTypes.ARM_DEBUG})" in job.name
        else job
        for job in build_jobs
    ]
    coverage_build_jobs = common_build_job_config.parametrize(
        Job.ParamSet(
            parameter=BuildTypes.LLVM_COVERAGE_BUILD,
            provides=[
                ArtifactNames.CH_AMD_LLVM_COVERAGE_BUILD,
            ],
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.PER_TEST_COVERAGE,
            provides=[
                ArtifactNames.CH_AMD_PER_TEST_COVERAGE_BUILD,
            ],
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,
        ),
    )
    release_build_jobs = common_build_job_config.set_post_hooks(
        post_hooks=[
            "python3 ./ci/jobs/scripts/job_hooks/build_master_head_hook.py",
            "python3 ./ci/jobs/scripts/job_hooks/build_profile_hook.py",
        ],
    ).parametrize(
        Job.ParamSet(
            parameter=BuildTypes.AMD_RELEASE,
            provides=[
                ArtifactNames.CH_AMD_RELEASE,
                ArtifactNames.DEB_AMD_RELEASE,
                ArtifactNames.RPM_AMD_RELEASE,
                ArtifactNames.TGZ_AMD_RELEASE,
            ],
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,
            timeout=3 * 3600,
        ),
        Job.ParamSet(
            parameter=BuildTypes.ARM_RELEASE,
            provides=[
                ArtifactNames.CH_ARM_RELEASE,
                ArtifactNames.DEB_ARM_RELEASE,
                ArtifactNames.RPM_ARM_RELEASE,
                ArtifactNames.TGZ_ARM_RELEASE,
            ],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
    )
    cfi_build_job = common_build_job_config.parametrize(
        Job.ParamSet(
            parameter=BuildTypes.AMD_CFI,
            provides=[ArtifactNames.CH_AMD_CFI],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
            timeout=4 * 3600,
        ),
    )
    cfi_integration_jobs = common_integration_test_job_config.parametrize(
        *[
            Job.ParamSet(
                parameter=f"amd_cfi, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_MEDIUM,
                requires=[ArtifactNames.CH_AMD_CFI],
            )
            for total_batches in (4,)
            for batch in range(1, total_batches + 1)
        ]
    )
    cfi_stress_job = common_stress_job_config.parametrize(
        Job.ParamSet(
            parameter="amd_cfi",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_CFI],
        ),
    )
    # MasterCI only: master release builds made exactly like a PR release build
    # (see PERFORMANCE_REFERENCE_TO_RELEASE in build_clickhouse.py). Their server
    # binary is the reference of the PR performance comparison, their compilation
    # fills the shared sccache that PR builds read, and the arm one gives the
    # "Build profile diff" check its master baseline for object sizes and compile
    # times (see _PROFILED_BUILDS in build_profile_hook.py).
    performance_reference_build_jobs = common_build_job_config.set_post_hooks(
        post_hooks=[
            "python3 ./ci/jobs/scripts/job_hooks/build_profile_hook.py",
        ],
    ).parametrize(
        Job.ParamSet(
            parameter=BuildTypes.AMD_RELEASE_PERFORMANCE_REFERENCE,
            provides=[ArtifactNames.CH_AMD_RELEASE_PERFORMANCE_REFERENCE],
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,
            timeout=3 * 3600,
        ),
        Job.ParamSet(
            parameter=BuildTypes.ARM_RELEASE_PERFORMANCE_REFERENCE,
            provides=[ArtifactNames.CH_ARM_RELEASE_PERFORMANCE_REFERENCE],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
    )
    extra_validation_build_jobs = common_build_job_config.set_post_hooks(
        post_hooks=[
            "python3 ./ci/jobs/scripts/job_hooks/build_master_head_hook.py",
            "python3 ./ci/jobs/scripts/job_hooks/build_profile_hook.py",
        ],
    ).parametrize(
        # Job.ParamSet(
        #     parameter=BuildTypes.ARM_TSAN,
        #     provides=[
        #         ArtifactNames.CH_ARM_TSAN,
        #     ],
        #     runs_on=RunnerLabels.ARM_LARGE,
        # ),
    )
    special_build_jobs = common_build_job_config.set_post_hooks(
        post_hooks=[
            "python3 ./ci/jobs/scripts/job_hooks/build_master_head_hook.py",
            "python3 ./ci/jobs/scripts/job_hooks/build_profile_hook.py",
        ],
    ).parametrize(
        Job.ParamSet(
            parameter=BuildTypes.AMD_DARWIN,
            provides=[
                ArtifactNames.CH_AMD_DARWIN_BIN,
                ArtifactNames.CH_AMD_DARWIN_PLAIN,
            ],
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,  # cannot crosscompile on arm
        ),
        Job.ParamSet(
            parameter=BuildTypes.ARM_DARWIN,
            provides=[
                ArtifactNames.CH_ARM_DARWIN_BIN,
                ArtifactNames.CH_ARM_DARWIN_PLAIN,
            ],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.ARM_V80COMPAT,
            provides=[ArtifactNames.CH_ARM_V80COMPAT],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.AMD_FREEBSD,
            provides=[ArtifactNames.CH_AMD_FREEBSD],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.AMD_ILLUMOS,
            provides=[ArtifactNames.CH_AMD_ILLUMOS],
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.PPC64LE,
            provides=[ArtifactNames.CH_PPC64LE],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.AMD_COMPAT,
            provides=[ArtifactNames.CH_AMD_COMPAT],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.RISCV64,
            provides=[ArtifactNames.CH_RISCV64],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.S390X,
            provides=[ArtifactNames.CH_S390X],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.LOONGARCH64,
            provides=[ArtifactNames.CH_LOONGARCH64],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.WASM64,
            provides=[ArtifactNames.CH_WASM64],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            parameter=BuildTypes.ARM_FUZZERS,
            provides=[],
            # Targets aarch64: each fuzzer statically links all of ClickHouse with ASan
            # and SanitizerCoverage, and that image's allocated sections already exceed
            # 2 GiB - out of reach of x86-64's 32-bit displacements, which lld cannot
            # repair with thunks, while aarch64 addresses +-4 GiB and does thunk calls.
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
        Job.ParamSet(
            # `clickhouse.exe` is published although the port is not finished: nothing else in CI
            # uses it, but it is what lets the port be tried on a real Windows machine without
            # a cross-build. See docs/resources/develop-contribute/build/build-cross-windows.mdx.
            #
            # An `amd64` runner, unlike every other cross-build here, because this job also runs
            # the binary it produced (see `build_clickhouse.py`): an `x86_64` PE needs an
            # `x86_64` host, and Wine on ARM ships no `x86` emulator. Cross-compiling is
            # arch-independent, so nothing else about the job changes.
            parameter=BuildTypes.AMD_WINDOWS,
            provides=[ArtifactNames.CH_AMD_WINDOWS],
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,
        ),
    )
    # tests/fuzz/build.sh runs as a POST_BUILD step of the `fuzzers` target and
    # stages the .options files, a source-derived fallback all.dict, and seed
    # corpora repacked from tests/queries/0_stateless/*.sql into the build
    # output (see ArtifactConfigs.fuzzers), so the produced artifact also
    # depends on the inputs under tests/fuzz and on the stateless test queries,
    # which the shared build digest does not cover. Extend the digest of the
    # fuzzers build only, so that a dictionary generation or corpus change
    # cannot cache-hit a stale artifact while the other builds are unaffected.
    special_build_jobs = [
        (
            job.set_digest_config(
                Job.CacheDigestConfig(
                    include_paths=build_digest_config.include_paths
                    + special_build_digest_paths[job.parameter],
                    exclude_paths=build_digest_config.exclude_paths,
                    with_git_submodules=True,
                )
            )
            if job.parameter in special_build_digest_paths
            else job
        )
        for job in special_build_jobs
    ]
    # See `MERGE_QUEUE_SPECIAL_BUILD_TYPES`.
    special_build_pr_jobs = [
        job
        for job in special_build_jobs
        if job.parameter not in MERGE_QUEUE_SPECIAL_BUILD_TYPES
    ]
    # Only checks that they compile: no artifacts, since no merge queue job uses them, and no post
    # hooks, since the merge queue has no PR number, so `build_master_head_hook.py` would publish
    # the binaries as the master ones and `build_profile_hook.py` would record the build as a
    # master baseline.
    special_build_mq_jobs = [
        job.set_post_hooks([]).set_provides([], reset=True)
        for job in special_build_jobs
        if job.parameter in MERGE_QUEUE_SPECIAL_BUILD_TYPES
    ]
    # The standalone WebAssembly build of the SQL parser (utils/wasm-parser). It cross-compiles to
    # `wasm32-wasip1` with a wasi-sdk toolchain, which cannot be mixed into a tree configured for
    # the host, so it is a CMake project of its own driven by its own script in its own image -
    # not a `BuildTypes` entry in the `Build` matrix, which `binary-builder` and
    # `build_clickhouse.py` serve. The two post hooks the other build jobs carry are left off for
    # the same reason: neither the master-head binary nor the build profile has a counterpart here.
    #
    # Nothing else in CI compiles this module, so this job is also what notices when it stops
    # compiling - which it did within a day of being merged, twice over.
    wasm_parser_build_jobs = Job.Config(
        name=JobNames.BUILD,
        runs_on=[],  # from parametrize()
        command="python3 ./ci/jobs/build_wasm_parser.py",
        run_in_docker="clickhouse/wasm-builder",
        timeout=2 * 3600,
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/build_wasm_parser.py",
                "./utils/wasm-parser",
                # The closure the project names is the parser and everything it reaches, which
                # spans most of `src` and `base` and a dozen contrib libraries. Nothing narrower
                # than the build digest's own source paths bounds it.
                "./src",
                "./base",
                "./contrib/",
                "./.gitmodules",
            ],
            exclude_paths=test_data_submodules,
            with_git_submodules=True,
        ),
        needs_submodules=True,
    ).parametrize(
        Job.ParamSet(
            parameter=BuildTypes.WASM_PARSER,
            provides=[ArtifactNames.CH_WASM_PARSER],
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        ),
    )
    install_check_jobs = Job.Config(
        name=JobNames.INSTALL_TEST,
        runs_on=[],  # from parametrize()
        command="python3 ./ci/jobs/install_check.py",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/install_check.py",
                "./ci/docker/install",
                "./ci/jobs/scripts/job_hooks/docker_clean_up_hook.py",
                # The parameter sets below choose which package flavour each job installs.
                "./ci/defs/job_configs.py",
            ],
        ),
        timeout=1800,
        # Unpacking the packages needs ~4.4 GB, so reclaim another job's leftover
        # images before installing, not just afterwards. Best-effort: praktika does
        # not propagate a hook's exit code to the job status.
        pre_hooks=["python3 ./ci/jobs/scripts/job_hooks/docker_clean_up_hook.py"],
        post_hooks=["python3 ./ci/jobs/scripts/job_hooks/docker_clean_up_hook.py"],
    ).parametrize(
        # One job per package flavour: praktika downloads every required artifact up
        # front, and the three together take more disk than a runner has left beside the
        # container installing one of them. `CH_*` is needed only where a binary test runs.
        Job.ParamSet(
            parameter="amd_release, deb",
            runs_on=RunnerLabels.AMD_TINY,
            command="python3 ./ci/jobs/install_check.py --no-rpm --no-tgz",
            requires=[
                ArtifactNames.DEB_AMD_RELEASE,
                ArtifactNames.CH_AMD_RELEASE,
            ],
        ),
        Job.ParamSet(
            parameter="amd_release, rpm",
            runs_on=RunnerLabels.AMD_TINY,
            command="python3 ./ci/jobs/install_check.py --no-deb --no-tgz",
            requires=[
                ArtifactNames.RPM_AMD_RELEASE,
                ArtifactNames.CH_AMD_RELEASE,
            ],
        ),
        Job.ParamSet(
            parameter="amd_release, tgz",
            runs_on=RunnerLabels.AMD_TINY,
            command="python3 ./ci/jobs/install_check.py --no-deb --no-rpm",
            requires=[
                ArtifactNames.TGZ_AMD_RELEASE,
            ],
        ),
        Job.ParamSet(
            parameter="arm_release, deb",
            runs_on=RunnerLabels.ARM_TINY,
            command="python3 ./ci/jobs/install_check.py --no-rpm --no-tgz",
            requires=[
                ArtifactNames.DEB_ARM_RELEASE,
                ArtifactNames.CH_ARM_RELEASE,
            ],
        ),
        Job.ParamSet(
            parameter="arm_release, rpm",
            runs_on=RunnerLabels.ARM_TINY,
            command="python3 ./ci/jobs/install_check.py --no-deb --no-tgz",
            requires=[
                ArtifactNames.RPM_ARM_RELEASE,
                ArtifactNames.CH_ARM_RELEASE,
            ],
        ),
        Job.ParamSet(
            parameter="arm_release, tgz",
            runs_on=RunnerLabels.ARM_TINY,
            command="python3 ./ci/jobs/install_check.py --no-deb --no-rpm",
            requires=[
                ArtifactNames.TGZ_ARM_RELEASE,
            ],
        ),
    )
    install_check_master_jobs = Job.Config(
        name=JobNames.INSTALL_TEST,
        runs_on=[],  # from parametrize()
        command="python3 ./ci/jobs/install_check.py",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/install_check.py",
                "./ci/docker/install",
                "./ci/jobs/scripts/job_hooks/docker_clean_up_hook.py",
                "./ci/defs/job_configs.py",
            ],
        ),
        timeout=1800,
        # See install_check_jobs above.
        pre_hooks=["python3 ./ci/jobs/scripts/job_hooks/docker_clean_up_hook.py"],
        post_hooks=["python3 ./ci/jobs/scripts/job_hooks/docker_clean_up_hook.py"],
    ).parametrize(
        Job.ParamSet(
            parameter="amd_release, deb",
            runs_on=RunnerLabels.AMD_TINY,
            command="python3 ./ci/jobs/install_check.py --no-rpm --no-tgz",
            requires=[
                ArtifactNames.DEB_AMD_RELEASE,
                ArtifactNames.CH_AMD_RELEASE,
            ],
        ),
        Job.ParamSet(
            parameter="amd_release, rpm",
            runs_on=RunnerLabels.AMD_TINY,
            command="python3 ./ci/jobs/install_check.py --no-deb --no-tgz",
            requires=[
                ArtifactNames.RPM_AMD_RELEASE,
                ArtifactNames.CH_AMD_RELEASE,
            ],
        ),
        Job.ParamSet(
            parameter="amd_release, tgz",
            runs_on=RunnerLabels.AMD_TINY,
            command="python3 ./ci/jobs/install_check.py --no-deb --no-rpm",
            requires=[
                ArtifactNames.TGZ_AMD_RELEASE,
            ],
        ),
        Job.ParamSet(
            parameter="arm_release, deb",
            runs_on=RunnerLabels.ARM_TINY,
            command="python3 ./ci/jobs/install_check.py --no-rpm --no-tgz",
            requires=[
                ArtifactNames.DEB_ARM_RELEASE,
                ArtifactNames.CH_ARM_RELEASE,
            ],
        ),
        Job.ParamSet(
            parameter="arm_release, rpm",
            runs_on=RunnerLabels.ARM_TINY,
            command="python3 ./ci/jobs/install_check.py --no-deb --no-tgz",
            requires=[
                ArtifactNames.RPM_ARM_RELEASE,
                ArtifactNames.CH_ARM_RELEASE,
            ],
        ),
        Job.ParamSet(
            parameter="arm_release, tgz",
            runs_on=RunnerLabels.ARM_TINY,
            command="python3 ./ci/jobs/install_check.py --no-deb --no-rpm",
            requires=[
                ArtifactNames.TGZ_ARM_RELEASE,
            ],
        ),
    )
    stateless_tests_flaky_pr_jobs = common_ft_job_config.parametrize(
        Job.ParamSet(
            parameter="amd_asan_ubsan, flaky check",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_ASAN_UBSAN],
        ),
        Job.ParamSet(
            parameter="amd_tsan, flaky check",
            runs_on=RunnerLabels.AMD_LARGE,
            requires=[ArtifactNames.CH_AMD_TSAN],
        ),
        Job.ParamSet(
            parameter="amd_msan, flaky check",
            runs_on=RunnerLabels.AMD_LARGE,
            requires=[ArtifactNames.CH_AMD_MSAN],
        ),
        # The `amd_debug` flaky check runs in the configuration of the `amd_debug, ParallelReplicas, s3 storage`
        # jobs, always with the plain profile and never with the automatic one (see `functional_tests.py`).
        # Those jobs run a changed test once, so a test that fails there one time in ten passes in the
        # pull request and fails on `master`. The plain configuration is repeated by the `amd_release` flaky
        # check and by the three sanitizer ones, whose builds check the same assertions as the debug build.
        # Tests that the configuration skips (`zookeeper`, `shard`, `no-parallel-replicas`, `no-s3-storage`)
        # are repeated by those four jobs only.
        Job.ParamSet(
            parameter="amd_debug, ParallelReplicas, s3 storage, flaky check",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_DEBUG],
        ),
    )
    # The non-sanitizer (`amd_release`) stateless flaky check. Runs only in the
    # pull request workflow, alongside the sanitizer flaky checks above, so a
    # test that is only too slow or only flaky without a sanitizer is caught in
    # the PR. See `ci/workflows/pull_request.py`.
    stateless_tests_flaky_amd_release_jobs = common_ft_job_config.parametrize(
        Job.ParamSet(
            parameter="amd_release, flaky check",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_RELEASE],
        ),
    )
    # The merge queue reruns the targeted selection (the changed tests, the tests
    # covering the changed lines, and the tests changed on `master` since the PR CI
    # that coverage does not know yet) against the merge group state, on the only
    # build the queue makes, repeating each selected test with randomized settings.
    stateless_tests_targeted_mq_jobs = common_ft_job_config.parametrize(
        Job.ParamSet(
            parameter="amd_release, targeted",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_RELEASE],
        ),
    )
    stateless_tests_targeted_pr_jobs = common_ft_job_config.parametrize(
        Job.ParamSet(
            parameter="arm_asan_ubsan, targeted",
            runs_on=RunnerLabels.ARM_LARGE,
            requires=[ArtifactNames.CH_ARM_ASAN_UBSAN],
        ),
    )
    #
    # Per-arch Bugfix Validation Check (functional tests).
    #
    # Each variant (amd64, aarch64) runs the new/modified test on master HEAD
    # and on the PR, then inverts the test status. The runner sets one of three
    # top-level statuses (see `invert_bugfix_validation_status` in
    # `ci/jobs/functional_tests.py`):
    #   * `OK` / `XFAIL`: bug reproduced on master HEAD AND fixed on the PR
    #                     for this arch (validated)
    #   * `SKIPPED`: bug did not reproduce on master HEAD on this arch
    #                (no-repro: another arch can still validate)
    #   * `ERROR` / `FAIL`: infrastructure error / inconclusive run (no signal)
    #
    # Each per-arch job has `allow_failure=True` so a genuine `ERROR` does NOT
    # block PR merge on its own. The merge-blocking decision is centralized in
    # the `new_tests_check.py` workflow post-hook, which uses strict
    # `is_success()`: validation passes iff AT LEAST ONE per-arch job is
    # `OK`/`XFAIL`. `SKIPPED`/`ERROR`/`FAIL` per-arch jobs do NOT count.
    #
    # Rationale: some bug fixes are architecture-specific (e.g. SSE2/AVX-only
    # on x86, NEON-only on aarch64). With the previous monolithic single-arch
    # check, those PRs would fail Bugfix validation on the "wrong" arch.
    # Splitting per-arch + aggregating in the post-hook fixes that.
    bugfix_validation_ft_pr_jobs = Job.Config(
        pre_hooks=[CI_TESTS_SLICE_HOOK],
        name=JobNames.BUGFIX_VALIDATE,
        runs_on=None,  # set per ParamSet
        command="python3 ./ci/jobs/functional_tests.py --options BugfixValidation",
        # some tests can be flaky due to very slow disks - use tmpfs for temporary ClickHouse files
        run_in_docker=f"clickhouse/stateless-test+--memory={LIMITED_MEM}+--cgroupns=host+--cgroup-parent=ci_tests.slice+--volume=/sys/fs/cgroup/ci_tests.slice:/sys/fs/cgroup/ci_tests.slice:rw+--cap-add=SYS_PTRACE+root+--security-opt seccomp=unconfined+--ulimit nofile=1048576:1048576+--tmpfs /tmp/clickhouse:mode=1777",
        # No digest_config: the Bugfix Validation verdict is intentionally NOT
        # cacheable. Its inputs are not captured by any set of repository files -
        # it depends on (1) the PR's source fix and (2) the master-HEAD binary
        # that the runner downloads at run time from a recent master commit (see
        # `bugfix_validation.find_master_builds`), and master HEAD advances
        # independently of the PR. With a digest, a `SKIPPED` no-repro verdict is
        # pushed as a cache-success record (the cache uses `Result.is_ok`, which
        # treats SKIPPED as success) and then reused on any later commit whose
        # test content hashes the same - even after the fix or master HEAD
        # changed. The job never re-runs, so `new_tests_check.py` fails with "No
        # per-arch Bugfix Validation job validated the bug". Leaving the job
        # uncached makes it re-run on every eligible commit; it stays gated to
        # bug-fix PRs with test changes by `filter_job.py` and runs only the
        # changed tests, so this is cheap. See ClickHouse/ClickHouse#109229.
        digest_config=None,
        result_name_for_cidb="Tests",
    ).set_allow_failure(True).parametrize(
        Job.ParamSet(
            parameter="functional tests, amd64",
            runs_on=RunnerLabels.AMD_MEDIUM,
        ),
        Job.ParamSet(
            parameter="functional tests, aarch64",
            runs_on=RunnerLabels.ARM_MEDIUM,
        ),
    )
    functional_tests_jobs = common_ft_job_config.parametrize(
        Job.ParamSet(
            parameter="amd_asan_ubsan, distributed plan, parallel",
            # `--distributed-plan` fans each query across local parallel replicas,
            # multiplying the server-side memory of every in-flight query, so the
            # aggregate RSS of the parallel suite's co-scheduled queries is heavier
            # than a normal ASan run and overruns the sanitizer memory cap on the
            # default 64 GiB runner. Use a LARGE runner (same 32 vCPU as MEDIUM_CPU,
            # but 128 GiB instead of 64 GiB RAM) so the suite keeps full concurrency
            # and the default timeout instead of cutting workers - which barely
            # moved peak RSS and only made the job slower.
            runs_on=RunnerLabels.AMD_LARGE,
            requires=[ArtifactNames.CH_AMD_ASAN_UBSAN],
        ),
        *[
            Job.ParamSet(
                parameter=f"amd_asan_ubsan, db disk, distributed plan, sequential, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_SMALL_MEM,
                requires=[ArtifactNames.CH_AMD_ASAN_UBSAN],
            )
            for total_batches in (3,)
            for batch in range(1, total_batches + 1)
        ],
        *[
            Job.ParamSet(
                parameter=f"amd_llvm_coverage, s3 storage, DBReplicated, parallel, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_MEDIUM,  # large machine - no boost, why?
                requires=[ArtifactNames.CH_AMD_LLVM_COVERAGE_BUILD],
                provides=[
                    ArtifactNames.LLVM_COVERAGE_FILE
                    + f"_ft_s3_db_repl_parallel_{batch}"
                ],
            )
            for total_batches in (LLVM_FT_S3_DB_REPL_NUM_BATCHES,)
            for batch in range(1, total_batches + 1)
        ],
        *[
            Job.ParamSet(
                parameter=f"amd_llvm_coverage, s3 storage, DBReplicated, sequential, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_SMALL,
                requires=[ArtifactNames.CH_AMD_LLVM_COVERAGE_BUILD],
                provides=[
                    ArtifactNames.LLVM_COVERAGE_FILE
                    + f"_ft_s3_db_repl_sequential_{batch}"
                ],
            )
            for total_batches in (LLVM_FT_S3_DB_REPL_SEQUENTIAL_NUM_BATCHES,)
            for batch in range(1, total_batches + 1)
        ],
        *[
            Job.ParamSet(
                parameter=f"amd_llvm_coverage, ParallelReplicas, s3 storage, parallel, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_MEDIUM,  # large machine - no boost, why?
                requires=[ArtifactNames.CH_AMD_LLVM_COVERAGE_BUILD],
                provides=[
                    ArtifactNames.LLVM_COVERAGE_FILE + f"_ft_s3_parallel_{batch}"
                ],
            )
            for total_batches in (LLVM_FT_S3_PARALLEL_NUM_BATCHES,)
            for batch in range(1, total_batches + 1)
        ],
        Job.ParamSet(
            parameter="amd_llvm_coverage, ParallelReplicas, s3 storage, sequential",
            runs_on=RunnerLabels.AMD_SMALL,
            requires=[ArtifactNames.CH_AMD_LLVM_COVERAGE_BUILD],
            provides=[ArtifactNames.LLVM_COVERAGE_FILE + "_ft_s3_sequential"],
        ),
        *[
            Job.ParamSet(
                parameter=f"amd_llvm_coverage, AsyncInsert, s3 storage, parallel, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_MEDIUM,  # large machine - no boost, why?
                requires=[ArtifactNames.CH_AMD_LLVM_COVERAGE_BUILD],
                provides=[
                    ArtifactNames.LLVM_COVERAGE_FILE + f"_ft_s3_async_parallel_{batch}"
                ],
            )
            for total_batches in (LLVM_FT_S3_PARALLEL_NUM_BATCHES,)
            for batch in range(1, total_batches + 1)
        ],
        Job.ParamSet(
            parameter="amd_llvm_coverage, AsyncInsert, s3 storage, sequential",
            runs_on=RunnerLabels.AMD_SMALL,
            requires=[ArtifactNames.CH_AMD_LLVM_COVERAGE_BUILD],
            provides=[ArtifactNames.LLVM_COVERAGE_FILE + "_ft_s3_async_sequential"],
        ),
        Job.ParamSet(
            parameter="amd_debug, parallel",
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,
            requires=[ArtifactNames.CH_AMD_DEBUG],
        ),
        Job.ParamSet(
            parameter="amd_debug, sequential",
            runs_on=RunnerLabels.AMD_SMALL,
            requires=[ArtifactNames.CH_AMD_DEBUG],
        ),
        Job.ParamSet(
            parameter="amd_tsan, parallel",
            runs_on=RunnerLabels.AMD_LARGE,
            requires=[ArtifactNames.CH_AMD_TSAN],
        ),
        *[
            Job.ParamSet(
                parameter=f"amd_tsan, sequential, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_SMALL,
                requires=[ArtifactNames.CH_AMD_TSAN],
            )
            for total_batches in (2,)
            for batch in range(1, total_batches + 1)
        ],
        *[
            Job.ParamSet(
                parameter=f"amd_msan, parallel, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_LARGE,
                requires=[ArtifactNames.CH_AMD_MSAN],
            )
            for total_batches in (4,)
            for batch in range(1, total_batches + 1)
        ],
        *[
            Job.ParamSet(
                parameter=f"amd_msan, sequential, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_SMALL_MEM,
                requires=[ArtifactNames.CH_AMD_MSAN],
            )
            for total_batches in (2,)
            for batch in range(1, total_batches + 1)
        ],
        Job.ParamSet(
            parameter="amd_debug, distributed plan, s3 storage, parallel",
            runs_on=RunnerLabels.AMD_MEDIUM,  # large machine - no boost, why?
            requires=[ArtifactNames.CH_AMD_DEBUG],
        ),
        Job.ParamSet(
            parameter="amd_debug, distributed plan, s3 storage, sequential",
            runs_on=RunnerLabels.AMD_SMALL,
            requires=[ArtifactNames.CH_AMD_DEBUG],
        ),
        *[
            Job.ParamSet(
                parameter=f"amd_tsan, s3 storage, parallel, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_MEDIUM,
                requires=[ArtifactNames.CH_AMD_TSAN],
            )
            for total_batches in (3,)
            for batch in range(1, total_batches + 1)
        ],
        *[
            Job.ParamSet(
                parameter=f"amd_tsan, s3 storage, sequential, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_SMALL_MEM,
                requires=[ArtifactNames.CH_AMD_TSAN],
            )
            for total_batches in (2,)
            for batch in range(1, total_batches + 1)
        ],
        Job.ParamSet(
            parameter="arm_release, parallel",
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
            requires=[ArtifactNames.CH_ARM_RELEASE],
        ),
        # The sequential tests take about 48 minutes in total, so a single job ended about 25
        # minutes after the rest of `CORE_BLOCKING_JOB_NAMES` in `ci/workflows/pull_request.py`
        # and delayed every job gated by it. Two hash batches take about 24 minutes each.
        *[
            Job.ParamSet(
                parameter=f"arm_release, sequential, {batch}/{total_batches}",
                runs_on=RunnerLabels.ARM_SMALL,
                requires=[ArtifactNames.CH_ARM_RELEASE],
            )
            for total_batches in (2,)
            for batch in range(1, total_batches + 1)
        ],
    )
    # MasterCI-only: run the full (non-sanitizer) stateless suite against the
    # optimized `amd_release` binary, which pull requests do not run; PRs run the
    # plain `arm_release` jobs of `functional_tests_jobs`. This exercises the actual
    # release binary (PGO/BOLT). The parallel flavor runs as a single job (it is fast
    # enough not to need batching); the sequential flavor is split into 2 batches.
    # See `ci/workflows/master.py`.
    functional_tests_master_release_jobs = common_ft_job_config.parametrize(
        Job.ParamSet(
            parameter="amd_release, parallel",
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,
            requires=[ArtifactNames.CH_AMD_RELEASE],
        ),
        *[
            Job.ParamSet(
                parameter=f"amd_release, sequential, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_SMALL,
                requires=[ArtifactNames.CH_AMD_RELEASE],
            )
            for total_batches in (2,)
            for batch in range(1, total_batches + 1)
        ],
    )
    functional_tests_jobs_coverage = common_ft_job_config.parametrize(
        *[
            Job.ParamSet(
                parameter=f"{BuildTypes.PER_TEST_COVERAGE}, per_test_coverage, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_SMALL,
                requires=[ArtifactNames.CH_AMD_PER_TEST_COVERAGE_BUILD],
            )
            for total_batches in (SELECTION_CONFIG.coverage_shards,)
            for batch in range(1, total_batches + 1)
        ]
    )
    functional_tests_jobs_azure = common_ft_job_config.set_allow_failure(
        True
    ).parametrize(
        Job.ParamSet(
            parameter="arm_asan_ubsan, azure, parallel",
            runs_on=RunnerLabels.ARM_LARGE,  # ~2h on medium
            requires=[ArtifactNames.CH_ARM_ASAN_UBSAN],
        ),
        *[
            Job.ParamSet(
                parameter=f"arm_asan_ubsan, azure, sequential, {batch}/{total_batches}",
                runs_on=RunnerLabels.ARM_SMALL_MEM,
                requires=[ArtifactNames.CH_ARM_ASAN_UBSAN],
            )
            for total_batches in (2,)
            for batch in range(1, total_batches + 1)
        ],
    )
    # PRs run the azure configuration as one targeted job (the changed tests, the tests covering
    # the changed lines and the tests that failed in the PR before) instead of the full suite:
    # over 30 days its PR failure rate (1.55% parallel, 0.76% sequential) was the same as on
    # master (1.79%, 0.61%), so the full run found nothing specific to the PRs, and at 85-100
    # minutes it was the last job of a sixth of the PR runs. Master keeps the full suite.
    functional_tests_azure_targeted_pr_jobs = targeted_variants(
        functional_tests_jobs_azure, allow_failure=True
    )
    # Per-arch Bugfix Validation Check (integration tests). See the rationale
    # and status-model comment above for `bugfix_validation_ft_pr_jobs`. Each
    # per-arch variant has `allow_failure=True` so a genuine `ERROR` doesn't
    # block PR merge directly; the `new_tests_check.py` workflow post-hook
    # centralizes the merge decision via strict `is_success()` (validated iff
    # at least one per-arch job is `OK`/`XFAIL`).
    bugfix_validation_it_jobs = (
        common_integration_test_job_config.set_name(JobNames.BUGFIX_VALIDATE)
        .set_command(
            "python3 ./ci/jobs/integration_test_job.py --options BugfixValidation"
        )
        .set_allow_failure(True)
    )
    # No digest_config: the Bugfix Validation verdict is intentionally NOT
    # cacheable - it depends on the PR's source fix and the run-time-selected
    # master-HEAD binary, neither of which is a repository file, so no digest can
    # capture its true inputs. The `common_integration_test_job_config` carries a
    # digest; clear the (deep-copied) one here so a `SKIPPED` no-repro verdict is
    # never pushed as a cache-success record and reused on a later commit. See the
    # matching comment on `bugfix_validation_ft_pr_jobs` and
    # ClickHouse/ClickHouse#109229.
    bugfix_validation_it_jobs.digest_config = None
    bugfix_validation_it_jobs = bugfix_validation_it_jobs.parametrize(
        Job.ParamSet(
            parameter="integration tests, amd64",
            runs_on=RunnerLabels.AMD_SMALL_MEM,
        ),
        Job.ParamSet(
            parameter="integration tests, aarch64",
            runs_on=RunnerLabels.ARM_SMALL_MEM,
        ),
    )
    # Builds the "before" unit_tests_dbms (merge-base + only the PR's unit-test file
    # changes) in-job, so it needs the binary-builder image and submodules. It does NOT
    # require the PR's UNITTEST_ARM_ASAN_UBSAN artifact: the "touched tests pass on the
    # PR binary" side is delegated to the regular `Unit tests (arm_asan_ubsan)` job (see the
    # module docstring), so this job is not gated behind `build_arm_asan_ubsan` and
    # builds the "before" binary in parallel with the build matrix — matching the early
    # start of the functional/integration bugfix validators.
    bugfix_validation_ut_job = Job.Config(
        name=JobNames.BUGFIX_VALIDATE_UT,
        runs_on=RunnerLabels.ARM_LARGE,
        command="python3 ./ci/jobs/unit_tests_bugfix_validation_job.py",
        # The job both builds and RUNS the before-binary in this container. Running
        # `unit_tests_dbms` needs `io_uring` (the `silk` fiber runtime calls
        # `io_uring_queue_init_params` at startup), which Docker's default seccomp
        # profile blocks — without this the before-binary aborts before any test runs.
        run_in_docker=BINARY_DOCKER_COMMAND + "+--security-opt seccomp=unconfined",
        needs_submodules=True,
        timeout=3600 * 4,
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/unit_tests_bugfix_validation_job.py",
                "./ci/jobs/build_clickhouse.py",
                "./src",
                "./contrib/",
                "./.gitmodules",
                "./CMakeLists.txt",
                "./PreLoad.cmake",
                "./cmake",
                "./base",
                "./programs",
            ],
            exclude_paths=test_data_submodules,
            with_git_submodules=True,
        ),
        result_name_for_cidb="Tests",
    ).set_allow_failure(True)
    # allow_failure: an inconclusive ERROR (e.g. the before-binary could not be compiled,
    # or crashed before any test ran) must NOT hard-block merge — "we couldn't determine"
    # is not a reason to block. Only a definitive FAIL (the added test passes on the
    # merge-base too, so it doesn't catch the bug) should block. Like the FT/IT bugfix
    # jobs, the merge decision is centralized in new_tests_check.py, which blocks the unit
    # case iff this job reported FAIL.
    _fuzzer_command = (
        "python3 ./ci/jobs/unit_tests_job.py --gtest_filter=FunctionsStress.*"
    )
    _wyrd_command = "python3 ./ci/jobs/unit_tests_job.py --binary=unit_tests_wyrd"
    # The sanitizer builds define `SANITIZER` and `DEBUG_OR_SANITIZER_BUILD`, so the suites
    # under `#if !defined(SANITIZER)` (`DateLUTImpl`, `AllocationInterceptors`) are compiled
    # only into a plain build. `Build (arm_debug)` already builds `unit_tests_dbms`
    # (`-DENABLE_TESTS=1`); the `arm_debug` job runs it, so these suites run in pull requests
    # and not only in `Unit tests (amd_llvm_coverage)`, which pull requests skip without the
    # `ci-coverage` label. The debug build still defines `DEBUG_OR_SANITIZER_BUILD`, so the
    # cases under `#ifndef DEBUG_OR_SANITIZER_BUILD` keep running only in the coverage job.
    unittest_jobs = common_unit_test_job_config.parametrize(
        Job.ParamSet(
            parameter="arm_debug",
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
            requires=[ArtifactNames.UNITTEST_ARM_DEBUG],
        ),
        Job.ParamSet(
            parameter="arm_asan_ubsan",
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
            requires=[ArtifactNames.UNITTEST_ARM_ASAN_UBSAN],
        ),
        Job.ParamSet(
            parameter="arm_tsan",
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
            requires=[ArtifactNames.UNITTEST_ARM_TSAN],
        ),
        # aarch64 MSan reports uninitialized values in fiber code that x86-64 MSan finds clean.
        Job.ParamSet(
            parameter="amd_msan",
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,
            requires=[ArtifactNames.UNITTEST_AMD_MSAN],
        ),
        Job.ParamSet(
            parameter="arm_asan_ubsan, function_prop_fuzzer",
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
            requires=[ArtifactNames.UNITTEST_ARM_ASAN_UBSAN],
            command=_fuzzer_command,
        ),
        Job.ParamSet(
            parameter="arm_tsan, function_prop_fuzzer",
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
            requires=[ArtifactNames.UNITTEST_ARM_TSAN],
            command=_fuzzer_command,
        ),
        Job.ParamSet(
            parameter="amd_msan, function_prop_fuzzer",
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,
            requires=[ArtifactNames.UNITTEST_AMD_MSAN],
            command=_fuzzer_command,
        ),
        Job.ParamSet(
            parameter="arm_debug, wyrd",
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
            requires=[ArtifactNames.WYRD_UNITTEST_ARM_DEBUG],
            command=_wyrd_command,
        ),
        Job.ParamSet(
            parameter="arm_asan_ubsan, wyrd",
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
            requires=[ArtifactNames.WYRD_UNITTEST_ARM_ASAN_UBSAN],
            command=_wyrd_command,
        ),
        Job.ParamSet(
            parameter="arm_tsan, wyrd",
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
            requires=[ArtifactNames.WYRD_UNITTEST_ARM_TSAN],
            command=_wyrd_command,
        ),
        Job.ParamSet(
            parameter="amd_msan, wyrd",
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,
            requires=[ArtifactNames.WYRD_UNITTEST_AMD_MSAN],
            command=_wyrd_command,
        ),
    )
    stress_test_jobs = common_stress_job_config.parametrize(
        Job.ParamSet(
            parameter="amd_debug",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_DEBUG],
        ),
        Job.ParamSet(
            parameter="amd_asan_ubsan",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_ASAN_UBSAN],
        ),
        Job.ParamSet(
            parameter="amd_tsan",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_TSAN],
        ),
        Job.ParamSet(
            parameter="amd_msan",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_MSAN],
        ),
        Job.ParamSet(
            parameter="arm_release",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_RELEASE],
        ),
        Job.ParamSet(
            parameter="arm_debug",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_DEBUG],
        ),
        Job.ParamSet(
            parameter="arm_asan_ubsan",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_ASAN_UBSAN],
        ),
        Job.ParamSet(
            parameter="arm_asan_ubsan, s3",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_ASAN_UBSAN],
        ),
        Job.ParamSet(
            parameter="arm_tsan",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_TSAN],
        ),
        Job.ParamSet(
            parameter="arm_msan",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_MSAN],
        ),
    )
    # might be heavy on azure - run only on master
    stress_test_azure_jobs = common_stress_job_config.parametrize(
        Job.ParamSet(
            parameter="azure, amd_msan",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_MSAN],
        ),
        Job.ParamSet(
            parameter="azure, amd_tsan",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_TSAN],
        ),
    )
    upgrade_test_jobs = Job.Config(
        pre_hooks=[CI_LOGS_CREDENTIALS_HOOK],
        name=JobNames.UPGRADE,
        runs_on=["from param"],
        command="python3 ./ci/jobs/upgrade_job.py",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/upgrade_job.py",
                "./ci/jobs/stress_job.py",
                "./ci/jobs/scripts/stress/stress.py",
                "./tests/docker_scripts/",
                "./ci/jobs/scripts/s3_key_lifecycle.py",
                "./ci/docker/stress-test",
                "./ci/jobs/scripts/log_parser.py",
                # upgrade_runner.sh symlinks and runs both of these
                "./ci/tools/get_previous_release_tag.py",
                "./ci/tools/download_release_packages.py",
                # ... and both download through this one
                "./ci/tools/build_download_helper.py",
            ]
        ),
        timeout=3600 * 2,
    ).parametrize(
        Job.ParamSet(
            parameter="amd_release",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.DEB_AMD_RELEASE],
        ),
    )
    integration_test_jobs_required = common_integration_test_job_config.parametrize(
        # `ASAN_IT_NUM_BATCHES` in ci/defs/defs.py explains the batch count.
        *[
            Job.ParamSet(
                parameter=f"amd_asan_ubsan, db disk, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_MEDIUM,
                requires=[ArtifactNames.CH_AMD_ASAN_UBSAN],
            )
            for total_batches in (ASAN_IT_NUM_BATCHES,)
            for batch in range(1, total_batches + 1)
        ],
        *[
            Job.ParamSet(
                parameter=f"arm_release, distributed plan, {batch}/{total_batches}",
                runs_on=RunnerLabels.ARM_MEDIUM,
                requires=[ArtifactNames.CH_ARM_RELEASE],
            )
            for total_batches in (4,)
            for batch in range(1, total_batches + 1)
        ],
    )
    integration_test_jobs_non_required = common_integration_test_job_config.parametrize(
        *[
            Job.ParamSet(
                parameter=f"amd_tsan, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_MEDIUM,
                requires=[ArtifactNames.CH_AMD_TSAN],
            )
            for total_batches in (8,)
            for batch in range(1, total_batches + 1)
        ],
        *[
            Job.ParamSet(
                parameter=f"amd_msan, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_MEDIUM,
                requires=[ArtifactNames.CH_AMD_MSAN],
            )
            for total_batches in (8,)
            for batch in range(1, total_batches + 1)
        ],
    )
    # The full `amd_tsan` shards of master. Pull requests run them only when they change a
    # `contrib/` submodule (see `should_skip_job`): the targeted jobs select tests by the
    # coverage of the changed lines, and third-party code is built without coverage, so for a
    # submodule bump they select no test at all, while a data race in the bumped library is
    # visible only under TSan.
    integration_test_contrib_tsan_pr_jobs = [
        job for job in integration_test_jobs_non_required if "amd_tsan" in job.name
    ]
    integration_test_asan_flaky_pr_jobs = (
        common_integration_test_job_config.parametrize(
            Job.ParamSet(
                parameter="amd_asan_ubsan, flaky",
                runs_on=RunnerLabels.AMD_MEDIUM,
                requires=[ArtifactNames.CH_AMD_ASAN_UBSAN],
            )
        )
    )

    build_llvm_coverage_job = common_build_job_config.set_post_hooks(
        post_hooks=[
            "python3 ./ci/jobs/scripts/job_hooks/build_master_head_hook.py",
            "python3 ./ci/jobs/scripts/job_hooks/build_profile_hook.py",
        ],
    ).parametrize(
        Job.ParamSet(
            parameter=BuildTypes.LLVM_COVERAGE_BUILD,
            provides=[
                ArtifactNames.CH_AMD_LLVM_COVERAGE_BUILD,
                ArtifactNames.UNITTEST_LLVM_COVERAGE,
            ],
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,
        ),
    )

    unittest_llvm_coverage_job = common_unit_test_job_config.parametrize(
        Job.ParamSet(
            parameter="amd_llvm_coverage",
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,
            requires=[ArtifactNames.UNITTEST_LLVM_COVERAGE],
            provides=[ArtifactNames.LLVM_COVERAGE_FILE],
        ),
    )

    functional_test_llvm_coverage_jobs = common_ft_job_config.parametrize(
        *[
            Job.ParamSet(
                parameter=f"amd_llvm_coverage, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_MEDIUM,
                requires=[ArtifactNames.CH_AMD_LLVM_COVERAGE_BUILD],
                provides=[ArtifactNames.LLVM_COVERAGE_FILE + f"_ft_{batch}"],
            )
            for total_batches in (LLVM_FT_NUM_BATCHES,)
            for batch in range(1, total_batches + 1)
        ]
    )

    integration_test_llvm_coverage_jobs = (
        common_integration_test_job_config.parametrize(
            *[
                Job.ParamSet(
                    parameter=f"amd_llvm_coverage, {batch}/{total_batches}",
                    runs_on=RunnerLabels.AMD_MEDIUM,
                    requires=[ArtifactNames.CH_AMD_LLVM_COVERAGE_BUILD],
                    provides=[ArtifactNames.LLVM_COVERAGE_FILE + f"_it_{batch}"],
                )
                for total_batches in (LLVM_IT_NUM_BATCHES,)
                for batch in range(1, total_batches + 1)
            ],
        )
    )

    # Per-module coverage for test selection: each server records its coverage under
    # the name of the test module, exported into the CIDB tables of the stateless
    # per-test coverage (see `ci/jobs/scripts/integration_coverage_export.py`).
    integration_test_per_test_coverage_jobs = (
        common_integration_test_job_config.parametrize(
            *[
                Job.ParamSet(
                    parameter=f"{BuildTypes.PER_TEST_COVERAGE}, per_test_coverage, {batch}/{total_batches}",
                    runs_on=RunnerLabels.AMD_MEDIUM,
                    requires=[ArtifactNames.CH_AMD_PER_TEST_COVERAGE_BUILD],
                )
                for total_batches in (LLVM_IT_NUM_BATCHES,)
                for batch in range(1, total_batches + 1)
            ],
        )
    )
    # Each night must collect afresh even when the build is cached.
    for job in integration_test_per_test_coverage_jobs:
        job.digest_config = None

    # Jobs that run only the tests normally disabled under LLVM coverage.
    # They use a regular binary (no coverage instrumentation) since these
    # tests are too slow or problematic under coverage.
    functional_test_excluded_from_llvm_job = common_ft_job_config.parametrize(
        Job.ParamSet(
            parameter="amd_release_excluded_from_llvm",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_RELEASE],
        ),
    )

    integration_test_excluded_from_llvm_job = (
        common_integration_test_job_config.parametrize(
            Job.ParamSet(
                parameter="amd_release_excluded_from_llvm",
                runs_on=RunnerLabels.AMD_MEDIUM,
                requires=[ArtifactNames.CH_AMD_RELEASE],
            ),
        )
    )

    # Pull requests run the LLVM coverage jobs only with the `ci-coverage` or `ci-llvm-coverage`
    # label. By default they run the same configurations on the `arm_release` build instead, which
    # is several times faster than the coverage build and randomizes settings and runs `long`
    # tests, which the coverage runs do not. The plain coverage batches and `excluded_from_llvm`
    # need no replacement: the full
    # `arm_release, parallel`/`sequential` stateless jobs already run the whole suite. The parallel
    # jobs use the same runner shape as the coverage jobs (16 vCPU, 64 GiB): with 32 vCPU and the
    # same memory, the stateful data load and the doubled test concurrency exceed the memory limits.
    # The `ParallelReplicas` jobs use the `amd_debug` build instead: every second run they put the
    # whole suite through the automatic parallel replicas optimization (see `functional_tests.py`),
    # and only a debug build checks the invariants (`chassert`, abort on `LOGICAL_ERROR`) on the way.
    functional_tests_arm_release_coverage_replacement_pr_jobs = common_ft_job_config.parametrize(
        *[
            Job.ParamSet(
                parameter=f"arm_release, s3 storage, DBReplicated, parallel, {batch}/{total_batches}",
                runs_on=RunnerLabels.ARM_MEDIUM,
                requires=[ArtifactNames.CH_ARM_RELEASE],
            )
            for total_batches in (2,)
            for batch in range(1, total_batches + 1)
        ],
        Job.ParamSet(
            parameter="arm_release, s3 storage, DBReplicated, sequential",
            runs_on=RunnerLabels.ARM_SMALL,
            requires=[ArtifactNames.CH_ARM_RELEASE],
        ),
        Job.ParamSet(
            parameter="amd_debug, ParallelReplicas, s3 storage, parallel",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_DEBUG],
        ),
        Job.ParamSet(
            parameter="amd_debug, ParallelReplicas, s3 storage, sequential",
            runs_on=RunnerLabels.AMD_SMALL,
            requires=[ArtifactNames.CH_AMD_DEBUG],
        ),
        Job.ParamSet(
            parameter="arm_release, AsyncInsert, s3 storage, parallel",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_RELEASE],
        ),
        Job.ParamSet(
            parameter="arm_release, AsyncInsert, s3 storage, sequential",
            runs_on=RunnerLabels.ARM_SMALL,
            requires=[ArtifactNames.CH_ARM_RELEASE],
        ),
    )
    # The `ParallelReplicas` configuration with `parallel_replicas_plan_based` enabled. Not a coverage
    # replacement: no coverage job runs it, so `ci-coverage` does not skip it (`ci-llvm-coverage`
    # skips it like every other non-coverage job).
    functional_tests_arm_release_plan_based_parallel_replicas_jobs = common_ft_job_config.parametrize(
        Job.ParamSet(
            parameter="arm_release, ParallelReplicas, plan-based, s3 storage, parallel",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_RELEASE],
        ),
        Job.ParamSet(
            parameter="arm_release, ParallelReplicas, plan-based, s3 storage, sequential",
            runs_on=RunnerLabels.ARM_SMALL,
            requires=[ArtifactNames.CH_ARM_RELEASE],
        ),
    )
    # The stateless suite with the clocks of every process shifted to a random time between 2038 and 2080
    # (`MUSL_CLOCK_REALTIME_OFFSET` of the bundled musl, see `choose_clock_offset` in `functional_tests.py`),
    # to find time bombs: code and tests that will break at some date, such as at Y2038. Without `s3 storage`,
    # so that the tables do not depend on an object storage that sees the real time.
    functional_tests_arm_release_clock_offset_jobs = common_ft_job_config.parametrize(
        Job.ParamSet(
            parameter="arm_release, clock offset, parallel",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_RELEASE],
        ),
        Job.ParamSet(
            parameter="arm_release, clock offset, sequential",
            runs_on=RunnerLabels.ARM_SMALL,
            requires=[ArtifactNames.CH_ARM_RELEASE],
        ),
    )
    # Each run takes a new random offset, even when the build is cached.
    for job in functional_tests_arm_release_clock_offset_jobs:
        job.digest_config = None
    # The same for the full integration run: all test modules, including the ones the coverage
    # run leaves to `excluded_from_llvm`, except the modules that skip themselves on ARM
    # (`is_arm()`: `test_storage_hdfs`, `test_storage_kafka`, `test_ytsaurus`, ...). Those are
    # left to the targeted amd jobs, which select them by their per-module coverage.
    integration_test_arm_release_coverage_replacement_pr_jobs = (
        common_integration_test_job_config.parametrize(
            *[
                Job.ParamSet(
                    parameter=f"arm_release, {batch}/{total_batches}",
                    runs_on=RunnerLabels.ARM_MEDIUM,
                    requires=[ArtifactNames.CH_ARM_RELEASE],
                )
                # With 4 batches a batch took about 93 minutes and was the last job of a third
                # of the PR runs.
                for total_batches in (5,)
                for batch in range(1, total_batches + 1)
            ],
        )
    )

    # PR replacement for the full integration runs: one job per configuration runs once
    # the changed test modules, the modules covering the changed lines (per-module
    # coverage from `integration_test_per_test_coverage_jobs`) and the tests that failed
    # in the PR before.
    integration_test_targeted_pr_jobs = targeted_variants(
        integration_test_jobs_required + integration_test_jobs_non_required,
        allow_failure=False,
    )
    # The merge-queue counterpart of `integration_test_targeted_pr_jobs`, on the only
    # build the queue makes. See `ci/workflows/merge_queue.py`. Split into 2 batches that
    # each run under the budget of the queue (`MERGE_QUEUE_TARGETED_CHECK_TIME_LIMIT`):
    # one job with a 10-minute budget ran 18 to 25 of a selection of 100 modules. A
    # second batch the selection does not need skips itself (`split_targeted_batches`).
    integration_test_targeted_mq_jobs = common_integration_test_job_config.parametrize(
        *[
            Job.ParamSet(
                parameter=f"amd_release, targeted, {batch}/2",
                runs_on=RunnerLabels.AMD_MEDIUM,
                requires=[ArtifactNames.CH_AMD_RELEASE],
            )
            for batch in range(1, 3)
        ]
    )
    # Keeper stress job config — shared by PR and nightly workflows.
    # Mode (PR vs nightly faults vs nightly no-faults) is determined inside the job
    # script via Info().pr_number and Info().workflow_name.
    keeper_stress_job = Job.Config(
        name="Keeper Stress",
        runs_on=RunnerLabels.ARM_LARGE,
        command="python3 ./ci/jobs/keeper_stress_job.py",
        run_in_docker=(
            f"clickhouse/integration-tests-runner+root+--memory={KEEPER_DIND_MEM}+--privileged+--dns-search='.'+"
            f"--security-opt seccomp=unconfined+--cap-add=SYS_PTRACE+{docker_sock_mount}+--volume=clickhouse_integration_tests_volume:/var/lib/docker+--cgroupns=private+--ulimit nofile=262144:262144"
            f"{dind_containment_env(KEEPER_DIND_MEM)}"
        ),
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/keeper_stress_job.py",
                "./ci/jobs/scripts/docker_in_docker.sh",
                "./tests/stress/keeper/",
                "./tests/integration/helpers/",
                "./src/Coordination/",
            ],
        ),
        requires=[ArtifactNames.CH_ARM_RELEASE],
        result_name_for_cidb="Keeper Stress",
        timeout=24 * 3600,
        post_hooks=["python3 ./ci/jobs/scripts/ingest_keeper_metrics.py"],
    )
    compatibility_test_jobs = Job.Config(
        name=JobNames.COMPATIBILITY,
        runs_on=[],  # from parametrize()
        command="python3 ./ci/jobs/compatibility_check.py",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/compatibility_check.py",
            ],
        ),
        # Shares the style-checker runners with Install packages and leaves ~4 GB of docker
        # residue per run, which is what the next job on that runner inherits.
        post_hooks=["python3 ./ci/jobs/scripts/job_hooks/docker_clean_up_hook.py"],
    ).parametrize(
        Job.ParamSet(
            parameter="amd_release",
            runs_on=RunnerLabels.AMD_TINY,
            requires=[ArtifactNames.DEB_AMD_RELEASE],
        ),
        Job.ParamSet(
            parameter="arm_release",
            runs_on=RunnerLabels.ARM_TINY,
            requires=[ArtifactNames.DEB_ARM_RELEASE],
        ),
    )
    ast_fuzzer_jobs = Job.Config(
        pre_hooks=[CI_LOGS_CREDENTIALS_HOOK],
        name=JobNames.ASTFUZZER,
        runs_on=[],  # from parametrize()
        command='python3 ./ci/jobs/ast_fuzzer_job.py "{PARAMETER}"',
        # Sanitizer shadow memory can exhaust the job cgroup independently of the
        # server's own memory tracker, so analyze_job_logs deliberately accepts a
        # ClickHouse process exiting 137. Keep that verdict instead of letting the
        # runner promote the accepted cgroup OOM to ERROR.
        ext={"allow_oom_process_re": r"^clickhouse"},
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/docker/fuzzer",
                "./ci/jobs/ast_fuzzer_job.py",
                "./ci/jobs/scripts/log_parser.py",
                # `run-fuzzer.sh` runs `clickhouse_proc.py logs_export_*`
                "./ci/jobs/scripts/clickhouse_proc.py",
                "./ci/jobs/scripts/log_export.py",
                "./ci/jobs/scripts/log_cluster.py",
                "./ci/jobs/scripts/functional_tests/setup_log_cluster.sh",
                "./ci/jobs/scripts/fuzzer/",
                # Copied into the server config by `run-fuzzer.sh`
                "./tests/config/config.d/clusters.xml",
                "./tests/config/config.d/core_dump.yaml",
                "./tests/config/config.d/named_collection.xml",
                "./tests/config/config.d/disable_s3_env_credentials.xml",
                "./tests/config/config.d/keeper_port.xml",
                "./tests/config/config.d/zookeeper.xml",
                "./tests/config/config.d/macros.xml",
                "./tests/config/config.d/filesystem_isolation.xml",
                "./tests/config/config.d/small_caches.xml",
                # `run-fuzzer.sh` starts the S3 emulator with it
                "./ci/jobs/scripts/functional_tests/setup_seaweedfs.sh",
                "./tests/config/config.d/jemalloc_enable_global_profiler.yaml",
                "./tests/config/config.d/jemalloc_flush_profile.yaml",
                "./tests/config/config.d/listen.xml",
                "./tests/config/config.d/secure_ports.xml",
                "./tests/config/config.d/ssl_certs.xml",
                "./tests/config/config.d/test_cluster_with_incorrect_pw.xml",
                "./tests/config/server.crt",
                "./tests/config/server.key",
                "./tests/config/users.d/ci_logs_sender.yaml",
                "./ci/docker/fuzzer",
            ],
        ),
    ).parametrize(
        Job.ParamSet(
            parameter="amd_debug",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_DEBUG],
        ),
        Job.ParamSet(
            parameter="arm_asan_ubsan",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_ASAN_UBSAN],
        ),
        Job.ParamSet(
            parameter="amd_tsan",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_TSAN],
        ),
        Job.ParamSet(
            parameter="amd_msan",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_MSAN],
        ),
        Job.ParamSet(
            parameter="amd_release, oracle",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_RELEASE],
        ),
    )
    ast_fuzzer_targeted_pr_jobs = Job.Config(
        pre_hooks=[CI_LOGS_CREDENTIALS_HOOK],
        name=JobNames.ASTFUZZER,
        runs_on=[],  # from parametrize()
        command='python3 ./ci/jobs/ast_fuzzer_job.py "{PARAMETER}"',
        # Sanitizer shadow memory can exhaust the job cgroup independently of the
        # server's own memory tracker, so analyze_job_logs deliberately accepts a
        # ClickHouse process exiting 137. Keep that verdict instead of letting the
        # runner promote the accepted cgroup OOM to ERROR.
        ext={"allow_oom_process_re": r"^clickhouse"},
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/docker/fuzzer",
                "./ci/jobs/ast_fuzzer_job.py",
                "./ci/jobs/scripts/find_symbols.py",
                "./ci/jobs/scripts/find_tests.py",
                "./ci/jobs/scripts/log_parser.py",
                # `run-fuzzer.sh` runs `clickhouse_proc.py logs_export_*`
                "./ci/jobs/scripts/clickhouse_proc.py",
                "./ci/jobs/scripts/log_export.py",
                "./ci/jobs/scripts/log_cluster.py",
                "./ci/jobs/scripts/functional_tests/setup_log_cluster.sh",
                "./ci/jobs/scripts/fuzzer/",
                # Copied into the server config by `run-fuzzer.sh`
                "./tests/config/config.d/clusters.xml",
                "./tests/config/config.d/core_dump.yaml",
                "./tests/config/config.d/named_collection.xml",
                "./tests/config/config.d/disable_s3_env_credentials.xml",
                "./tests/config/config.d/keeper_port.xml",
                "./tests/config/config.d/zookeeper.xml",
                "./tests/config/config.d/macros.xml",
                "./tests/config/config.d/filesystem_isolation.xml",
                "./tests/config/config.d/small_caches.xml",
                # `run-fuzzer.sh` starts the S3 emulator with it
                "./ci/jobs/scripts/functional_tests/setup_seaweedfs.sh",
                "./tests/config/config.d/jemalloc_enable_global_profiler.yaml",
                "./tests/config/config.d/jemalloc_flush_profile.yaml",
                "./tests/config/config.d/listen.xml",
                "./tests/config/config.d/secure_ports.xml",
                "./tests/config/config.d/ssl_certs.xml",
                "./tests/config/config.d/test_cluster_with_incorrect_pw.xml",
                "./tests/config/server.crt",
                "./tests/config/server.key",
                "./tests/config/users.d/ci_logs_sender.yaml",
                "./ci/docker/fuzzer",
            ],
        ),
    ).parametrize(
        Job.ParamSet(
            parameter="amd_debug, targeted",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_DEBUG],
        ),
        Job.ParamSet(
            parameter="amd_debug, targeted, old_compatibility",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_DEBUG],
        ),
    )
    lacasadeldolor_jobs = Job.Config(
        name=JobNames.LACASADELDOLOR,
        runs_on=[],  # from parametrize()
        command="python3 ./ci/jobs/lacasadeldolor_job.py",
        # Shares ast_fuzzer_job's analyzer, which accepts a sanitizer ClickHouse
        # process exiting 137 (shadow memory exhausts the cgroup); keep that
        # verdict instead of promoting the accepted cgroup OOM to ERROR.
        ext={"allow_oom_process_re": r"^clickhouse"},
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/docker/integration",
                "./ci/jobs/ast_fuzzer_job.py",
                "./ci/jobs/buzzhouse_job.py",
                "./ci/jobs/integration_test_job.py",
                "./ci/jobs/lacasadeldolor_job.py",
                "./ci/jobs/scripts/cidb_cluster.py",
                "./ci/jobs/scripts/clickhouse_service.py",
                "./ci/jobs/scripts/docker_in_docker.sh",
                "./ci/jobs/scripts/integration_tests_configs.py",
                "./ci/jobs/scripts/log_parser.py",
                "./ci/jobs/scripts/prefetch-integration-test-images",
                # `run-fuzzer.sh` runs `clickhouse_proc.py logs_export_*`
                "./ci/jobs/scripts/clickhouse_proc.py",
                "./ci/jobs/scripts/log_export.py",
                "./ci/jobs/scripts/log_cluster.py",
                "./ci/jobs/scripts/functional_tests/setup_log_cluster.sh",
                "./ci/jobs/scripts/fuzzer/",
                "./ci/jobs/scripts/server_fuzzer/",
                "./tests/casa_del_dolor/",
                # The target of the `tests/casa_del_dolor/nats_certs.sh` symlink
                "./tests/integration/test_storage_nats/nats_certs.sh",
                # The whole tree, as Keeper Stress does: listing only the imported modules
                # misses the configs `cluster.py` reads through `write_embedded_config`.
                "./tests/integration/helpers/",
                # The service definitions `cluster.py` starts (Keeper, MinIO and whatever else `dolor.py` enables)
                "./tests/integration/compose/",
                # `dolor.py` mounts the TLS material out of `tests/config` as `main_configs`, and
                # `cluster.py` copies these two out of `CLICKHOUSE_TESTS_BASE_CONFIG_DIR`.
                "./tests/config/",
                "./programs/server/config.xml",
                "./programs/server/users.xml",
                "./ci/docker/fuzzer",
            ],
        ),
        # Same DinD containment contract as `common_integration_test_job_config`: Dolor's servers
        # are nested containers too, so without `--cgroupns=private` and the `CI_DIND_*` budgets
        # `docker_in_docker.sh` starts an uncontained daemon, `--memory` bounds only the harness,
        # and a nested OOM spills onto the runner instead of being classified here.
        run_in_docker=f"clickhouse/integration-tests-runner+root+--memory={LIMITED_MEM}+--privileged+--dns-search='.'+--security-opt seccomp=unconfined+--cap-add=SYS_PTRACE+{docker_sock_mount}+--volume=clickhouse_integration_tests_volume:/var/lib/docker+--cgroupns=private+--ulimit nofile=262144:262144{integration_dind_env}",
        # Dolor shares `clickhouse_integration_tests_volume` with the other DinD jobs, so without
        # this its containers, images and volumes outlive the run and the next job on the runner
        # inherits them. Same hook the other integration-tests-runner jobs register.
        post_hooks=["python3 ci/jobs/scripts/job_hooks/docker_volume_clean_up_hook.py"],
    ).parametrize(
        Job.ParamSet(
            parameter="amd_debug",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_DEBUG],
        ),
        Job.ParamSet(
            parameter="arm_asan_ubsan",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_ASAN_UBSAN],
        ),
        Job.ParamSet(
            parameter="amd_tsan",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_TSAN],
        ),
        Job.ParamSet(
            parameter="amd_msan",
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_MSAN],
        ),
    )
    # Separate instrumented run: no timings, comparison, sampling, or PR gate.
    # Use the same per-test LLVM build as the stateless and integration collectors.
    performance_coverage_jobs = Job.Config(
        pre_hooks=[CI_LOGS_CREDENTIALS_HOOK],
        name=JobNames.PERFORMANCE,
        runs_on=RunnerLabels.AMD_MEDIUM,
        command='python3 ./ci/jobs/performance_coverage.py --test-options "{PARAMETER}"',
        run_in_docker="clickhouse/performance-comparison+--security-opt seccomp=unconfined",
        # Whole instrumented XML files can exceed six hours even when placed
        # alone. Allow the balanced collector twelve hours, including export.
        timeout=12 * 3600,
        digest_config=None,
    ).parametrize(
        *[
            Job.ParamSet(
                parameter=f"{BuildTypes.PER_TEST_COVERAGE}, per_query_coverage, {batch}/16",
                requires=[ArtifactNames.CH_AMD_PER_TEST_COVERAGE_BUILD],
            )
            for batch in range(1, 17)
        ],
    )

    performance_comparison_with_master_head_job = Job.Config(
        pre_hooks=[CI_LOGS_CREDENTIALS_HOOK, PERF_SELECT_TESTS_HOOK],
        post_hooks=[PERF_CIDB_UPLOAD_HOOK],
        name=JobNames.PERFORMANCE,
        runs_on=["#from param"],
        command='python3 ./ci/jobs/performance_tests.py --test-options "{PARAMETER}"',
        # TODO: switch to stateless-test image
        # Default seccomp blocks `io_uring` (`io_uring.xml`)
        run_in_docker="clickhouse/performance-comparison+--security-opt seccomp=unconfined",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./tests/performance/",
                "./ci/jobs/scripts/perf/",
                "./ci/jobs/performance_tests.py",
                "./ci/jobs/scripts/performance_selection.py",
                "./ci/jobs/scripts/performance_fixed_tests.json",
                "./ci/jobs/scripts/coverage_selection.py",
                "./ci/jobs/scripts/test_selection_config.py",
                "./ci/jobs/scripts/find_tests.py",
                "./ci/jobs/performance_coverage_sharding.py",
                "./ci/jobs/scripts/seaweedfs_service.py",
                "./ci/jobs/scripts/dataset_download.py",
                "./ci/docker/performance-comparison",
                # Both servers export their system logs to the CI Logs cluster
                "./ci/jobs/scripts/log_export.py",
                "./ci/jobs/scripts/log_cluster.py",
                "./ci/jobs/scripts/functional_tests/setup_log_cluster.sh",
                "./tests/config/users.d/ci_logs_sender.yaml",
                # Provisions the job-local S3 endpoint (ci/jobs/scripts/perf/s3_service.py)
                "./ci/jobs/scripts/functional_tests/setup_seaweedfs.sh",
            ],
        ),
        timeout=2 * 3600,
        result_name_for_cidb="Tests",
    )
    performance_comparison_with_master_head_jobs = performance_comparison_with_master_head_job.parametrize(
        *[
            Job.ParamSet(
                parameter=f"amd_release, master_head, {batch}/{total_batches}",
                runs_on=RunnerLabels.AMD_MEDIUM,
                requires=[ArtifactNames.CH_AMD_RELEASE],
            )
            for total_batches in (6,)
            for batch in range(1, total_batches + 1)
        ],
        *[
            Job.ParamSet(
                parameter=f"arm_release, master_head, {batch}/{total_batches}",
                runs_on=RunnerLabels.ARM_MEDIUM,
                requires=[ArtifactNames.CH_ARM_RELEASE],
            )
            for total_batches in (6,)
            for batch in range(1, total_batches + 1)
        ],
    )
    # One family per architecture: six selected-test shards, or eight full-suite shards.
    # pr-performance requests the full suite on ARM; ci-force-all does so on both architectures.
    performance_comparison_pr_jobs = performance_comparison_with_master_head_job.parametrize(
        *[
            Job.ParamSet(
                parameter=f"{arch}_release, master_head, {batch}/{total_batches}",
                runs_on=runner,
                requires=[artifact],
            )
            for arch, runner, artifact in (
                ("amd", RunnerLabels.AMD_MEDIUM, ArtifactNames.CH_AMD_RELEASE),
                ("arm", RunnerLabels.ARM_MEDIUM, ArtifactNames.CH_ARM_RELEASE),
            )
            for total_batches in (6, 8)
            for batch in range(1, total_batches + 1)
        ]
    )
    # The Iceberg configuration: the MergeTree tables of the tests are created as
    # Iceberg tables (`perf.py --table-engine`). In pull requests only when the
    # Iceberg code changes, see `filter_job.py`.
    performance_comparison_iceberg_jobs = Job.Config(
        pre_hooks=[CI_LOGS_CREDENTIALS_HOOK],
        post_hooks=[PERF_CIDB_UPLOAD_HOOK],
        name=JobNames.PERFORMANCE,
        runs_on=RunnerLabels.ARM_MEDIUM,
        command='python3 ./ci/jobs/performance_tests.py --test-options "{PARAMETER}"',
        # Default seccomp blocks `io_uring` (`io_uring.xml`)
        run_in_docker="clickhouse/performance-comparison+--security-opt seccomp=unconfined",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./tests/performance/",
                "./ci/jobs/scripts/perf/",
                "./ci/jobs/performance_tests.py",
                "./ci/jobs/scripts/seaweedfs_service.py",
                "./ci/jobs/scripts/dataset_download.py",
                "./ci/docker/performance-comparison",
                "./ci/jobs/scripts/log_export.py",
                "./ci/jobs/scripts/log_cluster.py",
                "./ci/jobs/scripts/functional_tests/setup_log_cluster.sh",
                "./tests/config/users.d/ci_logs_sender.yaml",
                "./ci/jobs/scripts/functional_tests/setup_seaweedfs.sh",
            ],
        ),
        timeout=2 * 3600,
        result_name_for_cidb="Tests",
        # Not a gate until the noise of this configuration is known.
        allow_failure=True,
    ).parametrize(
        *[
            Job.ParamSet(
                parameter=f"arm_release, master_head, {table_engine}, {batch}/{total_batches}",
                requires=[ArtifactNames.CH_ARM_RELEASE],
            )
            for table_engine in ("iceberg_local", "iceberg_s3")
            # 270 tests: 2 batches of 135 took 103-121 min of the 2 h timeout.
            for total_batches in (3,)
            for batch in range(1, total_batches + 1)
        ],
    )
    performance_comparison_with_release_base_jobs = Job.Config(
        pre_hooks=[CI_LOGS_CREDENTIALS_HOOK],
        post_hooks=[PERF_CIDB_UPLOAD_HOOK],
        name=JobNames.PERFORMANCE,
        runs_on=["#from param"],
        command='python3 ./ci/jobs/performance_tests.py --test-options "{PARAMETER}"',
        # TODO: switch to stateless-test image
        # Default seccomp blocks `io_uring` (`io_uring.xml`)
        run_in_docker="clickhouse/performance-comparison+--security-opt seccomp=unconfined",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./tests/performance/",
                "./ci/jobs/scripts/perf/",
                "./ci/jobs/performance_tests.py",
                "./ci/jobs/scripts/seaweedfs_service.py",
                "./ci/jobs/scripts/dataset_download.py",
                "./ci/docker/performance-comparison",
                # Both servers export their system logs to the CI Logs cluster
                "./ci/jobs/scripts/log_export.py",
                "./ci/jobs/scripts/log_cluster.py",
                "./ci/jobs/scripts/functional_tests/setup_log_cluster.sh",
                "./tests/config/users.d/ci_logs_sender.yaml",
                # Provisions the job-local S3 endpoint (ci/jobs/scripts/perf/s3_service.py)
                "./ci/jobs/scripts/functional_tests/setup_seaweedfs.sh",
            ],
        ),
        timeout=2 * 3600,
        result_name_for_cidb="Tests",
    ).parametrize(
        *[
            Job.ParamSet(
                parameter=f"arm_release, release_base, {batch}/{total_batches}",
                runs_on=RunnerLabels.ARM_MEDIUM,
                requires=[ArtifactNames.CH_ARM_RELEASE],
            )
            for total_batches in (6,)
            for batch in range(1, total_batches + 1)
        ]
    )
    clickbench_jobs = Job.Config(
        pre_hooks=[CI_LOGS_CREDENTIALS_HOOK],
        name=JobNames.CLICKBENCH,
        runs_on=RunnerLabels.AMD_MEDIUM,
        command="python3 ./ci/jobs/clickbench.py",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/clickbench.py",
                # ClickBench starts the server via `ClickHouseService`, which
                # clears leftover processes through `server_cleanup.py`. Track
                # both so changes to the shared start path reschedule the job.
                "./ci/jobs/scripts/clickhouse_proc.py",
                "./ci/jobs/scripts/log_cluster.py",
                "./ci/jobs/scripts/server_cleanup.py",
                "./ci/jobs/scripts/clickbench/",
                "./ci/jobs/scripts/clickhouse_service.py",
                "./ci/jobs/scripts/log_export.py",
                "./ci/jobs/scripts/functional_tests/setup_log_cluster.sh",
                "./ci/praktika/result.py",
                "./tests/config/users.d/ci_logs_sender.yaml",
            ],
        ),
        run_in_docker="clickhouse/stateless-test+--shm-size=16g",
    ).parametrize(
        Job.ParamSet(
            parameter=BuildTypes.AMD_RELEASE,
            runs_on=RunnerLabels.AMD_MEDIUM,
            requires=[ArtifactNames.CH_AMD_RELEASE],
        ),
        Job.ParamSet(
            parameter=BuildTypes.ARM_RELEASE,
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_RELEASE],
        ),
    )
    # No `requires`: the wrapper downloads both binaries from S3.
    nightly_extended_performance_jobs = Job.Config(
        pre_hooks=[CI_LOGS_CREDENTIALS_HOOK],
        post_hooks=[PERF_CIDB_UPLOAD_HOOK],
        name=JobNames.PERFORMANCE,
        runs_on=RunnerLabels.ARM_MEDIUM_STORAGE,
        command='python3 ./ci/jobs/nightly_extended_performance.py --test-options "{PARAMETER}"',
        # Default seccomp blocks `io_uring` (`io_uring.xml`)
        run_in_docker="clickhouse/performance-comparison+--security-opt seccomp=unconfined",
        timeout=16 * 3600,
        result_name_for_cidb="Tests",
    ).parametrize(
        *[
            Job.ParamSet(parameter=f"arm_release, master_head, nightly, {job}")
            for job in NIGHTLY_PERF_BATCH_JOBS + sorted(set(NIGHTLY_PERF_PLACEMENT.values()) - {*NIGHTLY_PERF_BATCH_JOBS, "skip"})
        ]
    )
    # The Iceberg configuration of `performance_comparison_iceberg_jobs` in `NightlyExtendedPerformance`, every query of every test.
    # The pool of the pull request jobs, not `arm-medium-storage`: these jobs skip the `long` tests, which are the ones that
    # need its 500 GB disk, and the MergeTree runs they are compared with run on the same instance type.
    nightly_iceberg_performance_jobs = Job.Config(
        pre_hooks=[CI_LOGS_CREDENTIALS_HOOK],
        post_hooks=[PERF_CIDB_UPLOAD_HOOK],
        name=JobNames.PERFORMANCE,
        runs_on=RunnerLabels.ARM_MEDIUM,
        command='python3 ./ci/jobs/nightly_extended_performance.py --test-options "{PARAMETER}"',
        run_in_docker="clickhouse/performance-comparison+--security-opt seccomp=unconfined",
        timeout=16 * 3600,
        result_name_for_cidb="Tests",
    ).parametrize(
        *[
            Job.ParamSet(parameter=f"arm_release, master_head, nightly, {table_engine}, {batch}/{total_batches}")
            for table_engine in ("iceberg_local", "iceberg_s3")
            for total_batches in (2,)
            for batch in range(1, total_batches + 1)
        ]
    )
    docs_job_mintlify = Job.Config(
        name=JobNames.DOCS_MINTLIFY,
        runs_on=RunnerLabels.ARM_MEDIUM,
        command="python3 ./ci/jobs/docs_job_mintlify.py",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./docs",
                "./ci/jobs/docs_job_mintlify.py",
                "./ci/jobs/scripts/docs",
                "./utils/generate-async-metrics-docs",
                "./utils/generate-system-tables-docs",
                # The source of truth for the generated Open source changelog
                # page, so a change to it alone must still run this job.
                "./CHANGELOG.md",
            ],
            # These files are internal inputs or contributor documentation, not
            # pages published by Mintlify.
            exclude_paths=[
                "./docs/README.md",
                "./docs/_templates/",
                "./docs/_includes/",
                "./docs/changelog_entry_guidelines.md",
                "./docs/changelogs/",
            ],
        ),
        run_in_docker="clickhouse/docs-builder",
    )
    docker_server = Job.Config(
        name=JobNames.DOCKER_SERVER,
        runs_on=RunnerLabels.AMD_SMALL_CI_SERVICE,
        # --apt-mirror-region points apt at the in-region AWS Ubuntu mirror; the
        # runners are in us-east-1, where Canonical's mirrors are often unreachable.
        command="python3 ./ci/jobs/docker_server.py --tag-type head --allow-build-reuse --apt-mirror-region us-east-1",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/docker_server.py",
                "./ci/jobs/scripts/docker_server",
                "./ci/jobs/scripts/buildx.py",
                "./docker/server",
                "./docker/keeper",
            ],
        ),
        requires=["Build (amd_release)", "Build (arm_release)"],
        post_hooks=["python3 ./ci/jobs/scripts/job_hooks/docker_clean_up_hook.py"],
    )
    docker_keeper = Job.Config(
        name=JobNames.DOCKER_KEEPER,
        runs_on=RunnerLabels.AMD_SMALL_CI_SERVICE,
        # --apt-mirror-region points apt at the in-region AWS Ubuntu mirror; the
        # runners are in us-east-1, where Canonical's mirrors are often unreachable.
        command="python3 ./ci/jobs/docker_server.py --tag-type head --allow-build-reuse --apt-mirror-region us-east-1",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/docker_server.py",
                "./ci/jobs/scripts/docker_server",
                "./ci/jobs/scripts/buildx.py",
                "./docker/server",
                "./docker/keeper",
            ],
        ),
        requires=["Build (amd_release)", "Build (arm_release)"],
        post_hooks=["python3 ./ci/jobs/scripts/job_hooks/docker_clean_up_hook.py"],
    )
    # Both fuzzers run against two builds. The release build is the wrong-result
    # hunt: a sanitizer binary executes SQL 2-3x slower, so most of a 5h budget
    # would buy sanitizer coverage instead of SQL coverage (measured: 47-80
    # queries/s at 10 threads on arm_asan_ubsan). The arm_asan_ubsan build is kept
    # as its own job for what only it can find - memory errors and UB reached
    # through generated SQL.
    # `-e SLACK_WEBHOOK_CORE_QA`: the job alerts on new findings (see
    # ci/jobs/scripts/sqlancer_notify.py); without the secret it is a no-op.
    sqlancer_master_jobs = Job.Config(
        name=JobNames.SQLANCER,
        runs_on=[],  # from parametrize()
        command="./ci/jobs/sqlancer_job.sh",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/sqlancer_job.sh",
                "./ci/jobs/scripts/sqlancer_failures.py",
                "./ci/jobs/scripts/sqlancer_notify.py",
                "./ci/jobs/scripts/sqlancer_server_errors.sh",
                "./ci/docker/sqlancer-test",
            ],
        ),
        run_in_docker="clickhouse/sqlancer-test+-e SLACK_WEBHOOK_CORE_QA",
        # 5h sqlancer run (set in sqlancer_job.sh) plus server start/teardown.
        timeout=3600 * 5 + 1800,
    ).parametrize(
        Job.ParamSet(
            parameter="arm_release",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_RELEASE],
        ),
        Job.ParamSet(
            parameter="arm_asan_ubsan",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_ASAN_UBSAN],
        ),
    )
    sqlancer_pp_jobs = Job.Config(
        name=JobNames.SQLANCER_PP,
        runs_on=[],  # from parametrize()
        command="./ci/jobs/sqlancer_pp_job.sh",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/sqlancer_pp_job.sh",
                "./ci/jobs/scripts/sqlancer_server_errors.sh",
                "./ci/docker/sqlancer-test",
            ],
        ),
        run_in_docker="clickhouse/sqlancer-test",
        timeout=3600,
    ).parametrize(
        Job.ParamSet(
            parameter="arm_release",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_RELEASE],
        ),
        Job.ParamSet(
            parameter="arm_asan_ubsan",
            runs_on=RunnerLabels.ARM_MEDIUM,
            requires=[ArtifactNames.CH_ARM_ASAN_UBSAN],
        ),
    )
    # The data lake foreign-writer fuzzer (`tests/datalake_fuzzer`) on the integration test
    # harness: Spark, PyIceberg, delta-rs and ClickHouse write Iceberg, Delta, Hudi and Paimon
    # tables, and ClickHouse must read them back exactly as the writer does. Same runner image
    # and docker-in-docker setup as the integration tests; random seeds every run.
    datalake_fuzzer_jobs = (
        common_integration_test_job_config.set_name(JobNames.DATALAKE_FUZZER)
        .set_command("python3 ./ci/jobs/datalake_fuzzer_job.py")
        # Not cacheable: every run draws new seeds, so a green run says nothing about the next.
        .set_digest_config(None)
        .set_post_hooks(["python3 ci/jobs/scripts/job_hooks/docker_volume_clean_up_hook.py"])
        # 8 writers x 20 min (see NIGHTLY_BUDGET in the job script), shrinking and cluster start.
        .set_timeout(3600 * 4)
        .parametrize(
            Job.ParamSet(
                parameter="arm_release",
                runs_on=RunnerLabels.ARM_MEDIUM,
                requires=[ArtifactNames.CH_ARM_RELEASE],
            ),
            Job.ParamSet(
                parameter="arm_asan_ubsan",
                runs_on=RunnerLabels.ARM_MEDIUM,
                requires=[ArtifactNames.CH_ARM_ASAN_UBSAN],
            ),
        )
    )
    sqltest_master_job = Job.Config(
        name=JobNames.SQL_TEST,
        runs_on=RunnerLabels.ARM_MEDIUM,
        command="python3 ./ci/jobs/sqltest_job.py",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/sqltest_job.py",
                "./ci/jobs/scripts/server_cleanup.py",
            ],
        ),
        requires=[ArtifactNames.CH_ARM_RELEASE],
        run_in_docker="clickhouse/stateless-test",
        timeout=10800,
    )
    sqllogic_test_master_job = Job.Config(
        name=JobNames.SQL_LOGIC_TEST,
        runs_on=RunnerLabels.ARM_MEDIUM,
        command="python3 ./ci/jobs/sqllogic_test.py",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/sqllogic_test.py",
                "./ci/jobs/scripts/server_cleanup.py",
                "./tests/sqllogic/",
            ],
        ),
        requires=[ArtifactNames.CH_ARM_RELEASE],
        run_in_docker="clickhouse/stateless-test",
        timeout=10800,
    )
    docs_examples_job = Job.Config(
        name=JobNames.DOCS_EXAMPLES,
        runs_on=RunnerLabels.ARM_MEDIUM,
        command="python3 ./ci/jobs/docs_examples_job.py",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/docs_examples_job.py",
                "./ci/jobs/scripts/server_cleanup.py",
                "./tests/docs_examples/",
                # The server of this job installs `programs/server/config.d` and
                # `programs/server/users.d` dereferenced, and most of their entries are symlinks
                # into `tests/config`, so the whole of it is an input of the job.
                "./tests/config/",
                "./programs/server/config.xml",
                "./programs/server/config.d/",
                "./programs/server/users.xml",
                "./programs/server/users.d/",
            ]
            # The examples are extracted from server source registrations and validate server
            # behavior, so every change that rebuilds the server must run this job too.
            + build_digest_config.include_paths,
        ),
        requires=[ArtifactNames.CH_ARM_RELEASE],
        run_in_docker="clickhouse/stateless-test",
        timeout=3600,
    )
    # The merge-queue copy of `docs_examples_job`, which reruns the examples
    # against the merge group state. The examples are extracted from the
    # server's own registrations and run against a live server, so a pull
    # request and a `master` commit that are each green on their own can still
    # break them together: the pull request documents a function whose behavior
    # a `master` commit then changes, or `master` fixes an example the pull
    # request has just listed in `known_failures.txt`.
    #
    # The merge queue builds only the plain `amd_release` flavor, so this copy
    # runs against that binary on an amd runner instead of the `arm_release`
    # build the pull request and master workflows use - the examples exercise
    # server behavior, which is the same either way. The run takes ~1.5 minutes
    # and reuses the build the queue already produces, so it finishes well
    # inside the runtime of the fast test it runs alongside.
    docs_examples_mq_job = docs_examples_job.set_requires(
        ArtifactNames.CH_AMD_RELEASE, reset=True
    ).set_runs_on(RunnerLabels.AMD_MEDIUM)
    sqlstorm_test_job = Job.Config(
        pre_hooks=[CI_LOGS_CREDENTIALS_HOOK],
        name=JobNames.SQL_STORM_TEST,
        runs_on=RunnerLabels.ARM_MEDIUM,
        command="python3 ./ci/jobs/sqlstorm_test.py",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/sqlstorm_test.py",
                "./ci/jobs/scripts/log_cluster.py",
                "./ci/jobs/scripts/server_cleanup.py",
                "./ci/jobs/scripts/log_export.py",
                "./ci/jobs/scripts/functional_tests/setup_log_cluster.sh",
                # Copied into the server config by `create_log_export_config`
                "./tests/config/users.d/ci_logs_sender.yaml",
                "./tests/sqlstorm/",
            ],
        ),
        requires=[ArtifactNames.CH_ARM_RELEASE],
        run_in_docker="clickhouse/stateless-test",
        timeout=10800,
    )
    jepsen_keeper = Job.Config(
        name=JobNames.JEPSEN_KEEPER,
        runs_on=RunnerLabels.AMD_TINY,
        command="python3 ./ci/jobs/jepsen_check.py keeper",
        requires=["Build (amd_release)"],
    )
    jepsen_server = Job.Config(
        name=JobNames.JEPSEN_SERVER,
        runs_on=RunnerLabels.AMD_TINY,
        command="python3 ./ci/jobs/jepsen_check.py server",
        requires=["Build (amd_release)"],
    )
    # One libFuzzer process per target, all targets of a shard in parallel. Two shards on
    # 32 vCPU give every target at least one core: on one 16 vCPU machine the 42 targets of
    # 2026-12-08 got about 0.38 core each (`deflate_decompress_fuzzer` ran 68 inputs/s).
    libfuzzer_jobs = Job.Config(
        name=JobNames.LIBFUZZER_TEST,
        runs_on=RunnerLabels.ARM_MEDIUM_CPU,
        command="python3 ./ci/jobs/libfuzzer_test_check.py 'libFuzzer tests' --shard {PARAMETER}",
        # Five hours of fuzzing per target, all targets in parallel, plus
        # artifact download and corpus upload. Praktika's default is exactly
        # five hours, which would kill the job mid-run.
        timeout=5.5 * 3600,
        # The release binary is used to generate the fuzzer dictionary (all.dict)
        # from the actual set of functions, data types and keywords. It has to be the
        # binary for the arch this job runs the fuzzers on.
        requires=[
            ArtifactNames.ARM_FUZZERS,
            ArtifactNames.FUZZERS_CORPUS,
            ArtifactNames.CH_ARM_RELEASE,
        ],
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/libfuzzer_test_check.py",
                "./tests/fuzz/runner.py",
                "./tests/fuzz/update_dict.sh",
                # `update_dict.sh` shells out to the source-derived extractor for
                # the source-vs-binary coverage check, so a change confined to the
                # extractor has to re-run this job rather than take a cache hit.
                "./tests/fuzz/generate_source_dict.sh",
                "./tests/fuzz/dictionaries/old.dict",
                "./ci/jobs/scripts/libfuzzer_notify.py",
                "./ci/jobs/scripts/sqlancer_notify.py",
            ],
        ),
        # Alerts about failures that no shard has reported before; a no-op without
        # `SLACK_WEBHOOK_CORE_QA`, and never fails the job.
        post_hooks=["python3 ./ci/jobs/scripts/libfuzzer_notify.py"],
    ).parametrize(
        Job.ParamSet(parameter="1/2"),
        Job.ParamSet(parameter="2/2"),
    )
    libfuzzer_corpus_minimization_job = Job.Config(
        name=JobNames.LIBFUZZER_CORPUS_MINIMIZATION,
        runs_on=RunnerLabels.ARM_MEDIUM,
        command=(
            "python3 ./ci/jobs/libfuzzer_test_check.py --minimize-only "
            "'libFuzzer corpus minimization'"
        ),
        requires=[ArtifactNames.ARM_FUZZERS, ArtifactNames.FUZZERS_CORPUS],
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/libfuzzer_test_check.py",
                "./tests/fuzz/runner.py",
            ],
        ),
    )
    collect_clickhouse_profiles_jobs = Job.Config(
        name=JobNames.COLLECT_CLICKHOUSE_PROFILES,
        runs_on=[],  # from parametrize()
        command="python3 ./ci/jobs/collect_clickhouse_profiles.py",
        run_in_docker=BINARY_DOCKER_COMMAND,
        timeout=8 * 3600,
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/collect_clickhouse_profiles.py",
                "./ci/jobs/scripts/server_cleanup.py",
                # Classifies tests (needs-S3 / shell-query) for the skip decisions
                "./ci/jobs/scripts/perf/test_discovery.py",
                "./cmake/profile_optimization.cmake",
                "./tests/performance/",
            ],
        ),
    ).parametrize(
        Job.ParamSet(
            parameter="amd64",
            runs_on=RunnerLabels.AMD_LARGE,
            provides=[
                ArtifactNames.CLICKHOUSE_PGO_PROFILE_AMD,
                ArtifactNames.CLICKHOUSE_BOLT_PROFILE_AMD,
            ],
        ),
        Job.ParamSet(
            parameter="aarch64",
            runs_on=RunnerLabels.ARM_LARGE,
            provides=[
                ArtifactNames.CLICKHOUSE_PGO_PROFILE_ARM,
                ArtifactNames.CLICKHOUSE_BOLT_PROFILE_ARM,
            ],
        ),
    )
    parser_memory_check_job = Job.Config(
        name=JobNames.PARSER_MEMORY_CHECK,
        runs_on=RunnerLabels.ARM_SMALL,
        run_in_docker="clickhouse/test-base",
        command="python3 ./ci/jobs/parser_memory_check.py",
        requires=[ArtifactNames.CLICKHOUSE_EXAMPLES],
        result_name_for_cidb="Tests",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/parser_memory_check.py",
                "./utils/parser-memory-profiler/",
            ],
        ),
    )
    storage_memory_check_job = Job.Config(
        name=JobNames.STORAGE_MEMORY_CHECK,
        runs_on=RunnerLabels.ARM_SMALL,
        run_in_docker="clickhouse/test-base",
        command="python3 ./ci/jobs/storage_memory_check.py",
        requires=[ArtifactNames.CLICKHOUSE_EXAMPLES],
        result_name_for_cidb="Tests",
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/storage_memory_check.py",
                "./ci/jobs/parser_memory_check.py",
                "./utils/storage-memory-profiler/",
            ],
        ),
    )
    toolchain_build_jobs = Job.Config(
        name=JobNames.BUILD_TOOLCHAIN,
        runs_on=[],  # from parametrize()
        command="python3 ./ci/jobs/build_toolchain.py",
        run_in_docker=BINARY_DOCKER_COMMAND,
        timeout=8 * 3600,
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/build_toolchain.py",
                "./contrib/libllvmlibc-cmake/string/",
            ],
        ),
    ).parametrize(
        Job.ParamSet(
            parameter="amd64",
            runs_on=RunnerLabels.AMD_MEDIUM_CPU,
            provides=[ArtifactNames.TOOLCHAIN_PGO_BOLT_AMD],
        ),
        Job.ParamSet(
            parameter="aarch64",
            runs_on=RunnerLabels.ARM_MEDIUM_CPU,
            provides=[ArtifactNames.TOOLCHAIN_PGO_BOLT_ARM],
        ),
    )
    update_toolchain_dockerfile_job = Job.Config(
        name=JobNames.UPDATE_TOOLCHAIN_DOCKERFILE,
        runs_on=RunnerLabels.AMD_TINY,
        command="python3 ./ci/jobs/update_toolchain_dockerfile.py",
        enable_gh_auth=True,
    )
    vector_search_stress_job = Job.Config(
        name="Vector Search Stress",
        runs_on=RunnerLabels.ARM_LARGE_STORAGE,
        run_in_docker="clickhouse/performance-comparison",
        command="python3 ./ci/jobs/vector_search_stress_tests.py",
        timeout=6 * 3600,
    )
    # Compares the PR's arm_release build profile (binary and per-object sizes,
    # per-symbol sizes, compile and link time down to individual functions and
    # template instantiations) against the latest master build, and posts a PR
    # comment when the change is significant.
    build_profile_diff_job = Job.Config(
        name=JobNames.BUILD_PROFILE_DIFF,
        runs_on=RunnerLabels.ARM_SMALL,
        run_in_docker="clickhouse/stateless-test",
        requires=["Build (arm_release)"],
        command="python3 ./ci/jobs/build_profile_diff_job.py",
        pre_hooks=[CI_LOGS_CREDENTIALS_HOOK],
        digest_config=Job.CacheDigestConfig(
            include_paths=[
                "./ci/jobs/build_profile_diff_job.py",
                "./ci/jobs/scripts/job_hooks/fetch_ci_logs_credentials.py",
                "./ci/jobs/scripts/log_export.py",
            ],
        ),
        timeout=1800,
        enable_gh_auth=True,
    )
    llvm_coverage_job = Job.Config(
        name=JobNames.LLVM_COVERAGE,
        runs_on=RunnerLabels.AMD_SMALL,
        run_in_docker="clickhouse/test-base",
        requires=[
            ArtifactNames.CH_AMD_LLVM_COVERAGE_BUILD,
            ArtifactNames.UNITTEST_LLVM_COVERAGE,
            *LLVM_ARTIFACTS_LIST,
        ],
        provides=[
            ArtifactNames.LLVM_COVERAGE_INFO_FILE,
        ],
        command="python3 ./ci/jobs/llvm_coverage_job.py",
        post_hooks=["python3 ./ci/jobs/scripts/job_hooks/llvm_coverage_hook.py"],
        digest_config=Job.CacheDigestConfig(
            # llvm_coverage_job.py shells out to all of these; a change to any of
            # them must mark this job (and, transitively via `requires`, the
            # coverage build and every FT/IT/UT coverage shard) as affected -
            # otherwise praktika's changed-files filter drops the job even when
            # filter_job.py's should_skip_job says it should run.
            include_paths=[
                "./ci/jobs/llvm_coverage_job.py",
                "./ci/jobs/scripts/merge_llvm_coverage.sh",
                "./ci/jobs/scripts/generate_diff_coverage_report.sh",
                "./ci/jobs/scripts/coverage_ignore_paths.sh",
                "./ci/jobs/scripts/print_uncovered_code.py",
                "./ci/jobs/scripts/dedup_lcov_instantiations.py",
                "./ci/jobs/scripts/filter_coverage_lines.py",
                "./ci/jobs/scripts/job_hooks/llvm_coverage_hook.py",
            ],
        ),
        timeout=3600,
        enable_gh_auth=True,
    )
    promql_compliance_job = Job.Config(
        name=JobNames.PROMQL_COMPLIANCE,
        runs_on=RunnerLabels.ARM_TINY,
        run_in_docker="clickhouse/test-base",
        # Wait for integration upload post-hooks, including failed integration jobs.
        run_after=[
            j.name
            for j in (
                integration_test_jobs_required + integration_test_jobs_non_required
            )
        ],
        command="python3 ./ci/jobs/promql_compliance_job.py",
        post_hooks=[
            "python3 ./ci/jobs/scripts/job_hooks/promql_compliance_comment_hook.py",
        ],
        # No digest_config: output depends on PR SHA and S3 JSON; script-only cache keys
        # would skip later labeled PRs after one successful run.
        timeout=600,
        enable_gh_auth=True,
        allow_failure=True,
    )

    sign_macos_binary_jobs = Job.Config(
        name=JobNames.SIGN_MACOS,
        runs_on=RunnerLabels.RELEASE_RUNNER,
        command="python3 ./ci/jobs/sign_macos_binary.py --build-type {PARAMETER}",
        run_in_docker="clickhouse/utils+--network=host+root",
        timeout=3600,
        digest_config=Job.CacheDigestConfig(
            include_paths=build_digest_config.include_paths
            + [
                "./ci/jobs/sign_macos_binary.py",
                "./ci/jobs/scripts/sign_macos_binary",
            ],
            exclude_paths=build_digest_config.exclude_paths,
            with_git_submodules=True,
        ),
    ).parametrize(
        Job.ParamSet(
            parameter=BuildTypes.AMD_DARWIN,
            requires=[ArtifactNames.CH_AMD_DARWIN_PLAIN],
            provides=[ArtifactNames.CH_AMD_DARWIN_SIGNED],
        ),
        Job.ParamSet(
            parameter=BuildTypes.ARM_DARWIN,
            requires=[ArtifactNames.CH_ARM_DARWIN_PLAIN],
            provides=[ArtifactNames.CH_ARM_DARWIN_SIGNED],
        ),
    )

    # Every PR stateless environment is derived from these concrete configurations.
    # Targeted sanitizer jobs combine shards and execution flavors per configuration.
    # The ASan configuration exists only as sequential `db disk` shards, whose
    # small runner cannot hold the parallel distributed-plan workload that the
    # targeted job also runs. Use the runner of the parallel distributed-plan job.
    stateless_tests_sanitizer_pr_jobs = [
        (
            job.set_runs_on(RunnerLabels.AMD_LARGE)
            if job.parameter.startswith("amd_asan_ubsan,")
            else job
        )
        for job in targeted_variants(
            [
                job
                for job in functional_tests_jobs
                if job.parameter.startswith(
                    (
                        "amd_asan_ubsan, db disk, distributed plan,",
                        "amd_tsan, s3 storage,",
                    )
                )
            ],
            allow_failure=False,
        )
    ]
    functional_tests_pr_jobs = [
        job
        for job in functional_tests_jobs
        if not any(
            sanitizer in job.parameter for sanitizer in ("asan_ubsan", "tsan", "msan")
        )
    ] + stateless_tests_sanitizer_pr_jobs

    # Randomized executions must remain independent even when the build is cached.
    for job in functional_tests_jobs_coverage:
        job.digest_config = None
