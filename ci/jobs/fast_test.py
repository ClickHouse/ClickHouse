import argparse
import os
import platform
import sys
import tempfile
from pathlib import Path

repo_path = Path(__file__).resolve().parent.parent.parent
repo_path_normalized = str(repo_path)
sys.path.append(str(repo_path / "ci"))

from ci.defs.defs import ToolSet
from ci.jobs.scripts.clickhouse_proc import ClickHouseProc
from ci.jobs.scripts.find_tests import Targeting
from ci.jobs.scripts.functional_tests_results import (
    ABORTED_RUN_EXIT_CODES,
    FTResultsProcessor,
)
from ci.praktika.info import Info
from ci.praktika.result import Result
from ci.praktika.settings import Settings
from ci.praktika.utils import MetaClasses, Shell, Utils

current_directory = Utils.cwd()
build_dir = f"{current_directory}/ci/tmp/fast_build"
temp_dir = Path(current_directory) / "ci" / "tmp"
build_dir_normalized = str(repo_path / "ci" / "tmp" / "fast_build")

# Must match SQL_STACKTRACES_LOG and C_STACKTRACES_LOG in tests/clickhouse-test.
STACKTRACE_LOGS = ("sql_stacktraces.log", "c_stacktraces.log")

# Run time limits of a test the PR adds; existing tests are not checked.
NEW_TEST_MAX_RUN_TIME_IN_SECONDS = 15
NEW_SEQUENTIAL_TEST_MAX_RUN_TIME_IN_SECONDS = NEW_TEST_MAX_RUN_TIME_IN_SECONDS / 2


def clone_submodules():
    submodules_to_update = [
        "contrib/sysroot",
        "contrib/magic_enum",
        "contrib/abseil-cpp",
        "contrib/boost",
        "contrib/libxml2",
        "contrib/fmtlib",
        "contrib/cctz",
        "contrib/libdivide",
        "contrib/double-conversion",
        "contrib/llvm-project",
        "contrib/lz4",
        "contrib/zstd",
        # The Kafka protocol client (src/Storages/Kafka/Clients) links it unconditionally.
        "contrib/crc32c",
        "contrib/zxc",
        "contrib/gdeflate",
        "contrib/re2",
        "contrib/sparsehash-c11",
        "contrib/croaring",
        "contrib/miniselect",
        "contrib/zmij",
        "contrib/fast_float",
        "contrib/NuRaft",
        "contrib/jemalloc",
        "contrib/replxx",
        "contrib/wyhash",
        "contrib/c-ares",
        "contrib/morton-nd",
        "contrib/xxHash",
        "contrib/simdjson",
        "contrib/rapidjson",
        "contrib/liburing",
        "contrib/libfiu",
        "contrib/yaml-cpp",
        "contrib/corrosion",
        "contrib/StringZilla",
        "contrib/rust_vendor",
        "contrib/clickstack",
        "contrib/musl",
        "contrib/heks",
        "contrib/sql-console",
        "contrib/optimized-routines",
        # The server uses OpenSSL for SHA-1 and MD5 (passwords, Keeper ACL digests), so the fast test
        # builds with it as every other build does.
        "contrib/openssl",
        # Parquet: the native reader and writer need the Thrift-generated structures from Arrow's
        # source tree and the Thrift runtime; the Arrow formats need FlatBuffers. Snappy (with crc32c,
        # which it requires) is the default compression of Parquet files written by other tools.
        "contrib/arrow",
        "contrib/thrift",
        "contrib/flatbuffers",
        "contrib/snappy",
        "contrib/crc32c",
    ]

    res = Shell.check("git submodule sync", verbose=True, strict=True)
    res = res and Shell.check(
        # Init only the needed submodules, not all 129
        command="git submodule init -- " + " ".join(submodules_to_update),
        verbose=True,
        strict=True,
    )

    if os.path.isdir(".git/modules/contrib") and os.listdir(".git/modules/contrib"):
        # Submodule cache was restored by runner.py — just populate working trees
        print("Submodule cache detected, populating working trees from cache")
        res = res and Shell.check(
            command="git submodule update --depth 1 --single-branch -- " + " ".join(submodules_to_update),
            timeout=300,
            retries=3,
            verbose=True,
        )
    else:
        res = res and Shell.check(
            command=f"xargs --max-procs={min([Utils.cpu_count(), 20])} --null --no-run-if-empty --max-args=1 git submodule update --depth 1 --single-branch",
            stdin_str="\0".join(submodules_to_update) + "\0",
            timeout=300,
            retries=3,
            verbose=True,
        )
    # NOTE: the three "git submodule foreach" cleanup commands (reset --hard,
    # checkout @ -f, clean -xfd) that used to run here were removed because
    # "git submodule update" already checks out the correct commit into a
    # fresh clone.  The foreach commands added ~7s of sequential overhead
    # iterating over every submodule for no benefit in the fast-test context.
    return res


def update_path_ch_config(config_file_path=""):
    print("Updating path in clickhouse config")
    config_dir = f"{temp_dir}/etc/clickhouse-server"
    config_file_path = config_file_path or f"{config_dir}/config.xml"
    try:
        # The server is installed under temp_dir, but the config files carry absolute
        # /var/lib/clickhouse and /etc/clickhouse-server paths. Relocate every such path under
        # temp_dir so that both data directories (custom local disk base, filesystem cache, backup
        # disk) and referenced files (TLS certs, dictionaries, SSH keys, ...) resolve to the installed
        # location instead of one that may not exist (e.g. /var/lib/clickhouse on the macOS runner).
        # config.d files are symlinked from the repo by install.sh, so materialize each rewritten one
        # into a real file to avoid modifying the checked-out repo.
        configs = [Path(config_file_path)] + sorted(
            Path(f"{config_dir}/config.d").glob("*.xml")
        )
        for cfg in configs:
            text = cfg.resolve().read_text(encoding="utf-8")
            if ">/var/" not in text and ">/etc/" not in text:
                continue
            text = text.replace(">/var/", f">{temp_dir}/var/")
            text = text.replace(">/etc/", f">{temp_dir}/etc/")
            if cfg.is_symlink():
                cfg.unlink()
            cfg.write_text(text, encoding="utf-8")
    except Exception as e:
        print(f"ERROR: failed to update config, exception: {e}")
        return False
    return True


def fail_slow_new_tests(test_results: Result, new_test_paths) -> None:
    new_test_files = {Path(path).name for path in new_test_paths or []}
    if not new_test_files:
        return
    slow_tests = []
    for result in test_results.results:
        if result.status != Result.Status.OK:
            continue
        test_file = Targeting.functional_test_source_file(result.name)
        if test_file not in new_test_files:
            continue
        if Targeting.is_sequential_functional_test(test_file):
            kind, limit = "no-parallel ", NEW_SEQUENTIAL_TEST_MAX_RUN_TIME_IN_SECONDS
        else:
            kind, limit = "", NEW_TEST_MAX_RUN_TIME_IN_SECONDS
        if result.duration > limit:
            result.set_failed().set_info(
                f"New {kind}test runs too long (> {limit}s). Make it faster or tag it `no-fasttest`."
            )
            slow_tests.append(result.name)
    if slow_tests:
        if test_results.status == Result.Status.OK:
            test_results.set_failed()
        test_results.set_info(f"New tests run too long: {', '.join(slow_tests)}")


class JobStages(metaclass=MetaClasses.WithIter):
    CHECKOUT_SUBMODULES = "checkout"
    CMAKE = "cmake"
    BUILD = "build"
    CONFIG = "config"
    TEST = "test"


def parse_args():
    parser = argparse.ArgumentParser(description="ClickHouse Fast Test Job")
    parser.add_argument(
        "--test",
        help="Optional. Space-separated test name patterns",
        default=[],
        nargs="+",
        action="extend")
    parser.add_argument(
        "--skip",
        help="Optional. Space-separated test names to skip",
        default=[],
        nargs="+",
        action="extend")
    parser.add_argument("--param", help="Optional custom job start stage", default=None)
    return parser.parse_args()

def main():
    args = parse_args()
    stop_watch = Utils.Stopwatch()

    stages = list(JobStages)
    stage = args.param or JobStages.CHECKOUT_SUBMODULES
    if stage:
        assert stage in JobStages, f"--param must be one of [{list(JobStages)}]"
        print(f"Job will start from stage [{stage}]")
        while stage in stages:
            stages.pop(0)
        stages.insert(0, stage)

    clickhouse_bin_path = Path(f"{build_dir}/programs/clickhouse")
    clickhouse_se_path = Path(f"{build_dir}/programs/self-extracting/clickhouse")
    clickhouse_se_stripped_path = Path(f"{build_dir}/programs/self-extracting/clickhouse-stripped")

    for path in [
        temp_dir / "clickhouse",
        clickhouse_bin_path,
        Path(current_directory) / "clickhouse",
    ]:
        if path.is_file():
            if platform.system() == "Darwin" and path == temp_dir / "clickhouse":
                # The macOS self-extracting binary replaces itself in place, unlocked, on its first run.
                private_path = Path(tempfile.mkdtemp(prefix="clickhouse-", dir=temp_dir)) / path.name
                path.rename(private_path)
                path = private_path
            clickhouse_bin_path = path
            print(f"NOTE: clickhouse binary is found [{clickhouse_bin_path}] - skip the build")

            stages = [JobStages.CONFIG, JobStages.TEST]
            resolved_clickhouse_bin_path = clickhouse_bin_path.resolve()
            for tool in (
                "clickhouse-server",
                "clickhouse-client",
                "clickhouse-local",
                "clickhouse-benchmark",
                "clickhouse-compressor",
                "clickhouse-disks",
                "clickhouse-extract-from-config",
                "clickhouse-format",
                "clickhouse-obfuscator",
                "clickhouse-su",
                "ch",
            ):
                Utils.link(resolved_clickhouse_bin_path, resolved_clickhouse_bin_path.parent / tool)
            Shell.check(f"chmod +x {resolved_clickhouse_bin_path}", strict=True)

            break
    else:
        print(
            f"NOTE: clickhouse binary is not found [{clickhouse_bin_path}] - will be built"
        )

    # Global sccache settings for local and CI runs
    os.environ["SCCACHE_DIR"] = f"{temp_dir}/sccache"
    os.environ["SCCACHE_CACHE_SIZE"] = "40G"
    os.environ["SCCACHE_IDLE_TIMEOUT"] = "7200"
    os.environ["SCCACHE_BUCKET"] = Settings.S3_ARTIFACT_BUCKET
    os.environ["SCCACHE_S3_KEY_PREFIX"] = "ccache/sccache"
    os.environ["SCCACHE_ERROR_LOG"] = f"{build_dir}/sccache.log"
    os.environ["SCCACHE_LOG"] = "info"
    os.environ["SCCACHE_BASEDIRS"] = repo_path_normalized
    info = Info()
    # PR builds must not pollute the shared sccache bucket; only master/release
    # builds (pr_number == 0) are allowed to write entries.
    if info.pr_number > 0:
        os.environ["SCCACHE_S3_RW_MODE"] = "READ_ONLY"
        # Read-only builds in the main repo use the bucket anonymously; writers and other repos keep credentials.
        if info.repo_name == "ClickHouse/ClickHouse":
            os.environ["SCCACHE_S3_NO_CREDENTIALS"] = "true"
    if info.is_local_run:
        print("NOTE: It's a local run")
        if os.environ.get("SCCACHE_ENDPOINT"):
            print(f"NOTE: Using custom sccache endpoint: {os.environ['SCCACHE_ENDPOINT']}")
        if os.environ.get("AWS_ACCESS_KEY_ID"):
            print("NOTE: Using custom AWS credentials for sccache")
            # Explicit credentials and anonymous access are mutually exclusive.
            os.environ.pop("SCCACHE_S3_NO_CREDENTIALS", None)
        else:
            os.environ["SCCACHE_S3_NO_CREDENTIALS"] = "true"

    Utils.add_to_PATH(
        f"{os.path.dirname(clickhouse_bin_path)}:{current_directory}/tests"
    )

    res = True
    results = []
    attach_files = []
    job_info = ""

    if res and JobStages.CHECKOUT_SUBMODULES in stages:
        results.append(
            Result.from_commands_run(
                name="Checkout Submodules",
                command=clone_submodules,
            )
        )
        res = results[-1].is_ok()

    os.makedirs(build_dir, exist_ok=True)

    if res and JobStages.CMAKE in stages:
        # The sccache server sometimes fails to start because of issues with S3.
        # Start it explicitly with retries before cmake, since cmake can invoke
        # the compiler during configuration. Non-fatal: build can proceed without it.
        if not Shell.check("sccache --start-server", retries=3):
            print("WARNING: sccache server failed to start, build will proceed without it")
        results.append(
            Result.from_commands_run(
                name="Cmake configuration",
                command=f"cmake {repo_path_normalized} -DCMAKE_CXX_COMPILER={ToolSet.COMPILER_CPP} \
                -DCMAKE_C_COMPILER={ToolSet.COMPILER_C} \
                -DCOMPILER_CACHE={ToolSet.COMPILER_CACHE} \
                -DENABLE_LIBRARIES=0 \
                -DENABLE_TESTS=0 -DENABLE_UTILS=0 -DENABLE_THINLTO=0 -DENABLE_NURAFT=1 -DENABLE_SIMDJSON=1 \
                -DENABLE_RAPIDJSON=1 \
                -DENABLE_LEXER_TEST=1 \
                -DBUILD_STRIPPED_BINARY=1 \
                -DENABLE_CLICKHOUSE_SELF_EXTRACTING=1 \
                -DENABLE_JEMALLOC=1 -DENABLE_LIBURING=1 -DENABLE_YAML_CPP=1 -DENABLE_RUST=1 \
                -DENABLE_PARQUET=1 -DENABLE_EMBEDDED_CA_CERTIFICATES=0 \
                -B {build_dir_normalized}",
                workdir=repo_path_normalized,
            )
        )
        res = results[-1].is_ok()

    if res and JobStages.BUILD in stages:
        Shell.check("sccache --show-stats", verbose=True)
        results.append(
            Result.from_commands_run(
                name="Build ClickHouse",
                command=f"command time -v cmake --build {build_dir_normalized} --"
                " clickhouse-bundle clickhouse-stripped lexer_test",
                info_extractor=Result.cpp_build_info_extractor,
            )
        )
        Shell.check("sccache --show-stats", verbose=True)
        res = results[-1].is_ok()

    if res and JobStages.BUILD in stages:
        se_check_path = Path(build_dir) / "clickhouse_se_check"
        se_stripped_check_path = Path(build_dir) / "clickhouse_se_stripped_check"
        commands = [
            "sccache --show-stats",
            "clickhouse-client --version",
            # Verify both self-extracting bundles: copy each so the first-run
            # in-place decompression does not corrupt the artifacts we will upload,
            # then run --version to trigger extraction and confirm output.
            f"cp {clickhouse_se_path} {se_check_path}",
            f"chmod +x {se_check_path}",
            f"{se_check_path} --version",
            f"cp {clickhouse_se_stripped_path} {se_stripped_check_path}",
            f"chmod +x {se_stripped_check_path}",
            f"{se_stripped_check_path} --version",
        ]
        results.append(
            Result.from_commands_run(
                name="Check binary",
                command=commands,
                workdir=build_dir_normalized,
            )
        )
        res = results[-1].is_ok()

    if res and JobStages.CONFIG in stages:
        commands = [
            f"mkdir -p {temp_dir}/etc/clickhouse-server",
            f"cp ./programs/server/config.xml ./programs/server/users.xml {temp_dir}/etc/clickhouse-server/",
            f"./tests/config/install.sh {temp_dir}/etc/clickhouse-server {temp_dir}/etc/clickhouse-client --fast-test",
            # f"cp -a {current_directory}/programs/server/config.d/log_to_console.xml {temp_dir}/etc/clickhouse-server/config.d/",
            f"rm -f {temp_dir}/etc/clickhouse-server/config.d/secure_ports.xml",
            update_path_ch_config,
        ]
        results.append(
            Result.from_commands_run(
                name="Install ClickHouse Config",
                command=commands,
            )
        )
        res = results[-1].is_ok()

    CH = ClickHouseProc(
        ch_config_dir=f"{temp_dir}/etc/clickhouse-server",
        ch_var_lib_dir=f"{temp_dir}/var/lib/clickhouse",
    )
    # `fast_test_command` below prefixes `cd {temp_dir}`, so clients spawned by
    # tests inherit that directory rather than the repository root this job runs
    # from, and dump their cores there.
    CH.client_core_path = str(temp_dir)
    CH.install_configs()

    attach_debug = False

    # Not under `res`: a server-start failure reaches the attach below without
    # running any test, so the clear has to happen even then.
    if JobStages.TEST in stages:
        for stacktrace_log in STACKTRACE_LOGS:
            (temp_dir / stacktrace_log).unlink(missing_ok=True)

    if res and JobStages.TEST in stages:
        stop_watch_ = Utils.Stopwatch()
        step_name = "Start ClickHouse Server"
        print(step_name)
        res = CH.start()
        res = res and CH.wait_ready()
        results.append(
            Result.create_from(name=step_name, status=res, stopwatch=stop_watch_)
        )
        if not results[-1].is_ok():
            attach_debug = True

    if res and JobStages.TEST in stages:
        stop_watch_ = Utils.Stopwatch()
        step_name = "Tests"
        print(step_name)

        # Point the custom local disk base dir at the relocated server. shell_config.sh defaults
        # CLICKHOUSE_DISKS_FILES to /var/lib/clickhouse/disks, which matches the (rewritten) config
        # but does not exist on the macOS runner. (CLICKHOUSE_USER_FILES is already set by
        # ClickHouseProc to the server's --user_files_path, so it must not be overridden here.)
        os.environ["CLICKHOUSE_DISKS_FILES"] = f"{temp_dir}/var/lib/clickhouse/disks"
        os.makedirs(os.environ["CLICKHOUSE_DISKS_FILES"], exist_ok=True)

        # The fast tests are not CPU-bound, so use more parallelism than the default cpu_count/2.
        nproc_fast = max(1, int(Utils.cpu_count() * 3 / 4))

        fast_test_command = f"cd {temp_dir} && clickhouse-test --hung-check --trace --capture-client-stacktrace --no-random-settings --no-random-merge-tree-settings --no-long --testname --shard --check-zookeeper-session --order random --report-logs-stats --fast-tests-only --no-stateful --timeout 60 --jobs {nproc_fast}"
        if args.skip:
            skip_args = " ".join(args.skip)
            fast_test_command += f" --skip {skip_args}"
        if args.test:
            test_pattern = "|".join(args.test)
            fast_test_command += f" -- '{test_pattern}'"

        test_exit_code = CH.run_test(fast_test_command)

        test_results = FTResultsProcessor(wd=Settings.OUTPUT_DIR).run(
            runner_exit_code=test_exit_code,
        )
        if test_exit_code in ABORTED_RUN_EXIT_CODES:
            # The crash that aborted the run is only in the server logs.
            crash_results = [
                r for r in CH.check_fatal_messages_in_logs() if r.is_failure()
            ]
            if crash_results:
                test_results.extend_sub_results(crash_results)
        fail_slow_new_tests(test_results, info.get_kv_data("new_stateless_test_files"))
        if test_exit_code != 0:
            attach_debug = True

        results.append(test_results)
        results[-1].set_timing(stopwatch=stop_watch_)
        if not results[-1].is_ok():
            attach_debug = True
        job_info = results[-1].info

    clickhouse_upload_path = (
        clickhouse_se_path if (attach_debug or not res) else clickhouse_se_stripped_path
    )
    if clickhouse_upload_path.is_file():
        # do not reupload clickhouse binary for non-building jobs (e.g. darwin tests)
        attach_files.append(clickhouse_upload_path)
    if attach_debug:
        attach_files.extend(CH.prepare_logs(info=info, all=True))
        # clickhouse-test runs with cwd=temp_dir, so the full server stacktrace
        # dumps it writes on a timeout / hung check land here. Attach them so
        # the report links the full dumps (stdout keeps only a trimmed preview).
        for stacktrace_log in STACKTRACE_LOGS:
            path = temp_dir / stacktrace_log
            if path.exists():
                attach_files.append(path)

    CH.terminate(force=True)

    Result.create_from(
        results=results, stopwatch=stop_watch, files=attach_files, info=job_info
    ).complete_job()


if __name__ == "__main__":
    main()
