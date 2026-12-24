import logging
import os
import sys
from pathlib import Path
from typing import List, Tuple

from ci.jobs.ci_utils import SANITIZERS
from ci.jobs.scripts.clickhouse_service import ClickHouseService
from ci.jobs.scripts.docker_image import DockerImage
from ci.jobs.scripts.find_tests import Targeting
from ci.jobs.scripts.log_parser import FuzzerLogParser
from ci.praktika.info import Info
from ci.praktika.result import Result
from ci.praktika.utils import Shell, Utils

# The runner agent lives on the host, outside this container, so it is only safe if the container cannot take the whole box.
RUNNER_MEMORY_RESERVE = 8 * 1024**3


# Rows the harness writes about a consequence of a server crash rather than
# about its cause. When the server logs name the crash, such a row only repeats
# it as a separate, less specific failure.
CRASH_CONSEQUENCE_RESULT_NAMES = frozenset(
    {
        "Cannot start clickhouse-server",
        "Server failed to start (see application_errors.txt and clickhouse-server.clean.log)",
        "Test script failed",
    }
)

# Results of the data-loss detectors in `check_logs_for_critical_errors` (stress_tests.lib).
DATA_LOSS_RESULT_PREFIXES = (
    "S3_ERROR No such key thrown",
    "Lost forever for SharedMergeTree",
)

# Written by `kill_server` (stress_tests.lib). Its kill leaves no `<Fatal>` record, but the killed server
# may have hung while reporting a failure that only the server logs name.
SERVER_KILLED_RESULT_NAME = "Server killed by the harness"


def container_memory_limit() -> int:
    visible = Utils.physical_memory()
    limit = visible - RUNNER_MEMORY_RESERVE
    if limit <= 0:
        raise RuntimeError(
            f"Not enough RAM to run this job: {RUNNER_MEMORY_RESERVE} bytes are reserved for the "
            f"runner agent outside the container and this host has {visible}. Docker refuses a "
            f"negative --memory and reads 0 as no limit at all, so there is no safe cap to pass."
        )
    return limit


def sanitize_test_result_line(line: str) -> str:
    # Drop bare CR in addition to escaping NUL. The writer escapes
    # `\0\t\n` into backslash forms (`escape_tsv_info`) but not `\r`,
    # and the apt-get / dpkg progress frames captured into the
    # `Hung check failed` info field by `_ensure_lldb_installed` use
    # bare CR to overwrite the previous "(Reading database ... N%)"
    # frame. Left in place, those CRs are translated to LF by
    # universal-newlines mode and fragment the row.
    return line.replace("\0", "\\0").replace("\r", "")


_TSV_INFO_ESCAPES = {
    "0": "\0",
    "b": "\b",
    "f": "\f",
    "n": "\n",
    "r": "\r",
    "t": "\t",
    "\\": "\\",
    "'": "'",
}


def unescape_tsv_info(text: str) -> str:
    """Decode the `info` cell: the exact inverse of ClickHouse's `Escaped` rule.

    Both producers encode with that rule — `escape_tsv_info` in Python and
    `escaped()` in `tests/docker_scripts/stress_tests.lib`, which also
    escapes the single quote. The pass must be single: a chain of
    `str.replace` calls re-scans its own output, so `\\\\n` would decode
    twice and collapse to a real LF.
    """
    out = []
    i = 0
    n = len(text)
    while i < n:
        char = text[i]
        if char == "\\" and i + 1 < n:
            following = text[i + 1]
            if following in _TSV_INFO_ESCAPES:
                out.append(_TSV_INFO_ESCAPES[following])
            else:
                # Outside the emitted alphabet: keep both characters.
                out.append(char)
                out.append(following)
            i += 2
            continue
        out.append(char)
        i += 1
    return "".join(out)


def read_test_results(results_path: Path, with_raw_logs: bool = True):
    """Parse the stress-job `test_results.tsv` file.

    Returns `(results, malformed)`:
      - `results`: valid `Result` rows.
      - `malformed`: list of `(line_number, raw_first_cell)` tuples for
        rows that had fewer than 2 tab-separated cells.

    Malformed rows are skipped rather than fatal. They commonly appear
    when something writes stray output into the file (e.g. an
    `apt-get install` log line leaking into the result directory), and
    raising on the first one would discard every valid row above and
    below it — including the real failure that triggered the job.
    Callers should surface the count back to investigators via a
    separate `Result` entry so the corruption is still noticed.
    """
    results = []
    malformed = []
    # Split on LF only (not on CR or CRLF) so bare CR bytes that the
    # writer failed to escape stay inside their row instead of
    # fragmenting it. `sanitize_test_result_line` then strips those
    # CRs before the row is split. Python's default text-mode `open` would
    # turn every bare CR into LF (universal-newlines), and `newline=""`
    # still splits lines on CR — both behaviours produce the "row
    # exploded into many fragments" failure observed on PR #105243
    # Stress test (arm_debug).
    with open(results_path, "rb") as descriptor:
        raw = descriptor.read().decode("utf-8", errors="replace")
    lines = raw.split("\n")
    for line_number, row in enumerate(
        (sanitize_test_result_line(line) for line in lines), start=1
    ):
        # Blank lines (typically a trailing newline at end of file, or
        # a separator artifact between writes) carry no information —
        # skip them silently.
        if not row:
            continue
        # The `Escaped` rule has no quoting and never leaves a raw TAB in a cell.
        line = row.split("\t")
        if len(line) < 2:
            malformed.append((line_number, line[0]))
            continue
        name = line[0]
        status = line[1]
        time = None
        if len(line) >= 3 and line[2] and line[2] != "\\N":
            # The value can be empty, but when it's not,
            # it's the time spent on the test
            try:
                time = float(line[2])
            except ValueError:
                pass

        result = Result(name, status, duration=time)
        if not (result.is_ok() or result.is_failure() or result.is_error()):
            # Unknown status — treat as a malformed row rather than
            # aborting the whole file. Aborting would re-introduce the
            # `Unknown job error` failure mode this parser is here to
            # eliminate: a single unexpected-status row would discard
            # every valid neighbour, including the real failure that
            # triggered the job. (The pre-existing assert referenced
            # `is_failure`/`is_error` as attributes — unbound method
            # objects, always truthy — so it never fired and let any
            # status through silently. Fix to call the methods.)
            malformed.append((line_number, line[0]))
            continue
        if len(line) == 4 and line[3]:
            # The value can be empty, but when it's not,
            # the 4th value is a pythonic list, e.g. ['file1', 'file2']
            if with_raw_logs:
                # Python does not support TSV, so we unescape manually.
                result.set_info(unescape_tsv_info(line[3]))
            else:
                result.set_info(line[3])
        results.append(result)
    return results, malformed


def _format_malformed_summary(
    results_path: Path,
    malformed: List[Tuple[int, str]],
) -> str:
    sample = malformed[0]
    preview = sample[1][:200]
    return (
        f"{len(malformed)} malformed row(s) in {results_path} skipped; "
        f"first at line {sample[0]}: {preview!r}"
    )


def get_additional_envs(info, check_name: str) -> List[str]:
    from ci.jobs.ci_utils import is_extended_run

    result = []
    # some cloud-specific features require feature flags enabled
    # so we need this ENV to be able to disable the randomization
    # of feature flags
    result.append("RANDOMIZE_KEEPER_FEATURE_FLAGS=1")
    if "azure" in check_name:
        result.append("USE_AZURE_STORAGE_FOR_MERGE_TREE=1")

    if "s3" in check_name:
        result.append("USE_S3_STORAGE_FOR_MERGE_TREE=1")

    result.append(
        f"STRESS_GLOBAL_TIME_LIMIT={'3600' if is_extended_run() else '1200'}"
    )

    # Sanitizer builds have no jemalloc. The server dumps heap profiles here on peak growth
    # and on hitting its memory limit (jemalloc_flush_profile.yaml from tests/config), and
    # stress_tests.lib archives them. junk:true fills memory on allocation and free, so a
    # use-after-free or uninitialized read fails close to the bug.
    if not any(san in check_name for san in SANITIZERS):
        result.append(
            "MALLOC_CONF=junk:true,prof_prefix:/var/log/clickhouse-server/jemalloc_profiles/clickhouse.jemalloc"
        )

    return result


def get_run_command(
    build_path: Path,
    result_path: Path,
    repo_tests_path: Path,
    server_log_path: Path,
    cores_path: Path,
    additional_envs: List[str],
    image: DockerImage,
    upgrade_check: bool,
) -> str:
    envs = [f"-e {e}" for e in additional_envs]
    env_str = " ".join(envs)

    if upgrade_check:
        run_script = "/repo/tests/docker_scripts/upgrade_runner.sh"
    else:
        run_script = "/repo/tests/docker_scripts/stress_runner.sh"

    cmd = (
        "docker run --cap-add=SYS_PTRACE "
        # For dmesg and sysctl
        "--privileged "
        # azurite-rs (in-process Azure Blob Storage emulator) needs many fds under parallel load
        "--ulimit nofile=1048576:1048576 "
        f"--memory={container_memory_limit()} "
        # a static link, don't use S3_URL or S3_DOWNLOAD
        "-e S3_URL='https://s3.amazonaws.com/clickhouse-datasets' "
        "--tmpfs /tmp/clickhouse:mode=1777 "
        f"--volume={build_path}:/package_folder "
        f"--volume={result_path}:/test_output "
        f"--volume={repo_tests_path}/..:/repo "
        f"--volume={server_log_path}:/var/log/clickhouse-server "
        f"--volume={cores_path}:/cores "
        f"{env_str} {image} {run_script}"
    )

    return cmd


def process_results(
    result_directory: Path, server_log_path: Path
) -> Tuple[str, str, List[Result], List[Path]]:
    test_results = []
    additional_files = []
    # Just upload all files from result_folder.
    # If task provides processed results, then it's responsible for content
    # of result_folder.
    if result_directory.exists():
        additional_files = [p for p in result_directory.iterdir() if p.is_file()]

    if server_log_path.exists():
        additional_files = additional_files + [
            p for p in server_log_path.iterdir() if p.is_file()
        ]

    results_path = result_directory / "test_results.tsv"
    malformed: List[Tuple[int, str]] = []
    try:
        test_results, malformed = read_test_results(results_path, True)
        if len(test_results) == 0 and not malformed:
            raise ValueError("Empty results")
    except Exception as e:
        test_results = [
            Result(
                name="Unknown job error",
                status=Result.Status.ERROR,
                info=f"Cannot parse test_results.tsv ({e})",
            )
        ]
        return test_results, additional_files

    if not test_results:
        # The file existed and had content, but every row was malformed.
        # Surface the corruption directly instead of "Unknown job error".
        test_results = [
            Result(
                name="Corrupt test_results.tsv",
                status=Result.Status.ERROR,
                info=_format_malformed_summary(results_path, malformed),
            )
        ]
        return test_results, additional_files

    if malformed:
        # Some rows were unreadable but valid rows survived. Add a
        # FAIL entry so investigators see the corruption without
        # losing the real test results (in particular, the
        # `Hung check failed, possible deadlock found` row that
        # otherwise gets swallowed when the file is polluted by
        # stray output such as `apt-get install` logs).
        test_results.append(
            Result(
                name="Corrupt test_results.tsv",
                status=Result.Status.FAIL,
                info=_format_malformed_summary(results_path, malformed),
            )
        )

    return test_results, additional_files


def has_sanitizer_report(*log_dirs: Path) -> bool:
    """Whether a stderr log has a UBSan-style report (`runtime error:`). The CFI diagnostics build reports
    this way and keeps the server running, so the report leaves no other trace, and an OOM does not explain it.
    Other sanitizers stop the server on their first report. The logs stay in the server log directory when
    the runner exits before moving them to the results."""
    dirs = " ".join(str(d) for d in log_dirs)
    return Shell.check(f"rg -qaF ': runtime error: ' --max-depth 1 -g 'stderr*.log' {dirs}")


def find_log(name: str, *log_dirs: Path) -> Path:
    """The log `name` in the first directory that has it, else the path in the first directory."""
    return next((d / name for d in log_dirs if (d / name).exists()), log_dirs[0] / name)


def select_replica_failures(
    replica_log_pairs: List[Tuple[str, Path, Path]],
) -> List[Tuple[str, str, List[str]]]:
    """Pick the failures to report from every replica's (server, stderr) log pair.

    A failure on one replica must not hide a (possibly higher-signal) failure on
    another, so every pair is scanned - never breaking early. All specific
    classifications (sanitizer, logical error, oracle mismatch, ...) are
    collected and every distinct one is returned. A generic `<Fatal>` fallback
    and "Unknown error" are lower-confidence signals used only when no replica
    yielded a specific classification.

    Returns a list of `(name, description, files)` tuples: all distinct specific
    findings; otherwise a single generic-fatal finding; otherwise a single
    "Unknown error" finding; otherwise an empty list (nothing parsed at all).
    """
    specific_results: List[Tuple[str, str, List[str]]] = []
    seen_specific_names = set()
    generic_fatal_result = None
    fallback_result = None

    for replica_name, server_log_file, stderr_log in replica_log_pairs:
        log_parser = FuzzerLogParser(
            server_log=server_log_file,
            stderr_log=str(stderr_log) if stderr_log.exists() else "",
            fuzzer_log="",
        )
        try:
            name, description, files = log_parser.parse_failure()
            file_pair_info = f"Log files: {server_log_file.name}"
            if stderr_log.exists():
                file_pair_info += f", {stderr_log.name}"
            description = f"{file_pair_info}\n{description}"
            if name == FuzzerLogParser.UNKNOWN_ERROR:
                if fallback_result is None:
                    fallback_result = (name, description, files)
            elif log_parser.is_generic_fatal:
                if generic_fatal_result is None:
                    generic_fatal_result = (name, description, files)
            elif name not in seen_specific_names:
                # The same failure often surfaces on several replicas (shared
                # storage / replication); report each distinct classification once.
                seen_specific_names.add(name)
                specific_results.append((name, description, files))
        except Exception as e:
            print(
                f"ERROR: Failed to parse failure logs for {replica_name} "
                f"({server_log_file.name}): {e}\n"
                f"Server logs should still be collected."
            )

    if specific_results:
        return specific_results
    if generic_fatal_result:
        return [generic_fatal_result]
    if fallback_result:
        return [fallback_result]
    return []


def run_stress_test(upgrade_check: bool = False) -> None:
    info = Info()
    logging.basicConfig(level=logging.INFO)

    stopwatch = Utils.Stopwatch()
    temp_path = Path(Utils.cwd()) / "ci/tmp"
    repo_tests_path = Path(Utils.cwd()) / "tests"

    check_name = sys.argv[1] if len(sys.argv) > 1 else os.getenv("CHECK_NAME")
    assert (
        check_name
    ), "Check name must be provided as an input arg or in CHECK_NAME env"

    packages_path = temp_path

    docker_image = DockerImage.get_docker_image("clickhouse/stress-test").pull_image()

    server_log_path = temp_path / "server_log"
    server_log_path.mkdir(parents=True, exist_ok=True)

    result_path = temp_path / "result_path"
    result_path.mkdir(parents=True, exist_ok=True)

    cores_path = temp_path / "cores"
    cores_path.mkdir(parents=True, exist_ok=True)

    additional_envs = get_additional_envs(info, check_name)

    if not upgrade_check:
        # The stress runner selects the stateless tests of this checkout, and some of them read the
        # test data submodules. The upgrade check runs the tests of the previous release instead.
        Shell.check(
            "git -c safe.directory='*' submodule update --init --depth 1 --single-branch -- "
            + " ".join(Targeting.TEST_DATA_SUBMODULES),
            strict=True,
            retries=3,
            verbose=True,
        )

    run_command = get_run_command(
        packages_path,
        result_path,
        repo_tests_path,
        server_log_path,
        cores_path,
        additional_envs,
        docker_image,
        upgrade_check,
    )
    logging.info("Going to run stress test: %s", run_command)

    exit_code = Shell.run(run_command)

    Utils.fix_ownership_after_docker(temp_path, docker_image)

    core_files = ClickHouseService.collect_cores(cores_path)

    is_oom = False

    if Path(result_path / "dmesg.log").is_file():
        # The kernel logs oom_reaper for any victim, e.g. a runner agent killed in its
        # own memory cgroup, so only ClickHouse counts; the other two are host-wide OOMs.
        is_oom = Shell.check(
            "grep -q -e 'Out of memory: Killed process' -e 'oom_reaper: reaped process [0-9]* (clickhouse' -e 'oom-kill:constraint=CONSTRAINT_NONE' "
            f"{result_path}/dmesg.log"
        )

    # Check for OOM (signal 9) in server logs
    if server_log_path.exists():
        server_log_oom = Shell.check(
            f"rg -Fqa ' <Fatal> Application: Child process was terminated by signal 9' "
            f"{server_log_path}/clickhouse-server*.log"
        )
        is_oom = is_oom or server_log_oom

    # Generate fatal.log from all server logs
    fatal_log = result_path / "fatal.log"
    crash_evidence = False
    if server_log_path.exists():
        Shell.check(
            f"rg --text '\\s<Fatal>\\s' {server_log_path}/clickhouse-server*.log > {fatal_log}"
        )
        # rg also exits non-zero when it did match but could not read some file of
        # the glob, so key on the collected content rather than on its exit code.
        crash_evidence = fatal_log.is_file() and fatal_log.stat().st_size > 0

    test_results, additional_logs = process_results(result_path, server_log_path)

    server_died = False
    server_killed = False
    crash_named = False
    failed_results = []
    for test_result in test_results:
        if test_result.name == "Server died":
            server_died = True
            continue
        if test_result.name == SERVER_KILLED_RESULT_NAME:
            server_killed = True
        if not test_result.is_ok():
            failed_results.append(test_result)

    sanitizer_report = has_sanitizer_report(result_path, server_log_path)
    crashed = server_died or crash_evidence or sanitizer_report
    if crashed or server_killed:
        # Build log pairs for each replica: (replica_name, server_err_log, stderr_log)
        # Main replica: all *.err.* logs without sc1/sc2 in name, paired with stderr.log
        # sc1/sc2: their dedicated server log + matching stderr log
        replica_log_pairs = []

        main_stderr = find_log("stderr.log", result_path, server_log_path)
        if server_log_path.exists():
            main_server_logs = sorted(
                p
                for p in server_log_path.iterdir()
                if p.is_file()
                and ".err." in p.name
                and "sc1" not in p.name
                and "sc2" not in p.name
            )
            for log_file in main_server_logs:
                replica_log_pairs.append(("main", log_file, main_stderr))

        for sc in ("sc1", "sc2"):
            sc_server_log = server_log_path / f"clickhouse-server-{sc}.err.log"
            sc_stderr = find_log(f"stderr-{sc}.log", result_path, server_log_path)
            if sc_server_log.exists():
                replica_log_pairs.append((sc, sc_server_log, sc_stderr))

        if not replica_log_pairs:
            if crashed:
                failed_results.append(
                    Result.create_from(
                        name="Unknown error",
                        info="no server logs found",
                        status=Result.Status.FAIL,
                    )
                )
        else:
            results = select_replica_failures(replica_log_pairs)
            if not crashed:
                # A killed server did not die of a memory limit, and the row about why it was
                # killed reports it, unless the logs name a defect.
                results = [
                    f
                    for f in results
                    if f[0]
                    not in (
                        FuzzerLogParser.UNKNOWN_ERROR,
                        FuzzerLogParser.MEMORY_LIMIT_EXCEEDED,
                    )
                ]
            if results:
                # The crash named in the server logs is the cause, so drop the rows
                # about its consequences to report it once.
                crash_named = any(
                    name != FuzzerLogParser.UNKNOWN_ERROR for name, _, _ in results
                )
                if crash_named:
                    failed_results = [
                        r
                        for r in failed_results
                        if r.name not in CRASH_CONSEQUENCE_RESULT_NAMES
                    ]
                for name, description, files in results:
                    failed_results.append(
                        Result.create_from(
                            name=name,
                            info=description,
                            status=Result.Status.FAIL,
                            files=files,
                        )
                    )
            elif crashed:
                failed_results.append(
                    Result.create_from(
                        name="Parse failure error",
                        info="All log parsing attempts failed",
                        status=Result.Status.FAIL,
                    )
                )

    if server_died and not failed_results:
        failed_results.append(
            Result.create_from(
                name="Server died",
                info="Server died and no specific error was extracted",
                status=Result.Status.FAIL,
            )
        )

    # The crash named in the server logs explains the non-zero exit code of the
    # script, so a generic row about it would only duplicate that failure. Any
    # other failed row does not: the script may also have failed on its own later.
    if exit_code != 0 and not crash_named:
        failed_results.append(
            Result.create_from(
                name="Check failed",
                info=f"Check failed with exit code {exit_code}",
                status=Result.Status.FAIL,
            )
        )

    all_results = failed_results + [r for r in test_results if r.is_ok()]
    r = Result.create_from(
        results=all_results,
        status=Result.Status.OK if not failed_results else "",
        stopwatch=stopwatch,
    )
    # A kernel OOM does not explain lost data, so the data-loss detectors stay red even
    # when the run also hit an OOM.
    data_loss_report = any(
        result.name.startswith(DATA_LOSS_RESULT_PREFIXES) for result in failed_results
    )
    if not r.is_ok() and is_oom and not sanitizer_report and not data_loss_report:
        r.set_status(Result.Status.OK)
        r.set_info("OOM error (allowed in stress tests)")

    if r.is_ok() and exit_code != 0 and not is_oom:
        r.set_failed().set_info(
            f"Unknown error: Test script failed with exit code {exit_code}"
        )

    r.set_files(additional_logs).set_files(core_files).complete_job()


if __name__ == "__main__":
    run_stress_test()
