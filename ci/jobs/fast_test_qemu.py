"""The tests of the Fast test against servers of the s390x build that run under QEMU user-mode emulation.

s390x is the only big-endian build, and nothing else in CI executes it beyond one server start (`qemu_smoke.py`), so a
change that writes a number in the native byte order and reads it back as little-endian is found by the users of that
platform, months later (https://github.com/ClickHouse/ClickHouse/issues/128050). The stateless tests find such bugs when
their server is big-endian.

What runs where:
  - The server is the cross-compiled s390x binary under `qemu-s390x-static`.
  - `clickhouse-client`, `clickhouse-local` and the other tools are the native build of the same commit: a process under
    QEMU needs about 6.5 CPU-seconds to start, and a test starts many. It also is how these servers are used: with
    little-endian clients.

An emulated server needs about 40 times the CPU time of a native one and does not get faster with more test streams, so
the job runs many servers, each with its share of the tests (`--run-by-hash-num`). Every server and its test runner live
in namespaces of their own (network, mount, PID) with the standard ports and paths, as if on separate machines: tests
with fixed ports, paths and process names do not see the other servers.

The emulator runs the server binary as the kernel of an s390x machine would: `binary-builder` has the dynamic loader
and the C library of s390x at their standard paths. The other ways to give them to QEMU both change what the server
sees: with a prefix (`-L`), a directory that exists in the prefix is listed instead of the real one (`/`, `/etc`),
and with the loader run explicitly, `/proc/self/exe` is the loader, so that stack traces have no symbols.

Tests that are known to fail on s390x are listed in `tests/s390x_blacklist.txt`: `clickhouse-test` tolerates their
failures. A test that does not finish in time under emulation is reported as skipped, not as failed, unless too many do.
When a server dies, a new one is started for the tests that have no result yet and for the tests that failed as the
server died. The job fails, and the report has the exit code of the server.

Usage (as root in a privileged container of `clickhouse/binary-builder`, from the repository root):
    python3 ./ci/jobs/fast_test_qemu.py --batch 1/2
with the self-extracting s390x `clickhouse` and the native `clickhouse-common-static_*.deb` in `ci/tmp`.
"""

import argparse
import fcntl
import os
import resource
import shutil
import signal
import socket
import struct
import subprocess
import sys
import time
from pathlib import Path

repo_path = Path(__file__).resolve().parent.parent.parent
sys.path.append(str(repo_path / "ci"))
sys.path.append(str(repo_path))

# pylint: disable=wrong-import-position
from ci.jobs.scripts.functional_tests_results import (
    ALL_TESTS_FINISHED_SIGN,
    TEST_RESULT_PATTERN,
    FTResultsProcessor,
)
from ci.praktika.result import Result
from ci.praktika.utils import Shell, Utils

QEMU = "qemu-s390x-static"

# Servers per job. The tests are split by the hash of their name into `INSTANCES * <number of batches>` shares, so the
# number must be the same in every batch.
INSTANCES = 10
JOBS_PER_INSTANCE = 4
# The Fast test gives a test 60 seconds; under emulation the same test needs up to 40 times its native run time.
TEST_TIMEOUT_S = 300
SERVER_READY_TIMEOUT_S = 600
SERVER_STOP_TIMEOUT_S = 120
RUN_TIMEOUT_S = 3 * 3600
# Tests that did not finish in time are not failures, but when this share of a server's tests is exceeded,
# the server is stuck or far too slow, and its results mean nothing.
MAX_TIMED_OUT_SHARE = 0.05
TIMEOUT_SIGN = "Timeout!"
# How many times the server of an instance is started: once, and again after each death.
MAX_SERVER_STARTS = 6
# What a test prints when the server dies under it; "server died" is `FailureReason.SERVER_DIED` of `clickhouse-test`.
CONNECTION_LOST_SIGNS = ("server died", "Connection refused", "Connection reset by peer", "Broken pipe")

BLACKLIST = repo_path / "tests" / "s390x_blacklist.txt"

temp_dir = repo_path / "ci" / "tmp"
work_dir = temp_dir / "qemu"
bin_dir = work_dir / "bin"
target_binary = work_dir / "target" / "clickhouse"

# Standard paths, each bound to a directory of the instance inside its mount namespace.
INSTANCE_MOUNTS = (
    "/etc/clickhouse-server",
    "/etc/clickhouse-client",
    "/var/lib/clickhouse",
    "/var/log/clickhouse-server",
    "/tmp",
)

NATIVE_TOOLS = (
    "clickhouse",
    "clickhouse-client",
    "clickhouse-local",
    "clickhouse-benchmark",
    "clickhouse-compressor",
    "clickhouse-disks",
    "clickhouse-extract-from-config",
    "clickhouse-format",
    "clickhouse-keeper-client",
    "clickhouse-obfuscator",
    "clickhouse-su",
    "ch",
)

SERVER_CONFIG = """<clickhouse>
    <!-- The isolation requires a single-threaded process at start-up, and the emulator has a thread of its own. -->
    <filesystem_isolation>disabled</filesystem_isolation>
    <!-- QEMU user-mode emulation has 32 POSIX timers per process (GUEST_TIMER_MAX in linux-user/syscall.c),
         and the profilers create one per thread. -->
    <global_profiler_real_time_period_ns>0</global_profiler_real_time_period_ns>
    <global_profiler_cpu_time_period_ns>0</global_profiler_cpu_time_period_ns>
    <!-- The flush of `trace_log` looks up every frame in the debug info. Under emulation it falls behind,
         and `SYSTEM FLUSH LOGS` times out. -->
    <trace_log>
        <symbolize>false</symbolize>
    </trace_log>
    <!-- The default is the host name, whose address is not in the network namespace of the instance. -->
    <interserver_http_host>localhost</interserver_http_host>
</clickhouse>
"""

USERS_CONFIG = """<clickhouse>
    <profiles>
        <default>
            <query_profiler_real_time_period_ns>0</query_profiler_real_time_period_ns>
            <query_profiler_cpu_time_period_ns>0</query_profiler_cpu_time_period_ns>
            <!-- A server under QEMU that runs code of the JIT compilers dies of a segmentation fault now and then
                 (about one test of fifty that turn them on). So they are off, and a test cannot turn them on:
                 it fails on the setting, and is in the list of the tests that fail here. -->
            <compile_expressions>0</compile_expressions>
            <compile_aggregate_expressions>0</compile_aggregate_expressions>
            <compile_sort_description>0</compile_sort_description>
            <compile_regular_expressions>0</compile_regular_expressions>
            <constraints>
                <compile_expressions><readonly/></compile_expressions>
                <compile_aggregate_expressions><readonly/></compile_aggregate_expressions>
                <compile_sort_description><readonly/></compile_sort_description>
                <compile_regular_expressions><readonly/></compile_regular_expressions>
            </constraints>
        </default>
    </profiles>
</clickhouse>
"""


def instance_dir(index):
    return work_dir / f"instance_{index}"


def extract_self_extracting(source, destination):
    """Unpack the binary of a self-extracting `clickhouse` (see utils/self-extracting-executable/types.h).

    It unpacks itself when it runs, by replacing its own file and executing it again, which is not possible for
    a binary of another architecture: the kernel would refuse it, or run it with the emulator of the host.
    """
    file_data_size = 48
    with open(source, "rb") as f:
        size = f.seek(0, os.SEEK_END)
        f.seek(size - 16)
        number_of_files, start_of_files_data = struct.unpack("<QQ", f.read(16))
        if not (0 < number_of_files < 1000 and start_of_files_data < size):
            print(f"[{source}] is not self-extracting, it is used as is")
            shutil.copy(source, destination)
            return
        position = start_of_files_data
        for _ in range(number_of_files):
            f.seek(position)
            start, end, name_length, _, _, is_executable = struct.unpack(
                "<QQQQQ?", f.read(file_data_size)[:41]
            )
            if is_executable:
                f.seek(start)
                with open(destination, "wb") as out:
                    subprocess.run(
                        ["zstd", "--decompress", "--stdout"],
                        input=f.read(end - start),
                        stdout=out,
                        check=True,
                    )
                return
            position += file_data_size + name_length
    raise RuntimeError(f"No executable inside the self-extracting [{source}]")


def prepare_binaries():
    shutil.rmtree(work_dir, ignore_errors=True)
    bin_dir.mkdir(parents=True)
    target_binary.parent.mkdir(parents=True)

    extract_self_extracting(temp_dir / "clickhouse", target_binary)
    target_binary.chmod(0o755)

    packages = sorted(temp_dir.glob("clickhouse-common-static_*.deb"))
    assert len(packages) == 1, f"Expected one clickhouse-common-static package, found {packages}"
    native_root = work_dir / "native"
    Shell.check(f"dpkg-deb --extract {packages[0]} {native_root}", strict=True, verbose=True)
    native_binary = native_root / "usr" / "bin" / "clickhouse"
    for tool in NATIVE_TOOLS:
        (bin_dir / tool).symlink_to(native_binary)

    # The watchdog executes /proc/self/exe again, which the kernel cannot run.
    (bin_dir / "clickhouse-server").write_text(
        f'#!/bin/bash\nexec env CLICKHOUSE_WATCHDOG_ENABLE=0 {QEMU} {target_binary} server "$@"\n'
    )
    (bin_dir / "clickhouse-server").chmod(0o755)


def check_binaries():
    env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"}
    query = "SELECT version(), value FROM system.build_options WHERE name = 'SYSTEM_PROCESSOR'"
    native = subprocess.run(
        ["clickhouse-local", "--query", query], env=env, capture_output=True, text=True, check=True
    ).stdout.split()
    target = subprocess.run(
        [QEMU, str(target_binary), "local", "--query", query], env=env, capture_output=True, text=True, check=True
    ).stdout.split()
    print(f"Native tools: {native}, emulated server: {target}")
    assert target[1] == "s390x", f"The server binary is for [{target[1]}]"
    # The same release. In CI both are builds of one commit; a local build has no build number.
    assert native[0].split(".")[:3] == target[0].split(".")[:3], (
        f"The versions of the tools and of the server differ: {native[0]}, {target[0]}"
    )
    return True


def set_loopback_up():
    """A new network namespace has only the loopback interface, and it is down."""
    siocgifflags, siocsifflags, iff_up = 0x8913, 0x8914, 0x1
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        request = struct.pack("16sH", b"lo", 0)
        flags = struct.unpack("16sH", fcntl.ioctl(s, siocgifflags, request))[1]
        fcntl.ioctl(s, siocsifflags, struct.pack("16sH", b"lo", flags | iff_up))


def install_config():
    config_dir = Path("/etc/clickhouse-server")
    for name in ("config.xml", "users.xml"):
        shutil.copy(repo_path / "programs" / "server" / name, config_dir / name)
    subprocess.run(
        [
            str(repo_path / "tests" / "config" / "install.sh"),
            str(config_dir),
            "/etc/clickhouse-client",
            "--fast-test",
        ],
        check=True,
    )
    for name in (
        "config.d/secure_ports.xml",
        # In a privileged container `install.sh` makes the isolation mandatory.
        "config.d/filesystem_isolation.xml",
        "config.d/filesystem_isolation_queries_path.xml",
        # A limit of 60 seconds for a query, for native servers.
        "users.d/limits_fast.yaml",
    ):
        (config_dir / name).unlink(missing_ok=True)
    (config_dir / "config.d" / "zz_qemu.xml").write_text(SERVER_CONFIG)
    (config_dir / "users.d" / "zz_qemu.xml").write_text(USERS_CONFIG)


def start_server():
    log_dir = Path("/var/log/clickhouse-server")
    with open(log_dir / "stdout.log", "ab") as server_output:
        return subprocess.Popen(  # pylint: disable=consider-using-with
            [
                "clickhouse-server",
                "--config-file",
                "/etc/clickhouse-server/config.xml",
                "--",
                "--top_level_domains_path",
                "/etc/clickhouse-server/top_level_domains",
                "--logger.stderr",
                str(log_dir / "stderr.log"),
            ],
            cwd="/var/lib/clickhouse",
            stdout=server_output,
            stderr=subprocess.STDOUT,
        )


def wait_server_ready(server):
    deadline = time.monotonic() + SERVER_READY_TIMEOUT_S
    while time.monotonic() < deadline:
        if server.poll() is not None:
            print(f"The server exited with code {server.returncode} before it answered")
            return False
        answer = subprocess.run(
            ["clickhouse-client", "--connect_timeout", "5", "--query", "SELECT 1"],
            capture_output=True,
            text=True,
            check=False,
        )
        if answer.stdout.strip() == "1":
            return True
        time.sleep(2)
    print(f"The server did not answer within {SERVER_READY_TIMEOUT_S} seconds")
    return False


def stop_server(server):
    if server.poll() is None:
        server.send_signal(signal.SIGTERM)
        try:
            server.wait(timeout=SERVER_STOP_TIMEOUT_S)
        except subprocess.TimeoutExpired:
            print(f"The server did not stop within {SERVER_STOP_TIMEOUT_S} seconds, it is killed")
            server.kill()
            server.wait()
    print(f"The server exited with code {server.returncode}", flush=True)


def read_test_output(path):
    """The output of one `clickhouse-test` run as (lines before the first result, [(test, status, lines of its result)])."""
    head, results = [], []
    with open(path, encoding="utf-8", errors="replace") as f:
        for line in f:
            match = TEST_RESULT_PATTERN.match(line.strip())
            if match:
                results.append((match.group(1), match.group(2), [line]))
            elif results:
                results[-1][2].append(line)
            else:
                head.append(line)
    return head, results


def tests_failed_at_server_death(results):
    """The tests of an aborted run that may have failed only because the server died under them: the last failures,
    and the failures with a lost connection. The tests that were running and did not finish have no result at all."""
    last = {name for name, status, _ in results[-2 * JOBS_PER_INSTANCE :] if "FAIL" in status}
    lost_connection = {
        name
        for name, status, lines in results
        if "FAIL" in status and any(sign in line for line in lines for sign in CONNECTION_LOST_SIGNS)
    }
    return last | lost_connection


def merge_test_outputs(outputs, merged_path):
    """One output for `FTResultsProcessor` from the outputs of the runs of an instance: the last result of every test.
    A later run skips the tests that have a result already, and such a skip is not a result."""
    last_result = {}  # test -> (run, lines), in the order of the first result
    heads = []
    for run, path in enumerate(outputs):
        head, results = read_test_output(path)
        heads.append(head)
        for name, status, lines in results:
            if name in last_result and "SKIPPED" in status:
                continue
            last_result[name] = (run, lines)
    with open(merged_path, "w", encoding="utf-8") as merged:
        for run, head in enumerate(heads):
            merged.writelines(head)
            for result_run, lines in last_result.values():
                if result_run == run:
                    merged.writelines(lines)


def run_instance(index, shard, total_shards, tests):
    """Runs inside the namespaces of one instance. Returns the exit code of the last `clickhouse-test` run, or 1."""
    instance = instance_dir(index)
    set_loopback_up()
    for path in INSTANCE_MOUNTS:
        subprocess.run(["mount", "--bind", str(instance / path.lstrip("/")), path], check=True)
    # The address of the host name is not in the network namespace of the instance: here the host is the loopback.
    hosts = instance / "hosts"
    hosts.write_text(
        f"127.0.0.1 localhost {socket.gethostname()}\n::1 localhost ip6-localhost ip6-loopback\n", encoding="utf-8"
    )
    subprocess.run(["mount", "--bind", str(hosts), "/etc/hosts"], check=True)
    os.environ["PATH"] = f"{bin_dir}:{repo_path}/tests:{os.environ['PATH']}"
    # The native limit of a `curl` request in the tests is 120 seconds. Here only the limit of the test counts.
    os.environ["CLICKHOUSE_CURL_TIMEOUT"] = str(TEST_TIMEOUT_S)
    # QEMU dumps the whole address space of a server that died from a signal: about 80 GB.
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    install_config()

    command = (
        "clickhouse-test --hung-check --no-random-settings --no-random-merge-tree-settings --no-long --testname"
        " --shard --check-zookeeper-session --order random --report-logs-stats --fast-tests-only --no-stateful"
        f" --timeout {TEST_TIMEOUT_S} --jobs {JOBS_PER_INSTANCE}"
    )
    if tests:
        command += " -- '" + "|".join(tests) + "'"
    else:
        command += f" --run-by-hash-num {shard} --run-by-hash-total {total_shards}"

    skip_list = instance / "skip_list.txt"
    outputs = []
    finished = set()
    deaths = {}  # test -> at how many deaths of the server it was running
    exit_code = 1
    for start in range(1, MAX_SERVER_STARTS + 1):
        server = start_server()
        try:
            if not wait_server_ready(server):
                break
            print(f"The server is ready, start {start}", flush=True)
            outputs.append(instance / f"test_result_{start}.txt")
            with open(outputs[-1], "wb") as output:
                exit_code = subprocess.run(
                    command + (f" --skip-list-file {skip_list}" if start > 1 else ""),
                    shell=True,
                    cwd=instance,
                    stdout=output,
                    stderr=subprocess.STDOUT,
                    check=False,
                ).returncode
            died = server.poll() is not None
        finally:
            stop_server(server)

        _, results = read_test_output(outputs[-1])
        if not died or ALL_TESTS_FINISHED_SIGN in outputs[-1].read_text(encoding="utf-8", errors="replace"):
            break
        suspects = tests_failed_at_server_death(results)
        for name in suspects:
            deaths[name] = deaths.get(name, 0) + 1
        finished |= {name for name, _, _ in results}
        # The tests that have no result yet run on the next server, and so do the tests that failed as the server died,
        # unless it was the second time for them.
        skip_list.write_text("".join(f"{name}\n" for name in sorted(finished - {t for t in suspects if deaths[t] < 2})))
        with open(instance / "server_deaths.txt", "a", encoding="utf-8") as f:
            f.write(f"Start {start}: the server exited with code {server.returncode} after {len(results)} tests. "
                    f"Failed at that time: {' '.join(sorted(suspects)) or 'none'}\n")

    if not outputs:
        return 1
    merge_test_outputs(outputs, instance / "test_result.txt")
    return exit_code


def start_instances(batch, batches, tests):
    # Selected tests (a local run) go to one server, all of them.
    instances = 1 if tests else INSTANCES
    total_shards = instances * batches
    processes = []
    for index in range(instances):
        instance = instance_dir(index)
        for path in INSTANCE_MOUNTS:
            (instance / path.lstrip("/")).mkdir(parents=True)
            Path(path).mkdir(parents=True, exist_ok=True)
        (instance / "tmp").chmod(0o1777)
        shard = (batch - 1) * instances + index
        # `--kill-child`: when this job is killed, so are the servers.
        command = [
            "unshare",
            "--net",
            "--mount",
            "--pid",
            "--fork",
            "--mount-proc",
            "--kill-child",
            sys.executable,
            str(Path(__file__).resolve()),
            "--instance",
            str(index),
            "--shard",
            f"{shard}/{total_shards}",
        ]
        if tests:
            command += ["--test", *tests]
        with open(instance / "runner.log", "wb") as log:
            processes.append(
                subprocess.Popen(command, cwd=repo_path, stdout=log, stderr=subprocess.STDOUT)  # pylint: disable=consider-using-with
            )
    return processes


def count_finished_tests(index):
    count = 0
    for path in instance_dir(index).glob("test_result_*.txt"):
        with open(path, "rb") as f:
            count += sum(1 for line in f if b" sec." in line and (b"[ OK ]" in line or b"[ FAIL ]" in line))
    return count


def wait_instances(processes):
    deadline = time.monotonic() + RUN_TIMEOUT_S
    next_report = 0
    while any(p.poll() is None for p in processes):
        if time.monotonic() > deadline:
            print(f"ERROR: the tests did not finish within {RUN_TIMEOUT_S} seconds, the servers are killed")
            for p in processes:
                if p.poll() is None:
                    p.kill()
            break
        if time.monotonic() >= next_report:
            finished = [count_finished_tests(i) for i in range(len(processes))]
            running = sum(p.poll() is None for p in processes)
            print(f"Tests finished: {sum(finished)} {finished}, servers running: {running}", flush=True)
            next_report = time.monotonic() + 300
        time.sleep(5)
    return [p.wait() for p in processes]


def read_blacklist():
    """The names in `tests/s390x_blacklist.txt`, as `try_get_skip_list` of `clickhouse-test` reads them."""
    names = set()
    for line in BLACKLIST.read_text(encoding="utf-8").split("\n"):
        if line and line[0] != " ":
            names.add(line.split()[0])
    return names


def collect_instance_results(index, exit_code):
    """(test results, results about the instance itself, files to attach) of one instance."""
    instance = instance_dir(index)
    name = f"Server {index}"
    log_files = [
        instance / "runner.log",
        instance / "test_result.txt",
        instance / "var/log/clickhouse-server/clickhouse-server.err.log",
        instance / "var/log/clickhouse-server/stderr.log",
        instance / "var/log/clickhouse-server/stdout.log",
    ]
    files = [str(f) for f in log_files if f.exists()]
    if not (instance / "test_result.txt").exists():
        tail = Shell.get_output(f"tail -n 30 {instance / 'runner.log'}")
        return [], [Result(name, Result.Status.FAIL, info=f"The tests did not start:\n{tail}")], files

    processor = FTResultsProcessor(wd=str(instance))
    tests = processor.run(runner_exit_code=exit_code)
    test_results = tests.results
    timed_out = [r for r in test_results if r.is_failure() and TIMEOUT_SIGN in (r.info or "")]
    for r in timed_out:
        r.set_status(Result.Status.SKIPPED)
    instance_results = []
    if (instance / "server_deaths.txt").exists():
        instance_results.append(
            Result(
                f"{name}: the server died",
                Result.Status.FAIL,
                info=(instance / "server_deaths.txt").read_text(encoding="utf-8"),
            )
        )
    if len(timed_out) > max(3, MAX_TIMED_OUT_SHARE * len(test_results)):
        instance_results.append(
            Result(
                f"{name}: tests timed out",
                Result.Status.FAIL,
                info=f"{len(timed_out)} of {len(test_results)} tests did not finish within {TEST_TIMEOUT_S} seconds:\n"
                + "\n".join(r.name for r in timed_out),
            )
        )
    failed = [r for r in test_results if not r.is_ok()]
    # The status of `tests` counts the timed out tests as failed, so it is not what tells whether the run itself
    # failed: that is a run that did not go through all its tests (aborted, stopped early, or with hung queries).
    if not failed and not instance_results and not processor.run_completed:
        instance_results.append(Result(name, Result.Status.FAIL, info=tests.info or "The test run did not complete"))
    if not failed and not instance_results:
        files = []
    return test_results, instance_results, files


def run_job(batch, batches, tests):
    stopwatch = Utils.Stopwatch()
    results = [
        Result.from_commands_run(name="Prepare binaries", command=[prepare_binaries, check_binaries]),
    ]
    files = []
    info = ""
    if results[-1].is_ok():
        tests_stopwatch = Utils.Stopwatch()
        processes = start_instances(batch, batches, tests)
        exit_codes = wait_instances(processes)
        print(f"Exit codes of the test runs: {exit_codes}")

        test_results = []
        for index, exit_code in enumerate(exit_codes):
            instance_tests, instance_results, instance_files = collect_instance_results(index, exit_code)
            test_results += instance_tests
            results += instance_results
            files += instance_files
        results.append(Result.create_from(name="Tests", results=test_results, stopwatch=tests_stopwatch))

        blacklist = read_blacklist()
        statuses = {}
        for r in test_results:
            statuses.setdefault(r.status, []).append(r.name)
        timed_out = sorted(r.name for r in test_results if TIMEOUT_SIGN in (r.info or ""))
        passed_from_blacklist = sorted(set(statuses.get(Result.Status.OK, [])) & blacklist)
        summary = [
            f"{len(test_results)} tests on {len(processes)} servers: "
            + ", ".join(f"{status} {len(names)}" for status, names in sorted(statuses.items()))
        ]
        if timed_out:
            summary.append(
                f"Did not finish within {TEST_TIMEOUT_S} seconds under emulation ({len(timed_out)}): {' '.join(timed_out)}"
            )
        if passed_from_blacklist:
            summary.append(
                f"Passed, but listed in tests/{BLACKLIST.name}, remove them from it ({len(passed_from_blacklist)}): "
                + " ".join(passed_from_blacklist)
            )
        info = "\n".join(summary)
        print(info)

    Result.create_from(results=results, stopwatch=stopwatch, files=files, info=info).complete_job()


def parse_args():
    parser = argparse.ArgumentParser(description="Fast test against s390x servers under QEMU")
    parser.add_argument("--batch", default="1/1", help="The share of the tests to run: <number from 1>/<total>")
    parser.add_argument(
        "--test",
        default=[],
        nargs="+",
        action="extend",
        help="Optional. Test name patterns: only these tests run, on one server",
    )
    parser.add_argument("--instance", type=int, help="Internal: run as the instance with this index")
    parser.add_argument("--shard", help="Internal: <share of the tests>/<total> of the instance")
    return parser.parse_args()


def main():
    args = parse_args()
    if args.instance is not None:
        shard, total_shards = (int(x) for x in args.shard.split("/"))
        exit_code = run_instance(args.instance, shard, total_shards, args.test)
        (instance_dir(args.instance) / "exit_code").write_text(str(exit_code))
        sys.exit(exit_code)
    batch, batches = (int(x) for x in args.batch.split("/"))
    assert 1 <= batch <= batches, f"Invalid --batch [{args.batch}]"
    run_job(batch, batches, args.test)


if __name__ == "__main__":
    main()
