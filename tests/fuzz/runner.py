#!/usr/bin/env python3

import configparser
import datetime
import json
import logging
import os
import re
import shutil
import subprocess
import time
import psutil
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
import traceback
import signal

DEBUGGER = os.getenv("DEBUGGER", "")
TIMEOUT = int(os.getenv("TIMEOUT", "0"))
OUTPUT = "/test_output"
RUNNERS = int(os.getenv("RUNNERS", "16"))
DEFAULT_INPUT_TIMEOUT = 1200 # libFuzzer default value for '-timeout' option
# Extra time a merge gets after SIGUSR1, on top of the input timeout. libFuzzer only stops
# between inputs, and it then still has to parse the merge control file and write out the
# whole minimized corpus - work proportional to the corpus size, not to a single input.
MERGE_FINALIZATION_TIMEOUT = 600
# After a timeout libFuzzer saves the input, prints the stack and exits. If the timeout interrupted a UBSan report
# that waits for the symbolizer, printing the stack waits for the same symbolizer lock on the same thread forever,
# so a process still running this long after it saved a timeout unit is killed.
# Printing a legitimate stack can take a minute on a busy runner: the first symbolization of a process loads the debug info.
STALLED_TIMEOUT_KILL_DELAY = 180
SKIP_MERGE = int(os.getenv("SKIP_MERGE", "0"))
MINIMIZE_ONLY = int(os.getenv("MINIMIZE_ONLY", "0"))

INPUT_TIMEOUT = 0 # for debugging, set 0 when not debugging

# UBSan options for every target. Only `clickhouse_fuzzer` includes `base/base/sanitizer_options.h`, so without these
# the other targets would print a UBSan report without a stack. `halt_on_error=0` keeps the reports that third-party
# code is compiled to recover from (`CONTRIB_UBSAN_RECOVER` in `contrib/CMakeLists.txt`) non-fatal; a report in our
# own code always stops the fuzzer, because it is compiled with `-fno-sanitize-recover=all`. The `[ubsan]` section
# of `<target>.options` and the `UBSAN_OPTIONS` of the environment are appended and override these.
DEFAULT_UBSAN_OPTIONS = "print_stacktrace=1:report_error_type=1:halt_on_error=0"

# A UBSan report starts with "<file>:<line>:<column>: runtime error: <message>". All of them are collected into
# this file of the results directory of the target: the output of a target that did not fail is truncated
# (`truncate_output`), so the reports that the fuzzer continues after could not be found in it later.
UBSAN_REPORTS_FILE = "ubsan_reports.tsv"
# The same for the corpus minimization, which replays the whole corpus with the same binary.
UBSAN_REPORTS_MINI_FILE = "ubsan_reports_mini.tsv"
UBSAN_RUNTIME_ERROR = re.compile(r"^(\S+:\d+:\d+): runtime error: (.*)$")
UBSAN_SUMMARY = re.compile(r"^SUMMARY: UndefinedBehaviorSanitizer: (\S+)")
UBSAN_FATAL_TEST_UNIT = re.compile(r"^artifact_prefix=.*; Test unit written to .*/(mini-)?crash-")
# A report of another sanitizer or of libFuzzer itself (ASan, MSan, LSan, deadly signal, timeout, OOM): the input saved
# after it is its finding, not one of the UBSan reports printed before it.
OTHER_ERROR_REPORT = re.compile(r"^==\d+==\s*ERROR: (?!UndefinedBehaviorSanitizer)")

# The reports of the LOGICAL_ERRORs that a target continues after (`src/Fuzzers/LogicalErrorReporter.cpp`), collected
# for the same reason. A report is this line with the format string, a line with the input and the stack of the throw,
# which ends with an empty line.
LOGICAL_ERRORS_FILE = "logical_errors.txt"
LOGICAL_ERRORS_MINI_FILE = "logical_errors_mini.txt"
LOGICAL_ERROR_REPORT = "LOGICAL_ERROR, the fuzzer continues: "
LOGICAL_ERROR_FRAME = re.compile(r"^    #\d+ (0x[0-9a-f]+) \((.+)\+(0x[0-9a-f]+)\)$")
SYMBOLIZER_TIMEOUT = 1200

# The fuzzer output is only useful if somebody can read it. Keep the whole file
# when the run produced findings, otherwise keep the head and the tail so that a
# long run cannot upload hundreds of megabytes of libFuzzer progress lines.
MAX_KEPT_OUTPUT_BYTES = 8 * 1024 * 1024
KEPT_OUTPUT_HEAD_BYTES = 1024 * 1024


# libFuzzer reports progress as lines like
#   #4096  pulse  cov: 1234 ft: 5678 corp: 900/12Kb exec/s: 512 rss: 300Mb
# where the leading number is the count of executed inputs and the second field
# is the event: NEW for a new corpus unit, INITED once the initial corpus has
# been replayed and mutation starts, pulse for a periodic report.
def parse_libfuzzer_output(output_log: Path):
    stats = {"new_units": 0}

    def parse_fields(fields):
        result = {}
        i = 0
        while i < len(fields) - 1:
            if fields[i].endswith(":"):
                result[fields[i][:-1]] = fields[i + 1]
                i += 2
            else:
                i += 1
        return result

    # libFuzzer announces every input directory it is about to replay as
    #   INFO: 4436 files found in corpus/clickhouse_fuzzer
    inputs_found = re.compile(r"^INFO:\s+(\d+) files found in (\S+)")

    # A progress line starts at the very beginning of the line and its event is a word. Both
    # anchors matter: a sanitizer stack trace is a series of lines like
    #   "    #140 0xaada2314ee40 in DB::ParserCollectionOfLiterals<DB::Tuple>::parseImpl(...)"
    # and taking those for progress lines made the report describe a five-hour run that had
    # executed 34930 inputs as one that "executed 140 inputs" - the depth of the stack that
    # libFuzzer printed last - with every other statistic missing.
    progress = re.compile(r"^#(\d+)\s+([A-Za-z_]+)\b")

    with open(output_log, "r", encoding="utf-8", errors="replace") as file:
        for line in file:
            match = inputs_found.match(line)
            if match:
                stats.setdefault("input_files", {})[match.group(2)] = int(match.group(1))
                continue

            match = progress.match(line)
            if not match:
                continue
            executed = int(match.group(1))
            event = match.group(2)
            values = parse_fields(line.split()[2:])
            values["executed"] = executed

            if event == "NEW":
                stats["new_units"] += 1
                stats.setdefault("first_new_unit_executed", executed)
            if event == "INITED":
                stats["inited"] = values
            stats["last"] = values

    return stats


def collect_ubsan_reports(output_log: Path, reports_path: Path):
    """Count all UBSan reports by location, state, check and message, and write them as TSV.

    The state is `interrupted` for a report that another error (a timeout) cut before its summary, `fatal` for a report
    that stopped the process (the input that libFuzzer saved follows it), else `recovered`.
    """
    reports = {}
    last_report = None

    def add(key, count):
        reports[key] = reports.get(key, 0) + count
        if reports[key] == 0:
            del reports[key]

    with open(output_log, "r", encoding="utf-8", errors="replace") as file:
        for line in file:
            line = line.rstrip("\n")
            match = UBSAN_RUNTIME_ERROR.match(line)
            if match:
                # A report without a summary line (`print_summary=0`) has an empty check.
                last_report = (match.group(1), match.group(2).replace("\t", " "), "", "recovered")
                add(last_report, 1)
                continue
            match = UBSAN_SUMMARY.match(line)
            if match and last_report and not last_report[2]:
                add(last_report, -1)
                last_report = (last_report[0], last_report[1], match.group(1), last_report[3])
                add(last_report, 1)
                continue
            if OTHER_ERROR_REPORT.match(line):
                if last_report and not last_report[2]:
                    add(last_report, -1)
                    add((last_report[0], last_report[1], last_report[2], "interrupted"), 1)
                last_report = None
                continue
            # The report that stopped the process is followed by the input that libFuzzer saved.
            if UBSAN_FATAL_TEST_UNIT.match(line) and last_report:
                add(last_report, -1)
                add((last_report[0], last_report[1], last_report[2], "fatal"), 1)
                last_report = None

    if not reports:
        return
    with open(reports_path, "w", encoding="utf-8") as file:
        file.write("location\tstate\tcheck\tmessage\tcount\n")
        for (location, message, check, state), count in sorted(reports.items()):
            file.write(f"{location}\t{state}\t{check}\t{message}\t{count}\n")


def collect_logical_errors(output_log: Path, reports_path: Path):
    """Copy the reports of the LOGICAL_ERRORs that the target continued after."""
    lines = []
    in_report = False
    with open(output_log, "r", encoding="utf-8", errors="replace") as file:
        for line in file:
            in_report = in_report or line.startswith(LOGICAL_ERROR_REPORT)
            if in_report:
                lines.append(line)
                in_report = line != "\n"
    if lines:
        reports_path.write_text("".join(lines), encoding="utf-8")


def symbolize_logical_errors():
    """Symbolize the stacks in the reports of all targets at once, so that the debug info is loaded only once."""
    reports = {
        path: path.read_text(encoding="utf-8").splitlines()
        for name in (LOGICAL_ERRORS_FILE, LOGICAL_ERRORS_MINI_FILE)
        for path in Path(OUTPUT).glob(f"*.results/{name}")
    }
    matches = [LOGICAL_ERROR_FRAME.match(line) for lines in reports.values() for line in lines]
    places = list(dict.fromkeys(match.group(2, 3) for match in matches if match))
    if not places:
        return
    try:
        output = subprocess.run(
            [os.getenv("ASAN_SYMBOLIZER_PATH", "llvm-symbolizer")],
            input="".join(f'CODE "{module}" {offset}\n' for module, offset in places),
            stdout=subprocess.PIPE,
            text=True,
            errors="replace",
            timeout=SYMBOLIZER_TIMEOUT,
            check=True,
        ).stdout
    except (OSError, subprocess.SubprocessError) as e:
        logging.info("The LOGICAL_ERRORs are not symbolized: %s", e)
        return

    # The answer for an address: a line with the function and a line with the place in the source, first for the
    # functions inlined there, then an empty line. The sanitizers print the places without the `./` too.
    functions = {}
    for place, answer in zip(places, output.split("\n\n")):
        lines = answer.splitlines()
        functions[place] = [
            f"{function} {source.removeprefix('./')}" for function, source in zip(lines[::2], lines[1::2])
        ]

    for path, lines in reports.items():
        symbolized = []
        number = 0
        for line in lines:
            match = LOGICAL_ERROR_FRAME.match(line)
            if not match:
                symbolized.append(line)
                number = 0
                continue
            for function in functions.get(match.group(2, 3), []):
                symbolized.append(f"    #{number} {match.group(1)} in {function}")
                number += 1
        path.write_text("\n".join(symbolized) + "\n", encoding="utf-8")


def write_stats(stats_path: str, stats: dict):
    with open(stats_path, "w", encoding="utf-8") as file:
        json.dump(stats, file, indent=1, sort_keys=True)


def read_status_line(status_path: str) -> str:
    with open(status_path, "r", encoding="utf-8") as file:
        return file.readline().strip()


def truncate_output(output_log: Path):
    size = output_log.stat().st_size
    if size <= MAX_KEPT_OUTPUT_BYTES:
        return
    tail_size = MAX_KEPT_OUTPUT_BYTES - KEPT_OUTPUT_HEAD_BYTES
    with open(output_log, "rb") as file:
        head = file.read(KEPT_OUTPUT_HEAD_BYTES)
        file.seek(-tail_size, os.SEEK_END)
        tail = file.read()
    marker = f"\n\n[... {size - MAX_KEPT_OUTPUT_BYTES} bytes skipped ...]\n\n".encode()
    with open(output_log, "wb") as file:
        file.write(head)
        file.write(marker)
        file.write(tail)


class TimeoutUnitWatch:
    """Kills the process that saved a timeout unit if it is still running `STALLED_TIMEOUT_KILL_DELAY` seconds later.

    With `in_child`, the inputs run in a child process with the name of `process` (the inner process of a merge),
    and only that child is killed: the merge then runs the remaining inputs in a new one.
    """

    def __init__(self, process, results_dir, unit_glob, log, in_child, input_timeout):
        self.process = process
        self.results_dir = Path(results_dir)
        self.unit_glob = unit_glob
        self.log = log
        self.in_child = in_child
        # A unit is saved after its input ran for the whole input timeout, so the process that saved it was already
        # running at the previous check, and a process started after that one (the next attempt of a merge) was not.
        self.interval = min(5, input_timeout / 2)
        self.seen = self.units()
        self.last_runner = self.runner()
        self.pending = []  # (process, unit, unit mtime)
        self.killed = 0

    def units(self):
        # libFuzzer names a unit by the hash of the input, so the same path is written again for the same input.
        units = set()
        for path in self.results_dir.glob(self.unit_glob):
            try:
                units.add((path, path.stat().st_mtime_ns))
            except OSError:
                pass
        return units

    def runner(self):
        """The process that runs the inputs, if there is one."""
        try:
            process = psutil.Process(self.process.pid)
            if not self.in_child:
                return process
            name = process.name()
            children = process.children(recursive=True)
        except psutil.Error:
            return None
        runner = None
        for child in children:
            try:
                if child.name() == name and (runner is None or child.create_time() > runner.create_time()):
                    runner = child
            except psutil.Error:
                pass
        return runner

    def check(self, delay=STALLED_TIMEOUT_KILL_DELAY):
        runner = self.runner()
        units = self.units()
        for path, mtime in sorted(units - self.seen):
            if self.last_runner is not None:
                self.pending.append((self.last_runner, path, mtime))
        self.seen |= units
        self.last_runner = runner

        pending = []
        for process, path, mtime in self.pending:
            seconds = (time.time_ns() - mtime) // 1_000_000_000
            if not process.is_running():
                continue
            if seconds < delay:
                pending.append((process, path, mtime))
                continue
            os.write(
                self.log.fileno(),
                f"SUMMARY: runner.py: killed process {process.pid}, still running {seconds} seconds after it saved {path.name}\n".encode(),
            )
            logging.info("Killed process %d, still running %d seconds after it saved %s", process.pid, seconds, path)
            try:
                process.kill()
                self.killed += 1
            except psutil.NoSuchProcess:
                pass
        self.pending = pending


def wait_watching(process, timeout, watch):
    """`process.wait(timeout)` that calls `watch.check()` every `watch.interval` seconds."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            return process.wait(timeout=max(0, min(watch.interval, deadline - time.monotonic())))
        except subprocess.TimeoutExpired:
            if time.monotonic() >= deadline:
                raise subprocess.TimeoutExpired(process.args, timeout)
            watch.check()


# Run merge fuzzer process with timeout. On timeout send SIGUSR1 graceful termination signal.
# If process does not exit, SIGKILL is issued after additional kill_timeout time.
# If process exits on SIGUSR1 signal it is treated as a normal exit.
# If process termination is a result of the SIGKILL signal then subprocess.TimeoutExpired is raised.
# A merge runs the inputs in a child process while the parent only waits for it, so SIGUSR1
# has to go to that child: the parent checks for a graceful exit between child processes and
# would not look at the flag until the child had finished the whole corpus anyway.
def run_merge_fuzzer(*popenargs,
        timeout, results_dir, unit_glob, input_timeout, check=False, kill_timeout=10, **kwargs):
    with subprocess.Popen(*popenargs, **kwargs) as process:
        watch = TimeoutUnitWatch(process, results_dir, unit_glob, kwargs["stderr"], True, input_timeout)
        try:
            wait_watching(process, timeout, watch)
        except subprocess.TimeoutExpired:
            current_process = psutil.Process(process.pid)
            for child in current_process.children(recursive=True):
                if child.name() == current_process.name():
                    os.kill(child.pid, signal.SIGUSR1)
                    break
            try:
                process.wait(timeout=kill_timeout)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise
        except:  # Including KeyboardInterrupt.
            process.kill()
            # We don't call process.wait() as .__exit__ does that for us.
            raise
        retcode = process.poll()
        if check and retcode:
            raise subprocess.CalledProcessError(retcode, process.args)
    return subprocess.CompletedProcess(process.args, retcode)

class Stopwatch:
    def __init__(self):
        self.reset()

    @property
    def duration_seconds(self) -> float:
        return (
            datetime.datetime.now(datetime.timezone.utc) - self.start_time
        ).total_seconds()

    @property
    def start_time_str(self) -> str:
        return self.start_time_str_value

    def reset(self) -> None:
        self.start_time = datetime.datetime.now(datetime.timezone.utc)
        self.start_time_str_value = self.start_time.strftime("%Y-%m-%d %H:%M:%S")


def run_fuzzer(fuzzer: str, timeout: int):

    seed_corpus_dir = f"{fuzzer}.in"
    path = Path(seed_corpus_dir)
    if not path.exists() or not path.is_dir():
        seed_corpus_dir = ""

    active_corpus_present = True
    active_corpus_dir = f"corpus/{fuzzer}"
    active_corpus_path = Path(active_corpus_dir)
    if not active_corpus_path.exists() or len(list(active_corpus_path.iterdir())) == 0:
        active_corpus_present = False
        active_corpus_path.mkdir(parents=True, exist_ok=True)
    mini_corpus_dir = f"corpus/{fuzzer}_mini"
    # Imported seeds, merged into the corpus by the minimization (`deploy_seeds` in `libfuzzer_test_check.py`).
    seeds_dir = f"seeds/{fuzzer}"
    seeds_present = os.path.isdir(seeds_dir) and len(os.listdir(seeds_dir)) > 0
    if not os.path.exists(mini_corpus_dir):
        os.makedirs(mini_corpus_dir)
    merge_control_file = f"{fuzzer}_merge_control.txt"
    options_file = f"{fuzzer}.options"
    # custom arguments for fuzzer executable
    fuzzer_arguments = ""
    # libFuzzer options
    libfuzzer_options = ""
    libfuzzer_merge_options = ""
    # libFuzzer options which are allowed in user's .options in the "libfuzzer" section
    allowed_libfuzzer_options = [
        "seed",                 # Random seed. If 0 (the default), the seed is generated.
        "max_len",              # Maximum length of a test input. If 0 (the default), libFuzzer tries to guess a good value based on the corpus.
        "len_control",          # Try generating small inputs first, then try larger inputs over time. Specifies the rate at which the length limit
                                # is increased (smaller == faster). Default is 100. If 0, immediately try inputs with size up to max_len.
        "timeout",              # Timeout in seconds, default 1200. If an input takes longer than this timeout, the process is treated as a failure case.
        "report_slow_units",    # Not a standard documented flag. Report slowest units if they run for more than this number of seconds. Current default is 10.
        "rss_limit_mb",         # Memory usage limit in Mb, default 2048. Use 0 to disable the limit. If an input requires more than this amount
                                # of RSS memory to execute, the process is treated as a failure case. The limit is checked in a separate thread every second.
        "malloc_limit_mb",      # If non-zero, the fuzzer will exit if the target tries to allocate this number of Mb with one malloc call. If zero (default)
                                # same limit as rss_limit_mb is applied.
        "only_ascii",           # If 1, generate only ASCII (isprint``+``isspace) inputs. Defaults to 0.
        "use_value_profile",    # If 1, use value profile to guide corpus expansion (adds coverage features for comparison operands). Defaults to 0.
        "dict",                 # Provide a dictionary of input keywords, if absent fuzzer specific dictionary with name <fuzzer>.dict is used when present.
        "detect_leaks",         # If 1 (default) and LeakSanitizer is enabled, try to detect memory leaks during fuzzing (i.e. not only at shut down).
    ]

    allowed_merge_libfuzzer_options = [
        "timeout",              # Timeout in seconds, default 1200. If an input takes longer than this timeout, the process is treated as a failure case.
        "report_slow_units",    # Not a standard documented flag. Report slowest units if they run for more than this number of seconds. Current default is 10.
        "rss_limit_mb",         # Memory usage limit in Mb, default 2048. Use 0 to disable the limit. If an input requires more than this amount
                                # of RSS memory to execute, the process is treated as a failure case. The limit is checked in a separate thread every second.
        "malloc_limit_mb",      # If non-zero, the fuzzer will exit if the target tries to allocate this number of Mb with one malloc call. If zero (default)
                                # same limit as rss_limit_mb is applied.
    ]

    input_timeout = 0

    if INPUT_TIMEOUT:
        allowed_libfuzzer_options.remove("timeout")
        allowed_merge_libfuzzer_options.remove("timeout")
        input_timeout = INPUT_TIMEOUT

    use_fuzzer_args = False

    env_common = {
        "UBSAN_OPTIONS": ":".join(filter(None, [DEFAULT_UBSAN_OPTIONS, os.environ.get("UBSAN_OPTIONS", "")])),
        # One LOGICAL_ERROR does not hide the others. The job fails for each of them.
        "FUZZER_CONTINUE_AFTER_LOGICAL_ERROR": "1",
    }

    path = Path(options_file)
    if path.exists() and path.is_file():
        parser = configparser.ConfigParser()
        parser.read(path)

        # Environment variables of the target, e.g. `FORMAT_NAME` of a `format_fuzzer` instance. `configparser` lowercases keys.
        if parser.has_section("env"):
            env_common.update({key.upper(): value for key, value in parser["env"].items()})

        if parser.has_section("asan"):
            env_common["ASAN_OPTIONS"] = ":".join(
                [os.environ.get("ASAN_OPTIONS", "")]
                + [f"{key}={value}" for key, value in parser["asan"].items()]
            ).lstrip(":")

        if parser.has_section("msan"):
            env_common["MSAN_OPTIONS"] = ":".join(
                [os.environ.get("MSAN_OPTIONS", "")]
                + [f"{key}={value}" for key, value in parser["msan"].items()]
            ).lstrip(":")

        if parser.has_section("ubsan"):
            env_common["UBSAN_OPTIONS"] = ":".join(
                [env_common["UBSAN_OPTIONS"]]
                + [f"{key}={value}" for key, value in parser["ubsan"].items()]
            )

        if parser.has_section("fuzzer_arguments"):
            fuzzer_arguments = " ".join(
                (f"{key}") if value == "" else (f"{key}={value}")
                for key, value in parser["fuzzer_arguments"].items()
            )

        if parser.has_section("libfuzzer"):
            libfuzzer_options = " ".join(
                f"-{key}={value}"
                for key, value in parser["libfuzzer"].items()
                if key in allowed_libfuzzer_options
            )
            libfuzzer_merge_options = " ".join(
                f"-{key}={value}"
                for key, value in parser["libfuzzer"].items()
                if key in allowed_merge_libfuzzer_options
            )
            input_timeout = parser["libfuzzer"].getint("timeout", fallback=input_timeout)

        # FUZZER_ARGS flag is used to make it deliver libFuzzer arguments through FUZZER_ARGS environment variable
        # for special cases of fuzzers written in the way they don't use libFuzzer framework, but rather
        # implement their own main (usually it's a whole application which implements fuzzer functionality alongside)
        # and then initialize libFuzzer driver themselves. Such approach allows fuzzer executable to process its
        # arguments as usual, without any special measures, but initialization of libFuzer driver then should take
        # arguments from FUZZER_ARGS environment variable.
        use_fuzzer_args = parser.getboolean("CI", "FUZZER_ARGS", fallback=False)

    if INPUT_TIMEOUT:
        libfuzzer_options += f" -timeout={INPUT_TIMEOUT}"
        libfuzzer_merge_options += f" -timeout={INPUT_TIMEOUT}"
    if input_timeout <= 0:
        input_timeout = DEFAULT_INPUT_TIMEOUT

    results_path = f"{OUTPUT}/{fuzzer}.results/"
    if not os.path.exists(results_path):
        os.makedirs(results_path)
    artifact_prefix = f"{results_path}"

    # Corpus minimization
    if (active_corpus_present or seeds_present) and not SKIP_MERGE:
        logging.info(
            "Running corpus minimization for fuzzer %s for %d seconds...",
            fuzzer,
            timeout,
        )

        merge_libfuzzer_options = f" {libfuzzer_merge_options} -artifact_prefix={artifact_prefix}mini- -merge=1 -max_total_time={timeout} -merge_control_file={merge_control_file} {mini_corpus_dir} {active_corpus_dir}{' ' + seeds_dir if seeds_present else ''}"
        cmd_line = f"{DEBUGGER} ./{fuzzer}"

        env_fuzzer = {}

        with_fuzzer_args = ""
        if use_fuzzer_args:
            env_fuzzer["FUZZER_ARGS"] = f"{merge_libfuzzer_options}".strip()
            with_fuzzer_args = f" with FUZZER_ARGS '{env_fuzzer['FUZZER_ARGS']}'"
        else:
            cmd_line += f" {merge_libfuzzer_options}"
            if fuzzer_arguments:
                cmd_line += " -ignore_remaining_args=1"

        if fuzzer_arguments:
            cmd_line += f" {fuzzer_arguments}"

        logging.info("...will execute corpus minimization: '%s'%s", cmd_line, with_fuzzer_args)

        status_path = f"{results_path}/status_mini.txt"
        out_path = f"{results_path}/out_mini.txt"
        stdout_path = f"{results_path}/stdout_mini.txt"

        merge_ok = True
        stopwatch = Stopwatch()
        try:
            with open(out_path, "wb") as out, open(stdout_path, "wb") as stdout:
                run_merge_fuzzer(
                    cmd_line.split(),
                    stdin=subprocess.DEVNULL,
                    stdout=stdout,
                    stderr=out,
                    text=True,
                    check=True,
                    shell=False,
                    errors="replace",
                    timeout=timeout,
                    results_dir=results_path,
                    unit_glob="mini-timeout-*",
                    input_timeout=input_timeout,
                    kill_timeout=input_timeout + MERGE_FINALIZATION_TIMEOUT,
                    env= os.environ | env_common | env_fuzzer,
                )
        except subprocess.CalledProcessError as e:
            logging.info("Unexpected termination while running corpus minimization %s: %s", fuzzer, e)
            with open(status_path, "w", encoding="utf-8") as status:
                status.write(
                    f"ERROR\n{stopwatch.start_time_str}\n{stopwatch.duration_seconds}\n"
                )
            merge_ok = False
        except subprocess.TimeoutExpired:
            logging.info("Unexpected timeout while finishing corpus minimization %s", fuzzer)
            with open(status_path, "w", encoding="utf-8") as status:
                status.write(
                    f"ERROR\n{stopwatch.start_time_str}\n{stopwatch.duration_seconds}\n"
                )
            merge_ok = False
        except Exception as e:
            logging.info("Unexpected exception while running corpus minimization %s: %s", fuzzer, e)
            traceback.print_exc()
            with open(status_path, "w", encoding="utf-8") as status:
                status.write(
                    f"ERROR\n{stopwatch.start_time_str}\n{stopwatch.duration_seconds}\n"
                )
            merge_ok = False

        # lack of merge_control_file is an indication that something went wrong
        if not os.path.exists(merge_control_file):
            logging.info("Unexpected absence of merge_control_file while running corpus minimization %s", fuzzer)
            with open(status_path, "w", encoding="utf-8") as status:
                status.write(
                    f"ERROR\n{stopwatch.start_time_str}\n{stopwatch.duration_seconds}\n"
                )
            merge_ok = False

        # empty destination corpus is an indication that something went wrong
        if len(list(Path(mini_corpus_dir).glob("*"))) == 0:
            logging.info("Unexpected empty destination corpus while running corpus minimization %s", fuzzer)
            with open(status_path, "w", encoding="utf-8") as status:
                status.write(
                    f"ERROR\n{stopwatch.start_time_str}\n{stopwatch.duration_seconds}\n"
                )
            merge_ok = False

        # Before `truncate_output` below can cut them out of the output.
        if Path(out_path).exists():
            collect_ubsan_reports(Path(out_path), Path(results_path) / UBSAN_REPORTS_MINI_FILE)
            collect_logical_errors(Path(out_path), Path(results_path) / LOGICAL_ERRORS_MINI_FILE)

        if merge_ok:
            with open(status_path, "w", encoding="utf-8") as status:
                status.write(
                    f"OK\n{stopwatch.start_time_str}\n{stopwatch.duration_seconds}\n"
                )

            orig_corpus_size = len(list(Path(active_corpus_dir).glob("*")))

            # Remove processed files from original corpus
            all_files = []
            processed_files = []
            with open(merge_control_file, "r", encoding="utf-8") as f:
                INDEX_LINE = r"^STARTED\s+(\d+)\s+\d+"
                for i, line in enumerate(f):
                    if len(processed_files) == 0:
                        if i < 2:
                            continue
                    line = line.strip()
                    match = re.search(INDEX_LINE, line)
                    if match:
                        processed_files.append(all_files[int(match.group(1))])
                    if len(processed_files) == 0:
                        all_files.append(line)

            for fname in processed_files:
                orig_file = Path(fname)
                if orig_file.exists():
                    orig_file.unlink()

            not_processed_size = len(list(Path(active_corpus_dir).glob("*")))

            # Copy minimized corpus files back to original corpus
            for file in Path(mini_corpus_dir).iterdir():
                if file.is_file():
                    shutil.copy2(file, Path(active_corpus_dir) / file.name)

            # Delete minimized corpus directory
            shutil.rmtree(mini_corpus_dir)

            mini_corpus_size = len(list(Path(active_corpus_dir).glob("*")))

            reduction = 0
            if orig_corpus_size > 0:
                reduction = mini_corpus_size * 100 / orig_corpus_size

            logging.info("Successful run, corpus minimization for %s, original corpus size %d, processed %d, not processed %d, minimized size %d, reduced to %d%%",
                fuzzer, orig_corpus_size, len(processed_files), not_processed_size, mini_corpus_size, reduction)

            write_stats(
                f"{results_path}/stats_mini.txt",
                {
                    "original_corpus_size": orig_corpus_size,
                    "processed": len(processed_files),
                    "not_processed": not_processed_size,
                    "minimized_corpus_size": mini_corpus_size,
                    "reduction_percent": round(reduction),
                },
            )
            # A successful minimization can spend the whole budget printing
            # progress lines; keep its output bounded like the fuzzing output,
            # unless it saved failing inputs whose reports are in the output.
            if all(
                file.name.startswith("mini-slow-unit-")
                for file in Path(results_path).glob("mini-*")
            ):
                truncate_output(Path(out_path))
        else:
            # Delete minimized corpus directory
            shutil.rmtree(mini_corpus_dir)
    else:
        if SKIP_MERGE:
            logging.info("Not running corpus minimization for fuzzer %s - SKIP_MERGE is set", fuzzer)
        else:
            logging.info("Not running corpus minimization for fuzzer %s - persistent corpus is empty", fuzzer)


    if MINIMIZE_ONLY:
        logging.info("Not running fuzzer %s - MINIMIZE_ONLY is set", fuzzer)
        return

    # Fuzzing
    logging.info(
        "Running fuzzer %s for %d seconds...",
        fuzzer,
        timeout,
    )

    status_path = f"{results_path}/status.txt"
    out_path = f"{results_path}/out.txt"
    stdout_path = f"{results_path}/stdout.txt"

    if not "-dict=" in libfuzzer_options and Path(f"{fuzzer}.dict").exists():
        libfuzzer_options += f" -dict={fuzzer}.dict"
    libfuzzer_options += f" -artifact_prefix={artifact_prefix}"

    libfuzzer_corpora = f"{active_corpus_dir} {seed_corpus_dir}"

    corpus_size_before = len(list(Path(active_corpus_dir).glob("*")))

    env_fuzzer = {}
    cmd_line = f"{DEBUGGER} ./{fuzzer}"

    with_fuzzer_args = ""
    if use_fuzzer_args:
        env_fuzzer["FUZZER_ARGS"] = f"{libfuzzer_options} {libfuzzer_corpora}".strip()
        with_fuzzer_args = f" with FUZZER_ARGS '{env_fuzzer['FUZZER_ARGS']}'"
    else:
        cmd_line += f" {libfuzzer_options} {libfuzzer_corpora}"
        if fuzzer_arguments:
            cmd_line += " -ignore_remaining_args=1"

    if fuzzer_arguments:
        cmd_line += f" {fuzzer_arguments}"

    logging.info("...will execute: '%s'%s", cmd_line, with_fuzzer_args)

    stopwatch = Stopwatch()
    try:
        with open(out_path, "wb") as out, open(stdout_path, "wb") as stdout:
            with subprocess.Popen(
                cmd_line.split(),
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=out,
                text=True,
                shell=False,
                errors="replace",
                env= os.environ | env_common | env_fuzzer,
            ) as process:
                watch = TimeoutUnitWatch(process, results_path, "timeout-*", out, False, input_timeout)
                try:
                    wait_watching(process, timeout, watch)
                except subprocess.TimeoutExpired:
                    try:
                        # A timeout unit saved shortly before the end of the run: its report is not waited for.
                        watch.check(delay=0)
                    finally:
                        process.kill()
                    process.wait()
                    if not watch.killed:
                        raise
                except:  # Including KeyboardInterrupt.
                    process.kill()
                    raise
            if process.returncode:
                raise subprocess.CalledProcessError(process.returncode, process.args)
    except subprocess.CalledProcessError:
        logging.info("Fail found while running %s", fuzzer)
        with open(status_path, "w", encoding="utf-8") as status:
            status.write(
                f"FAIL\n{stopwatch.start_time_str}\n{stopwatch.duration_seconds}\n"
            )
    except subprocess.TimeoutExpired:
        logging.info("Successful running %s", fuzzer)
        with open(status_path, "w", encoding="utf-8") as status:
            status.write(
                f"OK\n{stopwatch.start_time_str}\n{stopwatch.duration_seconds}\n"
            )
    except Exception as e:
        logging.info("Unexpected exception running %s: %s", fuzzer, e)
        traceback.print_exc()
        with open(status_path, "w", encoding="utf-8") as status:
            status.write(
                f"ERROR\n{stopwatch.start_time_str}\n{stopwatch.duration_seconds}\n"
            )
    else:
        logging.info("Unexpected exit while running %s", fuzzer)
        with open(status_path, "w", encoding="utf-8") as status:
            status.write(
                f"ERROR\n{stopwatch.start_time_str}\n{stopwatch.duration_seconds}\n"
            )

    output_log = Path(out_path)
    if output_log.exists():
        stats = parse_libfuzzer_output(output_log)
        stats["corpus_size_before"] = corpus_size_before
        stats["corpus_size_after"] = len(list(Path(active_corpus_dir).glob("*")))
        stats["duration_seconds"] = round(stopwatch.duration_seconds)
        write_stats(f"{results_path}/stats.txt", stats)
        logging.info("Fuzzing statistics for %s: %s", fuzzer, json.dumps(stats, sort_keys=True))
        collect_ubsan_reports(output_log, Path(results_path) / UBSAN_REPORTS_FILE)
        collect_logical_errors(output_log, Path(results_path) / LOGICAL_ERRORS_FILE)
        if read_status_line(status_path) == "OK":
            truncate_output(output_log)


def main():
    logging.basicConfig(level=logging.INFO)

    subprocess.check_call("ls -al", shell=True)

    timeout = 30 if TIMEOUT == 0 else TIMEOUT

    # The targets of this shard (`libfuzzer_test_check.py --shard`), comma-separated;
    # every `*_fuzzer` executable in the directory if not set.
    targets = os.getenv("FUZZER_TARGETS")
    targets = None if targets is None else set(filter(None, targets.split(",")))

    current = Path(".")
    with ThreadPoolExecutor(max_workers=RUNNERS) as executor:
        futures = {}
        for fuzzer in current.iterdir():
            if targets is not None and fuzzer.name not in targets:
                continue
            if not fuzzer.name.endswith("_fuzzer"):
                continue
            if fuzzer.is_file() and os.access(fuzzer, os.X_OK):
                futures[executor.submit(run_fuzzer, fuzzer.name, timeout)] = fuzzer.name

        for future in as_completed(futures):
            fuzzer = futures[future]
            try:
                future.result()
                logging.info("Thread for %s finished", fuzzer)
            except Exception as exc:
                logging.info("Thread for %s generated an exception: %s", fuzzer, exc)
                traceback.print_exc()

    symbolize_logical_errors()

    subprocess.check_call(f"ls -al {OUTPUT}", shell=True)


if __name__ == "__main__":
    main()
