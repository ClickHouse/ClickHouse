#!/usr/bin/env python3

# Strategy of fuzzing:
# we want to minimize corpora with preserving coverage, and at the same time
# we want to include whatever additional inputs we can get from either dynamically
# generated inputs or from manual uploads. To this end we are going to firstly run
# fuzzers with -merge=1 flag with first corpus directory empty - which will collect
# only uniquely covering inputs - and with following other corpus directories
# including previously collected and downloaded from S3. This run will produce
# minimized corpus with unique coverage on which we are going to run fuzzing next.
# Also this run may produce some (multiple) failures which we are going to report as regressions.
# After that we are going to run fuzzers normally with produced minimized corpus and
# with enabled coverage collection. After this run we are going to upload fresh corpus
# to S3 for future runs. All discovered failures will be reported along with coverage stats.

import argparse
import json
import logging
import os
import re
import shlex
import subprocess
import zipfile
from pathlib import Path
from typing import List

from ci.jobs.scripts.docker_image import DockerImage
from ci.praktika.info import Info
from ci.praktika.result import Result
from ci.praktika.s3 import S3
from ci.praktika.settings import Settings
from ci.praktika.utils import Shell, Utils

TIMEOUT_MASTER = 5 * 60 * 60  # 5 hours of fuzzing for nightly/master runs
TIMEOUT_PR = 30 * 60  # 30 minutes for PR runs
# Corpus minimization is a fixed amount of work proportional to the corpus (the
# slowest target takes about 40 minutes), so its cap does not move with the
# fuzzing budget.
TIMEOUT_MINIMIZATION = 60 * 60
NO_CHANGES_MSG = "Nothing to run"
NO_STACK_TRACES_MSG = "No stack traces found - this is unusual - check output files"
# `format_fuzzer` instances fixed to one format by `FORMAT_NAME`, each with its own corpus,
# so the inputs one reader accepts do not crowd out the others in a shared corpus.
FORMAT_FUZZER_FORMATS = ("Parquet", "ORC", "Avro", "Arrow", "Vortex")
# `codec_by_method_fuzzer` instances fixed to one codec by `CODEC_METHOD`, its method byte in
# `CompressionInfo.h`. A name must not match a dedicated `<name>_decompress_fuzzer`, which it would replace.
CODEC_FUZZER_METHODS = {"zxc": 0x9F, "pco_codec": 0xA0, "gdeflate": 0xA1, "quantized": 0x9E}
RUNNER_OUTPUT = "/test_output"
DICTIONARY_RESULT_NAME = "fuzzer dictionary"
# The tail of the update_dict.sh output kept in the report, enough for the list
# of missing tokens and the error message after it.
DICTIONARY_INFO_LINES = 50


def zipdir(path, ziph):
    # ziph is zipfile handle
    for root, _, files in os.walk(path):
        for file in files:
            ziph.write(
                os.path.join(root, file),
                file,
            )


def add_single_binary_fuzzers(path: Path) -> None:
    """Link each target of `clickhouse-fuzzers` (`FUZZERS_SINGLE_BINARY`), which runs the target named by argv[0]."""
    targets_list = path / "clickhouse-fuzzers.list"
    if not targets_list.exists():
        return
    for name in targets_list.read_text().split():
        (path / name).unlink(missing_ok=True)
        (path / name).symlink_to("clickhouse-fuzzers")


def add_format_fuzzer_instances(path: Path) -> None:
    """Link `<format>_format_fuzzer` to `format_fuzzer`, with its options plus `FORMAT_NAME`."""
    if not (path / "format_fuzzer").exists():
        return
    options_path = path / "format_fuzzer.options"
    options = options_path.read_text() if options_path.exists() else ""
    for format_name in FORMAT_FUZZER_FORMATS:
        name = f"{format_name.lower()}_format_fuzzer"
        (path / name).unlink(missing_ok=True)
        (path / name).symlink_to("format_fuzzer")
        (path / f"{name}.options").write_text(f"{options}\n[env]\nformat_name = {format_name}\n")


def add_codec_fuzzer_instances(path: Path) -> None:
    """Link `<codec>_decompress_fuzzer` to `codec_by_method_fuzzer`, with its options plus `CODEC_METHOD`."""
    if not (path / "codec_by_method_fuzzer").exists():
        return
    options_path = path / "codec_by_method_fuzzer.options"
    options = options_path.read_text() if options_path.exists() else ""
    for codec_name, method_byte in CODEC_FUZZER_METHODS.items():
        name = f"{codec_name}_decompress_fuzzer"
        (path / name).unlink(missing_ok=True)
        (path / name).symlink_to("codec_by_method_fuzzer")
        (path / f"{name}.options").write_text(f"{options}\n[env]\ncodec_method = {method_byte:#04x}\n")


def get_run_command(
    fuzzers_path: Path,
    repo_path: Path,
    result_path: Path,
    additional_envs: List[str],
    image: DockerImage,
) -> str:
    envs = [
        # a static link, don't use S3_URL or S3_DOWNLOAD
        '-e S3_URL="https://s3.amazonaws.com"',
    ]

    # `FUZZER_TARGETS` is made of downloaded file names, and the command is run by a shell.
    envs += [f"-e {shlex.quote(e)}" for e in additional_envs]

    env_str = " ".join(envs)
    uid = os.getuid()
    gid = os.getgid()

    return (
        f"docker run "
        f"--user {uid}:{gid} "
        f"--workdir=/fuzzers "
        f"--volume={fuzzers_path}:/fuzzers "
        f"--volume={repo_path}/tests:/usr/share/clickhouse-test "
        f"--volume={result_path}:{RUNNER_OUTPUT} "
        "--security-opt seccomp=unconfined "  # required to issue io_uring sys-calls
        f"--cap-add=SYS_PTRACE {env_str} {image} "
        "python3 /usr/share/clickhouse-test/fuzz/runner.py"
    )


def generate_dictionary(
    fuzzers_path: Path, repo_path: Path, image: DockerImage
) -> Result:
    # The libFuzzer dictionary (all.dict) lists every function, data type and
    # keyword known to the server. It is generated here from the release binary,
    # so it never drifts from the actual SQL grammar (see tests/fuzz/update_dict.sh).
    #
    # A failure is returned as a failed result instead of raised: it must be
    # reported, but it must not cancel the fuzzing of the night. The targets then
    # run with the all.dict in place: update_dict.sh writes the binary-derived one
    # before its source coverage check, and otherwise the source-derived one
    # staged by the fuzzers build remains.
    clickhouse_bin = fuzzers_path / "clickhouse"
    assert clickhouse_bin.exists(), "ClickHouse release binary not found"
    original_mode = clickhouse_bin.stat().st_mode
    clickhouse_bin.chmod(original_mode | 0o111)

    uid = os.getuid()
    gid = os.getgid()
    # The whole repository is mounted (read-only), not just tests/: update_dict.sh
    # verifies that the source-derived dictionary covers the binary-derived one,
    # and derives the source root from its own location, so it must run from a
    # full checkout.
    cmd = (
        f"docker run --rm "
        f"--user {uid}:{gid} "
        f"--workdir=/fuzzers "
        f"--volume={fuzzers_path}:/fuzzers "
        f"--volume={repo_path}:/repo:ro "
        f'-e CLICKHOUSE_BIN="/fuzzers/clickhouse" '
        f'-e OUTPUT_DIR="/fuzzers" '
        f"{image} "
        f"bash /repo/tests/fuzz/update_dict.sh"
    )
    logging.info("Generating fuzzer dictionary: %s", cmd)
    stopwatch = Utils.Stopwatch()
    try:
        process = subprocess.run(
            cmd,
            shell=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
            check=False,
        )
    finally:
        # Everything executable in this directory is a fuzzer target to the
        # runner, so only the *_fuzzer files may stay executable in it.
        clickhouse_bin.chmod(original_mode)
    print(process.stdout, end="", flush=True)

    if process.returncode == 0:
        return Result(
            DICTIONARY_RESULT_NAME, Result.Status.OK, duration=stopwatch.duration
        )
    logging.error(
        "Fuzzer dictionary generation failed with exit code %d, fuzzing continues",
        process.returncode,
    )
    output_tail = "\n".join(process.stdout.splitlines()[-DICTIONARY_INFO_LINES:])
    return Result(
        DICTIONARY_RESULT_NAME,
        Result.Status.FAIL,
        duration=stopwatch.duration,
        info=f"tests/fuzz/update_dict.sh exited with code {process.returncode}:\n{output_tail}",
    )


# Relative CPU cost of a target for `select_shard`, 1 if not listed: a target of weight 2
# takes the place of two others in its shard. `clickhouse_fuzzer` runs whole queries.
TARGET_WEIGHTS = {"clickhouse_fuzzer": 2}


def list_fuzzers(path: Path) -> List[str]:
    return sorted(f for f in os.listdir(path) if f.endswith("_fuzzer"))


def select_shard(targets: List[str], shard: str) -> set:
    """The targets of shard `i/N`: a greedy packing of the targets into N bins by weight.

    The assignment depends only on the set of targets, not on their order, so all shards of
    a night agree on it, and every target is in exactly one shard. Each shard uploads only
    the corpora of its own targets, so two shards never write the same object.
    """
    index, total = (int(x) for x in shard.split("/"))
    if not 1 <= index <= total:
        raise ValueError(f"Invalid shard {shard!r}, expected i/N with 1 <= i <= N")
    bins = [[0, set()] for _ in range(total)]
    for name in sorted(targets, key=lambda n: (-TARGET_WEIGHTS.get(n, 1), n)):
        # The first of the least loaded bins, so ties are broken by the bin index.
        target_bin = min(bins, key=lambda b: b[0])
        target_bin[0] += TARGET_WEIGHTS.get(name, 1)
        target_bin[1].add(name)
    return bins[index - 1][1]


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("check_name")
    parser.add_argument(
        "--minimize-only",
        action="store_true",
        help="Only minimize the corpora and upload the result, do not fuzz.",
    )
    parser.add_argument(
        "--shard",
        default="1/1",
        help="i/N: run only the i-th of N shards of the targets (see select_shard).",
    )
    return parser.parse_args()


def download_corpus(path, targets=None):
    """Download and unpack the corpora of `targets` (of every existing target if None)."""
    logging.info("Download corpus...")

    corpus_path = path / "corpus"
    corpus_path.mkdir(parents=True, exist_ok=True)

    try:
        S3.copy_file_from_s3(
            s3_path=f"{Settings.S3_ARTIFACT_BUCKET}/fuzzer/corpus",
            local_path=str(corpus_path),
            include_pattern="*.zip",
            recursive=True,
        )
    except Exception as e:
        error_message = str(e).lower()
        if "does not exist" in error_message or "not found" in error_message:
            logging.info("Corpus does not exist in S3, starting with empty corpus")
        else:
            raise

    subprocess.check_call(f"ls -al {corpus_path}", shell=True)
    logging.info("...downloaded %d corpora", len(list(corpus_path.glob("*.zip"))))

    total_units = 0
    orphans = []

    for zip_file in corpus_path.glob("*.zip"):
        if not (path / zip_file.stem).exists():
            # A corpus left behind by a fuzzer that no longer exists. Deploying it
            # would be wasted work, and it would then be uploaded again, keeping
            # the dead corpus alive forever.
            orphans.append(zip_file.stem)
            zip_file.unlink()
            continue
        if targets is not None and zip_file.stem not in targets:
            # Fuzzed by another shard, which also uploads it.
            zip_file.unlink()
            continue

        logging.info("Deploying corpus %s", zip_file.stem)
        target_dir = corpus_path / zip_file.stem
        target_dir.mkdir(exist_ok=True)
        try:
            with zipfile.ZipFile(zip_file, "r") as zf:
                zf.extractall(target_dir)
        except Exception:
            logging.info("Failed to unzip %s", zip_file)
            raise
        zip_file.unlink()
        units = len(list(target_dir.glob("*")))
        total_units += units
        logging.info("%s corpus having %d units...", zip_file.stem, units)

    subprocess.check_call(f"ls -al {corpus_path}", shell=True)

    logging.info("...downloaded total %d units", total_units)

    if orphans:
        logging.warning(
            "Skipped corpora with no matching fuzzer binary; delete them from "
            "s3://%s/fuzzer/corpus/: %s",
            Settings.S3_ARTIFACT_BUCKET,
            ", ".join(f"{name}.zip" for name in sorted(orphans)),
        )


def upload_corpus(path, targets):
    corpus_dir = Path(path) / "corpus"
    for fuzzer_dir in corpus_dir.iterdir():
        # Only the corpora of this shard: another shard uploads the others.
        if fuzzer_dir.is_dir() and fuzzer_dir.name in targets:
            zip_file_path = corpus_dir / f"{fuzzer_dir.name}.zip"
            with zipfile.ZipFile(zip_file_path, "w", zipfile.ZIP_DEFLATED) as zipf:
                zipdir(fuzzer_dir, zipf)
            S3.copy_file_to_s3(
                s3_path=f"{Settings.S3_ARTIFACT_BUCKET}/fuzzer/corpus/{fuzzer_dir.name}.zip",
                local_path=str(zip_file_path),
            )


# same as upload_corpus but without uploading - for testing purposes
def zip_corpus(path):
    corpus_dir = Path(path) / "corpus"
    for fuzzer_dir in corpus_dir.iterdir():
        if fuzzer_dir.is_dir() and fuzzer_dir.name.endswith("_fuzzer"):
            zip_file_path = corpus_dir / f"{fuzzer_dir.name}.zip"
            with zipfile.ZipFile(zip_file_path, "w", zipfile.ZIP_DEFLATED) as zipf:
                zipdir(fuzzer_dir, zipf)


def deploy_seeds(path):
    """Unpack the imported seed sets `fuzzer/seeds/<target>/*.zip` into `seeds/<target>` for a minimization.

    The seed sets are built by `tests/fuzz/seeds/make_seeds.py` and are never modified. The
    runner passes `seeds/<target>` to the corpus merge as one more input, so a seed enters the
    corpus exactly when it adds coverage, and a seed that the merge did not get to within its
    time limit is not uploaded with the corpus.
    """
    logging.info("Download seeds...")
    seed_sets_path = path / "seed_sets"
    seed_sets_path.mkdir(parents=True, exist_ok=True)
    try:
        S3.copy_file_from_s3(
            s3_path=f"{Settings.S3_ARTIFACT_BUCKET}/fuzzer/seeds",
            local_path=str(seed_sets_path),
            include_pattern="*.zip",
            recursive=True,
        )
    except Exception as e:
        error_message = str(e).lower()
        if "does not exist" in error_message or "not found" in error_message:
            logging.info("No seeds in S3")
            return
        raise

    orphans = []
    for target_dir in sorted(p for p in seed_sets_path.iterdir() if p.is_dir()):
        target = target_dir.name
        if not (path / target).exists():
            orphans.append(target)
            continue
        seeds_dir = path / "seeds" / target
        seeds_dir.mkdir(parents=True, exist_ok=True)
        units = 0
        for zip_file in sorted(target_dir.glob("*.zip")):
            with zipfile.ZipFile(zip_file, "r") as zf:
                for member in zf.infolist():
                    if member.is_dir() or member.filename == "SOURCE.txt":
                        continue
                    (seeds_dir / Path(member.filename).name).write_bytes(zf.read(member))
                    units += 1
        logging.info("%s: %d seeds from %d sets", target, units, len(list(target_dir.glob("*.zip"))))

    if orphans:
        logging.warning(
            "Seeds of targets that do not exist (not yet or no longer) in s3://%s/fuzzer/seeds/: %s",
            Settings.S3_ARTIFACT_BUCKET,
            ", ".join(orphans),
        )


# The line `abortOnFailedAssertion` writes to stderr in fuzzer builds (`src/Common/Exception.cpp`) before a
# LOGICAL_ERROR or `chassert` aborts: the PID, the thread and the escaped message on one line.
LOGICAL_ERROR_MESSAGE = re.compile(r'^==(\d+)== Logical error in thread (\d+): (".*")$')


def process_error(output_log: Path, fuzzer_result_dir: Path) -> list:
    ERROR = r"^==(\d+)==\s?ERROR: (\S+): (.*)"
    # UBSan reports have no `==PID==ERROR` header: "<file>:<line>:<column>: runtime error: <message>"
    UBSAN_ERROR = r"^(\S+:\d+:\d+): runtime error: (.*)"
    # The next attempt of a merge also ends a report: the process that printed it is gone.
    ERROR_END = r"^(?:SUMMARY: |MERGE-OUTER: attempt )"
    error_source = ""
    error_reason = ""
    test_unit = ""
    trace_file = ""
    stack_trace = []
    TEST_UNIT_LINE = (
        r"^artifact_prefix='.*'; Test unit written to ((?:(?!slow-unit-).)+)$"
    )
    error_info = []  # [(error_source, error_reason, test_unit, trace_file), ...]
    is_error = False

    # The last `LOGICAL_ERROR_MESSAGE` line of each process, and the one of the current report.
    messages = {}
    message = ""

    with open(output_log, "r", encoding="utf-8", errors="replace") as file:
        for line in file:
            line = line.rstrip("\n")

            match = re.search(TEST_UNIT_LINE, line)
            if match:
                test_unit = os.path.basename(match.group(1))
                trace_file = f"{test_unit}.trace"
                trace_path = f"{fuzzer_result_dir}/{trace_file}"

                # libFuzzer writes a timeout unit before its own report, so a finished report is not its stack.
                if not is_error and len(stack_trace) > 0 and not test_unit.startswith(("timeout-", "mini-timeout-")):
                    with open(trace_path, "w", encoding="utf-8") as tracef:
                        tracef.write("\n".join(([message] if message else []) + stack_trace))
                    error_info.append(
                        (error_source, error_reason, test_unit, trace_file)
                    )
                    # reset for next error
                    error_source = ""
                    error_reason = ""
                    test_unit = ""
                    trace_file = ""
                    stack_trace = []
                    message = ""
                continue

            # A header inside an unfinished report: another error interrupted it, and the header starts its own report.
            if is_error and not re.search(ERROR, line):
                match = re.search(ERROR_END, line)
                if match:
                    is_error = False
                    # The last line of the report names the sanitizer's own type of the error.
                    stack_trace.append(line)
                    if test_unit:
                        trace_path = f"{fuzzer_result_dir}/{trace_file}"
                        with open(trace_path, "w", encoding="utf-8") as tracef:
                            tracef.write("\n".join(([message] if message else []) + stack_trace))
                        error_info.append(
                            (error_source, error_reason, test_unit, trace_file)
                        )
                        # reset for next error
                        error_source = ""
                        error_reason = ""
                        test_unit = ""
                        trace_file = ""
                        stack_trace = []
                        message = ""
                    continue
                stack_trace.append(line)
                continue

            match = re.search(ERROR, line)
            if match:
                # A report that no test unit followed did not stop the fuzzer (a UBSan report in code compiled
                # to recover from it), so it is not the stack of the crash that follows.
                stack_trace = [line]
                error_source = match.group(2)
                error_reason = match.group(3)
                # Only a line of the same process: another process cannot have caused this report.
                message = messages.get(match.group(1), "")
                is_error = True
                continue

            match = re.search(UBSAN_ERROR, line)
            if match:
                stack_trace = [line]
                error_source = "UndefinedBehaviorSanitizer"
                error_reason = f"{match.group(2)} at {match.group(1)}"
                message = ""
                is_error = True
                continue

            match = LOGICAL_ERROR_MESSAGE.match(line)
            if match:
                messages[match.group(1)] = line

    return error_info


def read_status(status_path: Path):
    result = []
    with open(status_path, "r", encoding="utf-8") as file:
        for line in file:
            result.append(line.rstrip("\n"))
    return result


def read_stats(stats_path: Path) -> dict:
    if not stats_path.exists():
        return {}
    with open(stats_path, "r", encoding="utf-8") as file:
        return json.load(file)


# `contrib/CMakeLists.txt` compiles only the third-party libraries to recover from UBSan reports.
THIRD_PARTY_LOCATION = re.compile(r"(?:^|/)contrib/")
UBSAN_STATE_SUFFIXES = {
    "interrupted": " (interrupted by another error)",
    "fatal": " (stopped the process)",
}


def ubsan_report_lines(tsv_path: Path, stopped: str):
    """Report lines for the UBSan reports that `runner.py` collected, and the locations of those in ClickHouse code."""
    recovered = 0
    interrupted = 0
    lines = []
    own_code = []
    with open(tsv_path, "r", encoding="utf-8") as file:
        next(file)
        for row in file:
            location, state, _, message, _ = row.rstrip("\n").split("\t")
            if THIRD_PARTY_LOCATION.search(location):
                # A `fatal` one is already listed as a finding.
                recovered += state == "recovered"
                interrupted += state == "interrupted"
            else:
                own_code.append(location)
                lines.append(f"UBSan report in ClickHouse code{UBSAN_STATE_SUFFIXES.get(state, '')}: {location}: {message}")
    if interrupted:
        lines.insert(0, f"UBSan reports in third-party code interrupted by another error before their summary: {interrupted} locations, see {tsv_path.name}")
    if recovered:
        lines.insert(0, f"UBSan reports in third-party code (did not stop the {stopped}): {recovered} locations, see {tsv_path.name}")
    return lines, own_code


def format_fuzzing_stats(stats: dict) -> list:
    """Turn the numbers `runner.py` scraped out of the libFuzzer output into report lines.

    Without these the report only says OK or FAIL, so a target that spends its
    whole budget replaying its corpus, or that stopped executing inputs at all,
    is indistinguishable from a healthy one.
    """
    lines = []

    last = stats.get("last", {})
    if last:
        summary = [f"executed {last.get('executed', 0)} inputs"]
        for key in ("exec/s", "cov", "ft", "corp", "rss"):
            if key in last:
                summary.append(f"{key}: {last[key]}")
        lines.append(", ".join(summary))

    input_files = stats.get("input_files", {})
    if input_files:
        lines.append(
            "input directories: "
            + ", ".join(f"{name} ({count} files)" for name, count in input_files.items())
        )

    inited = stats.get("inited", {})
    total = last.get("executed", 0)
    if inited and total:
        replayed = inited.get("executed", 0)
        lines.append(
            f"replaying the initial corpus took {replayed} of {total} executed inputs "
            f"({replayed * 100 // total}%), leaving {total - replayed} mutations"
        )

    before = stats.get("corpus_size_before")
    after = stats.get("corpus_size_after")
    if before is not None and after is not None:
        lines.append(
            f"{stats.get('new_units', 0)} new corpus units ({before} -> {after})"
        )

    return lines


def format_minimization_stats(stats: dict) -> list:
    if not stats:
        return []
    return [
        "corpus {} -> {} units ({}%), processed {}, not processed {}".format(
            stats.get("original_corpus_size"),
            stats.get("minimized_corpus_size"),
            stats.get("reduction_percent"),
            stats.get("processed"),
            stats.get("not_processed"),
        )
    ]


# A line of the report of a failed target that names one failure, stable across nights, so
# that `ci/jobs/scripts/libfuzzer_notify.py` can tell a new failure from a known one by the
# history of these lines in CI DB.
FINGERPRINT_PREFIX = "fingerprint: "
FINGERPRINT_FRAMES = 3
REPORT_HEADER = re.compile(r"^==\d+==\s?ERROR: (\S+): (.*)")
UBSAN_HEADER = re.compile(r"^(\S+:\d+:\d+): runtime error: (.*)")
# The crash report of the server of the targets that embed `clickhouse local` (`SignalHandlers.cpp`).
SERVER_HEADER = re.compile(r"^\(version .*\) \(from thread (\d+)\) Received signal (\d+) ")
SERVER_FAULT_INFO = "########## Short fault info ############"
SERVER_REPORT_SEPARATOR = "########################################"
REPORT_SUMMARY = re.compile(r"^SUMMARY: (\S+): (\S+)")
# The message of a fatal `std::logic_error` (`getCurrentExceptionMessageAndPattern`), escaped: the stack of the throw.
STD_EXCEPTION_MESSAGE = re.compile(
    r"^std::exception\. Code: \d+, type: (.+?), e\.what\(\) = (.*?)"
    r"(?:, Stack trace(?: \(when copying this message, always include the lines below\))?:\\n\\n(.*))?$"
)
# ` (version <version>[ (official build)])` after `e.what()` of a message without the stack of the throw.
VERSION_SUFFIX = re.compile(r" \(version [^()]*(?:\([^()]*\))?\)$")
# `#N 0x<address> [in <function>] [<location>]`, location = a path with `:line[:column]` or `(<binary>+0x...)`.
SANITIZER_FRAME = re.compile(r"^\s*#\d+\s+0x[0-9a-fA-F]+\s(.*)$")
FRAME_BINARY = re.compile(r"\s*\([^()\s]+\+0x[0-9a-fA-F]+\)(?:\s+\(BuildId: [0-9a-fA-F]+\))?$")
FRAME_PATH = re.compile(r"(?:^|\s)([^\s()<>]*[/.][^\s()<>]*?\.\w+(?::\d+){0,2})$")
# `N. [<path>:<line>[:<column>]: ]<function> @ 0x<address>`
SERVER_FRAME = re.compile(r"^\d+\. (?:(\S+?):(\d+)(?::\d+)?: )?(.+?) @ 0x[0-9a-fA-F]+$")
# `N.M. inlined from <path>:<line>[:<column>]: <function>`, printed before the frame `N.` it is inlined into.
SERVER_INLINE_FRAME = re.compile(r"^\d+\.\d+\. (?:inlined from )?(?:(\S+?):(\d+)(?::\d+)?: )?(.+)$")
# Any frame line of the server report, also `N. ?` of a frame without a symbol and an address.
SERVER_FRAME_LINE = re.compile(r"^\d+\.(?:\d+\.)? ")
REPOSITORY_PATH_PREFIX = re.compile(r"^(?:\.clickhouse-source/|/(?:[^/]+/)*?(?=(?:src|programs|base|contrib|utils)/))")
CLICKHOUSE_PATH_PREFIXES = ("src/", "programs/", "base/base/")
# Files of the exception, the allocator and `assert_cast`: the same for every report, never the place of the error.
SKIPPED_CLICKHOUSE_FILES = tuple(
    f"src/Common/{name}.{ext}"
    for name in ("Exception", "Allocator", "AllocatorWithMemoryTracking", "assert_cast")
    for ext in ("h", "cpp")
)
EXCEPTION_CPP_FUNCTIONS = (
    "DB::Exception::",
    "DB::getCurrentExceptionMessage",
    "DB::tryLogCurrentException",
    "DB::tryLogException",
)
TEMPLATE_ARGUMENTS = re.compile(r"(?<!operator)(?<!operator<)<[^<>]*>")
ANONYMOUS_NAMESPACE = "(anonymous namespace)"
ANONYMOUS_NAMESPACE_KEPT = "{anonymous namespace}"
CLICKHOUSE_FUNCTION = re.compile(r"^DB::(?:\w+|\(anonymous namespace\))(?:::(?:\w+|\(anonymous namespace\)))*$")
SANITIZER_NAMES = {
    "AddressSanitizer": "ASan",
    "UndefinedBehaviorSanitizer": "UBSan",
    "LeakSanitizer": "LSan",
    "MemorySanitizer": "MSan",
}
SUMMARY_MESSAGE_LENGTH = 300
# libFuzzer reports whose stack shows wherever the target happened to be, not a cause.
STACKLESS_LIBFUZZER_REPORTS = ("timeout", "out-of-memory", "fuzz", "rss")


def repository_path(path: str) -> str:
    return REPOSITORY_PATH_PREFIX.sub("", path)


def function_name(function: str) -> str:
    """The function without its template arguments, from `DB::` when present, cut at the first `(`."""
    function = re.sub(r"^\w+_LLVMFuzzerTestOneInput\b", "LLVMFuzzerTestOneInput", function.strip())
    function = function.replace(", DB::", "").replace(ANONYMOUS_NAMESPACE, ANONYMOUS_NAMESPACE_KEPT)
    while (stripped := TEMPLATE_ARGUMENTS.sub("", function)) != function:
        function = stripped
    head = function.split("(", 1)[0]
    last = head.rfind(" DB::")
    if last != -1 and not head[:last].endswith("operator"):
        function = function[last + 1 :]
    elif not function.startswith("DB::") and " DB::" in function:
        function = function[function.find(" DB::") + 1 :]
    name = function.split("(", 1)[0].strip()
    if function[len(name) :].startswith("()") and name.endswith("operator"):
        name += "()"
    return name.replace(ANONYMOUS_NAMESPACE_KEPT, ANONYMOUS_NAMESPACE)


def parse_frame(line: str):
    """(function name, repository path with `:line`) of a frame line of a report, or None for another line."""
    match = SANITIZER_FRAME.match(line)
    if match:
        rest = FRAME_BINARY.sub("", match.group(1).strip())
        function = rest
        path = ""
        location = FRAME_PATH.search(rest)
        if location:
            function = rest[: location.start(1)]
            path = repository_path(location.group(1))
        function = function.strip()
        if function.startswith("in "):
            function = function[len("in ") :]
        return function_name(function), re.sub(r"^([^:]+:\d+):\d+$", r"\1", path)
    match = SERVER_FRAME.match(line)
    if match:
        path = f"{repository_path(match.group(1))}:{match.group(2)}" if match.group(1) else ""
        return function_name(match.group(3)), path
    match = SERVER_INLINE_FRAME.match(line)
    if match:
        path = f"{repository_path(match.group(1))}:{match.group(2)}" if match.group(1) else ""
        return function_name(match.group(3)), path
    return None


def is_clickhouse_frame(function: str, path: str) -> bool:
    if path:
        file = path.split(":", 1)[0]
        return file.startswith(CLICKHOUSE_PATH_PREFIXES) and file not in SKIPPED_CLICKHOUSE_FILES
    return (
        CLICKHOUSE_FUNCTION.match(function) is not None
        and function != "DB::abortOnFailedAssertion"
        and not function.startswith(EXCEPTION_CPP_FUNCTIONS)
    )


def abort_kind(functions: list) -> str:
    """LOGICAL_ERROR, `std::logic_error` or `chassert` when the stack shows the abort of `abortOnFailedAssertion`."""
    if "DB::Exception::handleErrorCode" in functions:
        return "LOGICAL_ERROR"
    if "DB::getCurrentExceptionMessageAndPattern" in functions:
        return "std::logic_error"
    if "DB::abortOnFailedAssertion" in functions:
        return "chassert"
    return ""


def describe_failure(target: str, report: str):
    """(summary, fingerprint) of a report in a `.trace` file of `process_error` or of `server_crash_report`.

    summary = `<kind>[: <message>][ at <function>[ (<path>:<line>)]]`, the first line of the row of a red target.
    fingerprint = `<target>: <kind>[ in <the first FINGERPRINT_FRAMES ClickHouse frames>]`, stable across nights,
    so that `ci/jobs/scripts/libfuzzer_notify.py` can tell a new failure from a known one.
    """
    lines = report.splitlines()
    message = ""
    if lines:
        match = LOGICAL_ERROR_MESSAGE.match(lines[0])
        if match:
            # Shown escaped as printed, so that a message is always one line.
            message = match.group(3)[1:-1]
            lines = lines[1:]

    tool = reason = summary_tool = summary_type = ubsan_path = signal = ""
    header = lines[0] if lines else ""
    if match := REPORT_HEADER.match(header):
        tool, reason = match.group(1), match.group(2)
    elif match := UBSAN_HEADER.match(header):
        tool, reason = "UndefinedBehaviorSanitizer", match.group(2)
        ubsan_path = re.sub(r":\d+$", "", repository_path(match.group(1)))
    elif match := SERVER_HEADER.match(header):
        signal = match.group(2)

    frames = []
    for line in lines[1:]:
        if match := REPORT_SUMMARY.match(line):
            summary_tool, summary_type = match.group(1), match.group(2)
        elif frame := parse_frame(line):
            frames.append(frame)
    functions = [function for function, _ in frames]

    if tool and tool != "libFuzzer":
        # The reason without the addresses and the location, which differ from run to run.
        cut_reason = re.split(r" on address | at pc | \(| at (?=\S*/)", reason, maxsplit=1)[0]
        error_type = summary_type if summary_tool == tool else cut_reason
        kind = f"{SANITIZER_NAMES.get(tool, tool)} {error_type}"
        message = cut_reason if cut_reason != error_type else ""
    else:
        if tool == "libFuzzer":
            kind = (abort_kind(functions) or reason) if reason == "deadly signal" else reason
        elif signal:
            kind = abort_kind(functions) or f"signal {signal}"
        else:
            kind = "crash"
        from_std_exception = kind == "std::logic_error"
        if from_std_exception and (match := STD_EXCEPTION_MESSAGE.match(message)):
            kind, message = match.group(1), VERSION_SUFFIX.sub("", match.group(2))
            if match.group(3) is not None:
                exception_frames = [f for f in (parse_frame(piece) for piece in match.group(3).split("\\n")) if f]
                if any(is_clickhouse_frame(function, path) for function, path in exception_frames):
                    frames = exception_frames
        # The message of the abort belongs to a LOGICAL_ERROR, `chassert` or `std::logic_error` only.
        if kind not in ("LOGICAL_ERROR", "chassert") and not from_std_exception:
            message = ""

    clickhouse_frames = []
    for index, (function, path) in enumerate(frames):
        if not is_clickhouse_frame(function, path):
            continue
        if index == 0 and ubsan_path.startswith(CLICKHOUSE_PATH_PREFIXES):
            # The location of the runtime error is the one of the first frame, with the line.
            path = ubsan_path
        if not clickhouse_frames or clickhouse_frames[-1][0] != function:
            clickhouse_frames.append((function, path))

    summary = kind
    if message:
        summary += f": {message[:SUMMARY_MESSAGE_LENGTH]}"
    if clickhouse_frames:
        function, path = clickhouse_frames[0]
        summary += f" at {function}" + (f" ({path})" if path else "")

    if tool == "libFuzzer" and reason.split(" ", 1)[0].rstrip(":;,") in STACKLESS_LIBFUZZER_REPORTS:
        fingerprint = f"{target}: {reason.split(' ', 1)[0].rstrip(':;,')}"
    elif clickhouse_frames:
        names = " < ".join(function for function, _ in clickhouse_frames[:FINGERPRINT_FRAMES])
        fingerprint = f"{target}: {kind} in {names}"
    else:
        fingerprint = f"{target}: {kind}"
    return summary, fingerprint


def server_crash_report(out_txt: str):
    """The crash report of the embedded server in `out.txt` as one report text, or None.

    The server's own crash handler runs before libFuzzer's, so no test unit is written for it. The report is the
    signal line after the last `Short fault info` marker, the `LOGICAL_ERROR_MESSAGE` line of the same thread before
    it, and the symbolized frames of the full report that follows.
    """
    lines = out_txt.splitlines()
    anchor = None
    for index in range(len(lines) - 1):
        if lines[index] == SERVER_FAULT_INFO and SERVER_HEADER.match(lines[index + 1]):
            anchor = index
    if anchor is None:
        return None
    header = lines[anchor + 1]
    thread = SERVER_HEADER.match(header).group(1)
    report = [header]
    for line in reversed(lines[:anchor]):
        match = LOGICAL_ERROR_MESSAGE.match(line)
        if match and match.group(2) == thread:
            report.insert(0, line)
            break
    index = anchor + 2
    while index < len(lines) and lines[index] != SERVER_REPORT_SEPARATOR:
        index += 1
    while index < len(lines) and not lines[index].startswith("Stack trace: "):
        index += 1
    index += 1
    while index < len(lines) and SERVER_FRAME_LINE.match(lines[index]):
        report.append(lines[index])
        index += 1
    return "\n".join(report)


# The first line of a report in `logical_errors.txt`: the escaped format string, and a note if no stack follows.
LOGICAL_ERROR_REPORT = re.compile(r'^LOGICAL_ERROR, the fuzzer continues: "(.*)"(.*)$')
# More than `FINGERPRINT_FRAMES`: the first frames can be a check that many functions share.
LOGICAL_ERROR_FRAMES = 5


def describe_logical_errors(target: str, reports_path: Path) -> list:
    """(summary, fingerprint) of each different LOGICAL_ERROR that `runner.py` collected, like `describe_failure`."""
    reports = []  # [(format_string, note, frames), ...]
    with open(reports_path, "r", encoding="utf-8") as file:
        for line in file:
            line = line.rstrip("\n")
            match = LOGICAL_ERROR_REPORT.match(line)
            if match:
                reports.append((match.group(1), match.group(2), []))
                continue
            frame = parse_frame(line)
            if frame and is_clickhouse_frame(*frame):
                frames = reports[-1][2]
                if not frames or frames[-1][0] != frame[0]:
                    frames.append(frame)

    errors = []
    for format_string, note, frames in reports:
        summary = f"LOGICAL_ERROR: {format_string}"
        fingerprint = f"{target}: LOGICAL_ERROR"
        if frames:
            functions = [function for function, _ in frames]
            fingerprint += f" in {' < '.join(functions[:FINGERPRINT_FRAMES])}"
            if frames[0][1]:
                functions[0] += f" ({frames[0][1]})"
            summary += f" at {' < '.join(functions[:LOGICAL_ERROR_FRAMES])}"
        else:
            summary += note or " in an unknown function"
        errors.append((summary, fingerprint))
    return list(dict.fromkeys(errors))


def add_failure_fingerprints(test_results: list, result_path: Path) -> None:
    """Start the report of every failed fuzzing target with a line per failure, and end it with its fingerprints."""
    by_name = {result.name: result for result in test_results}
    for fuzzer_result_dir in result_path.glob("*.results"):
        target = fuzzer_result_dir.stem
        result = by_name.get(target)
        if result is None or result.status not in (Result.Status.FAIL, Result.Status.ERROR):
            continue
        summaries = []
        fingerprints = []
        info = result.info
        logical_errors_path = fuzzer_result_dir / "logical_errors.txt"
        logical_errors = (
            describe_logical_errors(target, logical_errors_path) if logical_errors_path.exists() else []
        )
        if result.status == Result.Status.ERROR:
            fingerprints.append(f"{target}: exited without a finding")
        else:
            reports = [
                trace_path.read_text(encoding="utf-8", errors="replace")
                for trace_path in sorted(fuzzer_result_dir.glob("*.trace"))
                # Traces of the corpus minimization belong to its own report row.
                if not trace_path.name.startswith("mini-")
            ]
            out_path = fuzzer_result_dir / "out.txt"
            if not reports and out_path.exists():
                report = server_crash_report(out_path.read_text(encoding="utf-8", errors="replace"))
                if report is not None:
                    reports.append(report)
                    info = info.replace(
                        NO_STACK_TRACES_MSG,
                        "No libFuzzer report: the embedded server's report of the fatal signal in out.txt is summarized above",
                    )
            for report in reports:
                summary, fingerprint = describe_failure(target, report)
                if summary not in summaries:
                    summaries.append(summary)
                if fingerprint not in fingerprints:
                    fingerprints.append(fingerprint)
            # A target that ran to the end has no report: a UBSan report or a LOGICAL_ERROR failed it.
            if (
                not fingerprints
                and FINGERPRINT_PREFIX not in info
                and (not logical_errors or NO_STACK_TRACES_MSG in info)
            ):
                fingerprints.append(f"{target}: failed without a stack trace")
        for summary, fingerprint in logical_errors:
            summaries.append(summary)
            if fingerprint not in fingerprints:
                fingerprints.append(fingerprint)
        if not fingerprints:
            continue
        result.info = "\n".join(summaries + ([info] if info else []))
        result.set_info("\n".join(FINGERPRINT_PREFIX + f for f in fingerprints))


def process_results(result_path: Path):
    test_results = []
    oks = 0
    errors = 0
    fails = 0
    for fuzzer_result_dir in result_path.glob("*.results"):
        fuzzer = fuzzer_result_dir.stem

        # Process corpus minimization results
        file_path_status_mini = fuzzer_result_dir / "status_mini.txt"

        if file_path_status_mini.exists():
            file_path_out_mini = fuzzer_result_dir / "out_mini.txt"
            file_path_stdout_mini = fuzzer_result_dir / "stdout_mini.txt"

            raw_logs = []
            log_files = []

            status_mini = read_status(file_path_status_mini)
            result = Result(
                f"{fuzzer} corpus minimization",
                status_mini[0],
                duration=float(status_mini[2]),
            )

            raw_logs += format_minimization_stats(
                read_stats(fuzzer_result_dir / "stats_mini.txt")
            )

            if file_path_out_mini.exists():
                log_files.append(str(file_path_out_mini))
            if file_path_stdout_mini.exists():
                log_files.append(str(file_path_stdout_mini))

            if status_mini[0] == "ERROR":
                errors += 1
                raw_logs.append("Corpus minimization FAILED.")
            else:
                oks += 1

            if file_path_out_mini.exists():
                err = process_error(file_path_out_mini, fuzzer_result_dir)
                # A merge restarts its inner process after a crash, so a unit can be reported once per attempt.
                err = list({e[2]: e for e in err}.values())
                if len(err):
                    raw_logs.append(
                        "Possible regressions:"
                        if status_mini[0] == "ERROR"
                        else "Regressions:"
                    )
                    for line in err:
                        raw_logs.append("\t".join(s for s in line))

            file_path_ubsan_mini = fuzzer_result_dir / "ubsan_reports_mini.tsv"
            if file_path_ubsan_mini.exists():
                lines, own_code = ubsan_report_lines(file_path_ubsan_mini, "minimization")
                raw_logs += lines
                log_files.append(str(file_path_ubsan_mini))
                if own_code and result.status == Result.Status.OK:
                    result.set_status(Result.Status.FAIL)
                    oks -= 1
                    fails += 1

            file_path_logical_errors_mini = fuzzer_result_dir / "logical_errors_mini.txt"
            if file_path_logical_errors_mini.exists():
                raw_logs += [summary for summary, _ in describe_logical_errors(fuzzer, file_path_logical_errors_mini)]
                raw_logs.append(f"The stacks and inputs of the LOGICAL_ERRORs are in {file_path_logical_errors_mini.name}")
                log_files.append(str(file_path_logical_errors_mini))
                if result.status == Result.Status.OK:
                    result.set_status(Result.Status.FAIL)
                    oks -= 1
                    fails += 1

            # Collect all crash, timeout and trace files
            for file in list(fuzzer_result_dir.glob("mini-crash-*")):
                log_files.append(str(file))
            for file in list(fuzzer_result_dir.glob("mini-timeout-*")):
                log_files.append(str(file))
            for file in list(fuzzer_result_dir.glob("mini-slow-unit-*")):
                log_files.append(str(file))
            for file in list(fuzzer_result_dir.glob("mini-oom-*")):
                log_files.append(str(file))

            result.set_info("\n".join(raw_logs))
            result.set_files(log_files)
            test_results.append(result)

        # Process fuzzing results
        raw_logs = []
        log_files = []

        file_path_status = fuzzer_result_dir / "status.txt"
        file_path_out = fuzzer_result_dir / "out.txt"
        file_path_stdout = fuzzer_result_dir / "stdout.txt"

        if not file_path_status.exists():
            # A corpus minimization run: there is no fuzzing result to report.
            continue

        status = read_status(file_path_status)
        result = Result(fuzzer, status[0], duration=float(status[2]))

        raw_logs += format_fuzzing_stats(read_stats(fuzzer_result_dir / "stats.txt"))

        if file_path_out.exists():
            log_files.append(str(file_path_out))
        if file_path_stdout.exists():
            log_files.append(str(file_path_stdout))

        if status[0] == "OK":
            oks += 1
        elif status[0] == "ERROR":
            errors += 1
            raw_logs.append("Fuzzing FAILED.")
        else:
            fails += 1
            if file_path_out.exists():
                err = process_error(file_path_out, fuzzer_result_dir)
                if len(err):
                    raw_logs.append("New findings:")
                    for line in err:
                        raw_logs.append("\t".join(s for s in line))
                else:
                    raw_logs.append(NO_STACK_TRACES_MSG)

        # UBSan reports collected by `runner.py` (`ubsan_reports.tsv`, with a count per location).
        file_path_ubsan = fuzzer_result_dir / "ubsan_reports.tsv"
        if file_path_ubsan.exists():
            lines, own_code = ubsan_report_lines(file_path_ubsan, "fuzzer")
            raw_logs += lines
            # Without the line number, which moves between nights.
            for path in sorted({location.rsplit(":", 2)[0] for location in own_code}):
                raw_logs.append(f"{FINGERPRINT_PREFIX}{fuzzer}: UBSan report in {path}")
            log_files.append(str(file_path_ubsan))
            if own_code and result.status == Result.Status.OK:
                result.set_status(Result.Status.FAIL)
                oks -= 1
                fails += 1

        # The target continued after these errors, but each of them is a finding. `add_failure_fingerprints` lists them.
        file_path_logical_errors = fuzzer_result_dir / "logical_errors.txt"
        if file_path_logical_errors.exists():
            raw_logs.append(f"The stacks and inputs of the LOGICAL_ERRORs are in {file_path_logical_errors.name}")
            log_files.append(str(file_path_logical_errors))
            if result.status == Result.Status.OK:
                result.set_status(Result.Status.FAIL)
                oks -= 1
                fails += 1

        # Collect all crash-, timeout-, slow-unit-, oom- and .trace files
        for file in list(fuzzer_result_dir.glob("crash-*")):
            log_files.append(str(file))
        for file in list(fuzzer_result_dir.glob("timeout-*")):
            log_files.append(str(file))
        for file in list(fuzzer_result_dir.glob("slow-unit-*")):
            log_files.append(str(file))
        for file in list(fuzzer_result_dir.glob("oom-*")):
            log_files.append(str(file))

        result.set_info("\n".join(raw_logs))
        result.set_files(log_files)
        test_results.append(result)

    add_failure_fingerprints(test_results, result_path)
    return [oks, errors, fails, test_results]


def main():
    logging.basicConfig(level=logging.INFO)

    stopwatch = Utils.Stopwatch()

    temp_path = Path(Utils.cwd()) / "ci/tmp"
    temp_path.mkdir(parents=True, exist_ok=True)
    repo_path = Path(Utils.cwd())

    # The check name is accepted for consistency with the other job scripts,
    # which all take it as a positional argument; only the flags are used.
    args = parse_args()
    info = Info()

    temp_path.mkdir(parents=True, exist_ok=True)

    docker_image = DockerImage.get_docker_image(
        "clickhouse/stateless-test"
    ).pull_image()

    is_master = info.pr_number == 0 and info.git_branch == "master"

    fuzzers_path = temp_path
    # Before the corpus download, which drops the corpora of targets that do not exist
    add_single_binary_fuzzers(fuzzers_path)
    add_format_fuzzer_instances(fuzzers_path)
    add_codec_fuzzer_instances(fuzzers_path)
    targets = select_shard(list_fuzzers(fuzzers_path), args.shard)
    logging.info(
        "Shard %s runs %d targets: %s", args.shard, len(targets), " ".join(sorted(targets))
    )
    download_corpus(fuzzers_path, targets)

    for file in os.listdir(fuzzers_path):
        if file.endswith("_fuzzer"):
            os.chmod(fuzzers_path / file, 0o777)
        elif file.endswith("_seed_corpus.zip"):
            seed_corpus_path = fuzzers_path / (
                file.removesuffix("_seed_corpus.zip") + ".in"
            )
            with zipfile.ZipFile(fuzzers_path / file, "r") as zfd:
                zfd.extractall(seed_corpus_path)

    # A minimization run replays an existing corpus, which libFuzzer takes no
    # dictionary for, and is given no release binary to generate one from.
    job_results = []
    if not args.minimize_only:
        job_results.append(
            generate_dictionary(fuzzers_path, repo_path, docker_image)
        )

    result_path = temp_path / "result_path"
    result_path.mkdir(parents=True, exist_ok=True)

    additional_envs = []

    if args.minimize_only:
        timeout = TIMEOUT_MINIMIZATION
        # The merge of the minimization takes the seeds into the corpus where they add coverage.
        deploy_seeds(fuzzers_path)
    else:
        timeout = TIMEOUT_MASTER if is_master else TIMEOUT_PR
    additional_envs.append(f"TIMEOUT={timeout}")

    # Every fuzzer holds its runner thread for the whole run, so anything above
    # this many targets would not start until another one finishes - at a 5 hour
    # budget that doubles the length of the job instead of queueing for minutes.
    additional_envs.append(f"RUNNERS={max(1, len(targets))}")
    # The other targets stay in the directory (the format instances are symlinks to
    # `format_fuzzer`, which may be in another shard), so the runner is told which to run.
    additional_envs.append(f"FUZZER_TARGETS={','.join(sorted(targets))}")

    if args.minimize_only:
        additional_envs.append("MINIMIZE_ONLY=1")
    else:
        # Corpus minimization is a separate scheduled job, so that a fuzzing run
        # always gets its whole budget for fuzzing.
        additional_envs.append("SKIP_MERGE=1")

    run_command = get_run_command(
        fuzzers_path,
        repo_path,
        result_path,
        additional_envs,
        docker_image,
    )
    logging.info("Going to run libFuzzer tests: %s", run_command)

    if Shell.run(run_command) == 0:
        logging.info("Run successfully")
        if is_master:
            logging.info("Uploading corpus - running in master")
            upload_corpus(fuzzers_path, targets)
        else:
            logging.info("Not uploading corpus - running in PR")
            zip_corpus(fuzzers_path)
            subprocess.check_call(f"ls -al {fuzzers_path}/corpus/", shell=True)
    else:
        logging.info("Run failed")

    results = process_results(result_path)
    job_results += results[3]

    Result.create_from(
        results=job_results,
        stopwatch=stopwatch,
        info=f"OK: {results[0]}, ERROR: {results[1]}, FAIL: {results[2]}",
    ).complete_job()


if __name__ == "__main__":
    main()
