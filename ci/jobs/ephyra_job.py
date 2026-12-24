"""Ephyra property-based testing of ClickHouse (`tests/ephyra`).

Every harness in `tests/ephyra/harnesses.json` is a Rust binary built with Ephyra
(https://github.com/datadog-labs/ephyra) that generates cases for one family of properties
(TLP and NoREC, optimizer and JOIN algorithm differentials, storage layouts, format round trips,
casts against a reference model, aggregate state algebra, stateful model-based ALTER/merge
sequences, AST formatting round trips, access control, backups, the filesystem cache,
distributed execution, materialized views and dictionaries), checks them against a server
started from the binary under test, and shrinks every failure to a self-contained `case.sql`.

Each harness owns one server (`tests/ephyra/srv.sh`, HTTP 18100+N, TCP 19100+N), so a crash in
one harness does not disturb the others, and up to `--parallel` harnesses run at the same time.

Modes (the job parameter, see `ci/defs/job_configs.py`):
  * nightly   - all harnesses, `--budget` seconds each; alerts about failures not seen in the
                last 30 days through `ci/jobs/scripts/sqlancer_notify.py`.
  * coverage  - all harnesses on the per-test LLVM coverage build, each server started with
                `CLICKHOUSE_COVERAGE_TEST_NAME=ephyra/<harness>` (the file sink of the
                integration tests, which survives crashes and restarts), and exports the covered
                lines to CIDB (`checks_coverage_lines`) like the integration coverage jobs. The pull request
                mode selects harnesses from these lines.
  * pr        - the harnesses whose nightly coverage intersects the changed lines, or whose
                `paths` in the registry match a changed file, plus the changed harnesses.
                A failure that also reproduces with the master build the pull request is based
                on is reported as pre-existing and does not fail the job.

Failures whose fingerprint `<harness>/<signature>` matches a line of
`tests/ephyra/known_failures.tsv` are reported as XFAIL with the issue link.
"""

import argparse
import json
import os
import random
import re
import shutil
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from ci.praktika.info import Info
from ci.praktika.result import Result
from ci.praktika.utils import Shell, Utils

REPO_DIR = Path(Utils.cwd())
TEMP_DIR = REPO_DIR / "ci/tmp"
EPHYRA_DIR = REPO_DIR / "tests/ephyra"
# The harnesses of ClickHouse Cloud code (SharedMergeTree, the shared catalog) live in a cargo
# workspace of their own in the private repository, with the same registry and known failures
# files, so that their crates never touch the public `Cargo.lock`.
EPHYRA_DIRS = [d for d in (EPHYRA_DIR, REPO_DIR / "tests/ephyra_cloud") if (d / "harnesses.json").is_file()]
SRV_SH = EPHYRA_DIR / "srv.sh"
WORK_DIR = TEMP_DIR / "ephyra"
OUTPUT_DIR = WORK_DIR / "out"
TARGET_DIR = WORK_DIR / "target"

COVERAGE_TEST_PREFIX = "ephyra/"
MAX_EXAMPLES_PER_SIGNATURE = 3

# Seconds per harness and the number of harnesses that run at the same time, per mode.
# Every server is limited to 2.5 GB (`srv.sh`), so 8 at a time fit a medium runner.
DEFAULTS = {
    "nightly": {"budget": 2400, "parallel": 8},
    "coverage": {"budget": 600, "parallel": 4},
    "pr": {"budget": 720, "parallel": 6},
}


def parse_args():
    parser = argparse.ArgumentParser(description="Ephyra property-based testing")
    parser.add_argument("--mode", choices=sorted(DEFAULTS), default="")
    parser.add_argument("--budget", type=int, default=0, help="seconds of search per harness")
    parser.add_argument("--parallel", type=int, default=0, help="harnesses at the same time")
    parser.add_argument("--harness", nargs="+", default=[], help="run only these harnesses")
    parser.add_argument("--seed", type=int, default=0, help="base seed, random by default")
    parser.add_argument("--path", default="", help="the clickhouse binary for a local run")
    # Accepted for `praktika run` compatibility, not used.
    parser.add_argument("--test", nargs="*", default=[])
    parser.add_argument("--param", default="")
    parser.add_argument("--count", default=None)
    parser.add_argument("--debug", default=False, action="store_true")
    parser.add_argument("--path_1", default="")
    parser.add_argument("--workers", default=None)
    return parser.parse_args()


def mode_from_job_name(job_name: str) -> str:
    name = job_name.lower()
    if "coverage" in name:
        return "coverage"
    if "targeted" in name:
        return "pr"
    return "nightly"


def load_registry():
    registry = []
    for d in EPHYRA_DIRS:
        for h in json.loads((d / "harnesses.json").read_text())["harnesses"]:
            registry.append({**h, "workspace": d})
    return registry


def load_known_failures():
    known = []
    lines = []
    for d in EPHYRA_DIRS:
        if (d / "known_failures.tsv").is_file():
            lines += (d / "known_failures.tsv").read_text().splitlines()
    for line in lines:
        if not line.strip() or line.startswith("#"):
            continue
        pattern, link, *description = line.split("\t")
        known.append((re.compile(pattern), link, description[0] if description else ""))
    return known


def match_known(known, fingerprint):
    for pattern, link, description in known:
        if pattern.search(fingerprint):
            return link, description
    return None


def find_clickhouse_binary(info: Info, path: str) -> Path:
    candidates = [Path(path)] if path else [TEMP_DIR / "clickhouse"]
    if info.is_local_run and not path:
        candidates += [REPO_DIR / "build/programs/clickhouse"]
    for candidate in candidates:
        if candidate.is_file():
            candidate.chmod(candidate.stat().st_mode | 0o111)
            return candidate.resolve()
    raise FileNotFoundError(f"ClickHouse binary not found in any of {candidates}")


def previous_release_binary(binary: Path) -> str:
    """The newest stable release of the previous minor version, for the cross-version properties.

    The harnesses skip those properties when `CLICKHOUSE_PREV_BIN` is not set, so a failed
    download only narrows the run (and is said in the report), it does not fail the job.
    """
    current = Shell.get_output(f"{binary} local --query 'SELECT version()'").strip()
    if not current:
        return ""
    major, minor = (int(x) for x in current.split(".")[:2])
    arch = "arm64" if os.uname().machine in ("aarch64", "arm64") else "amd64"
    for line in (REPO_DIR / "utils/list-versions/version_date.tsv").read_text().splitlines():
        tag = line.split("\t")[0]
        m = re.match(r"v(\d+)\.(\d+)\.([\d.]+)-(stable|lts)$", tag)
        if not m or (int(m.group(1)), int(m.group(2))) >= (major, minor):
            continue
        version = tag[1:].rsplit("-", 1)[0]
        url = (
            f"https://github.com/ClickHouse/ClickHouse/releases/download/{tag}/"
            f"clickhouse-common-static-{version}-{arch}.tgz"
        )
        prev_dir = WORK_DIR / "prev"
        prev_dir.mkdir(parents=True, exist_ok=True)
        archive = prev_dir / "prev.tgz"
        if not Shell.check(f"curl -sfL --retry 5 -o {archive} {url}", verbose=True):
            return ""
        Shell.check(f"tar -xzf {archive} -C {prev_dir}", verbose=True)
        found = list(prev_dir.glob("*/usr/bin/clickhouse"))
        if found:
            print(f"Previous release for cross-version properties: {version}")
            return str(found[0])
        return ""
    return ""


def build_harnesses(package="", workspaces=None):
    """Builds the harnesses (or one `package`) into `TARGET_DIR/release`.

    The `clickhouse/ephyra-test` image has the toolchain; other images (La Casa Del Dolor runs in
    the integration tests runner) get a minimal one installed under `ci/tmp` first.
    """
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    log = WORK_DIR / "cargo_build.log"
    env = ""
    if not shutil.which("cargo"):
        rust = WORK_DIR / "rust"
        env = f"CARGO_HOME={rust}/cargo RUSTUP_HOME={rust}/rustup PATH={rust}/cargo/bin:$PATH "
        if not Path(f"{rust}/cargo/bin/cargo").is_file() and not Shell.check(
            f"curl -sSf https://sh.rustup.rs | {env} sh -s -- -y --profile minimal --no-modify-path",
            log_file=str(log),
            verbose=True,
        ):
            return False, log
    select = f"-p {package}" if package else ""
    if workspaces is None:
        # The workspace of `package`, or all of them.
        workspaces = sorted({h["workspace"] for h in load_registry() if not package or h["name"] == package})
    ok = True
    for workspace in workspaces:
        ok = ok and Shell.check(
            f"cd {workspace} && {env}CARGO_TARGET_DIR={TARGET_DIR} cargo build --release --locked {select}",
            log_file=str(log),
            verbose=True,
        )
    return ok, log


def findings_results(harness: str, out: Path, known) -> list:
    """One result per failure signature under `<out>/findings`, XFAIL when it is a known failure."""
    results = []
    record = {"out": out}
    for signature, examples in collect_findings(record).items():
        fingerprint = f"{harness}/{signature}"
        examples = examples[:MAX_EXAMPLES_PER_SIGNATURE]
        attach = []
        for k, example in enumerate(examples):
            for f in sorted(example.iterdir()):
                if f.is_file():
                    renamed = out / f"{signature}.{k}.{f.name}"
                    shutil.copyfile(f, renamed)
                    attach.append(renamed)
        detail = ""
        first_detail = examples[0] / "finding.txt"
        if first_detail.is_file():
            detail = first_detail.read_text(errors="replace")[:1500]
        known_issue = match_known(known, fingerprint)
        result = Result(
            name=fingerprint,
            status=Result.Status.XFAIL if known_issue else Result.Status.FAIL,
            info=f"known: {known_issue[0]} {known_issue[1]}\n{detail}" if known_issue else detail,
            files=attach,
        )
        if known_issue and known_issue[0].startswith("https://"):
            result.set_label(Result.Label.ISSUE, link=known_issue[0])
        results.append(result)
    return results


def srv(command: str, server: int, env: dict, lines: int = 0) -> str:
    args = [str(SRV_SH), command, str(server)] + ([str(lines)] if lines else [])
    proc = subprocess.run(args, env=env, capture_output=True, text=True, check=False)
    return proc.stdout + proc.stderr


def collect_coverage_files(server_dir: Path, name: str) -> int:
    """Moves the coverage dumps of a harness's server into the export directory.

    With `CLICKHOUSE_COVERAGE_TEST_NAME` set, the instrumented server writes the coverage of that
    test name to `<log dir>/coverage/<pid>.{lines,indirect_calls}.tsv` at every flush, exit and
    crash (`initCoverageFromEnvironment`), so the restarts a harness does after a crash keep it.
    """
    count = 0
    for dump in sorted((server_dir / "coverage").glob("*.tsv")):
        if dump.stat().st_size:
            shutil.copyfile(dump, WORK_DIR / "coverage" / f"{name}.{dump.name}")
            count += 1
    return count


def run_harness(h, mode, budget, seed, base_env, binaries):
    name, server = h["name"], h["server"]
    out = OUTPUT_DIR / name
    out.mkdir(parents=True, exist_ok=True)
    env = {**base_env, "CH_SERVER": str(server)}
    if not h.get("cross_version", True):
        # The previous public release cannot stand in for this harness's previous version (the
        # Cloud harnesses need a Cloud build), so its cross-version property is off.
        env.pop("CLICKHOUSE_PREV_BIN", None)
    if mode == "coverage":
        env["CLICKHOUSE_COVERAGE_TEST_NAME"] = COVERAGE_TEST_PREFIX + name
    record = {"name": name, "server": server, "seed": seed, "out": out, "error": ""}
    start_log = srv("start", server, env)
    if "up on http" not in start_log and "already up" not in start_log:
        record["error"] = f"server did not start: {start_log[-2000:]}"
        return record
    log = out / "harness.log"
    started = time.time()
    with open(log, "w") as f:
        proc = subprocess.run(
            [str(binaries / name), "search", str(seed), str(budget), str(out)],
            env=env,
            stdout=f,
            stderr=subprocess.STDOUT,
            timeout=budget + 900,
            check=False,
        )
    record["seconds"] = round(time.time() - started)
    if proc.returncode != 0:
        record["error"] = f"harness exited with code {proc.returncode}"
    fatal = srv("log", server, env, 50)
    if fatal.strip():
        record["server_fatal"] = fatal
    record["server_dir"] = WORK_DIR / "srv" / str(server)
    # The server writes the last coverage dump at exit. N+50 is the previous release server of the
    # cross-version properties, which the harness starts itself, as it does
    # `extra_servers` in the registry: the replicas a multi-server harness starts itself.
    for n in [server, server + 50, *h.get("extra_servers", [])]:
        srv("stop", n, env)
    if mode == "coverage":
        record["coverage_files"] = collect_coverage_files(record["server_dir"], name)
        if not record["coverage_files"]:
            record["error"] = (record["error"] + "; no coverage dump").lstrip("; ")
    return record


def collect_findings(record):
    """{signature: [example dirs]} from `<out>/findings/<signature>/<k>/`."""
    findings = {}
    root = record["out"] / "findings"
    if root.is_dir():
        for sig_dir in sorted(root.iterdir()):
            examples = sorted(p for p in sig_dir.iterdir() if p.is_dir())
            if examples:
                findings[sig_dir.name] = examples
    return findings


def recheck_on_base(record, example, base_env, base_binary):
    """True when the failure reproduces with the master build the pull request is based on."""
    case = example / "case.json"
    if not case.is_file():
        case = example / "case.sql"
    env = {**base_env, "CLICKHOUSE_BIN": str(base_binary), "CH_SERVER": str(record["server"])}
    srv("restart", record["server"], env)
    try:
        proc = subprocess.run(
            [str(TARGET_DIR / "release" / record["name"]), "repro", str(case)],
            env=env,
            capture_output=True,
            text=True,
            timeout=900,
            check=False,
        )
        return proc.returncode == 1
    finally:
        srv("stop", record["server"], env)


def select_for_pr(info: Info, registry):
    """Harnesses for the change: covered changed lines, registry paths, changed harness sources."""
    changed = info.get_changed_files() or []
    reasons = {}
    for h in registry:
        prefix = f"{h['workspace'].relative_to(REPO_DIR)}/{h['name']}/"
        if any(f.startswith(prefix) for f in changed):
            reasons.setdefault(h["name"], "harness changed")
    if any(f.startswith("tests/ephyra/chdriver/") or f == "tests/ephyra/srv.sh" for f in changed):
        for h in registry:
            reasons.setdefault(h["name"], "driver changed")
    for h in registry:
        patterns = [re.compile(p) for p in h["paths"]]
        hit = next((f for f in changed if any(p.search(f) for p in patterns)), None)
        if hit:
            reasons.setdefault(h["name"], f"path {hit}")
    try:
        for name, lines in harnesses_covering_changed_lines(info).items():
            reasons.setdefault(name, f"covers {lines} changed line(s)")
    except Exception as e:  # noqa: BLE001 - the path map still selects
        print(f"WARNING: coverage-based selection unavailable: {e}")
    return reasons


def harnesses_covering_changed_lines(info: Info):
    from ci.jobs.scripts.find_tests import Targeting

    targeting = Targeting(info=info)
    changed_lines = targeting.get_changed_lines_from_diff()
    files = {}
    for path, line in changed_lines:
        if path.startswith(("src/", "base/", "programs/")):
            files.setdefault(path, set()).add(int(line))
    if not files:
        return {}
    conditions = []
    for path, lines in sorted(files.items()):
        overlaps = " OR ".join(f"(line_start <= {n} AND line_end >= {n})" for n in sorted(lines)[:200])
        conditions.append(f"(endsWith(file, '{path}') AND ({overlaps}))")
    query = (
        "SELECT substring(test_name, length('ephyra/') + 1) AS harness, uniqExact(file, line_start) "
        "FROM checks_coverage_lines "
        "WHERE check_start_time > now() - INTERVAL 8 DAY "
        "AND startsWith(check_name, 'Ephyra') AND startsWith(test_name, 'ephyra/') "
        f"AND ({' OR '.join(conditions)}) GROUP BY harness FORMAT TSV"
    )
    rows = targeting._ci_db().query(query, log_level="", timeout=120)
    result = {}
    for line in (rows or "").splitlines():
        harness, count = line.split("\t")
        result[harness] = int(count)
    return result


def export_coverage(binary: Path, info: Info, job_name: str):
    from ci.jobs.scripts.cidb_cluster import CIDBCluster
    from ci.jobs.scripts.integration_coverage_export import IntegrationCoverageExporter

    dest = CIDBCluster()
    if not dest.is_ready():
        raise RuntimeError("Coverage destination unavailable")
    IntegrationCoverageExporter(str(binary), str(WORK_DIR / "coverage"), dest, job_name).do()


def main():
    args = parse_args()
    # `praktika run ... --param budget=60,parallel=2,harness=p01_tlp+p06_formats` for local runs.
    for item in filter(None, args.param.split(",")):
        key, _, value = item.partition("=")
        if key == "harness":
            args.harness = value.split("+")
        elif key in ("budget", "parallel", "seed"):
            setattr(args, key, int(value))
        elif key == "mode":
            args.mode = value
        else:
            raise ValueError(f"Unknown --param key [{key}]")
    info = Info()
    sw = Utils.Stopwatch()
    job_name = info.job_name
    mode = args.mode or mode_from_job_name(job_name)
    budget = args.budget or DEFAULTS[mode]["budget"]
    parallel = args.parallel or DEFAULTS[mode]["parallel"]
    seed = args.seed or random.randint(1, 2**31)

    WORK_DIR.mkdir(parents=True, exist_ok=True)
    if OUTPUT_DIR.exists():
        shutil.rmtree(OUTPUT_DIR)
    (WORK_DIR / "coverage").mkdir(exist_ok=True)
    results = []
    files = []

    binary = find_clickhouse_binary(info, args.path)
    Shell.check(f"{binary} --version", verbose=True, strict=True)

    registry = load_registry()
    if args.harness:
        registry = [h for h in registry if h["name"] in args.harness]
    reasons = {h["name"]: "all harnesses" for h in registry}
    if mode == "pr" and not args.harness:
        reasons = select_for_pr(info, registry)
        registry = [h for h in registry if h["name"] in reasons]
        results.append(
            Result(
                name="Selected harnesses",
                status=Result.Status.OK,
                info="\n".join(f"{n}: {r}" for n, r in reasons.items()) or "none",
            )
        )
        if not registry:
            Result.create_from(
                status=Result.Status.SKIPPED,
                info="No harness covers the change",
                results=results,
                stopwatch=sw,
            ).complete_job()
            return

    ok, build_log = build_harnesses(workspaces=sorted({h["workspace"] for h in registry}))
    if not ok:
        Result.create_from(
            status=Result.Status.ERROR,
            info="cargo build of tests/ephyra failed",
            files=[build_log],
            stopwatch=sw,
        ).complete_job()
        return

    env = {
        **os.environ,
        "EPHYRA_HOME": str(WORK_DIR),
        "EPHYRA_SRV": str(SRV_SH),
        "CLICKHOUSE_BIN": str(binary),
    }
    prev = "" if mode == "coverage" else previous_release_binary(binary)
    if prev:
        env["CLICKHOUSE_PREV_BIN"] = prev

    print(
        f"Mode {mode}: {len(registry)} harness(es), {budget} s each, {parallel} at a time, "
        f"base seed {seed}, previous release binary: {prev or 'none'}"
    )
    lock = threading.Lock()
    records = []

    def task(i, h):
        record = run_harness(h, mode, budget, seed + i, env, TARGET_DIR / "release")
        with lock:
            print(f"{h['name']}: done in {record.get('seconds', 0)} s {record['error']}")
            records.append(record)

    with ThreadPoolExecutor(max_workers=parallel) as pool:
        for i, h in enumerate(registry):
            pool.submit(task, i, h)

    known = load_known_failures()
    base_binary = None
    if mode == "pr":
        from ci.jobs.scripts.bugfix_validation import download_master_builds, find_master_builds

        build_type = "arm_release" if os.uname().machine == "aarch64" else "amd_release"
        urls = find_master_builds([build_type])
        if urls:
            base_binary = WORK_DIR / "clickhouse_master"
            download_master_builds(urls, {build_type: str(base_binary)})

    notify_failures = []
    for record in sorted(records, key=lambda r: r["name"]):
        name = record["name"]
        stats_path = record["out"] / "stats.json"
        row_files = [p for p in (stats_path, record["out"] / "harness.log") if p.is_file()]
        if record["error"]:
            results.append(
                Result(name=name, status=Result.Status.ERROR, info=record["error"], files=row_files)
            )
            continue
        findings = collect_findings(record)
        info_lines = [f"seed {record['seed']}, {record.get('seconds', 0)} s, {len(findings)} signature(s)"]
        if "coverage_files" in record:
            info_lines.append(f"{record['coverage_files']} coverage dump file(s)")
        results.append(
            Result(name=name, status=Result.Status.OK, info="\n".join(info_lines), files=row_files)
        )
        findings_by_fingerprint = {f"{name}/{sig}": examples for sig, examples in findings.items()}
        for result in findings_results(name, record["out"], known):
            if (
                result.status == Result.Status.FAIL
                and base_binary
                and recheck_on_base(record, findings_by_fingerprint[result.name][0], env, base_binary)
            ):
                result.status = Result.Status.XFAIL
                result.info = f"also fails with the master build the pull request is based on\n{result.info}"
            results.append(result)
            if result.status == Result.Status.FAIL:
                notify_failures.append(
                    {
                        "fingerprint": result.name,
                        "count": len(findings_by_fingerprint[result.name][:MAX_EXAMPLES_PER_SIGNATURE]),
                        "message_shapes": [result.info.splitlines()[0] if result.info else result.name],
                    }
                )
        if record.get("server_fatal"):
            fingerprint = f"{name}/server_fatal"
            fatal_log = record["out"] / "server_fatal.log"
            fatal_log.write_text(record["server_fatal"])
            err_log = record["server_dir"] / "server.err.log"
            attach = [fatal_log] + ([err_log] if err_log.is_file() else [])
            results.append(
                Result(
                    name=fingerprint,
                    status=Result.Status.FAIL,
                    info=record["server_fatal"][-1500:],
                    files=attach,
                )
            )
            notify_failures.append(
                {
                    "fingerprint": fingerprint,
                    "count": 1,
                    "message_shapes": [record["server_fatal"].strip().splitlines()[-1]],
                }
            )

    if mode == "coverage" and not info.is_local_run:
        try:
            export_coverage(binary, info, job_name)
            results.append(Result(name="Coverage export", status=Result.Status.OK))
        except Exception as e:  # noqa: BLE001
            results.append(Result(name="Coverage export", status=Result.Status.ERROR, info=str(e)))

    if mode == "nightly" and notify_failures:
        findings_json = WORK_DIR / "findings.json"
        findings_json.write_text(
            json.dumps(
                {
                    "findings": sum(f["count"] for f in notify_failures),
                    "distinct_failures": len(notify_failures),
                    "failures": notify_failures,
                }
            )
        )
        Shell.check(
            f"python3 ./ci/jobs/scripts/sqlancer_notify.py --findings {findings_json} "
            f"--job-name '{job_name}' --info 'Ephyra, base seed {seed}'",
            verbose=True,
        )

    files.append(build_log)
    Result.create_from(results=results, stopwatch=sw, files=files).complete_job()


if __name__ == "__main__":
    main()
