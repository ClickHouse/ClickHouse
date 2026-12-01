"""Run the macOS fast test inside a throwaway Tart VM on the runner host.

The VM is cloned from the provisioned image (`macos_vm.ensure_golden`, built once per host and tool
set), gets the checkout at the same absolute path so the result file's artifact paths stay valid,
runs `fast_test_darwin.sh`, returns `ci/tmp` to the host for praktika to report, and is deleted.
"""

import os
import shlex
import subprocess
import sys
import time
from pathlib import Path

from ci.jobs.scripts import macos_vm

REPO = Path.cwd()
DIAGNOSTIC_REPORTS = "/Library/Logs/DiagnosticReports"
DIAGNOSTIC_TESTS = ["--test", "04105_limit_by_into_sort_explain", "01883_with_grouping_sets", "03633_mv_squash_parallel_inserts", "02350_views_max_insert_threads", "05404_http_error_body_presigned_credentials_scrubbed", "05044_url_glob_schema_cache_after_first_batch", "05232_url_function_parquet_soft_cancel"]
# Host-specific variables; everything else (praktika's job context, secrets) is forwarded.
NOT_FORWARDED = {"HOME", "USER", "LOGNAME", "SHELL", "PATH", "PWD", "OLDPWD", "TMPDIR", "TART_HOME"}


def guest_env():
    lines = [
        f"export {k}={shlex.quote(v)}"
        for k, v in os.environ.items()
        if k not in NOT_FORWARDED and not k.startswith(("SSH_", "XPC_", "__CF")) and k.isidentifier()
    ]
    return "\n".join(lines + [f"export PATH={shlex.quote(macos_vm.GUEST_PATH)}"])


def main():
    golden = macos_vm.ensure_golden()
    vm = macos_vm.VM.clone(golden, f"job-ft-{int(time.time())}")
    vm.start()
    vm.ssh(f"sudo mkdir -p {shlex.quote(str(REPO))} && sudo chown {macos_vm.GUEST_USER} {shlex.quote(str(REPO))}")
    vm.ssh(f"sudo rm -rf {DIAGNOSTIC_REPORTS}/*")
    ch = f"{REPO}/ci/tmp/build/programs/self-extracting/clickhouse"
    query = (
        "SELECT name, value FROM system.settings WHERE name IN ('max_threads', 'max_insert_threads') FORMAT TSV; "
        "SELECT getSetting('max_threads') FORMAT TSV; "
        "EXPLAIN PIPELINE SELECT number % 10 AS k, sum(number) FROM numbers_mt(1000000) GROUP BY k ORDER BY k SETTINGS max_threads = 8 FORMAT TSV"
    )
    subprocess.run(f"chmod +x {shlex.quote(ch)}; echo '=== host'; sysctl -n hw.ncpu; {shlex.quote(ch)} local -q {shlex.quote(query)} 2>&1 | head -40", shell=True)
    macos_vm.log("copying the checkout and job inputs into the VM")
    vm.rsync(f"{REPO}/", str(REPO), excludes=["ci/tmp/run*", "ci/tmp/job.log"])
    vm.ssh(f"chmod +x {shlex.quote(ch)}; echo '=== guest'; sysctl -n hw.ncpu; {shlex.quote(ch)} local -q {shlex.quote(query)} 2>&1 | head -40", check=False)
    rc = vm.ssh(f"set -e\n{guest_env()}\ncd {shlex.quote(str(REPO))}\nset +e\n./ci/jobs/scripts/fast_test_darwin.sh {shlex.join(sys.argv[1:] or DIAGNOSTIC_TESTS)}\n", check=False)
    macos_vm.log(f"fast test in the VM exited with {rc}; copying ci/tmp back")
    vm.rsync(f"{REPO}/ci/tmp/", f"{REPO}/ci/tmp", to_guest=False, excludes=["run*", "job.log", "clickhouse_test_group_pid.*", "var/lib/clickhouse"])
    vm.rsync(f"{DIAGNOSTIC_REPORTS}/", DIAGNOSTIC_REPORTS, to_guest=False, includes=["*.ips"], excludes=["*"], sudo=True)
    return rc


if __name__ == "__main__":
    sys.exit(main())
