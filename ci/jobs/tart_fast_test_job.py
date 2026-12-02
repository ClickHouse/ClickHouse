"""Run the macOS fast test inside a throwaway Tart VM on the runner host.

The VM is cloned from the provisioned image (`darwin_tart.ensure_golden`, built once per host and tool
set), gets the checkout at the same absolute path so the result file's artifact paths stay valid,
runs `fast_test_darwin.sh`, returns `ci/tmp` to the host for praktika to report, and is deleted.
"""

import os
import shlex
import sys
import time
from pathlib import Path

from ci.jobs.scripts import darwin_tart
from ci.praktika.info import Info
from ci.praktika.result import Result

REPO = Path.cwd()
DIAGNOSTIC_REPORTS = "/Library/Logs/DiagnosticReports"
# Host-specific variables; everything else (praktika's job context, secrets) is forwarded.
NOT_FORWARDED = {"HOME", "USER", "LOGNAME", "SHELL", "PATH", "PWD", "OLDPWD", "TMPDIR", "TART_HOME"}
# Their Python HTTP server writes its port file after `socket.getfqdn("127.0.0.1")`, which takes 35 s in the VM.
SKIPPED_TESTS = [
    "05044_url_glob_schema_cache_after_first_batch",
    "05232_url_function_parquet_soft_cancel",
    "05404_http_error_body_presigned_credentials_scrubbed",
]


def sanitize(result):
    ci_tmp = (REPO / "ci" / "tmp").resolve()
    result.ext.pop("on_error_hook", None)
    files = [ci_tmp / "diagnostic_reports" / Path(f).name if Path(f).parent == Path(DIAGNOSTIC_REPORTS) else Path(f) for f in result.files]
    result.files = [str(f) for f in files if f.resolve().is_relative_to(ci_tmp)]
    for sub in result.results:
        sanitize(sub)


def guest_env():
    lines = [
        f"export {k}={shlex.quote(v)}"
        for k, v in os.environ.items()
        if k not in NOT_FORWARDED and not k.startswith(("SSH_", "XPC_", "__CF")) and k.isidentifier()
    ]
    return "\n".join(lines + [f"export PATH={shlex.quote(darwin_tart.GUEST_PATH)}"])


def main():
    golden = darwin_tart.ensure_golden()
    guest = darwin_tart.Tart.clone(golden, f"job-ft-{int(time.time())}")
    guest.start()
    guest.ssh(f"sudo mkdir -p {shlex.quote(str(REPO))} && sudo chown {darwin_tart.GUEST_USER} {shlex.quote(str(REPO))}")
    guest.ssh(f"sudo rm -rf {DIAGNOSTIC_REPORTS}/*")
    darwin_tart.log("copying the checkout and job inputs into the VM")
    guest.rsync(f"{REPO}/", str(REPO), excludes=["ci/tmp/run*", "ci/tmp/job.log"])
    args = shlex.join(["--skip", *SKIPPED_TESTS, *sys.argv[1:]])
    rc = guest.ssh(f"set -e\n{guest_env()}\ncd {shlex.quote(str(REPO))}\n./ci/jobs/scripts/fast_test_darwin.sh {args}\n", check=False)
    darwin_tart.log(f"fast test in the VM exited with {rc}; copying ci/tmp back")
    guest.rsync(f"{REPO}/ci/tmp/", f"{REPO}/ci/tmp", to_guest=False, excludes=["run*", "job.log", "clickhouse_test_group_pid.*", "var/lib/clickhouse"])
    guest.rsync(f"{DIAGNOSTIC_REPORTS}/", f"{REPO}/ci/tmp/diagnostic_reports", to_guest=False, includes=["*.ips"], excludes=["*"])
    name = Info().job_name
    if Result.exist(name):
        result = Result.from_fs(name)
        sanitize(result)
        result.dump()
    return rc


if __name__ == "__main__":
    sys.exit(main())
