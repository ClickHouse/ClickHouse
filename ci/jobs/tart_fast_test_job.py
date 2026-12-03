"""Run the macOS fast test inside a throwaway Tart VM on the runner host.

The VM is cloned from the provisioned image (`darwin_tart.ensure_golden`, built once per host and tool
set), gets the checkout at the same absolute path so the result file's artifact paths stay valid,
runs `fast_test_darwin.sh`, returns `ci/tmp` to the host for praktika to report, and is deleted.
"""

import os
import shlex
import subprocess
import sys
import time
from pathlib import Path

from ci.jobs.scripts import darwin_tart
from ci.praktika.info import Info
from ci.praktika.result import Result

REPO = Path.cwd()
DIAGNOSTIC_REPORTS = "/Library/Logs/DiagnosticReports"
# Host-specific variables; everything else (praktika's job context) is forwarded.
NOT_FORWARDED = {"HOME", "USER", "LOGNAME", "SHELL", "PATH", "PWD", "OLDPWD", "TMPDIR", "TART_HOME"}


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
    imds = "http://169.254.169.254/latest"
    probe = (
        f"id=$(curl -s -m 5 -w ' http=%{{http_code}}' {imds}/meta-data/instance-id); echo \"v1 instance-id rc=$? [$id]\"; "
        f"t=$(curl -s -m 5 -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' {imds}/api/token); echo \"v2 token rc=$? length=${{#t}}\"; "
        f"id=$(curl -s -m 5 -w ' http=%{{http_code}}' -H \"X-aws-ec2-metadata-token: $t\" {imds}/meta-data/instance-id); echo \"v2 instance-id rc=$? [$id]\""
    )
    darwin_tart.log("IMDS probe on the host:")
    subprocess.run(["bash", "-c", probe], check=False)
    darwin_tart.log("IMDS probe in the VM:")
    guest.ssh(probe, check=False)
    # Without `-f` any HTTP answer, a `401` of IMDSv2 included, exits 0; 7 and 28 are the only "no connection" codes.
    rc = guest.ssh(f"curl -s -m 5 -o /dev/null {imds}/meta-data/", check=False)
    assert rc in (7, 28), f"curl in the VM to the EC2 instance metadata at {imds} exited with {rc}, not with 7 or 28 (no connection)"
    guest.ssh(f"sudo mkdir -p {shlex.quote(str(REPO))} && sudo chown {darwin_tart.GUEST_USER} {shlex.quote(str(REPO))}")
    guest.ssh(f"sudo rm -rf {DIAGNOSTIC_REPORTS}/*")
    darwin_tart.log("copying the checkout and job inputs into the VM")
    guest.rsync(f"{REPO}/", str(REPO), excludes=["ci/tmp/run*", "ci/tmp/job.log"])
    rc = guest.ssh(f"set -e\n{guest_env()}\ncd {shlex.quote(str(REPO))}\n./ci/jobs/scripts/fast_test_darwin.sh {shlex.join(sys.argv[1:])}\n", check=False)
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
