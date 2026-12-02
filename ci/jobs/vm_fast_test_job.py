"""Run the macOS fast test inside a throwaway Tart VM on the runner host.

The VM is cloned from the provisioned image (`macos_vm.ensure_golden`, built once per host and tool
set), gets the checkout at the same absolute path so the result file's artifact paths stay valid,
runs `fast_test_darwin.sh`, returns `ci/tmp` to the host for praktika to report, and is deleted.
"""

import os
import shlex
import sys
import time
from pathlib import Path

from ci.jobs.scripts import macos_vm
from ci.praktika.info import Info
from ci.praktika.result import Result

REPO = Path.cwd()
DIAGNOSTIC_REPORTS = "/Library/Logs/DiagnosticReports"
# Host-specific variables; everything else (praktika's job context, secrets) is forwarded.
NOT_FORWARDED = {"HOME", "USER", "LOGNAME", "SHELL", "PATH", "PWD", "OLDPWD", "TMPDIR", "TART_HOME"}


# Temporary diagnostic: the Python HTTP server of three tests calls `socket.getfqdn` before it writes its port file.
LOOKUP_MONITOR = (
    "( while true; do s=$(python3 -c 'import socket,time;t=time.time();socket.getfqdn(\"127.0.0.1\");print(round(time.time()-t,2))'); "
    "echo \"$(date +%T) getfqdn $s\"; sleep 3; done ) > ci/tmp/getfqdn.log 2>&1 & MON=$!"
)

RESOLVER_DIAG = r"""echo '=== TEMP-DIAG resolver'; scutil --get HostName; scutil --get LocalHostName; hostname
timeout 60 python3 - <<'PYEOF'
import socket, time
for e in ['socket.gethostbyaddr("127.0.0.1")', 'socket.getnameinfo(("127.0.0.1", 0), 0)', 'socket.getnameinfo(("127.0.0.1", 0), socket.NI_NAMEREQD)',
          'socket.gethostname()', 'socket.getaddrinfo(socket.gethostname(), None)', 'socket.getfqdn("127.0.0.1")']:
    t = time.time()
    try:
        r = eval(e)
    except Exception as x:
        r = repr(x)
    print(f"{time.time() - t:.2f} s {e} -> {r}", flush=True)
PYEOF
s=$(date +%s); timeout 30 dig @192.168.64.1 -x 127.0.0.1 +tries=1 +time=5 | grep -E 'status|SERVER'; echo "dig: $(( $(date +%s) - s )) s"
fqdn() { s=$(date +%s); timeout 60 python3 -c 'import socket;print(socket.getfqdn("127.0.0.1"))'; echo "getfqdn $1: $(( $(date +%s) - s )) s"; }
sudo ifconfig lo0 alias 127.0.0.2 up; fqdn "with a lo0 alias"; sudo ifconfig lo0 -alias 127.0.0.2
sudo scutil --set HostName "$(hostname)"; echo "HostName: $(scutil --get HostName)"
sudo ifconfig lo0 alias 127.0.0.2 up; fqdn "with a lo0 alias and HostName set"; sudo ifconfig lo0 -alias 127.0.0.2
for i in $(seq 2 21); do sudo ifconfig lo0 alias 127.0.0.$i up; done; fqdn "with 20 lo0 aliases"
sudo killall -9 WirelessRadioManagerd; fqdn "after killing WirelessRadioManagerd"; sleep 5; fqdn "5 s after killing WirelessRadioManagerd"
"""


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
    return "\n".join(lines + [f"export PATH={shlex.quote(macos_vm.GUEST_PATH)}"])


def main():
    golden = macos_vm.ensure_golden()
    vm = macos_vm.VM.clone(golden, f"job-ft-{int(time.time())}")
    vm.start()
    vm.ssh(f"sudo mkdir -p {shlex.quote(str(REPO))} && sudo chown {macos_vm.GUEST_USER} {shlex.quote(str(REPO))}")
    vm.ssh(f"sudo rm -rf {DIAGNOSTIC_REPORTS}/*")
    macos_vm.log("copying the checkout and job inputs into the VM")
    vm.rsync(f"{REPO}/", str(REPO), excludes=["ci/tmp/run*", "ci/tmp/job.log"])
    rc = vm.ssh(f"set -e\n{guest_env()}\ncd {shlex.quote(str(REPO))}\nset +e\n{RESOLVER_DIAG}\n{LOOKUP_MONITOR}\n./ci/jobs/scripts/fast_test_darwin.sh {shlex.join(sys.argv[1:])}\nrc=$?\nkill $MON\necho '=== TEMP-DIAG slowest getfqdn(127.0.0.1) lookups'; sort -k3 -rn ci/tmp/getfqdn.log | head -5; echo \"lookups: $(wc -l < ci/tmp/getfqdn.log)\"\nexit $rc\n", check=False)
    macos_vm.log(f"fast test in the VM exited with {rc}; copying ci/tmp back")
    vm.rsync(f"{REPO}/ci/tmp/", f"{REPO}/ci/tmp", to_guest=False, excludes=["run*", "job.log", "clickhouse_test_group_pid.*", "var/lib/clickhouse"])
    vm.rsync(f"{DIAGNOSTIC_REPORTS}/", f"{REPO}/ci/tmp/diagnostic_reports", to_guest=False, includes=["*.ips"], excludes=["*"])
    name = Info().job_name
    if Result.exist(name):
        result = Result.from_fs(name)
        sanitize(result)
        result.dump()
    return rc


if __name__ == "__main__":
    sys.exit(main())
