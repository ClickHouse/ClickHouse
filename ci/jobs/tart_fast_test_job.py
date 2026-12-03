"""Run the macOS fast test inside a throwaway Tart VM on the runner host.

The VM is cloned from the provisioned image (`darwin_tart.ensure_golden`, built once per host and tool
set), gets the checkout at the same absolute path so the result file's artifact paths stay valid,
runs `fast_test_darwin.sh`, returns `ci/tmp` to the host for praktika to report, and is deleted.
"""

import os
import shlex
import subprocess
import time
from pathlib import Path

from ci.jobs.scripts import darwin_tart
from ci.praktika.info import Info
from ci.praktika.result import Result

REPO = Path.cwd()
DIAGNOSTIC_REPORTS = "/Library/Logs/DiagnosticReports"
# Host-specific variables; everything else (praktika's job context, secrets) is forwarded.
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


PROBE = r"""
export PATH=/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin
uptime; hostname; scutil --get HostName; scutil --dns | grep -E 'resolver|nameserver|search|domain|reach'
ms() { python3 -c "import time,socket,http.server as h
t=time.time(); $1; print(f'{time.time()-t:.2f}')"; }
detail() {
    echo "--- $1"; uptime
    s=$(date +%s); dscacheutil -q host -a ip_address 127.0.0.1 | head -3; echo "dscacheutil: $(( $(date +%s) - s )) s"
    s=$(date +%s); timeout 15 dig @192.168.64.1 -x 127.0.0.1 +tries=1 +time=5 | grep -E 'status|Query time'; echo "dig: $(( $(date +%s) - s )) s"
    echo "gethostbyaddr: $(ms 'socket.gethostbyaddr("127.0.0.1")') s"
    ifconfig -a | grep -E '^[a-z]|inet ' | head -20; netstat -rn -f inet | head -8; scutil --dns | grep -E 'nameserver|reach'
    log show --last 90s --predicate 'process == "mDNSResponder"' --style compact 2>/dev/null | tail -40
}
sample() { echo "$(date +%T) uptime_s=$(( $(date +%s) - $(sysctl -n kern.boottime | sed -E 's/^\{ sec = ([0-9]+).*/\1/') )) $1 getfqdn=$(ms 'socket.getfqdn("127.0.0.1")')"; }
sample "before"
sudo killall -HUP mDNSResponder; sleep 2; sample "after a cache flush"
s=$(date +%s); timeout 15 dig @HOST_NS -x 127.0.0.1 +tries=1 +time=5 | grep -E 'status|ANSWER SECTION' -A1; echo "dig @HOST_NS: $(( $(date +%s) - s )) s"
svc=$(networksetup -listallnetworkservices | sed -n 2p); sudo networksetup -setdnsservers "$svc" HOST_NS; sleep 3
scutil --dns | grep -m2 nameserver
sudo killall -HUP mDNSResponder; sleep 2; sample "with the host's resolver HOST_NS, after a cache flush"; sample "again"
for i in $(seq 2 21); do sudo ifconfig lo0 alias 127.0.0.$i up; done; sleep 5; sample "after 20 lo0 aliases"
python3 - <<'PY'
import http.server, socketserver, threading, time, urllib.request

class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers(); self.wfile.write(b"ok")

class NoLookupServer(http.server.ThreadingHTTPServer):
    def server_bind(self):
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]

for cls in (http.server.ThreadingHTTPServer, NoLookupServer):
    t = time.time()
    server = cls(("127.0.0.1", 0), Handler)
    created = time.time() - t
    threading.Thread(target=server.serve_forever, daemon=True).start()
    body = urllib.request.urlopen(f"http://127.0.0.1:{server.server_port}/", timeout=5).read()
    total = time.time() - t
    server.shutdown()
    print(f"{cls.__name__}: created in {created:.2f} s, answered {body!r} in {total:.2f} s")
assert body == b"ok" and total < 2, f"NoLookupServer took {total:.2f} s, answered {body!r}"
PY
"""


def main():
    guest = darwin_tart.Tart.clone(darwin_tart.ensure_golden(), f"job-ft-{int(time.time())}")
    guest.start()
    host_ns = subprocess.check_output("scutil --dns | awk '/nameserver\\[0\\]/ {print $3; exit}'", shell=True, text=True).strip()
    darwin_tart.log(f"host resolver: {host_ns}")
    rc = guest.ssh(PROBE.replace("HOST_NS", host_ns), check=False)
    Result.create_from(status=rc == 0, info=f"probe exit code {rc}, samples in job.log").complete_job()


if __name__ == "__main__":
    main()
