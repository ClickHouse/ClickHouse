"""Run the macOS fast test inside a throwaway Tart VM on the runner host.

The VM is cloned from the provisioned image (`darwin_tart.ensure_golden`, built once per host and tool
set), gets the checkout at the same absolute path so the result file's artifact paths stay valid,
runs `fast_test_darwin.sh`, returns `ci/tmp` to the host for praktika to report, and is deleted.
"""

import os
import shlex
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
ms() { python3 -c "import time,socket
t=time.time(); $1; print(f'{time.time()-t:.2f}')"; }
sample() { echo "$(date +%T) $1: getfqdn=$(ms 'socket.getfqdn("127.0.0.1")') s"; }
add_aliases() { for i in $(seq 2 21); do sudo ifconfig lo0 alias 127.0.0.$i "$@" up; done; sleep 5; }
remove_aliases() { for i in $(seq 2 21); do sudo ifconfig lo0 -alias 127.0.0.$i; done; sleep 5; }
sample "no aliases"
add_aliases; sample "20 aliases"
ifconfig lo0 | grep -E 'inet ' | head -3; scutil --dns | grep -E 'nameserver|reach' | sort | uniq -c
s=$(date +%s); dscacheutil -q host -a ip_address 127.0.0.1 | head -2; echo "dscacheutil: $(( $(date +%s) - s )) s"
log show --last 60s --predicate 'process == "mDNSResponder"' --style compact --info --debug 2>/dev/null | grep -iE '127|in-addr|PTR' | tail -30
remove_aliases; sample "aliases removed"
add_aliases netmask 255.255.255.255; sample "20 aliases with netmask /32"
python3 -c "import socket; s=socket.socket(); s.bind(('127.0.0.2', 0)); s.listen(); socket.create_connection(s.getsockname(), timeout=2); print('connect to 127.0.0.2: ok')"
remove_aliases; add_aliases; sudo killall -HUP mDNSResponder; sleep 2; sample "20 aliases, then a cache flush"
sudo killall mDNSResponder; sleep 5; sample "20 aliases, then an mDNSResponder restart"
remove_aliases; add_aliases; sample "20 aliases again"
python3 - <<'PY'
import http.server, socketserver, threading, time, urllib.request

class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers(); self.wfile.write(b"ok")

t = time.time()
server = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler)
threading.Thread(target=server.serve_forever, daemon=True).start()
body = urllib.request.urlopen(f"http://127.0.0.1:{server.server_address[1]}/", timeout=5).read()
total = time.time() - t
print(f"ThreadingTCPServer: answered {body!r} in {total:.2f} s")
assert body == b"ok" and total < 2
PY
"""


def main():
    guest = darwin_tart.Tart.clone(darwin_tart.ensure_golden(), f"job-ft-{int(time.time())}")
    guest.start()
    rc = guest.ssh(PROBE, check=False)
    Result.create_from(status=rc == 0, info=f"probe exit code {rc}, samples in job.log").complete_job()


if __name__ == "__main__":
    main()
