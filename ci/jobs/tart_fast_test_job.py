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
sample "before"; sleep 60; sample "after 60 s"; sample "again"
sudo killall -HUP mDNSResponder; sleep 2; sample "after killall -HUP mDNSResponder"; sample "again"
sudo defaults write /Library/Preferences/com.apple.mDNSResponder.plist NoMulticastAdvertisements -bool YES
sudo killall mDNSResponder; sleep 5; sample "after NoMulticastAdvertisements and a restart"; sample "again"
svc=$(networksetup -listallnetworkservices | sed -n 2p); echo "service: $svc, search domains: $(networksetup -getsearchdomains "$svc")"
sudo networksetup -setsearchdomains "$svc" Empty; sleep 3; sample "after clearing the search domain"; sample "again"
"""


def main():
    guest = darwin_tart.Tart.clone(darwin_tart.ensure_golden(), f"job-ft-{int(time.time())}")
    guest.start()
    return guest.ssh(PROBE, check=False)


if __name__ == "__main__":
    sys.exit(main())
