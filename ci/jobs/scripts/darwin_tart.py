"""Throwaway macOS VMs (Tart, on Apple's `Virtualization.framework`) for the macOS runner hosts.

    python3 -m ci.jobs.scripts.darwin_tart golden   build the provisioned image unless it exists

The host needs `/usr/bin/expect`; `tart` is installed on first use from its release. Jobs inside a VM
reach instance metadata through NAT, which needs `--http-put-response-hop-limit 2` on the instance.
"""

import fcntl
import getpass
import hashlib
import json
import os
import shlex
import socket
import subprocess
import sys
import time
from pathlib import Path

BASE_IMAGE = os.environ.get("DARWIN_TART_BASE_IMAGE", "ghcr.io/cirruslabs/macos-tahoe-base:latest")
TART_CPU = int(os.environ.get("DARWIN_TART_CPU", os.cpu_count()))
TART_MEMORY_MIB = int(os.environ.get("DARWIN_TART_MEMORY_MIB", os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") // 2**20 - 2048))
GUEST_USER = "admin"

# Same tool set as `configure_darwin` in runner-init.py.
PROVISION = r"""
set -euxo pipefail
eval "$(/opt/homebrew/bin/brew shellenv)"
brew update
brew install ca-certificates curl gh jq pigz pv ripgrep zstd wget unzip gnu-sed grep bash coreutils llvm python@3 awscli rsync
brew cleanup --prune=all -s
"$(brew --prefix python@3)/bin/python3" -m venv ~/venv
~/venv/bin/pip install --upgrade pip
~/venv/bin/pip install --upgrade boto3 pygithub requests urllib3 unidiff dohq-artifactory pyjwt \
    numpy==2.3.2 pandas==2.3.3 Jinja2==3.1.6
~/venv/bin/python3 -c "import http.server, socket, ssl"
sudo mdutil -a -i off || true
sudo tmutil disable || true
"""

# PATH for job steps inside the guest, as `Runner.macos_job_path` builds it on the host.
GUEST_PATH = ":".join(
    [
        f"/Users/{GUEST_USER}/venv/bin",
        "/opt/homebrew/opt/coreutils/libexec/gnubin",
        "/opt/homebrew/opt/gnu-sed/libexec/gnubin",
        "/opt/homebrew/opt/grep/libexec/gnubin",
        "/opt/homebrew/opt/llvm/bin",
        "/opt/homebrew/bin",
        "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
    ]
)


def log(msg):
    print(f"[darwin_tart {time.strftime('%H:%M:%S')}] {msg}", flush=True)


def tart_home() -> Path:
    if "TART_HOME" in os.environ:
        home = Path(os.environ["TART_HOME"])
    else:
        # The instance-store SSD; the root volume is too small for images and per-job clones.
        mounts = [l.split()[-1] for l in subprocess.check_output(["df"], text=True).splitlines() if "tmp-mount" in l]
        assert mounts, "no instance-store SSD mounted; set TART_HOME"
        home = Path(mounts[0]) / "tart"
    if not home.is_dir():
        subprocess.run(["sudo", "mkdir", "-p", str(home)], check=True)
        subprocess.run(["sudo", "chown", str(os.getuid()), str(home)], check=True)
    os.environ["TART_HOME"] = str(home)
    return home


def tart_bin() -> str:
    return str(tart_home() / "tart.app/Contents/MacOS/tart")


def tart(*args, capture=False, check=True):
    if capture:
        return subprocess.check_output([tart_bin(), *args], text=True).strip()
    subprocess.run([tart_bin(), *args], check=check)


def ensure_tart():
    # The release ships a signed `tart.app`; the Homebrew tap formula fails on current Homebrew.
    if not Path(tart_bin()).exists():
        log("installing tart")
        subprocess.run(
            f"curl -fsSL https://github.com/cirruslabs/tart/releases/latest/download/tart.tar.gz | tar xz -C {shlex.quote(str(tart_home()))}",
            shell=True,
            check=True,
        )
    log(f"tart {tart('--version', capture=True)}")


def ssh_open(ip):
    with socket.socket() as sock:
        sock.settimeout(5)
        return sock.connect_ex((ip, 22)) == 0


def tart_names():
    return [entry["Name"] for entry in json.loads(tart("list", "--source", "local", "--format", "json", capture=True))]


class Tart:
    """A local Tart VM reachable over SSH with the host's key; deleted on context exit."""

    def __init__(self, name):
        self.name = name
        self.home = tart_home()
        self.key = self.home / "id_ed25519"
        self.proc = None

    @classmethod
    def clone(cls, source, name):
        tart("clone", source, name)
        return cls(name)

    def start(self):
        # Virtualization.framework reads its host key from an unlocked login keychain of the user's session; `asuser` needs root
        as_user = ["sudo", "launchctl", "asuser", str(os.getuid()), "sudo", "-u", getpass.getuser(), "-H", "env", f"TART_HOME={self.home}"]
        keychain = 'security show-keychain-info login.keychain-db || security create-keychain -p "" login.keychain-db; security default-keychain -s login.keychain-db; security unlock-keychain -p "" login.keychain-db'
        subprocess.run([*as_user, "bash", "-c", keychain], check=True)
        logf = open(self.home / f"{self.name}.log", "w")
        self.proc = subprocess.Popen([*as_user, tart_bin(), "run", "--no-graphics", self.name], stdout=logf, stderr=subprocess.STDOUT)
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline:
            assert self.proc.poll() is None, f"`tart run {self.name}` exited with {self.proc.returncode}:\n{self.run_log()}"
            for resolver in ("dhcp", "arp", "agent"):
                ip = subprocess.run([tart_bin(), "ip", "--resolver", resolver, self.name], capture_output=True, text=True)
                if ip.returncode == 0 and ip.stdout.strip() and ssh_open(ip.stdout.strip()):
                    self.ip = ip.stdout.strip()
                    log(f"{self.name} is up at {self.ip} (resolver {resolver})")
                    return self
            time.sleep(5)
        raise AssertionError(f"no IP for {self.name} after 300 s; last `tart ip`: {ip.stderr.strip()}\n{self.run_log()}")

    def run_log(self):
        return (self.home / f"{self.name}.log").read_text(errors="replace")[-4000:]

    def _ssh_args(self):
        return ["-i", str(self.key), "-o", "StrictHostKeyChecking=no", "-o", "UserKnownHostsFile=/dev/null", "-o", "LogLevel=ERROR"]

    def ssh(self, script, check=True):
        # Off the command line, since it carries the job's secrets; run from a file, so that no guest process reads it on stdin.
        remote = 'f=$(mktemp) && cat > "$f" && bash "$f" < /dev/null; rc=$?; rm -f "$f"; exit $rc'
        return subprocess.run(
            ["ssh", *self._ssh_args(), f"{GUEST_USER}@{self.ip}", remote], input=script, text=True, check=check
        ).returncode

    def rsync(self, src, dst, to_guest=True, excludes=(), includes=()):
        cmd = ["rsync", "-a", "--delete", "-e", shlex.join(["ssh", *self._ssh_args()])]
        cmd += [f"--include={i}" for i in includes]
        cmd += [f"--exclude={e}" for e in excludes]
        cmd += [src, f"{GUEST_USER}@{self.ip}:{dst}"] if to_guest else [f"{GUEST_USER}@{self.ip}:{src}", dst]
        subprocess.run(cmd, check=True)

    def authorize_key(self):
        if not self.key.exists():
            subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(self.key)], check=True)
        # The Cirrus images ship with password `admin`; `expect` types it once for `ssh-copy-id`.
        script = (
            f"spawn ssh-copy-id -i {{{self.key}.pub}} -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null "
            f'{GUEST_USER}@{self.ip}\nexpect "assword:"\nsend "admin\\r"\nexpect eof\n'
        )
        subprocess.run(["/usr/bin/expect", "-c", script], check=True)

    def stop(self):
        if self.proc and self.proc.poll() is None:
            tart("stop", self.name, check=False)
            self.proc.wait()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.stop()
        tart("delete", self.name, check=False)
        (self.home / f"{self.name}.log").unlink(missing_ok=True)


def golden_name():
    digest = hashlib.sha256(f"{BASE_IMAGE}{PROVISION}{TART_CPU}{TART_MEMORY_MIB}".encode()).hexdigest()[:8]
    return f"ch-golden-{digest}"


def ensure_golden():
    """Return the name of the provisioned image, building it when the tool set changed."""
    ensure_tart()
    tart_home()
    name = golden_name()
    if name in tart_names():
        return name
    with open(tart_home() / f"{name}.lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if name in tart_names():
            return name
        building = f"{name}-building"
        if building in tart_names():
            tart("stop", building, check=False)
            tart("delete", building)
        log(f"building {building} from {BASE_IMAGE}")
        tart("clone", BASE_IMAGE, building)
        tart("set", building, "--cpu", str(TART_CPU), "--memory", str(TART_MEMORY_MIB), "--disk-size", "120")
        guest = Tart(building)
        try:
            guest.start()
            guest.authorize_key()
            guest.ssh(PROVISION)
            guest.ssh("sudo shutdown -h now", check=False)
            guest.proc.wait(timeout=300)
        finally:
            guest.stop()
        tart("rename", building, name)
        for old in (n for n in tart_names() if n.startswith("ch-golden-") and not n.endswith("-building") and n != name):
            tart("delete", old)
    log(f"{name} ready")
    return name


if __name__ == "__main__":
    commands = {"golden": ensure_golden}
    if len(sys.argv) != 2 or sys.argv[1] not in commands:
        print(__doc__)
        sys.exit(2)
    commands[sys.argv[1]]()
