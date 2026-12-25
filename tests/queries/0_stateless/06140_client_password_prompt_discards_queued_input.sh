#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Password prompts must discard any unread input remaining in the terminal buffer when
# ending (via Ctrl+C, Enter, or Ctrl+D on an empty prompt) so queued secret bytes cannot
# leak to a waiting shell or be saved in shell history.

TEST_USER="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${TEST_USER}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${TEST_USER};
    CREATE USER ${TEST_USER} IDENTIFIED WITH plaintext_password BY 'secret_pw_123';
    GRANT SELECT ON *.* TO ${TEST_USER};
"

TEST_USER="${TEST_USER}" python3 - <<'PY'
import os
import pty
import select
import shlex
import signal
import subprocess
import time

user = os.environ["TEST_USER"]
base_cmd = (
    shlex.split(os.environ["CLICKHOUSE_CLIENT_BINARY"])
    + shlex.split(os.environ.get("CLICKHOUSE_CLIENT_OPT", ""))
    + ["--user", user, "--ask-password", "--query", "SELECT 1"]
)

cases = [
    ("ctrl_c", b"prefix\x03SYNTHETIC_SECRET_SUFFIX\n", False),
    ("enter", b"secret_pw_123\rSYNTHETIC_SECRET_SUFFIX\n", True),
    ("ctrl_d", b"\x04SYNTHETIC_SECRET_SUFFIX\n", False),
]

for label, payload, expect_success in cases:
    pid, master = pty.fork()
    if pid == 0:
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        env = os.environ.copy()
        env["LC_ALL"] = "C"
        rc = subprocess.call(base_cmd, env=env)
        queued = os.read(0, 4096) if select.select([0], [], [], 0.2)[0] else b""
        os.write(1, f"CASE={label} RC={rc} QUEUED={queued!r}\nDONE\n".encode())
        os._exit(0)

    try:
        output = b""
        prompt = f"Password for user ({user}): ".encode()
        deadline = time.monotonic() + 30.0
        while prompt not in output:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError(f"{label}: timed out waiting for prompt; output={output!r}")
            r, _, _ = select.select([master], [], [], remaining)
            if r:
                chunk = os.read(master, 65536)
                if not chunk:
                    raise AssertionError(f"{label}: EOF before prompt; output={output!r}")
                output += chunk

        os.write(master, payload)

        rest = b""
        while b"DONE\r\n" not in rest:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise AssertionError(f"{label}: timed out waiting for DONE; rest={rest!r}")
            r, _, _ = select.select([master], [], [], remaining)
            if r:
                chunk = os.read(master, 65536)
                if not chunk:
                    raise AssertionError(f"{label}: EOF before DONE; rest={rest!r}")
                rest += chunk

        assert b"SYNTHETIC_SECRET_SUFFIX" not in rest, (label, rest)
        assert b"QUEUED=b''" in rest, (label, rest)
        assert b"neither finalized nor canceled" not in rest, (label, rest)
        if expect_success:
            assert b"RC=0 " in rest and (b"\n1\r\n" in rest or b"\n1\n" in rest), (label, rest)
        else:
            assert b"RC=0 " not in rest, (label, rest)
        print(f"PASS {label}")
    finally:
        try:
            os.killpg(pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
        os.close(master)
        os.waitpid(pid, 0)
PY
