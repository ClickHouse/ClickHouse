#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Password prompt must work when there is no controlling terminal, stdin is an O_RDONLY
# terminal, and stderr is redirected to a pipe (no EBADF trying to write to stdin).

TEST_USER="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP USER IF EXISTS ${TEST_USER}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${TEST_USER};
    CREATE USER ${TEST_USER} IDENTIFIED WITH plaintext_password BY 'secret_ro_123';
    GRANT SELECT ON *.* TO ${TEST_USER};
"

TEST_USER="${TEST_USER}" python3 - <<'PY'
import os
import pty
import select
import shlex
import subprocess
import time

user = os.environ["TEST_USER"]
cmd = (
    shlex.split(os.environ["CLICKHOUSE_CLIENT_BINARY"])
    + shlex.split(os.environ.get("CLICKHOUSE_CLIENT_OPT", ""))
    + ["--user", user, "--ask-password", "--query", "SELECT 1"]
)

master, slave = pty.openpty()
readonly = os.open(os.ttyname(slave), os.O_RDONLY | os.O_NOCTTY)
env = os.environ.copy()
env["LC_ALL"] = "C"

client = None
try:
    client = subprocess.Popen(
        cmd,
        stdin=readonly,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
        close_fds=True,
        env=env,
    )
    os.close(readonly)
    readonly = -1
    os.close(slave)
    slave = -1

    stderr_fd = client.stderr.fileno()
    stdout_fd = client.stdout.fileno()
    stderr_chunks = bytearray()
    stdout_chunks = bytearray()
    prompt = f"Password for user ({user}): ".encode()
    deadline = time.monotonic() + 30.0

    while prompt not in stderr_chunks:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError(f"Timed out waiting for prompt; stderr={bytes(stderr_chunks)!r}")
        r, _, _ = select.select([stderr_fd], [], [], remaining)
        if not r:
            continue
        chunk = os.read(stderr_fd, 4096)
        if not chunk:
            raise AssertionError(f"EOF before prompt; stderr={bytes(stderr_chunks)!r}")
        stderr_chunks.extend(chunk)

    os.write(master, b"secret_ro_123\r")

    open_fds = [stdout_fd, stderr_fd]
    while open_fds:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise AssertionError(f"Timed out waiting for client exit; stdout={bytes(stdout_chunks)!r} stderr={bytes(stderr_chunks)!r}")
        r, _, _ = select.select(open_fds, [], [], remaining)
        for fd in r:
            chunk = os.read(fd, 4096)
            if not chunk:
                open_fds.remove(fd)
            elif fd == stdout_fd:
                stdout_chunks.extend(chunk)
            else:
                stderr_chunks.extend(chunk)

    rc = client.wait(timeout=10)
    stdout = bytes(stdout_chunks)
    stderr = bytes(stderr_chunks)
    assert rc == 0, (rc, stdout, stderr)
    assert stdout == b"1\n", (stdout, stderr)
    assert b"neither finalized nor canceled" not in stderr, stderr
    assert b"CANNOT_WRITE_TO_FILE_DESCRIPTOR" not in stderr, stderr
    assert b"*************" in stderr, stderr
    print("OK")
finally:
    if client is not None and client.poll() is None:
        client.kill()
        client.wait()
    for fd in (master, slave, readonly):
        if fd >= 0:
            os.close(fd)
PY
