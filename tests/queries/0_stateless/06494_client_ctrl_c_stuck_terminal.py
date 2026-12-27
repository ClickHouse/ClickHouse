#!/usr/bin/env python3
# Tags: no-fasttest
# no-fasttest: waits for signals and for the end of cancelled queries.

# One Ctrl+C must stop the client also when it writes to a terminal that shows nothing: a slow connection, Ctrl+S, etc.
# Here nobody reads the other end of a pseudoterminal.

import os
import pty
import select
import signal
import time
import urllib.request

CURDIR = os.path.dirname(os.path.realpath(__file__))
DATABASE = os.environ["CLICKHOUSE_DATABASE"]
URL = f"http://{os.environ.get('CLICKHOUSE_HOST', '127.0.0.1')}:{os.environ.get('CLICKHOUSE_PORT_HTTP', '8123')}/"
TIMEOUT = 60
QUERY = """
    SELECT number, repeat('x', 100) FROM numbers(1000000000) FORMAT TSV SETTINGS max_block_size = 8192, max_threads = 4,
    output_format_parallel_formatting = 1, max_memory_usage = 0, max_rows_to_read = 0, max_result_rows = 0, max_result_bytes = 0,
    max_execution_time = 0
""".replace("\n", " ")


def wait_for(condition):
    deadline = time.monotonic() + TIMEOUT
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.1)
    return False


def progress():
    """The number of rows that the query of the client has read, or an empty string if there is no query."""
    query = f"SELECT read_rows FROM system.processes WHERE current_database = '{DATABASE}'"
    with urllib.request.urlopen(URL, data=query.encode(), timeout=TIMEOUT) as response:
        return response.read().decode().strip()


def output_is_stuck():
    before = progress()
    time.sleep(0.5)
    return before not in ("", "0") and before == progress()


def query_is_gone():
    return progress() == ""


def start_client(options):
    pid, terminal = pty.fork()
    if pid == 0:
        os.environ["TERM"] = "xterm"
        client = f"source {CURDIR}/../shell_config.sh; exec $CLICKHOUSE_CLIENT_BINARY $CLICKHOUSE_CLIENT_EXPECT_OPT"
        os.execvp("bash", ["bash", "-c", f'{client} "$@"', "bash", *options])
    return pid, terminal


class Reader:
    def __init__(self, terminal):
        self.terminal = terminal
        self.data = b""

    def read_before(self, marker):
        """What precedes the marker, or None if it does not come. What follows the marker is left for the next call."""
        deadline = time.monotonic() + TIMEOUT
        while marker not in self.data and time.monotonic() < deadline:
            if select.select([self.terminal], [], [], 1)[0]:
                self.data += os.read(self.terminal, 65536)
        before, found, self.data = self.data.partition(marker)
        return before if found else None

    def read_until(self, marker):
        return self.read_before(marker) is not None


def report(name, ok):
    print(f"{name}: {'OK' if ok else 'FAIL'}", flush=True)


def check_batch(name, interrupt):
    pid, terminal = start_client(["--query", QUERY])
    report(f"{name}, the output is stuck", wait_for(output_is_stuck))
    interrupt(pid, terminal)

    status = None

    def has_exited():
        nonlocal status
        done, status = os.waitpid(pid, os.WNOHANG)
        return done == pid

    if wait_for(has_exited):
        print(f"{name}: exit code {os.waitstatus_to_exitcode(status)}", flush=True)
    else:
        print(f"{name}: the client is stuck", flush=True)
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)
    report(f"{name}, the query is gone", wait_for(query_is_gone))
    os.close(terminal)


def check_interactive():
    name = "interactive"
    pid, terminal = start_client(["--history_file", "/dev/null"])
    reader = Reader(terminal)
    report(f"{name}, prompt", reader.read_until(b":) "))

    def check(case, interrupt, unread_seconds, what, is_expected):
        # Several attempts: on a busy machine the result can take or leave the room for the message at a wrong moment.
        for _ in range(5):
            os.write(terminal, QUERY.encode() + b"\r")
            is_stuck = wait_for(output_is_stuck)
            interrupt()
            # Nobody has read the terminal yet: reading would help also a client that does not react to Ctrl+C.
            is_gone = wait_for(query_is_gone)
            time.sleep(unread_seconds)
            output = reader.read_before(b":) ")
            if not is_stuck or not is_gone or output is None or is_expected(output):
                break
        report(f"{name}, {case}, the output is stuck", is_stuck)
        report(f"{name}, {case}, the query is gone", is_gone)
        report(f"{name}, {case}, next prompt", output is not None and b"x" * 10 in output)
        report(f"{name}, {case}, {what}", output is not None and is_expected(output))

    # A signal does not empty the queue of the terminal, so the client must drop the message after a second.
    # A client that waits longer prints it when the terminal is read.
    check("signal", lambda: os.kill(pid, signal.SIGINT), 2, "the message is dropped", lambda output: b"Cancelling query." not in output)
    # A typed Ctrl+C empties the queue, so there is room for the message, and it must not be dropped.
    check("typed", lambda: os.write(terminal, b"\x03"), 0, "message", lambda output: b"Query was cancelled." in output)

    os.write(terminal, b"SELECT 'next' || '_query'\r")
    report(f"{name}, next query", reader.read_until(b"next_query"))
    os.kill(pid, signal.SIGKILL)
    os.waitpid(pid, 0)
    os.close(terminal)


check_batch("typed", lambda pid, terminal: os.write(terminal, b"\x03"))
check_batch("signal", lambda pid, terminal: os.kill(pid, signal.SIGINT))
check_interactive()
