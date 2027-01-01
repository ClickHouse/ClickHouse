#!/usr/bin/env python3
# Tags: no-darwin
# no-darwin: `flock` may not be supported for a terminal there, then the history is not saved.

# The client makes its history file private (0600), but it must not change the mode of a device
# given as the history file: a client of root did that to `/dev/null` for the whole system.
#
# The device here is a terminal that belongs to the test. `/dev/null` is not suitable: only root can
# change its mode, and then a failure of the test would break the machine.

import os
import pty
import stat
import sys
import termios
import tty

CURDIR = os.path.dirname(os.path.realpath(__file__))
sys.path.insert(0, os.path.join(CURDIR, "helpers"))

from client import client, prompt


def start_client(history_file):
    binary = os.environ.get("CLICKHOUSE_BINARY", "clickhouse")
    command = f"{binary} local --tmp --disable_suggestion --highlight 0 --history_file {history_file}"
    return client(name=history_file, log=None, command=command)


def run_query(local):
    local.expect(prompt)
    local.send("SELECT 'val' || 'ue'")
    local.expect("value")
    local.expect(prompt)


def mode(path):
    return oct(stat.S_IMODE(os.stat(path).st_mode))


master, slave = pty.openpty()
tty.setraw(slave)
# Reading the history from the terminal must end at once, as it does for `/dev/null`.
attributes = termios.tcgetattr(slave)
attributes[6][termios.VMIN] = 0
attributes[6][termios.VTIME] = 0
termios.tcsetattr(slave, termios.TCSANOW, attributes)
device = os.ttyname(slave)
os.chmod(device, 0o640)

regular_file = os.path.join(
    os.environ["CLICKHOUSE_TMP"], f"{os.environ['CLICKHOUSE_DATABASE']}.history"
)
with open(regular_file, "w"):
    pass
os.chmod(regular_file, 0o644)

# Both clients live until the end: the helper does not support a client started after another one is closed.
with start_client(device) as client1, start_client(regular_file) as client2:
    run_query(client1)
    run_query(client2)
    print("device", mode(device))
    print("regular file", mode(regular_file))

# The history was written to the device.
print(b"SELECT 'val' || 'ue'" in os.read(master, 4096))
os.remove(regular_file)
