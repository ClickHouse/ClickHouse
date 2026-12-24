#!/usr/bin/env bash

# The keys of the interactive history search (`Ctrl + r`, documented in
# docs/concepts/features/connect-to-clickhouse/native-tools/clickhouse-client.mdx) that
# 05510_client_history_picker.expect does not press. Every key is asserted on its own and lands on
# a state that no later key of the test produces. The pty is driven by the repo's own helper
# helpers/uexpect.py, not by expect: the gate container has no `expect` and no `tclsh`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CUR_DIR=$CUR_DIR python3 - <<'EOF'
import fcntl, os, re, shlex, struct, sys, termios, time

sys.path.insert(0, os.path.join(os.environ["CUR_DIR"], "helpers"))
import uexpect

POLL = 0.3  # Longer than the 100 ms with which the open search polls the terminal for its size.
HISTORY = os.path.join(os.environ["CLICKHOUSE_TMP"], "05961_history_picker_keys.history")

# Oldest entry first. `upper` makes the result of an entry differ from its text, so that the result
# cannot be matched in the drawn list of matches or in the echo of the picked query.
with open(HISTORY, "w") as f:
    for i in range(1, 9):
        f.write("### 2026-01-01 00:00:0%d.000\nSELECT upper('e%d')\n" % (i, i))

os.environ["TERM"] = "xterm"  # replxx turns line editing off for a dumb terminal: no Ctrl-R then.
io = uexpect.spawn(shlex.split(os.environ["CLICKHOUSE_LOCAL"]) + ["--disable_suggestion",
    "--progress", "no", "--highlight", "0", "--output-format-pretty-color", "0",
    "--history_file=" + HISTORY])
io.timeout(60)

def winsize(rows, cols):
    fcntl.ioctl(io.master, termios.TIOCSWINSZ, struct.pack("HHHH", rows, cols, 0, 0))

def prompt(query, cursor):  # The last line the search draws: its query and its cursor column.
    io.expect(r"\x1b\[38;5;110m> \x1b\[0m" + re.escape(query) + r"\x1b\[%dG" % (3 + cursor))

def selected(word):  # The row of the list that carries the selection marker, and the entry on it.
    io.expect(r"\x1b\[38;5;161m>\x1b\[38;5;254m [^\n]*'[^\n]*" + word)

def restored(word, column):  # The line the search was opened on, drawn again by the client.
    io.expect(r":\) [^\n]*upper[^\n]*'" + word + r"\)[^\n]*\x1b\[%dG" % column)

def ran():  # Runs the query the search left on the line; returns the value it prints.
    io.write("\r")
    value = io.expect(r"[A-Z][0-9]").group(0)
    io.expect(r":\) ")
    return value

winsize(24, 80)  # The search is 7 rows high here, its list of matches 5 rows.
io.expect(r":\) ")
io.write("\x12"); io.expect(r"[0-9]+/[0-9]+")  # Ctrl-R: every entry matches the empty query.

# Every key that edits the query, one at a time, with the query and the cursor offset it must
# produce: inserts (which also prove where the move before them left the cursor), Ctrl-A, Ctrl-E,
# Ctrl-B, Ctrl-F, Ctrl-D, Ctrl-H, Ctrl-U, Ctrl-W twice, Left, Right, Home, End, Backspace, Delete.
for key, query, cursor in [
    ("a", "a", 1), ("b", "ab", 2), ("\x01", "ab", 0), ("c", "cab", 1), ("\x05", "cab", 3),
    ("d", "cabd", 4), ("\x02", "cabd", 3), ("e", "cabed", 4), ("\x06", "cabed", 5),
    ("\x1b[D", "cabed", 4), ("f", "cabefd", 5), ("\x1b[C", "cabefd", 6), ("\x1b[1~", "cabefd", 0),
    ("g", "gcabefd", 1), ("\x1b[4~", "gcabefd", 7), ("\x7f", "gcabef", 6), ("\x08", "gcabe", 5),
    ("\x01", "gcabe", 0), ("\x1b[3~", "cabe", 0), ("\x04", "abe", 0), ("\x1b[4~", "abe", 3),
    (" ", "abe ", 4), ("z", "abe z", 5), ("\x17", "abe ", 4), ("\x15", "", 0), ("q", "q", 1),
    (" ", "q ", 2), ("u", "q u", 3), ("\x02", "q u", 2), ("\x17", "u", 0), ("\x1b[4~", "u", 1),
]:
    io.write(key)
    prompt(query, cursor)
io.write("p"); io.expect(r"  8/[0-9]+")  # `up` matches the 8 entries again, through `upper`.
prompt("up", 2)

# The keys that move the selection: Ctrl-P, Ctrl-K and Up towards the older entries, PageUp to the
# oldest, Ctrl-N, Ctrl-J and Down back, PageDown to the newest. Each key lands on an entry that no
# later key of the row below selects, so an ignored key cannot be hidden by the next one.
for key, word in [("\x10", "e7"), ("\x0b", "e6"), ("\x1b[A", "e5"), ("\x1b[5~", "e1"),
                  ("\x0e", "e2"), ("\x0a", "e3"), ("\x1b[B", "e4"), ("\x1b[6~", "e8")]:
    io.write(key)
    selected(word)
io.write("\r"); print(ran())  # Picks the selected entry, then runs it.

# The keys that close the search without picking: Ctrl-D on an emptied query, Ctrl-G and Ctrl-C.
# The line is typed without its closing quote and its cursor is moved left of the `)`, so the quote
# typed after the search closed completes the query only if line and cursor (column 20) came back.
for word, keys in [("c1", "\x15\x04"), ("c2", "\x07"), ("c3", "\x03")]:
    io.write("SELECT upper('%s)\x1b[D\x12" % word); io.expect(r"[0-9]+/[0-9]+")
    io.write(keys)
    restored(word, 20)
    io.write("'")
    print(ran())

# A terminal resize while the search is open. At 24 rows the search is 7 rows high and moves 6 rows
# up to draw its area; at 30 rows it is 9 rows high, reserves 9 rows and moves 8 rows up. The match
# it had found stays selected across the resize.
io.write("\x12e5"); io.expect(r"  1/[0-9]+")
time.sleep(POLL)  # One poll of the terminal size with the size unchanged.
winsize(30, 100)
io.expect(r"\x1b\[6A\x1b\[J\x1b\[A(?:\r\r\n){9}\r\x1b\[8A")
selected("e5")
io.write("\r"); print(ran())

# The end of the input while the search is open closes it and leaves the line as it was. The
# terminal reports it when the line discipline is canonical and the EOF character is at the start
# of a line; a query is typed first, so the same byte read as a key would be the Ctrl-D above.
io.write("SELECT upper('c4)\x1b[D\x12"); io.expect(r"[0-9]+/[0-9]+")
attrs = termios.tcgetattr(io.master)
attrs[3] |= termios.ICANON; attrs[6][termios.VEOF] = b"\x04"
termios.tcsetattr(io.master, termios.TCSANOW, attrs)
io.write("\x04")
restored("c4", 20)
attrs[3] &= ~termios.ICANON  # Back to the raw mode in which the client reads a line.
termios.tcsetattr(io.master, termios.TCSANOW, attrs); io.write("'")
print(ran())

io.reader["kill_event"].set()
io.write("\x04")  # Ctrl-D on an empty line ends the session.
print("exit code", io.process.wait(timeout=60))
os.remove(HISTORY)
EOF
