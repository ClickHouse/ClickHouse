#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `Tab` completes the word that is being typed
# (docs/concepts/features/connect-to-clickhouse/native-tools/clickhouse-client.mdx, the table of
# keys). When more words match than fit on the screen, the client shows them "the way `readline`
# does it: in columns, a screen at a time" (the comment above `Editor::showCompletions`): it first
# asks `Display all N possibilities? (y or n)`, and then pauses at `--More--` after every screen.
# This test presses every key of those two questions that decides what happens next. As in
# `readline`, none of them touches the query that is being typed - `Ctrl + c` cancels the listing
# and not the line - so the result each of them is asserted by is the value of that query: it is
# typed to its end afterwards and run, and it returns what it would have returned without any of
# this. The number of matches is never asserted: it belongs to the version of the server.
#
# The pty is driven by the repo's own helper helpers/uexpect.py, not by `expect`.

CUR_DIR=$CUR_DIR python3 - <<'EOF'
import fcntl, os, shlex, struct, sys, termios

sys.path.insert(0, os.path.join(os.environ["CUR_DIR"], "helpers"))
import uexpect

os.environ["TERM"] = "xterm"  # The editor turns line editing off for a dumb terminal.
io = uexpect.spawn(shlex.split(os.environ["CLICKHOUSE_LOCAL"]) + [
    "--format", "TSV", "--progress", "no", "--progress-table", "off", "--highlight", "0",
    "--hints", "0", "--autocomplete_model", "0", "--wait_for_suggestions_to_load",
    "--history_file=/dev/null"])
io.timeout(60)
# Six rows, so that the listing pauses after the fifth one. The names that `max_` matches are far
# more than six rows long, whatever width the columns of the listing get on these 80 characters.
fcntl.ioctl(io.master, termios.TIOCSWINSZ, struct.pack("HHHH", 6, 80, 0, 0))

PROMPT = r":\) "
QUESTION = r"\nDisplay all [0-9]+ possibilities\? \(y or n\)"
MORE = r"\n--More--"
BEEP = r"\x07"  # A key that the pause does not know rings the bell on the error output.

io.expect(PROMPT)


def typed(word, keys):
    """Types a query whose last word is `max_` and presses Tab, which matches more names than the
    client prints without asking. Presses `keys`, each after the client has drawn what the key
    before it was answered with. Then types the rest of the query, runs it and returns the value
    it prints. The value is upper case and the query is not, so it cannot be matched in the echo
    of the query, and `max_threads` is a name the completion offered in the listing."""
    io.write("SELECT upper('%s') SETTINGS max_\t" % word)
    io.expect(QUESTION)
    for key, drawn in keys:
        io.write(key)
        if drawn:
            io.expect(drawn)
    io.expect(PROMPT)  # The prompt and the line are drawn again below the listing.
    io.write("threads = 1\r")
    io.expect(r"Query id: ")
    value = io.expect(r"[A-Z]{2,}").group(0)
    io.expect(PROMPT)
    return value


# `n` answers the question with no listing. A key that answers neither of the two questions is
# ignored, so the `x` before the `n` must change nothing.
print(typed("declined", [("xn", None)]))
# `Ctrl + c` declines the listing as well, and says so.
print(typed("interrupted", [("\x03", r"\^C")]))
# `y` prints the listing and pauses after every screen: `Space` goes on by a whole screen, `Enter`
# by a single row, and `q` ends the listing. An unknown key at the pause only rings the bell.
print(typed("paged", [("y", MORE), ("x", BEEP), (" ", MORE), ("\r", MORE), ("q", None)]))
# `Ctrl + c` at the pause ends the listing as well, and says so.
print(typed("stopped", [("y", MORE), ("\x03", r"\^C")]))

io.reader["kill_event"].set()
io.write("\x04")  # Ctrl-D on an empty line ends the session.
print("exit code", io.process.wait(timeout=60))
EOF
