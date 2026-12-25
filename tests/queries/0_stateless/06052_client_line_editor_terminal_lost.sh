#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The terminal goes away while the second line of a query is being typed. The query is not run: neither with what
# was typed and not entered, nor without it - the first line alone could change more than the whole query would.
#
# The input of the client is a terminal and its output is a pipe. If the output were the same terminal,
# the client would stop at its first write after the terminal is gone, before running anything.

python3 - "$CLICKHOUSE_LOCAL" "$CLICKHOUSE_TMP/$(basename "${BASH_SOURCE[0]}").history" <<'PYEOF'
import os, pty, signal, subprocess, sys

LOCAL, HISTORY = sys.argv[1], sys.argv[2]

# The test fails instead of waiting forever for something that the client does not print.
signal.alarm(300)

master, slave = pty.openpty()
client = subprocess.Popen(
    ['sh', '-c', 'exec ' + LOCAL + ' --interactive --disable_suggestion --highlight 0 --progress-table off --progress no'
        " --history_file '" + HISTORY + "'"],
    stdin=slave, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
os.close(slave)

output = b''

def read_until(marker):
    """Waits for the marker in the output of the client, and leaves what comes after it for the next call."""
    global output
    while marker not in output:
        chunk = os.read(client.stdout.fileno(), 65536)
        if not chunk:
            sys.exit('The client has exited, its output was: ' + repr(output))
        output += chunk
    output = output[output.index(marker) + len(marker):]

read_until(b':) ')

# A query of two lines that is finished is run. The result is not a part of the text of the query.
os.write(master, b"SELECT 'the first query ' || 'was run' \\\r")
read_until(b':-] ')
os.write(master, b'WHERE 1\r')
read_until(b'the first query was run')
read_until(b':) ')

# The second line of this one is typed and not entered.
os.write(master, b"SELECT 'the second query ' || 'was run' \\\r")
read_until(b':-] ')
os.write(master, b'WHERE 1')
read_until(b'WHERE 1')

# The terminal is gone: the client finds the end of its input and exits.
os.close(master)
output += client.communicate()[0]
# A client that was killed by a signal, such as an abort, must not pass for one that has exited.
if client.returncode < 0:
    print('The client was killed by the signal', -client.returncode)
print('The second query was run' if b'the second query was run' in output else 'The second query was not run')
PYEOF

rm -f "$CLICKHOUSE_TMP/$(basename "${BASH_SOURCE[0]}").history"
