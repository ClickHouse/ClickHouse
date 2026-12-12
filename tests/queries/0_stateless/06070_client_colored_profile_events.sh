#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `--print-profile-events` prints every ProfileEvents packet the client receives, and
# `--profile-events-delay-ms=-1` is documented as "print only totals" (the help text of the option
# in ClientBase.cpp), so the packets are accumulated and a single aggregated block is printed when
# the query ends.  `InternalTextLogs::writeProfileEvents` formats one line per event as
#   [<host>] <date time> [ <thread> ] <name>: <value> (<type>)
# The `[<host>] ` part is printed only for a block that carries a host name.  For clickhouse-local
# that name is the `display_name` of the configuration (LocalServer.cpp), empty by default, so the
# test sets it; the name then does not depend on the host the test runs on.
# Each of the four fields host, thread, name and type is wrapped in a 24-bit color escape picked
# from a hash of that very field, so that one value always gets one color and two values get two
# (`setColor`/`resetColor`, base/base/terminalColors.h).  The colors are written only when the
# client prints to a terminal (`color_logs = stderr_is_a_tty`, ClientBase::initLogsOutputStream),
# so the test runs the same invocation twice, once on a pty and once on a pipe, and asserts that
# the colors wrap exactly one field each and leave the text itself alone.

config=$CLICKHOUSE_TMP/colored_profile_events_${CLICKHOUSE_DATABASE}.xml
trap 'rm -f "$config"' EXIT
cat > "$config" <<'EOF'
<clickhouse>
    <display_name>covgap_host</display_name>
</clickhouse>
EOF

python3 - "$CLICKHOUSE_LOCAL" "$config" <<'PYEOF'
import fcntl, os, pty, re, struct, subprocess, sys, termios

# One invocation, run twice.  `--progress off` keeps the progress indication, which also writes
# escapes to a terminal, out of the output.  12345 rows are read, so SelectedRows is 12345.
COMMAND = (sys.argv[1] + ' --config-file "' + sys.argv[2] + '" --print-profile-events'
           ' --profile-events-delay-ms=-1 --progress off'
           ' --query "SELECT sum(number) FROM numbers(12345)"')

def on_a_pipe():
    done = subprocess.run(COMMAND, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    if done.returncode != 0:
        sys.exit('client on a pipe failed (%d), output:\n%s' % (done.returncode, done.stdout))
    return done.stdout.decode('utf-8', 'replace').split('\n')

def on_a_terminal():
    master, slave = pty.openpty()
    # The window size is fixed before the child reads it: the output must not depend on the host.
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack('HHHH', 24, 80, 0, 0))
    pid = os.fork()
    if pid == 0:
        os.close(master)
        os.setsid()
        fcntl.ioctl(slave, termios.TIOCSCTTY, 0)
        for fd in (0, 1, 2): os.dup2(slave, fd)
        if slave > 2: os.close(slave)
        os.execvp('sh', ['sh', '-c', COMMAND])
    os.close(slave)
    out, chunk = b'', b' '
    try:
        while chunk:
            chunk = os.read(master, 65536); out += chunk
    except OSError:  # The terminal was closed because the child exited.
        pass
    os.close(master)
    status = os.waitpid(pid, 0)[1]
    # Output of a child that did not finish cleanly says nothing, so the status decides.
    if not os.WIFEXITED(status) or os.WEXITSTATUS(status) != 0:
        sys.exit('client on a terminal did not exit cleanly (%d), output:\n%s' % (status, out))
    return out.decode('utf-8', 'replace').replace('\r', '').split('\n')

ESCAPE = re.compile(r'\x1b\[[0-9;]*m')
RGB = re.compile(r'\x1b\[38;2;[0-9]{1,3};[0-9]{1,3};[0-9]{1,3}m')
WHEN = re.compile(r'[0-9]{4}\.[0-9]{2}\.[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}')
EVENT = re.compile(r'^\[(\S+)\] \S+ \S+ \[ ([0-9]+) \] (\w+): (-?[0-9]+) \((\w+)\)$')

def colored(text):  # The colored runs of the text, as (color escape, text), in the printed order.
    out, color, pos = [], None, 0
    for match in ESCAPE.finditer(text):
        out.append((color, text[pos:match.start()]))  # \x1b[0m goes back to the default color.
        pos, color = match.end(), None if match.group(0) == '\x1b[0m' else match.group(0)
    out.append((color, text[pos:]))
    return [pair for pair in out if pair[0] is not None]

def events(lines):  # name -> (the line, the line without colors and without the date, colored runs)
    found = {}
    for line in lines:
        bare = EVENT.match(ESCAPE.sub('', line))
        if bare:
            found[bare.group(3)] = (line, WHEN.sub('<date time>', bare.group(0)), colored(line))
    return found

def answer(lines):  # The query result; anything else is reported by a marker and never printed.
    values = [line for line in map(lambda l: ESCAPE.sub('', l), lines) if re.fullmatch(r'[0-9]+', line)]
    return values[0] if len(values) == 1 else 'not a single value'

terminal, pipe = on_a_terminal(), on_a_pipe()
print('answer on a terminal      %s' % answer(terminal))
print('answer on a pipe          %s' % answer(pipe))
by_name, on_pipe = events(terminal), events(pipe)
line, bare, fields = by_name['SelectedRows']
gauge = by_name['TemporaryDataOnDiskUsage']
# The same row printed both ways: the colors must not change a single byte of the text, which
# also pins the literals `[`, `] `, ` [ `, ` ] `, `: `, ` (` and `)` of the format.
print('row on a terminal         %s' % bare)
print('row on a pipe             %s' % on_pipe['SelectedRows'][1])
print('gauge row on a terminal   %s' % gauge[1])
# Which text each of the four color pairs wraps, in the order the fields are printed.
print('colored fields %s' % ' '.join('%d={%s}' % (n + 1, t) for n, (_, t) in enumerate(fields)))
escapes = ESCAPE.findall(line)
print('color escapes %d, of them resets %d' % (len(escapes), escapes.count('\x1b[0m')))
print('every color is a 24-bit rgb escape %s' % all(RGB.fullmatch(c) for c, _ in fields))
print('the four colors of a row are distinct %s' % (len({c for c, _ in fields}) == 4))
print('one host color on every row %s' % (len({row[2][0][0] for row in by_name.values()}) == 1))
print('two event names get two colors %s' % (fields[2][0] != gauge[2][2][0]))
print('two event types get two colors %s' % (fields[3][0] != gauge[2][3][0]))
print('on a pipe the row carries no color escape %s' % (not ESCAPE.search(on_pipe['SelectedRows'][0])))
PYEOF
