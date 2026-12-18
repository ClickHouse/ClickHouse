#!/usr/bin/env bash

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work=$(mktemp -d "$CLICKHOUSE_TMP/autonomous_stderr.XXXXXX")
trap 'rm -rf "$work"' EXIT
mkfifo "$work/release" "$work/published"

cat > "$work/producer" <<'SCRIPT'
#!/usr/bin/env python3
import os
import signal
from pathlib import Path

os.chdir(Path(__file__).parent)
if Path("started").exists():
    print("1\n99", flush=True)
    raise SystemExit
Path("started").touch()
print("1\n10", flush=True)
with open("release") as release:
    release.readline()
print("1\n20", flush=True)

# Put a full pipe of diagnostics beside the queued result before the next query starts.
signal.signal(signal.SIGPIPE, signal.SIG_DFL)
chunk = b"idle progress\n" * 4096
os.set_blocking(2, False)
try:
    while True:
        os.write(2, chunk)
except BlockingIOError:
    pass
os.set_blocking(2, True)
with open("published", "w") as published:
    print("ready", file=published)
while True:
    os.write(2, chunk)
SCRIPT

cat > "$work/publish" <<'SCRIPT'
#!/bin/sh
cd "$(dirname "$0")" || exit 1
echo go > release
read -r ready < published || exit 1
echo "$ready"
SCRIPT

chmod +x "$work/producer" "$work/publish"
$CLICKHOUSE_LOCAL --path "$work/local" --query "
    CREATE TABLE feed (v UInt32) ENGINE = ExecutablePool('producer', TSV)
        SETTINGS pool_size = 1, stderr_reaction = 'log_last', command_termination_timeout = 1;
    SELECT v FROM feed;
    SELECT * FROM executable('publish', TSV, 'status String');
    SELECT v FROM feed;
" -- --user_scripts_path="$work"
