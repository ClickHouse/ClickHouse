#!/usr/bin/env bash

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work=$(mktemp -d "$CLICKHOUSE_TMP/autonomous_stderr_eof.XXXXXX")
trap 'rm -rf "$work"' EXIT
mkfifo "$work/release" "$work/published"

cat > "$work/producer" <<'SCRIPT'
#!/usr/bin/env python3
import os
import sys

os.close(2)
os.write(1, b"1\n10\n1\n20\n")
# Stay alive until the pool closes stdin.
sys.stdin.readline()
SCRIPT

cat > "$work/finite" <<'SCRIPT'
#!/usr/bin/env python3
import os
import sys
from pathlib import Path

os.chdir(Path(__file__).parent)
if Path("finished").exists():
    os.write(1, b"1\n30\n")
    sys.stdin.readline()
else:
    os.write(1, b"1\n10\n")
    with open("release") as release:
        release.readline()
    os.write(1, b"1\n20\n")
    os.close(1)
    Path("finished").touch()
    with open("published", "w") as published:
        print("ready", file=published)
SCRIPT

cat > "$work/publish" <<'SCRIPT'
#!/bin/sh
cd "$(dirname "$0")" || exit 1
echo go > release
read -r ready < published || exit 1
echo "$ready"
SCRIPT

chmod +x "$work/producer" "$work/finite" "$work/publish"

$CLICKHOUSE_LOCAL --path "$work/local" --query "
    CREATE TABLE feed (v UInt32) ENGINE = ExecutablePool('producer', TSV)
        SETTINGS pool_size = 1, stderr_reaction = 'throw';
    SELECT v FROM feed;
    SELECT v FROM feed;

    CREATE TABLE finite_feed (v UInt32) ENGINE = ExecutablePool('finite', TSV)
        SETTINGS pool_size = 1, check_exit_code = 1;
    SELECT v FROM finite_feed;
    SELECT * FROM executable('publish', TSV, 'status String');
    SELECT v FROM finite_feed;
    SELECT v FROM finite_feed;
" -- --user_scripts_path="$work"
