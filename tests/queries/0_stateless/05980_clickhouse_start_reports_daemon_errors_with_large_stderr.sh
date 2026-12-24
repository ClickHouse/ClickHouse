#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `clickhouse start` runs `clickhouse-server --daemon` with its stdout and stderr connected to pipes.
# The daemon writes a lot of diagnostics into stderr (one line per merged config file) before it fails,
# which is more than the capacity of a pipe. `clickhouse start` must read both pipes concurrently:
# otherwise it waits for the end of stdout while the daemon is blocked on writing into stderr.

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_large_stderr"
rm -rf "$work"
mkdir -p "$work/bin" "$work/config.d"
trap 'rm -rf "$work"' EXIT

ln -s "$CLICKHOUSE_BINARY" "$work/bin/clickhouse-server"

cat > "$work/config.xml" <<XML
<clickhouse>
    <filesystem_isolation>disabled</filesystem_isolation>
    <logger>
        <stderr>$work/no_such_directory/stderr.log</stderr>
    </logger>
</clickhouse>
XML

for i in $(seq 1 1024); do
    printf '<clickhouse/>' > "$work/config.d/$i.xml"
done

timeout 120 "$CLICKHOUSE_BINARY" start --user '' --binary-path "$work/bin" --config-path "$work" --pid-path "$work/run" \
    > "$work/stdout" 2> "$work/stderr"
code=$?
echo "exit code is non-zero: $(( code != 0 )), timed out: $(( code == 124 ))"
grep -q -F "(logger.stderr) is not writable" "$work/stdout" "$work/stderr" && echo "the error is shown"
