#!/usr/bin/env bash
set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work=$(mktemp -d "$CLICKHOUSE_TMP/idle-stderr.XXXXXX")
trap 'rm -rf "$work"' EXIT
mkfifo "$work/release" "$work/ready"

cat > "$work/worker" <<'WORKER'
#!/usr/bin/env bash
cd "$(dirname "$0")"
while read -r n; do
    if [[ $n == 1 ]]; then
        echo 1
        read -r _ < release
        echo 'idle diagnostic' >&2
        echo ready > ready
    else
        echo 'current diagnostic' >&2
        echo "$n"
    fi
done
WORKER

cat > "$work/check" <<'CLIENT'
#!/usr/bin/env bash
set -e
cd "$(dirname "$0")"
read -r port
echo release > release
read -r _ < ready
$CLICKHOUSE_CLIENT_BINARY --host 127.0.0.1 --port "$port" --send_logs_level warning \
    --query 'SELECT log_worker(2)' 2> client.log
CLIENT
chmod +x "$work/worker" "$work/check"

cat > "$work/functions.xml" <<'XML'
<functions><function>
    <type>executable_pool</type><name>log_worker</name><command>worker</command>
    <argument><type>UInt64</type></argument><return_type>UInt64</return_type>
    <format>TSV</format><pool_size>1</pool_size><stderr_reaction>log</stderr_reaction>
</function></functions>
XML

$CLICKHOUSE_LOCAL --path "$work/local" --listen_host 127.0.0.1 --tcp_port 0 \
    --logger.level=information --logger.log="$work/server.log" --query "
    SYSTEM START LISTEN TCP;
    SELECT log_worker(1);
    SELECT * FROM executable('check', TSV, 'result UInt64', (SELECT getServerPort('tcp_port')),
        SETTINGS command_read_timeout=60000, check_exit_code=1);
" -- --user_scripts_path="$work" --user_defined_executable_functions_config="$work/functions.xml" 2> "$work/local.err" \
    || { cat "$work/local.err" "$work/client.log" >&2; exit 1; }

grep -Fq 'idle diagnostic' "$work/server.log"
grep -Fq 'current diagnostic' "$work/client.log"
if grep -F 'idle diagnostic' "$work/client.log"; then exit 1; fi
