#!/usr/bin/env bash
# Tags: no-darwin
set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

work=$SHM_UDF_WORK
mkfifo "$work/ready"
cp "$SHM_UDF_SCRIPTS"/{shm_udf_noisy.py,go_signal.py,shm_protocol.py} "$work/"

# The worker writes `done` before each answer and a separate diagnostic between borrows.
# Only the former belongs in the second client's log.
shm_function log_worker executable_pool \
    '<pool_size>1</pool_size><shared_memory_size>4096</shared_memory_size><stderr_reaction>log</stderr_reaction>' \
    "shm_udf_noisy.py --stderr-before-frame line --after-answer stderr-flood --bytes 32 --go $work/release --marker $work/ready" | shm_functions

cat > "$work/check" <<'CLIENT'
#!/usr/bin/env bash
set -e
cd "$(dirname "$0")"
read -r port
touch release
read -r _ < ready
$CLICKHOUSE_CLIENT_BINARY --host 127.0.0.1 --port "$port" --send_logs_level warning \
    --query 'SELECT log_worker(2)' 2> client.log
CLIENT
chmod +x "$work/check"

$CLICKHOUSE_LOCAL --path "$work/local" --listen_host 127.0.0.1 --tcp_port 0 \
    --logger.level=information --logger.log="$work/server.log" --query "
    SYSTEM START LISTEN TCP;
    SELECT log_worker(1);
    SELECT * FROM executable('check', TSV, 'result String', (SELECT getServerPort('tcp_port')),
        SETTINGS command_read_timeout=60000, check_exit_code=1);
" -- --user_scripts_path="$work" --user_defined_executable_functions_config="$work/shm_function.xml" 2> "$work/local.err" \
    || { cat "$work/local.err" "$work/client.log" >&2; exit 1; }

idle_diagnostic=eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee
grep -Fq "$idle_diagnostic" "$work/server.log"
grep -Fq 'Executable generates stderr: done' "$work/client.log"
if grep -F "$idle_diagnostic" "$work/client.log"; then exit 1; fi
