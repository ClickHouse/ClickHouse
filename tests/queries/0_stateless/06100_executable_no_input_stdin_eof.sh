#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A script that reads stdin until EOF must not block when `executable` is used without an input query:
# the write end of the child's stdin has to be closed, otherwise the query fails with
# "Pipe read timeout exceeded" after `command_read_timeout` milliseconds.

SCRIPTS_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/exec_stdin_scripts_XXXXXX")
trap 'rm -rf "${SCRIPTS_DIR}"' EXIT

cat > "${SCRIPTS_DIR}/echo_stdin_then_marker.sh" << 'SCRIPT'
#!/usr/bin/env bash
cat
echo 7
SCRIPT
chmod +x "${SCRIPTS_DIR}/echo_stdin_then_marker.sh"

CONFIG_FILE="${SCRIPTS_DIR}/local_config.xml"
cat > "${CONFIG_FILE}" << EOF
<clickhouse>
    <user_scripts_path>${SCRIPTS_DIR}/</user_scripts_path>
</clickhouse>
EOF

# No input query: stdin is closed, so `cat` terminates immediately and the script emits `7`.
$CLICKHOUSE_LOCAL \
    --config-file="${CONFIG_FILE}" \
    --query "SELECT * FROM executable('echo_stdin_then_marker.sh', 'TSV', 'x UInt64')"

# An input query that returns zero rows already delivered EOF and keeps working.
$CLICKHOUSE_LOCAL \
    --config-file="${CONFIG_FILE}" \
    --query "SELECT * FROM executable('echo_stdin_then_marker.sh', 'TSV', 'x UInt64', (SELECT number FROM numbers(0)))"

# With an input query the rows still reach stdin and are followed by EOF.
$CLICKHOUSE_LOCAL \
    --config-file="${CONFIG_FILE}" \
    --query "SELECT * FROM executable('echo_stdin_then_marker.sh', 'TSV', 'x UInt64', (SELECT number FROM numbers(3)))"

# The Executable table engine without an input query closes stdin the same way.
$CLICKHOUSE_LOCAL \
    --config-file="${CONFIG_FILE}" \
    --query "
CREATE TABLE t_exec_stdin (x UInt64) ENGINE = Executable('echo_stdin_then_marker.sh', 'TSV');
SELECT * FROM t_exec_stdin;"
