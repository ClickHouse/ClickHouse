#!/usr/bin/env bash
# `additional_result_filter` applies to the result of the query, not to the input queries of `Executable`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SCRIPTS_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/06733_scripts_XXXXXX")
trap 'rm -rf "${SCRIPTS_DIR}"' EXIT

cat > "${SCRIPTS_DIR}/cat.sh" << 'SCRIPT'
#!/usr/bin/env bash
exec cat
SCRIPT
chmod +x "${SCRIPTS_DIR}/cat.sh"

CONFIG_FILE="${SCRIPTS_DIR}/local_config.xml"
cat > "${CONFIG_FILE}" << EOF
<clickhouse>
    <user_scripts_path>${SCRIPTS_DIR}/</user_scripts_path>
</clickhouse>
EOF

$CLICKHOUSE_LOCAL --config-file="${CONFIG_FILE}" --query "
    SELECT x FROM executable('cat.sh', 'TSV', 'x UInt64', (SELECT number FROM numbers(3))) ORDER BY x
    SETTINGS additional_result_filter = 'x < 2';

    CREATE TABLE exec_t (x UInt64) ENGINE = Executable('cat.sh', 'TSV', (SELECT number FROM numbers(3)));
    SELECT x FROM exec_t ORDER BY x SETTINGS additional_result_filter = 'x = 1';
"
