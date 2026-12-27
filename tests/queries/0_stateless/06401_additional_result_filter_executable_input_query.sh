#!/usr/bin/env bash
# `additional_result_filter` and `extremes` apply to the result of the query, not to the input queries of `Executable`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SCRIPTS_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/06401_scripts_XXXXXX")
trap 'rm -rf "${SCRIPTS_DIR}"' EXIT

cat > "${SCRIPTS_DIR}/cat.sh" << 'SCRIPT'
#!/usr/bin/env bash
exec cat
SCRIPT
chmod +x "${SCRIPTS_DIR}/cat.sh"

cat > "${SCRIPTS_DIR}/count.sh" << 'SCRIPT'
#!/usr/bin/env bash
wc -l | tr -d ' '
SCRIPT
chmod +x "${SCRIPTS_DIR}/count.sh"

cat > "${SCRIPTS_DIR}/cat_pool.sh" << 'SCRIPT'
#!/usr/bin/env bash
while IFS= read -r n; do
    printf '%s\n' "${n}"
    for ((i = 0; i < n; i++)); do
        IFS= read -r line
        printf '%s\n' "${line}"
    done
done
SCRIPT
chmod +x "${SCRIPTS_DIR}/cat_pool.sh"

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

    CREATE TABLE exec_pool_t (x UInt64) ENGINE = ExecutablePool('cat_pool.sh', 'TSV', (SELECT number FROM numbers(3)))
    SETTINGS send_chunk_header = 1, pool_size = 1;
    SELECT x FROM exec_pool_t ORDER BY x SETTINGS additional_result_filter = 'x = 2';

    SELECT c FROM executable('count.sh', 'TSV', 'c UInt64', (SELECT number AS c FROM numbers(5)))
    SETTINGS additional_result_filter = 'c >= 2';

    SELECT x FROM executable('count.sh', 'TSV', 'x UInt64', (SELECT number FROM numbers(3))) SETTINGS extremes = 1;
"
