#!/usr/bin/env bash
# Tags: no-replicated-database, no-parallel-replicas
# no-replicated-database: the test creates its own database.
# no-parallel-replicas: another replica looks the table up itself, possibly after the `ALTER`.

# A table of a database with `lazy_load_tables` is altered between the analysis and the read of a query.
# The query must read the columns it was analyzed with, as it does for a table of an ordinary database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB_LAZY="${CLICKHOUSE_DATABASE}_lazy"
OUT="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
ALTERED="${CLICKHOUSE_TEST_UNIQUE_NAME}.altered"

cleanup() {
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS \`${DB_LAZY}\` SYNC; DROP TABLE IF EXISTS ordinary" 2>/dev/null
    rm -f "${OUT}".* "${USER_FILES_PATH}/${ALTERED}".*
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -m -q "
    CREATE DATABASE \`${DB_LAZY}\` ENGINE = Atomic SETTINGS lazy_load_tables = 1;
    CREATE TABLE \`${DB_LAZY}\`.modify_string (x String) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE \`${DB_LAZY}\`.modify_number (x UInt8) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE \`${DB_LAZY}\`.rename_column (x String) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE \`${DB_LAZY}\`.drop_column (x String, y UInt8) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE ordinary (x String) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO \`${DB_LAZY}\`.modify_string VALUES ('old');
    INSERT INTO \`${DB_LAZY}\`.modify_number VALUES (1), (2), (3);
    INSERT INTO \`${DB_LAZY}\`.rename_column VALUES ('old');
    INSERT INTO \`${DB_LAZY}\`.drop_column VALUES ('old', 1);
    INSERT INTO ordinary VALUES ('old');
    DETACH DATABASE \`${DB_LAZY}\`;
    ATTACH DATABASE \`${DB_LAZY}\`;
    SELECT 'not loaded', count() FROM system.tables WHERE database = '${DB_LAZY}' AND engine = 'TableProxy';
"

check() {
    local database=$1 table=$2 expression=$3 alter=$4
    local query_id="${CLICKHOUSE_DATABASE}_${table}"

    # The scalar subquery runs during the analysis, after the table has been resolved. It waits until the script creates a file
    # after the `ALTER`, and returns 0 if the file is still missing after 600 checks.
    # `materialize` keeps `file` from being calculated once in advance. `toTypeName` shows the type before the `ALTER`.
    ${CLICKHOUSE_CLIENT} --query_id "${query_id}" -q "
        SELECT '${table}', toTypeName(any(x)), ${expression},
            (SELECT count() FROM (
                SELECT 1 FROM numbers(600)
                WHERE sleepEachRow(0.1) < length(file(materialize('${ALTERED}.${table}'), '')) LIMIT 1))
        FROM \`${database}\`.${table}
        SETTINGS enable_shared_storage_snapshot_in_query = 0, max_block_size = 1, max_threads = 1" > "${OUT}.${table}" 2>&1 &
    local reader=$!

    # `read_rows` counts the rows of the subquery now: the query has its snapshot, but has not read the table yet.
    for _ in {1..600}
    do
        [ "$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "SELECT count() FROM system.processes WHERE query_id = '${query_id}' AND read_rows > 0")" = 1 ] && break
        kill -0 "${reader}" 2>/dev/null || break
        sleep 0.1
    done

    # `alter_sync = 0`: returns when the metadata is changed, without waiting for the mutation.
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "ALTER TABLE \`${database}\`.${table} ${alter} SETTINGS alter_sync = 0"
    echo 'altered' > "${USER_FILES_PATH}/${ALTERED}.${table}"
    wait "${reader}"
}

# `toStringCutToZero` gives the same result for either type.
check "${DB_LAZY}" modify_string "toStringCutToZero(anyLast(x))" "MODIFY COLUMN x FixedString(16)" &
check "${DB_LAZY}" modify_number "sum(x)" "MODIFY COLUMN x UInt64" &
check "${DB_LAZY}" rename_column "anyLast(x)" "RENAME COLUMN x TO y" &
check "${DB_LAZY}" drop_column "anyLast(x)" "DROP COLUMN x" &
check "${CLICKHOUSE_DATABASE}" ordinary "toStringCutToZero(anyLast(x))" "MODIFY COLUMN x FixedString(16)" &
wait

for table in modify_string modify_number rename_column drop_column ordinary
do
    cat "${OUT}.${table}"
done
