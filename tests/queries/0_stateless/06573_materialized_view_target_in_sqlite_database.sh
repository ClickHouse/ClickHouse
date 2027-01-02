#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs SQLite

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB_PATH="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.sqlite"
rm -f "${DB_PATH}"
sqlite3 "${DB_PATH}" "CREATE TABLE target (x INTEGER); INSERT INTO target VALUES (1), (2), (3);"

# An `SQLite` database creates a new table object on every lookup.
${CLICKHOUSE_LOCAL} --query "
    CREATE TABLE source (x Int64) ENGINE = MergeTree ORDER BY x;

    CREATE DATABASE sqlite_db ENGINE = SQLite('${DB_PATH}');
    CREATE MATERIALIZED VIEW mv TO sqlite_db.target (x Int64) AS SELECT x FROM source;

    SELECT count(), sum(x) FROM mv;
" 2>&1 | grep -av "ASan doesn't fully support makecontext/swapcontext functions"
echo "exit code: ${PIPESTATUS[0]}"

rm "${DB_PATH}"
