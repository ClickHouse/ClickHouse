#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires the SQLite library, which is not built in the fast test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB_PATH=$(mktemp "$CLICKHOUSE_TMP/storage_alias_sqlite_generated_XXXXXX.sqlite")
trap 'rm -f "$DB_PATH"' EXIT
rm -f "$DB_PATH"

sqlite3 "$DB_PATH" 'CREATE TABLE remote_table(a INTEGER, b INTEGER GENERATED ALWAYS AS (a + 1) STORED);'

# A generated column is a MATERIALIZED column without an expression. SQLite computes it and rejects an explicit value.
${CLICKHOUSE_LOCAL} --multiquery --query "
    CREATE TABLE local_table ENGINE = SQLite('$DB_PATH', 'remote_table');
    CREATE TABLE alias_table ENGINE = Alias('local_table');
    INSERT INTO alias_table (a) VALUES (2);
    SELECT a, b FROM local_table;
"
