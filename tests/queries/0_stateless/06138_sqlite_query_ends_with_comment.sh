#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires the SQLite library, which is not built in the fast test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.sqlite3"
rm -f "$DB"

sqlite3 "$DB" 'CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);'
sqlite3 "$DB" "INSERT INTO t1 VALUES (1, 'a'), (2, 'b'), (3, 'c');"

# A query passed to SQLite that ends with a comment.
${CLICKHOUSE_LOCAL} --multiquery "
SELECT id FROM sqlite('${DB}', query('SELECT id FROM t1 WHERE id <= 2 -- the first rows')) ORDER BY id;
DESCRIBE TABLE sqlite('${DB}', query('SELECT id, name FROM t1 -- all rows'));
"

rm -f "$DB"
