#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the SQLite library

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SQLITE_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.sqlite3"
rm -f "$SQLITE_FILE"
sqlite3 "$SQLITE_FILE" "CREATE TABLE target (x BIGINT NOT NULL, s TEXT NOT NULL); INSERT INTO target VALUES (1, 'a'), (2, 'b'), (3, 'c');"

READS=""
for wrapper in mv alias_table buffer_table merge_table view_over_alias
do
    READS+="
SELECT '-- $wrapper';
SELECT count() FROM $wrapper;
SELECT count(), sum(x) FROM $wrapper WHERE x > 1;
SELECT count() FROM $wrapper JOIN other USING (x);
SELECT count() FROM other JOIN $wrapper USING (x);
SELECT count() FROM other WHERE (x, s) IN $wrapper;
"
done

# A `SQLite` database creates a new table object on every lookup.
${CLICKHOUSE_LOCAL} --query "
CREATE DATABASE sqlite_db ENGINE = SQLite('$SQLITE_FILE');
CREATE TABLE source (x Int64, s String) ENGINE = MergeTree ORDER BY x;
CREATE TABLE other (x Int64, s String) ENGINE = MergeTree ORDER BY x;
INSERT INTO other VALUES (2, 'b'), (3, 'c'), (4, 'd');

CREATE MATERIALIZED VIEW mv TO sqlite_db.target (x Int64, s String) AS SELECT x, s FROM source;
CREATE TABLE alias_table ENGINE = Alias(sqlite_db, 'target');
CREATE TABLE buffer_table (x Int64, s String) ENGINE = Buffer(sqlite_db, 'target', 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000);
CREATE TABLE merge_table (x Int64, s String) ENGINE = Merge(sqlite_db, '^target\$');
CREATE VIEW view_over_alias AS SELECT x, s FROM alias_table;
$READS
SELECT '-- INSERT';
INSERT INTO source VALUES (4, 'source');
INSERT INTO alias_table VALUES (5, 'alias');
INSERT INTO buffer_table VALUES (6, 'buffer');
SELECT count() FROM buffer_table;
OPTIMIZE TABLE buffer_table;
SELECT * FROM sqlite_db.target ORDER BY x;
"

rm "$SQLITE_FILE"
