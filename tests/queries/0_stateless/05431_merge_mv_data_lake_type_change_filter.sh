#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-replicated-database: a refreshable materialized view in a `Replicated` database rejects a non-replicated target.

# Another writer widens `k` of a data lake table to `Int64` and inserts a row. The next read through a `Merge` table, a
# materialized view or a `Buffer` table must see that row, and must run a row policy or `PREWHERE` built for `Int32` on the
# new type. Each case has its own table, so its read is the first after the widening. `t_writer*` is a second table object
# over the same Iceberg table, standing in for the other writer.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
DB_LAZY="${CLICKHOUSE_DATABASE}_lazy"

drop_policies()
{
    $CLICKHOUSE_CLIENT -m -q "
    DROP ROW POLICY IF EXISTS p1 ON ${CLICKHOUSE_DATABASE}.t_merge1;
    DROP ROW POLICY IF EXISTS p3 ON ${CLICKHOUSE_DATABASE}.mv3;
    DROP ROW POLICY IF EXISTS p4 ON ${CLICKHOUSE_DATABASE}.rmv4;
    DROP ROW POLICY IF EXISTS p5 ON ${CLICKHOUSE_DATABASE}.t_tf5;
    DROP ROW POLICY IF EXISTS p6 ON ${CLICKHOUSE_DATABASE}.t_buffer6;
    DROP ROW POLICY IF EXISTS p7 ON ${CLICKHOUSE_DATABASE}.t_merge7;
    DROP ROW POLICY IF EXISTS p8 ON ${DB_LAZY}.t_merge;
    "
}
trap 'drop_policies; $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${DB_LAZY}"; rm -rf "${DIR}"_*' EXIT

CLIENT="$CLICKHOUSE_CLIENT --allow_insert_into_iceberg 1 --allow_experimental_iceberg_compaction 0 --iceberg_delete_data_on_drop 0"

for i in 1 2 3 4 5 6 7; do
    $CLIENT -m -q "
    CREATE TABLE t_lake$i (k Int32) ENGINE = IcebergLocal('${DIR}_$i/', 'Parquet');
    INSERT INTO t_lake$i SELECT number FROM numbers(100);
    CREATE TABLE t_writer$i ENGINE = IcebergLocal('${DIR}_$i/', 'Parquet');
    "
done

$CLIENT -m -q "
CREATE TABLE t_merge1 ENGINE = Merge(currentDatabase(), '^t_lake1\$');
CREATE ROW POLICY p1 ON t_merge1 USING -k > -10 TO ALL;
SELECT count() FROM t_lake1 FORMAT Null;
ALTER TABLE t_writer1 MODIFY COLUMN k Int64;
INSERT INTO t_writer1 VALUES (5);
SELECT 'Merge, row policy', count(), sum(k) FROM t_merge1;

CREATE TABLE t_merge2 ENGINE = Merge(currentDatabase(), '^t_lake2\$');
SELECT count() FROM t_lake2 FORMAT Null;
ALTER TABLE t_writer2 MODIFY COLUMN k Int64;
INSERT INTO t_writer2 VALUES (5);
SELECT 'Merge, PREWHERE', count(), sum(k) FROM t_merge2 PREWHERE -k > -10;

CREATE TABLE src (k Int32) ENGINE = Null;
CREATE MATERIALIZED VIEW mv3 TO t_lake3 (k Int32) AS SELECT k FROM src;
CREATE ROW POLICY p3 ON mv3 USING -k > -10 TO ALL;
SELECT count() FROM t_lake3 FORMAT Null;
ALTER TABLE t_writer3 MODIFY COLUMN k Int64;
INSERT INTO t_writer3 VALUES (5);
SELECT 'materialized view, row policy', count(), sum(k) FROM mv3;

CREATE MATERIALIZED VIEW rmv4 REFRESH EVERY 1 YEAR APPEND TO t_lake4 (k Int32) EMPTY AS SELECT k FROM src;
CREATE ROW POLICY p4 ON rmv4 USING -k > -10 TO ALL;
SELECT count() FROM t_lake4 FORMAT Null;
ALTER TABLE t_writer4 MODIFY COLUMN k Int64;
INSERT INTO t_writer4 VALUES (5);
SELECT 'refreshable materialized view, row policy', count(), sum(k) FROM rmv4;

CREATE TABLE t_tf5 AS merge(currentDatabase(), '^t_lake5\$');
CREATE ROW POLICY p5 ON t_tf5 USING -k > -10 TO ALL;
SELECT count() FROM t_lake5 FORMAT Null;
SELECT count() FROM t_tf5 FORMAT Null;
ALTER TABLE t_writer5 MODIFY COLUMN k Int64;
INSERT INTO t_writer5 VALUES (5);
SELECT 'table AS merge(), row policy', count(), sum(k) FROM t_tf5;

CREATE MATERIALIZED VIEW mv6 TO t_lake6 (k Int32) AS SELECT k FROM src;
CREATE TABLE t_buffer6 (k Int32) ENGINE = Buffer(currentDatabase(), mv6, 1, 10, 100, 1, 1000000, 1, 1000000);
CREATE ROW POLICY p6 ON t_buffer6 USING -k > -10 TO ALL;
SELECT count() FROM t_lake6 FORMAT Null;
ALTER TABLE t_writer6 MODIFY COLUMN k Int64;
INSERT INTO t_writer6 VALUES (5);
SELECT 'Buffer over a materialized view, row policy', count(), sum(k) FROM t_buffer6;
"

# Each read uses the snapshot its own settings select, and the filters get the types of that snapshot.
OLD_SNAPSHOT=$($CLIENT -q "SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't_lake7'")
$CLIENT -m -q "
CREATE TABLE t_merge7 ENGINE = Merge(currentDatabase(), '^t_lake7\$');
CREATE ROW POLICY p7 ON t_merge7 USING -k > -10 TO ALL;
ALTER TABLE t_writer7 MODIFY COLUMN k Int64;
INSERT INTO t_writer7 VALUES (5);
SELECT * FROM
(
    SELECT 'Merge, old snapshot', count(), sum(k) FROM t_merge7 SETTINGS iceberg_snapshot_id = ${OLD_SNAPSHOT}
    UNION ALL
    SELECT 'Merge, new snapshot', count(), sum(k) FROM t_merge7
)
ORDER BY ALL;
"

# In a database with `lazy_load_tables`, `DETACH` / `ATTACH DATABASE` installs a stand-in that reports
# the columns of its `CREATE` query until it is loaded.
$CLIENT -m -q "
DROP DATABASE IF EXISTS ${DB_LAZY};
CREATE DATABASE ${DB_LAZY} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE ${DB_LAZY}.t_lake (k Int32) ENGINE = IcebergLocal('${DIR}_8/', 'Parquet');
INSERT INTO ${DB_LAZY}.t_lake SELECT number FROM numbers(100);
CREATE TABLE ${DB_LAZY}.t_writer ENGINE = IcebergLocal('${DIR}_8/', 'Parquet');
CREATE TABLE ${DB_LAZY}.t_merge ENGINE = Merge('${DB_LAZY}', '^t_lake\$');
CREATE ROW POLICY p8 ON ${DB_LAZY}.t_merge USING -k > -10 TO ALL;
ALTER TABLE ${DB_LAZY}.t_writer MODIFY COLUMN k Int64;
INSERT INTO ${DB_LAZY}.t_writer VALUES (5);
DETACH DATABASE ${DB_LAZY};
ATTACH DATABASE ${DB_LAZY};
SELECT 'lazy Merge, row policy', count(), sum(k) FROM ${DB_LAZY}.t_merge;
"

$CLIENT -q "
DROP TABLE t_buffer6, mv3, rmv4, mv6, src;
DROP TABLE t_merge1, t_merge2, t_tf5, t_merge7;
DROP TABLE t_lake1, t_lake2, t_lake3, t_lake4, t_lake5, t_lake6, t_lake7;
DROP TABLE t_writer1, t_writer2, t_writer3, t_writer4, t_writer5, t_writer6, t_writer7;
"
