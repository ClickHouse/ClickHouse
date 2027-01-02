#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-replicated-database: a refreshable materialized view in a `Replicated` database rejects a non-replicated target.

# A row policy or `PREWHERE` on a `Merge` table or a materialized view over a data lake table must be checked
# against the snapshot the read uses: after another writer widens `k` to `Int64` and inserts a row, the read
# must see that row, and the filter must not be pushed into it as built for `Int32`. Each case has its own
# table, so its read is the first after its own widening. `t_writer*` is a second table object over the same
# Iceberg table, standing in for an external writer.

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
    DROP ROW POLICY IF EXISTS p6 ON ${DB_LAZY}.t_merge;
    "
}
trap 'drop_policies; $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${DB_LAZY}"; rm -rf "${DIR}"_*' EXIT

CLIENT="$CLICKHOUSE_CLIENT --allow_insert_into_iceberg 1 --allow_experimental_iceberg_compaction 0 --iceberg_delete_data_on_drop 0"

for i in 1 2 3 4 5; do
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
SELECT 'Merge, PREWHERE', count(), sum(k) FROM t_merge2 PREWHERE -k > -10; -- { serverError ILLEGAL_PREWHERE }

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
"

# In a database with `lazy_load_tables`, `DETACH` / `ATTACH DATABASE` installs a stand-in that reports
# the columns of its `CREATE` query until it is loaded.
$CLIENT -m -q "
DROP DATABASE IF EXISTS ${DB_LAZY};
CREATE DATABASE ${DB_LAZY} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE ${DB_LAZY}.t_lake (k Int32) ENGINE = IcebergLocal('${DIR}_6/', 'Parquet');
INSERT INTO ${DB_LAZY}.t_lake SELECT number FROM numbers(100);
CREATE TABLE ${DB_LAZY}.t_writer ENGINE = IcebergLocal('${DIR}_6/', 'Parquet');
CREATE TABLE ${DB_LAZY}.t_merge ENGINE = Merge('${DB_LAZY}', '^t_lake\$');
CREATE ROW POLICY p6 ON ${DB_LAZY}.t_merge USING -k > -10 TO ALL;
ALTER TABLE ${DB_LAZY}.t_writer MODIFY COLUMN k Int64;
INSERT INTO ${DB_LAZY}.t_writer VALUES (5);
DETACH DATABASE ${DB_LAZY};
ATTACH DATABASE ${DB_LAZY};
SELECT 'lazy Merge, row policy', count(), sum(k) FROM ${DB_LAZY}.t_merge;
"

# A child that cannot be refreshed (here: its newest metadata file is corrupt) fails only a query that reads it,
# and is not read from its old snapshot.
$CLIENT -m -q "
CREATE TABLE t_lake7 (k Int32) ENGINE = IcebergLocal('${DIR}_7/', 'Parquet');
INSERT INTO t_lake7 VALUES (1);
CREATE TABLE t_ok7 (k Int32) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_ok7 VALUES (2);
CREATE TABLE t_merge7 (k Int32) ENGINE = Merge(currentDatabase(), '^t_(lake|ok)7\$');
CREATE MATERIALIZED VIEW mv7 TO t_lake7 (k Int32) AS SELECT k FROM src;
CREATE MATERIALIZED VIEW mv7_definer TO t_merge7 (k Int32) DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT k FROM src;
"
echo '{' > "${DIR}_7/metadata/v99.metadata.json"
$CLIENT -m -q "
SELECT 'broken child skipped by _table', count(), sum(k) FROM t_merge7 WHERE _table = 't_ok7';
DESCRIBE TABLE t_merge7;
DESCRIBE TABLE mv7;
SELECT count(), sum(k) FROM t_merge7; -- { serverError INCORRECT_DATA }
SELECT count(), sum(k) FROM mv7; -- { serverError INCORRECT_DATA }
SELECT count(), sum(k) FROM mv7_definer; -- { serverError INCORRECT_DATA }
"

# The same for a lazily loaded child when the database replaces its stand-in with the loaded table between the refresh
# and the read: the first query holds the stand-in, and ends while the second one sleeps after its refresh.
$CLIENT -q "DETACH DATABASE ${DB_LAZY}; ATTACH DATABASE ${DB_LAZY}"
$CLIENT -q "SELECT sleep(3) FROM ${DB_LAZY}.t_lake LIMIT 1 FORMAT Null" &
for _ in {1..600}; do
    [ "$($CLIENT -q "SELECT engine FROM system.tables WHERE database = '${DB_LAZY}' AND name = 't_lake'")" = IcebergLocal ] && break
    sleep 0.1
done
echo '{' > "${DIR}_6/metadata/v99.metadata.json"
$CLIENT -q "SELECT (SELECT sleep(3)), count(), sum(k) FROM ${DB_LAZY}.t_merge -- { serverError INCORRECT_DATA }"
wait

# `DESCRIBE` of a `Merge` table over `Merge` tables that read each other works, without walking every path through
# them first.
$CLIENT -m -q "
CREATE TABLE cyc8 (k Int32) ENGINE = Memory;
CREATE TABLE cyc8_m1 (k Int32) ENGINE = Merge(currentDatabase(), '^cyc8');
CREATE TABLE cyc8_m2 (k Int32) ENGINE = Merge(currentDatabase(), '^cyc8');
CREATE TABLE cyc8_m3 (k Int32) ENGINE = Merge(currentDatabase(), '^cyc8');
CREATE TABLE t_merge8 (k Int32) ENGINE = Merge(currentDatabase(), '^cyc8_m1\$');
DESCRIBE TABLE t_merge8;
DROP TABLE t_merge8, cyc8_m1, cyc8_m2, cyc8_m3, cyc8;
"

# The deadline is checked between the children's refreshes, as between their plans: a query past it refreshes none.
$CLIENT -m -q "
CREATE TABLE t_merge9 (k Int64) ENGINE = Merge(currentDatabase(), '^t_lake[1-5]\$');
SELECT sum(k) FROM t_merge9 SETTINGS max_execution_time = 0.000001, timeout_overflow_mode = 'throw', log_comment = '05431_deadline'; -- { serverError TIMEOUT_EXCEEDED }
SYSTEM FLUSH LOGS query_log;
SELECT 'metadata parses past the deadline', ProfileEvents['IcebergMetadataJSONParses'] FROM system.query_log
WHERE current_database = currentDatabase() AND log_comment = '05431_deadline' AND type != 'QueryStart';
"

$CLIENT -q "
DROP TABLE mv3, rmv4, mv7, mv7_definer, src;
DROP TABLE t_merge1, t_merge2, t_tf5, t_merge7, t_merge9, t_ok7, t_lake7;
DROP TABLE t_lake1, t_lake2, t_lake3, t_lake4, t_lake5, t_writer1, t_writer2, t_writer3, t_writer4, t_writer5;
"
