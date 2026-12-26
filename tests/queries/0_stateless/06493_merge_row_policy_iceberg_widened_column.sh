#!/usr/bin/env bash
# Tags: no-fasttest

# The row policy of a `Merge` table is pushed down to the read of its Iceberg child with the column types of the
# `Merge` table. After an external writer widens a column of the child, the filter must still be evaluated on the
# columns of the table state that is read, also when `UNION ALL` branches read different pinned snapshots.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
POLICY="policy_${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -rf "${DIR}"; $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS ${POLICY} ON ${CLICKHOUSE_DATABASE}.m"' EXIT

ICEBERG_SETTINGS="--allow_insert_into_iceberg 1 --allow_experimental_iceberg_compaction 0 --iceberg_delete_data_on_drop 0"

$CLICKHOUSE_CLIENT $ICEBERG_SETTINGS -m -q "
DROP TABLE IF EXISTS m;
DROP TABLE IF EXISTS lake;
DROP TABLE IF EXISTS writer;
CREATE TABLE lake (k Int32) ENGINE = IcebergLocal('${DIR}/lake/', 'Parquet');
INSERT INTO lake SELECT number FROM numbers(100);
CREATE TABLE writer ENGINE = IcebergLocal('${DIR}/lake/', 'Parquet');
CREATE TABLE m (k Int32) ENGINE = Merge(currentDatabase(), '^lake\$');
CREATE ROW POLICY ${POLICY} ON ${CLICKHOUSE_DATABASE}.m USING -k > -10 TO ALL;
SELECT count() FROM lake;
"

S1=$($CLICKHOUSE_CLIENT -q "SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = 'lake' ORDER BY made_current_at DESC LIMIT 1")

echo "first read after widening"
$CLICKHOUSE_CLIENT $ICEBERG_SETTINGS -q "ALTER TABLE writer MODIFY COLUMN k Int64"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM m"

$CLICKHOUSE_CLIENT $ICEBERG_SETTINGS -q "INSERT INTO writer VALUES (-5)"
S2=$($CLICKHOUSE_CLIENT -q "SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = 'lake' ORDER BY made_current_at DESC LIMIT 1")

echo "old snapshot, then new"
$CLICKHOUSE_CLIENT -q "
SELECT * FROM (
SELECT 'old', count(), sum(k) FROM (SELECT k FROM m SETTINGS iceberg_snapshot_id = ${S1})
UNION ALL
SELECT 'new', count(), sum(k) FROM (SELECT k FROM m SETTINGS iceberg_snapshot_id = ${S2})
) ORDER BY 1"

echo "new snapshot, then old"
$CLICKHOUSE_CLIENT -q "
SELECT * FROM (
SELECT 'new', count(), sum(k) FROM (SELECT k FROM m SETTINGS iceberg_snapshot_id = ${S2})
UNION ALL
SELECT 'old', count(), sum(k) FROM (SELECT k FROM m SETTINGS iceberg_snapshot_id = ${S1})
) ORDER BY 1"

$CLICKHOUSE_CLIENT -m -q "
DROP ROW POLICY ${POLICY} ON ${CLICKHOUSE_DATABASE}.m;
DROP TABLE m;
DROP TABLE writer;
DROP TABLE lake;
"
