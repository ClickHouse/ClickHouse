#!/usr/bin/env bash
# Tags: no-fasttest

# A row policy pushed down to the read of a table defined by a table function (`CREATE TABLE ... AS icebergLocal(...)`)
# is built against the column types cached by that table, but executed in the read of the nested storage. After an
# external writer widens a column, the filter must be evaluated on the columns of the table state that is read.
# A policy that consists of a column (`USING k`) must be evaluated on the converted column, while the read keeps
# the column of the child.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
POLICY="policy_${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -rf "${DIR}"; $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS ${POLICY} ON ${CLICKHOUSE_DATABASE}.m_tf, ${POLICY} ON ${CLICKHOUSE_DATABASE}.tf, ${POLICY} ON ${CLICKHOUSE_DATABASE}.m_bare"' EXIT

ICEBERG_SETTINGS="--allow_insert_into_iceberg 1 --allow_experimental_iceberg_compaction 0 --iceberg_delete_data_on_drop 0"

$CLICKHOUSE_CLIENT $ICEBERG_SETTINGS -m -q "
DROP TABLE IF EXISTS m_tf;
DROP TABLE IF EXISTS m_bare;
DROP TABLE IF EXISTS tf;
DROP TABLE IF EXISTS lake;
DROP TABLE IF EXISTS writer;
DROP TABLE IF EXISTS bare;
DROP TABLE IF EXISTS bare_writer;

CREATE TABLE lake (k Int32) ENGINE = IcebergLocal('${DIR}/lake/', 'Parquet');
INSERT INTO lake SELECT number FROM numbers(100);
CREATE TABLE writer ENGINE = IcebergLocal('${DIR}/lake/', 'Parquet');
CREATE TABLE tf AS icebergLocal('${DIR}/lake/', 'Parquet');
CREATE TABLE m_tf (k Int32) ENGINE = Merge(currentDatabase(), '^tf\$');
CREATE ROW POLICY ${POLICY} ON ${CLICKHOUSE_DATABASE}.m_tf USING -k > -10 TO ALL;
CREATE ROW POLICY ${POLICY} ON ${CLICKHOUSE_DATABASE}.tf USING -k > -10 TO ALL;
SELECT count() FROM tf;

CREATE TABLE bare (k Int32) ENGINE = IcebergLocal('${DIR}/bare/', 'Parquet');
INSERT INTO bare VALUES (1);
CREATE TABLE bare_writer ENGINE = IcebergLocal('${DIR}/bare/', 'Parquet');
CREATE TABLE m_bare (k Int32) ENGINE = Merge(currentDatabase(), '^bare\$');
CREATE ROW POLICY ${POLICY} ON ${CLICKHOUSE_DATABASE}.m_bare USING k TO ALL;
SELECT count() FROM bare;
"

echo "table function, first read after widening"
$CLICKHOUSE_CLIENT $ICEBERG_SETTINGS -q "ALTER TABLE writer MODIFY COLUMN k Int64"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM m_tf"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(k) FROM tf"

echo "bare column policy"
$CLICKHOUSE_CLIENT $ICEBERG_SETTINGS -q "ALTER TABLE bare_writer MODIFY COLUMN k Int64"
$CLICKHOUSE_CLIENT $ICEBERG_SETTINGS -q "INSERT INTO bare_writer VALUES (4294967296)"
$CLICKHOUSE_CLIENT -q "SELECT k FROM m_bare ORDER BY k"
$CLICKHOUSE_CLIENT -q "SELECT k FROM m_bare ORDER BY k"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM m_bare"

$CLICKHOUSE_CLIENT -m -q "
DROP ROW POLICY ${POLICY} ON ${CLICKHOUSE_DATABASE}.m_tf, ${POLICY} ON ${CLICKHOUSE_DATABASE}.tf, ${POLICY} ON ${CLICKHOUSE_DATABASE}.m_bare;
DROP TABLE m_tf;
DROP TABLE m_bare;
DROP TABLE tf;
DROP TABLE writer;
DROP TABLE lake;
DROP TABLE bare_writer;
DROP TABLE bare;
"
