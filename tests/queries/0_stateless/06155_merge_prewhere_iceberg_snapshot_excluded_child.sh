#!/usr/bin/env bash
# Tags: no-fasttest

# An explicit `PREWHERE` through `Merge` does not refresh the children that the query does not read for the table
# state it selects: a snapshot of one Iceberg table does not exist in another one, excluded by `_table`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
trap 'rm -rf "${DIR}"' EXIT

ICEBERG_SETTINGS="--allow_insert_into_iceberg 1 --allow_experimental_iceberg_compaction 0 --iceberg_delete_data_on_drop 0"

$CLICKHOUSE_CLIENT $ICEBERG_SETTINGS -m -q "
DROP TABLE IF EXISTS a;
DROP TABLE IF EXISTS b;
DROP TABLE IF EXISTS m;
CREATE TABLE a (id Int64) ENGINE = IcebergLocal('${DIR}/a/', 'Parquet');
CREATE TABLE b (id Int64) ENGINE = IcebergLocal('${DIR}/b/', 'Parquet');
INSERT INTO a VALUES (1), (2);
INSERT INTO a VALUES (3), (4), (5);
INSERT INTO b VALUES (9);
CREATE TABLE m (id Int64) ENGINE = Merge(currentDatabase(), '^(a|b)\$');
"

S1=$($CLICKHOUSE_CLIENT -q "SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = 'a' ORDER BY made_current_at LIMIT 1")

$CLICKHOUSE_CLIENT -q "SELECT id FROM m PREWHERE id > 0 WHERE _table = 'a' ORDER BY id SETTINGS iceberg_snapshot_id = ${S1}"
$CLICKHOUSE_CLIENT -q "SELECT id FROM m WHERE id > 0 AND _table = 'a' ORDER BY id SETTINGS iceberg_snapshot_id = ${S1}"

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE m;
DROP TABLE a;
DROP TABLE b;
"
