#!/usr/bin/env bash
# Tags: no-fasttest

# A `SELECT` of a view over the `merge` table function that pins an older snapshot of a data lake table with its own
# `SETTINGS` must read that snapshot, even when another `SELECT` of the query reads the same table at a newer snapshot.
# The `merge` table function of the view is built with the context of the whole query, not of the `SELECT`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
DB="${CLICKHOUSE_DATABASE}_snapshot_view"
trap 'rm -rf "${DIR}"' EXIT

$CLICKHOUSE_CLIENT --allow_insert_into_iceberg 1 --allow_experimental_iceberg_compaction 0 --iceberg_delete_data_on_drop 0 -m -q "
DROP DATABASE IF EXISTS ${DB};
CREATE DATABASE ${DB} ENGINE = Atomic;
CREATE TABLE ${DB}.t (id Int64) ENGINE = IcebergLocal('${DIR}', 'Parquet');
INSERT INTO ${DB}.t VALUES (1);
INSERT INTO ${DB}.t VALUES (2);
CREATE TABLE ${DB}.tf AS icebergLocal('${DIR}', 'Parquet');
CREATE VIEW ${DB}.v_proxy AS SELECT * FROM merge('${DB}', '^tf\$');
CREATE VIEW ${DB}.v_table AS SELECT * FROM merge('${DB}', '^t\$');
"

S1=$($CLICKHOUSE_CLIENT -q "SELECT snapshot_id FROM system.iceberg_history WHERE database = '${DB}' AND table = 't' ORDER BY made_current_at LIMIT 1")
S2=$($CLICKHOUSE_CLIENT -q "SELECT snapshot_id FROM system.iceberg_history WHERE database = '${DB}' AND table = 't' ORDER BY made_current_at DESC LIMIT 1")

for view in v_proxy v_table
do
    echo "${view}"
    $CLICKHOUSE_CLIENT -m -q "
    SELECT * FROM
    (
        (SELECT 'old' AS label, id FROM ${DB}.${view} SETTINGS iceberg_snapshot_id = ${S1})
        UNION ALL
        (SELECT 'new' AS label, id FROM ${DB}.t SETTINGS iceberg_snapshot_id = ${S2})
    )
    ORDER BY ALL;

    SELECT * FROM
    (
        (SELECT 'new' AS label, id FROM ${DB}.t SETTINGS iceberg_snapshot_id = ${S2})
        UNION ALL
        (SELECT 'old' AS label, id FROM ${DB}.${view} SETTINGS iceberg_snapshot_id = ${S1})
    )
    ORDER BY ALL;
    "
done

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${DB}"
