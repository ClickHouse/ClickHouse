#!/usr/bin/env bash
# Tags: no-fasttest

# A trivial `count()` through `Merge` or `Alias` is answered from the metadata of the table they read. For an Iceberg
# table, that is the snapshot that the `SELECT` pinned with `iceberg_snapshot_id`, not the current one.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}/"
trap 'rm -rf "${DIR}"' EXIT

ICEBERG_SETTINGS="--allow_insert_into_iceberg 1 --allow_experimental_iceberg_compaction 0 --iceberg_delete_data_on_drop 0"

$CLICKHOUSE_CLIENT $ICEBERG_SETTINGS -m -q "
DROP TABLE IF EXISTS t;
CREATE TABLE t (id Int64) ENGINE = IcebergLocal('${DIR}', 'Parquet');
INSERT INTO t VALUES (1), (2);
INSERT INTO t VALUES (3), (4), (5);
CREATE TABLE t_alias ENGINE = Alias(currentDatabase(), t);
"

S1=$($CLICKHOUSE_CLIENT -q "SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't' ORDER BY made_current_at LIMIT 1")
S2=$($CLICKHOUSE_CLIENT -q "SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = 't' ORDER BY made_current_at DESC LIMIT 1")

for setting in "optimize_trivial_count_query = 1" "optimize_trivial_count_query = 0"; do
    echo "$setting"
    for source in "t" "t_alias" "merge(currentDatabase(), '^t\$')"; do
        echo "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM $source SETTINGS iceberg_snapshot_id = ${S1}, $setting")" \
             "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM $source SETTINGS iceberg_snapshot_id = ${S2}, $setting")" \
             "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM $source SETTINGS $setting")"
    done
done

$CLICKHOUSE_CLIENT -q "DROP TABLE t_alias"
$CLICKHOUSE_CLIENT -q "DROP TABLE t"
