#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel-rs is not in fast test
# Tag no-msan: delta-kernel-rs is not built with MSan

# Delta `timestamp_ntz` has no time zone: its values and literals do not depend on the session time zone.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ALL_TYPES="$CUR_DIR/data_lake_corpus/delta/all_types"
PARTITIONED="$CUR_DIR/data_lake_corpus/delta/partitioned"
NEW_TABLE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "$NEW_TABLE"

for native_reader in 0 1
do
    echo "enable_delta_lake_native_metadata_reader = $native_reader"
    $CLICKHOUSE_LOCAL --session_timezone Asia/Shanghai --enable_delta_lake_native_metadata_reader $native_reader -q "
        SELECT toTypeName(any(ts)), toTypeName(any(ts_ntz)), min(ts_ntz) FROM deltaLakeLocal('$ALL_TYPES');
        SELECT count() FROM deltaLakeLocal('$ALL_TYPES') WHERE ts_ntz = '1970-01-01 07:00:00.000007';
        SELECT count() FROM deltaLakeLocal('$PARTITIONED') WHERE p_ts_ntz = '2020-09-13 12:26:40';

        -- A column declared without a time zone has literals in the session time zone, also when files are skipped.
        SELECT count() FROM deltaLakeLocal('$ALL_TYPES', 'Parquet', 'ts_ntz Nullable(DateTime64(6))') WHERE ts_ntz = '1970-01-02 18:00:00.000034';
        SELECT count() FROM deltaLakeLocal('$PARTITIONED', 'Parquet', 'p_ts_ntz Nullable(DateTime64(6))') WHERE p_ts_ntz = '2020-09-13 20:26:40';
    "
done

echo "CREATE TABLE and INSERT"
$CLICKHOUSE_LOCAL --session_timezone Asia/Shanghai --allow_delta_lake_writes 1 --allow_delta_lake_create_table 1 -q "
    CREATE TABLE t ENGINE = DeltaLakeLocal('$NEW_TABLE', Parquet) AS SELECT 1 AS id, toDateTime64('2024-06-11 01:02:03.456789', 6, 'UTC') AS ts;
    INSERT INTO FUNCTION deltaLakeLocal('$NEW_TABLE') VALUES (2, '2024-06-11 12:34:56.123456');
    SELECT id, ts, toTypeName(ts) FROM deltaLakeLocal('$NEW_TABLE') ORDER BY id;
"

rm -rf "$NEW_TABLE"
