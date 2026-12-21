#!/usr/bin/env bash
# Tags: no-fasttest
# Iceberg requires Avro and Parquet.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -eu

dir=$(mktemp -d "$(realpath "$CLICKHOUSE_TMP")/${CLICKHOUSE_TEST_UNIQUE_NAME}.XXXXXX")
trap 'rm -rf "$dir"' EXIT
ch="$CLICKHOUSE_LOCAL --allow_insert_into_iceberg=1 --use_iceberg_metadata_files_cache=0"
optimize=""

# Only the open-source build rewrites data files synchronously.
if [[ $($ch -q "SELECT value FROM system.build_options WHERE name = 'CLICKHOUSE_CLOUD'") != 1 ]]; then
    # The ORC writer would silently omit the renamed partition source with a stale header.
    $ch -q "
        CREATE TABLE t (id Int64, p Nullable(Int32)) ENGINE = IcebergLocal('$dir/t', 'Parquet')
            PARTITION BY icebergTruncate(10, p) SETTINGS iceberg_format_version = 2;
        INSERT INTO t VALUES (1, 12), (2, 13), (3, 14);
        ALTER TABLE t DELETE WHERE id = 2;
        CREATE TABLE stale ENGINE = IcebergLocal('$dir/t', 'ORC');
        ALTER TABLE t RENAME COLUMN p TO q;
        OPTIMIZE TABLE stale FINAL SETTINGS allow_experimental_iceberg_compaction = 1" 2>&1 | grep -q NOT_FOUND_COLUMN_IN_BLOCK
    [[ -z $(find "$dir/t/data" -name '*.orc' -print -quit) ]]
    [[ $($ch -q "SELECT arraySort(groupArray((id, q))) FROM icebergLocal('$dir/t')") == '[(1,12),(3,14)]' ]]
    optimize="OPTIMIZE TABLE w FINAL SETTINGS allow_experimental_iceberg_compaction = 1;"
fi

# All writers must encode the bounds of `truncate[10]` of an Iceberg `int` in four bytes.
$ch -q "CREATE TABLE w (id Int64, p Int32) ENGINE = IcebergLocal('$dir/w', 'Parquet')
    PARTITION BY icebergTruncate(10, p) SETTINGS iceberg_format_version = 2"
sed -i 's/"int"/" int "/g' "$dir/w/metadata/v1.metadata.json"
$ch -q "
    CREATE TABLE w ENGINE = IcebergLocal('$dir/w', 'Parquet');
    INSERT INTO w VALUES (1, 12), (2, 13), (3, 14);
    ALTER TABLE w DELETE WHERE id = 2;
    $optimize
    INSERT INTO w VALUES (4, 15);
    OPTIMIZE TABLE w MANIFEST SETTINGS allow_experimental_iceberg_compaction = 1, iceberg_manifest_min_count_to_compact = 1;
    SELECT max(existing_files_count), groupUniqArray((length(p.lower_bound), length(p.upper_bound)))
    FROM file('$dir/w/metadata/snap-*.avro', Avro) ARRAY JOIN partitions AS p WHERE p.lower_bound IS NOT NULL"
