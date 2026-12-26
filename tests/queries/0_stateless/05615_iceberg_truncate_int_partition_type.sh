#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Iceberg needs Avro and Parquet, which the fasttest build lacks.
# Tag no-replicated-database: the replica of the other shard applies each `ALTER` again to the same table directory.

# https://github.com/ClickHouse/ClickHouse/issues/118905
# A `truncate[W]` partition field of an Iceberg `int` column is an `int` (4-byte bounds), and values near -2147483648
# are stored as the 32-bit wraparound that Iceberg Java and iceberg-rust compute.
# Fixture `iceberg_truncate_int_legacy_long`: written by ClickHouse 26.10.2.103, `(id int, x int)` partitioned by
# `truncate[10](x)`: INSERT (1, -2147483648), INSERT (2, -2147483648), (3, -2147483648), DELETE WHERE id = 3, so the
# partition has two data files and a position delete file, all recorded as `long` -2147483650.
# Fixture `iceberg_truncate_int_legacy_long_v3`: written by ClickHouse 26.11.1.2942, format-version 3, the same table:
# INSERT (1, -2147483648), (2, 5), INSERT (3, -2147483647), so two data files record `long` -2147483650.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LAKE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"

CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --use_iceberg_metadata_files_cache=0"
IS_CLOUD=$(${CLICKHOUSE_CLIENT} --query "SELECT value FROM system.build_options WHERE name = 'CLICKHOUSE_CLOUD'")

manifests()
{
    find "$1/metadata" -maxdepth 1 -name '*.avro' ! -name 'snap-*' -printf '%f\n' | sort | paste -sd, -
}

# Declared partition field types, stored values with their record counts, and bound widths of the manifest lists.
describe() # describe <table> <content> [<table> <content> ...]
{
    local queries=""
    while [ $# -ge 2 ]; do
        queries+="$(describe_query "$1" "$2")"
        shift 2
    done
    ${CH} --query "${queries}"
}

describe_query()
{
    local table_path="${LAKE}/$1"
    echo "
        SELECT 'types', groupUniqArray(toTypeName(tupleElement(data_file.partition, 1)))
        FROM file('${table_path}/metadata/{$(manifests "${table_path}")}', Avro) WHERE data_file.content = $2;
        SELECT 'values', groupArray((value, records)) FROM (
            SELECT tupleElement(data_file.partition, 1) AS value, sum(data_file.record_count) AS records
            FROM file('${table_path}/metadata/{$(manifests "${table_path}")}', Avro) WHERE data_file.content = $2 AND status != 2
            GROUP BY value ORDER BY value);
        SELECT 'bounds', arraySort(groupUniqArray((length(p.lower_bound), length(p.upper_bound))))
        FROM file('${table_path}/metadata/snap-*.avro', Avro) ARRAY JOIN partitions AS p WHERE p.lower_bound IS NOT NULL;"
}

echo '--- truncate[10] of Int32'
${CH} --query "
    CREATE TABLE t_int (id Int32, x Int32) ENGINE = IcebergLocal('${LAKE}/t_int', 'Parquet') PARTITION BY icebergTruncate(10, x);
    INSERT INTO t_int VALUES (1, -11), (2, -1), (3, 0), (4, 5), (5, 15), (6, 2147483647), (7, -2147483648);"
describe t_int 0

echo '--- truncate[10] of Nullable(Int32)'
${CH} --query "
    CREATE TABLE t_nullable (id Int32, x Nullable(Int32))
    ENGINE = IcebergLocal('${LAKE}/t_nullable', 'Parquet') PARTITION BY icebergTruncate(10, x);
    INSERT INTO t_nullable VALUES (1, NULL), (2, -3);"
describe t_nullable 0

echo '--- truncate[10] of Int16, an Iceberg int'
${CH} --query "
    CREATE TABLE t_int16 (id Int32, x Int16) ENGINE = IcebergLocal('${LAKE}/t_int16', 'Parquet') PARTITION BY icebergTruncate(10, x);
    INSERT INTO t_int16 VALUES (1, -32768), (2, 7);"
describe t_int16 0

echo '--- truncate[2^30] of Int32'
${CH} --query "
    CREATE TABLE t_wide (id Int32, x Int32)
    ENGINE = IcebergLocal('${LAKE}/t_wide', 'Parquet') PARTITION BY icebergTruncate(1073741824, x);
    INSERT INTO t_wide VALUES (1, -2147483648), (2, 5), (3, 1073741824);"
describe t_wide 0

echo '--- truncate[2^30 + 1] of Int32 is refused, of Int64 is not'
${CH} --query "
    CREATE TABLE t_too_wide (id Int32, x Int32)
    ENGINE = IcebergLocal('${LAKE}/t_too_wide', 'Parquet') PARTITION BY icebergTruncate(1073741825, x);
    CREATE TABLE t_too_wide_long (id Int32, x Int64)
    ENGINE = IcebergLocal('${LAKE}/t_too_wide_long', 'Parquet') PARTITION BY icebergTruncate(1073741825, x);"
${CH} --query "INSERT INTO t_too_wide VALUES (1, 1073741824)" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
${CH} --query "
    SELECT count() FROM t_too_wide;
    INSERT INTO t_too_wide_long VALUES (1, 1073741824);
    SELECT count() FROM t_too_wide_long"

echo '--- truncate[10] of Int64 and truncate[3] of String keep their types'
${CH} --query "
    CREATE TABLE t_long (id Int32, x Int64) ENGINE = IcebergLocal('${LAKE}/t_long', 'Parquet') PARTITION BY icebergTruncate(10, x);
    INSERT INTO t_long VALUES (1, -2147483648), (2, 5);
    CREATE TABLE t_string (id Int32, s String) ENGINE = IcebergLocal('${LAKE}/t_string', 'Parquet') PARTITION BY icebergTruncate(3, s);
    INSERT INTO t_string VALUES (1, 'abcdef'), (2, 'xy');"
describe t_long 0 t_string 0

echo '--- reads with partition pruning'
queries=""
for predicate in '1' 'x = -1' 'x = 5' 'x IN (-11, 15)' 'x BETWEEN -5 AND 7' 'x = -2147483648' 'x IN (-2147483648, 5)' 'x <= -2147483641'; do
    queries+="
        SELECT '${predicate}', groupArray(id) FROM (SELECT id FROM t_int WHERE ${predicate} ORDER BY id);"
done
${CH} --use_iceberg_partition_pruning=1 --query "${queries}"

echo '--- DELETE and UPDATE'
${CH} --query "
    ALTER TABLE t_int DELETE WHERE x = 5;
    ALTER TABLE t_int UPDATE id = 20 WHERE x = -1;"
${CH} --query "
    $(describe_query t_int 1)
    SELECT id, x FROM t_int ORDER BY id;
    SELECT groupArray(id) FROM (SELECT id FROM t_int WHERE x IN (-1, 5) ORDER BY id) SETTINGS use_iceberg_partition_pruning = 1"

echo '--- legacy table with a long partition value outside the int range'
cp -r "${CUR_DIR}/data_minio/iceberg_truncate_int_legacy_long" "${LAKE}/legacy"
legacy_state="
    SELECT count(), groupArray(id) FROM (SELECT id FROM legacy ORDER BY id);
    SELECT count() FROM file('${LAKE}/legacy/metadata/*.metadata.json', 'JSONAsString');"
${CH} --query "
    CREATE TABLE legacy ENGINE = IcebergLocal('${LAKE}/legacy', 'Parquet');
    ${legacy_state}"
# The cloud build runs `OPTIMIZE` as a background compaction, which does not return its error.
if [[ "${IS_CLOUD}" = "1" ]]; then
    echo 'ICEBERG_SPECIFICATION_VIOLATION'
else
    ${CH} --allow_experimental_iceberg_compaction=1 --query "OPTIMIZE TABLE legacy" 2>&1 \
        | grep -o -m1 'ICEBERG_SPECIFICATION_VIOLATION'
fi
# The rewrite of manifests checks the partition values before it writes anything.
${CH} --allow_experimental_iceberg_compaction=1 \
    --query "OPTIMIZE TABLE legacy MANIFEST SETTINGS iceberg_manifest_min_count_to_compact = 1" 2>&1 \
    | grep -o -m1 'NOT_IMPLEMENTED'
${CH} --query "ALTER TABLE legacy DELETE WHERE x = -2147483648" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
${CH} --query "ALTER TABLE legacy UPDATE id = 3 WHERE id = 1" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
${CH} --query "
    ${legacy_state}
    INSERT INTO legacy VALUES (4, 5);
    SELECT groupArray(id) FROM (SELECT id FROM legacy WHERE x = -2147483648 ORDER BY id) SETTINGS use_iceberg_partition_pruning = 1;
    SELECT groupArray(id) FROM (SELECT id FROM legacy WHERE x = 5 ORDER BY id) SETTINGS use_iceberg_partition_pruning = 1;
    ALTER TABLE legacy DROP PARTITION -2147483650;
    SELECT groupArray(id) FROM (SELECT id FROM legacy ORDER BY id)"

echo '--- DROP PARTITION of the key of -2147483648'
# `legacy_drop` records that partition as `long` -2147483650 (ids 1, 2) and as `int` 2147483646 (id 4).
cp -r "${CUR_DIR}/data_minio/iceberg_truncate_int_legacy_long" "${LAKE}/legacy_drop"
${CH} --query "
    CREATE TABLE t_drop (id Int32, x Int32) ENGINE = IcebergLocal('${LAKE}/t_drop', 'Parquet') PARTITION BY icebergTruncate(10, x);
    INSERT INTO t_drop VALUES (1, -2147483648);
    INSERT INTO t_drop VALUES (2, 5);
    ALTER TABLE t_drop DROP PARTITION tuple(icebergTruncate(10, toInt32(-2147483648)));
    SELECT groupArray(id) FROM (SELECT id FROM t_drop ORDER BY id);
    CREATE TABLE legacy_drop ENGINE = IcebergLocal('${LAKE}/legacy_drop', 'Parquet');
    INSERT INTO legacy_drop VALUES (4, -2147483648);
    INSERT INTO legacy_drop VALUES (5, 5);
    ALTER TABLE legacy_drop DROP PARTITION 2147483646;
    SELECT groupArray(id) FROM (SELECT id FROM legacy_drop ORDER BY id)"

echo '--- DROP PARTITION of the key of -2147483648 after promoting the int column to long'
# Id 1 is recorded as `int` 2147483646 (before the promotion), ids 3 and 4 as `long` -2147483650 (after it).
${CH} --query "
    CREATE TABLE t_drop_promoted (id Int32, x Int32) ENGINE = IcebergLocal('${LAKE}/t_drop_promoted', 'Parquet') PARTITION BY icebergTruncate(10, x);
    INSERT INTO t_drop_promoted VALUES (1, -2147483648);
    INSERT INTO t_drop_promoted VALUES (2, 5);
    ALTER TABLE t_drop_promoted MODIFY COLUMN x Int64;
    INSERT INTO t_drop_promoted VALUES (3, -2147483648), (4, -2147483641);
    ALTER TABLE t_drop_promoted DROP PARTITION tuple(icebergTruncate(10, toInt64(-2147483648)));
    SELECT groupArray(id) FROM (SELECT id FROM t_drop_promoted ORDER BY id);
    CREATE TABLE t_drop_no_key (id Int32, x Int32) ENGINE = IcebergLocal('${LAKE}/t_drop_no_key', 'Parquet') PARTITION BY icebergTruncate(10, x);
    INSERT INTO t_drop_no_key VALUES (1, 5);
    ALTER TABLE t_drop_no_key DROP PARTITION 4294967296;
    SELECT groupArray(id) FROM (SELECT id FROM t_drop_no_key ORDER BY id);
    CREATE TABLE t_drop_promoted_key (id Int32, x Int32) ENGINE = IcebergLocal('${LAKE}/t_drop_promoted_key', 'Parquet') PARTITION BY icebergTruncate(10, x);
    INSERT INTO t_drop_promoted_key VALUES (1, -2147483648), (2, 5);
    ALTER TABLE t_drop_promoted_key MODIFY COLUMN x Int64;
    INSERT INTO t_drop_promoted_key VALUES (3, -2147483648), (4, -2147483641);
    ALTER TABLE t_drop_promoted_key DROP PARTITION 2147483646;
    SELECT groupArray(id) FROM (SELECT id FROM t_drop_promoted_key ORDER BY id);
    CREATE TABLE t_drop_long (id Int32, x Int64) ENGINE = IcebergLocal('${LAKE}/t_drop_long', 'Parquet') PARTITION BY icebergTruncate(10, x);
    INSERT INTO t_drop_long VALUES (1, -2147483648), (2, 5);
    ALTER TABLE t_drop_long DROP PARTITION 2147483646;
    SELECT groupArray(id) FROM (SELECT id FROM t_drop_long ORDER BY id)"

echo '--- legacy tables after promoting the int column to long'
cp -r "${CUR_DIR}/data_minio/iceberg_truncate_int_legacy_long" "${LAKE}/legacy_promoted"
for name in legacy_v3_del legacy_v3_upd; do
    cp -r "${CUR_DIR}/data_minio/iceberg_truncate_int_legacy_long_v3" "${LAKE}/${name}"
done
queries=""
for name in legacy_promoted legacy_v3_del legacy_v3_upd; do
    queries+="
        CREATE TABLE ${name} ENGINE = IcebergLocal('${LAKE}/${name}', 'Parquet');
        ALTER TABLE ${name} MODIFY COLUMN x Int64;"
done
queries+="
    OPTIMIZE TABLE legacy_promoted MANIFEST SETTINGS allow_experimental_iceberg_compaction = 1, iceberg_manifest_min_count_to_compact = 1;
    DELETE FROM legacy_v3_del WHERE id = 1;
    ALTER TABLE legacy_v3_upd UPDATE id = 4 WHERE id = 1;"
for name in legacy_promoted legacy_v3_del legacy_v3_upd; do
    queries+="
        SELECT '${name}', groupArray(id) FROM (SELECT id FROM ${name} ORDER BY id);"
done
${CH} --query "${queries}"

echo '--- manifest-list pruning'
queries="
    CREATE TABLE t_ml (id Int32, x Int32) ENGINE = IcebergLocal('${LAKE}/t_ml', 'Parquet') PARTITION BY icebergTruncate(10, x);
    INSERT INTO t_ml VALUES (1, 5);
    INSERT INTO t_ml VALUES (2, 25);
    INSERT INTO t_ml VALUES (3, -2147483648);"
n=0
for predicate in 'x = 5' 'x = 25' 'x = -2147483648'; do
    n=$((n + 1))
    queries+="
        SELECT '${predicate}', groupArray(id) FROM (SELECT id FROM t_ml WHERE ${predicate} ORDER BY id)
        SETTINGS use_iceberg_partition_pruning = 1, log_comment = '${CLICKHOUSE_TEST_UNIQUE_NAME}_ml_${n}';"
done
${CH} --query "${queries}
    SYSTEM FLUSH LOGS query_log;
    SELECT replaceOne(log_comment, '${CLICKHOUSE_TEST_UNIQUE_NAME}_', ''), ProfileEvents['IcebergPartitionPrunedManifestFiles']
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish'
        AND log_comment IN ('${CLICKHOUSE_TEST_UNIQUE_NAME}_ml_1', '${CLICKHOUSE_TEST_UNIQUE_NAME}_ml_2', '${CLICKHOUSE_TEST_UNIQUE_NAME}_ml_3')
    ORDER BY log_comment"

echo '--- DELETE and UPDATE after promoting the int column to long'
# The position deletes keep 2147483646, the key of -2147483648 and -2147483647, while truncate[10] of a long gives -2147483650.
${CH} --query "
    CREATE TABLE t_promoted (id Int32, x Int32)
    ENGINE = IcebergLocal('${LAKE}/t_promoted', 'Parquet') PARTITION BY icebergTruncate(10, x);
    INSERT INTO t_promoted VALUES (1, -2147483648), (2, -2147483647);
    INSERT INTO t_promoted VALUES (3, 5);
    ALTER TABLE t_promoted MODIFY COLUMN x Int64;
    ALTER TABLE t_promoted DELETE WHERE id = 1;
    ALTER TABLE t_promoted UPDATE id = 20 WHERE id = 2;
    SELECT id, x FROM t_promoted ORDER BY id;
    CREATE TABLE t_promoted_ok (id Int32, x Int32)
    ENGINE = IcebergLocal('${LAKE}/t_promoted_ok', 'Parquet') PARTITION BY icebergTruncate(10, x);
    INSERT INTO t_promoted_ok VALUES (1, -2147483638), (2, 5);
    ALTER TABLE t_promoted_ok MODIFY COLUMN x Int64;
    ALTER TABLE t_promoted_ok DELETE WHERE id = 1;
    ALTER TABLE t_promoted_ok UPDATE id = 3 WHERE id = 2;
    SELECT id, x FROM t_promoted_ok ORDER BY id;"

echo '--- DELETE and UPDATE of tables written by PyIceberg and Spark'
# https://github.com/ClickHouse/ClickHouse/issues/130669: fixtures of 05568, one copy per mutation.
WRAP="${CUR_DIR}/data_minio/iceberg_truncate_int32_wraparound"
for name in py_del_control py_del_wrapped py_upd_wrapped; do
    cp -r "${WRAP}/t" "${LAKE}/${name}"
done
for name in py_del_promoted py_upd_promoted; do
    cp -r "${WRAP}/promoted" "${LAKE}/${name}"
done
cp -r "${WRAP}/java_wide" "${LAKE}/java_wide"
queries=""
for name in py_del_control py_del_wrapped py_upd_wrapped py_del_promoted py_upd_promoted java_wide; do
    queries+="
    CREATE TABLE ${name} ENGINE = IcebergLocal('${LAKE}/${name}');"
done
# `promoted` keeps the wrapped key 2147483646 of ids 0 and 1 after `int` -> `long` promotion.
${CH} --query "${queries}
    DELETE FROM py_del_control WHERE id = 3;
    DELETE FROM py_del_wrapped WHERE id = 0;
    ALTER TABLE py_upd_wrapped UPDATE id = 100 WHERE id = 1;
    DELETE FROM py_del_promoted WHERE id = 0;
    ALTER TABLE py_upd_promoted UPDATE id = 100 WHERE id = 1;"
for name in py_del_control py_del_wrapped py_upd_wrapped py_del_promoted py_upd_promoted; do
    ${CH} --query "SELECT '${name}', groupArray(id) FROM (SELECT id FROM ${name} ORDER BY id)"
done
${CH} --use_iceberg_partition_pruning=1 --query "
    SELECT groupArray(id) FROM (SELECT id FROM py_upd_wrapped WHERE x = -2147483641 ORDER BY id)"
# Java's truncate[1073741825] key of an `int` column: an UPDATE, which computes it for the new row, is refused, rows unchanged.
${CH} --query "ALTER TABLE java_wide UPDATE id = 100 WHERE id = 1" 2>&1 | grep -o -m1 'NOT_IMPLEMENTED'
${CH} --query "SELECT groupArray(id) FROM (SELECT id FROM java_wide ORDER BY id)"
# Its key 2147483646 also holds x = 1073741824 of partition 0, so `DROP PARTITION` takes only that recorded key.
${CH} --query "
    ALTER TABLE java_wide DROP PARTITION -2147483650;
    SELECT groupArray(id) FROM (SELECT id FROM java_wide ORDER BY id);
    ALTER TABLE java_wide DROP PARTITION 2147483646;
    SELECT groupArray(id) FROM (SELECT id FROM java_wide ORDER BY id)"
# A DELETE takes the key recorded for the data file.
cp -r "${WRAP}/java_wide" "${LAKE}/java_wide_del"
${CH} --query "
    CREATE TABLE java_wide_del ENGINE = IcebergLocal('${LAKE}/java_wide_del');
    DELETE FROM java_wide_del WHERE id = 1;
    SELECT groupArray(id) FROM (SELECT id FROM java_wide_del ORDER BY id)"

${CH} --query "
    DROP TABLE t_int; DROP TABLE t_nullable; DROP TABLE t_int16; DROP TABLE t_wide; DROP TABLE t_too_wide;
    DROP TABLE t_too_wide_long; DROP TABLE t_long; DROP TABLE t_string; DROP TABLE legacy; DROP TABLE t_drop; DROP TABLE legacy_drop;
    DROP TABLE t_drop_promoted; DROP TABLE t_drop_no_key; DROP TABLE t_drop_promoted_key; DROP TABLE t_drop_long;
    DROP TABLE legacy_promoted;
    DROP TABLE legacy_v3_del; DROP TABLE legacy_v3_upd; DROP TABLE t_ml;
    DROP TABLE t_promoted; DROP TABLE t_promoted_ok; DROP TABLE py_del_control; DROP TABLE py_del_wrapped;
    DROP TABLE py_upd_wrapped; DROP TABLE py_del_promoted; DROP TABLE py_upd_promoted; DROP TABLE java_wide; DROP TABLE java_wide_del;"
rm -rf "${LAKE}"
