#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-shared-merge-tree, no-random-merge-tree-settings
# no-shared-merge-tree: custom disk
# no-random-merge-tree-settings: the table function is given the granularity of the source table explicitly

# `mergeTreeParts` reads the subcolumns from the streams of the part, as a table does. The results are the same as
# from the table, and a subcolumn that exists only in the part, the codes of a `Quantized` codec, can be read.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DISK_ROOT="${CLICKHOUSE_DISKS_FILES}/mtp_subcolumns_${CLICKHOUSE_DATABASE}"
INDEX_GRANULARITY_BYTES=10485760

# Prints the description of the active parts of the table $1, with the paths relative to the root of the disk.
function parts_of()
{
    ${CLICKHOUSE_CLIENT} --format TSVRaw --query "
        SELECT arrayStringConcat(groupArray(
            part_type || '(path = ''' || replaceOne(path, '${DISK_ROOT}/', '')
            || ''', marks_count = ' || toString(marks)
            || ', ranges = [(0, ' || toString(marks - 1) || ')], has_lightweight_delete = 0)'), ', ')
        FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND active"
}

STRUCTURE="id UInt64, t Tuple(a UInt32, b String), arr Array(Array(UInt8)), n Nullable(UInt32), m Map(String, UInt64), j JSON"

for part_type in compact wide
do
    if [ "$part_type" = wide ]; then MIN_BYTES_FOR_WIDE_PART=0; else MIN_BYTES_FOR_WIDE_PART=1000000000; fi

    ${CLICKHOUSE_CLIENT} --query "
        DROP TABLE IF EXISTS mtp_subcolumns SYNC;
        CREATE TABLE mtp_subcolumns (${STRUCTURE}) ENGINE = MergeTree ORDER BY id
        SETTINGS disk = disk(type = local, path = '${DISK_ROOT}/${part_type}/'),
            index_granularity = 100,
            index_granularity_bytes = ${INDEX_GRANULARITY_BYTES},
            min_bytes_for_wide_part = ${MIN_BYTES_FOR_WIDE_PART},
            min_rows_for_wide_part = 0;
        INSERT INTO mtp_subcolumns SELECT
            number,
            (number, toString(number)),
            [range(number % 5), [1]],
            if(number % 3 = 0, NULL, number),
            map('k' || toString(number % 7), number, 'z', 1),
            toJSONString(map('x', number, 'y', number * 2))
        FROM numbers(1000);"

    PARTS=$(parts_of mtp_subcolumns)
    FUNCTION="mergeTreeParts(structure('${STRUCTURE}'), parts(${PARTS}), disk(type = local, path = '${DISK_ROOT}/'), table_settings(index_granularity_bytes = ${INDEX_GRANULARITY_BYTES}))"

    ${CLICKHOUSE_CLIENT} --query "SELECT DISTINCT part_type FROM system.parts WHERE database = currentDatabase() AND table = 'mtp_subcolumns' AND active"

    for source in "mtp_subcolumns" "${FUNCTION}"
    do
        ${CLICKHOUSE_CLIENT} --query "
            SELECT sum(t.a), sum(length(t.b)), sum(arr.size0), sum(arraySum(arr.size1)), sum(n.null), sum(length(m.keys)),
                sum(arraySum(m.values)), sum(j.x::UInt64), sum(j.y::UInt64), count()
            FROM ${source};
            SELECT sum(t.a), count() FROM ${source} PREWHERE t.a % 2 = 0 AND n.null = 0;
            SELECT sum(n), sum(arr.size0) FROM ${source} WHERE m.keys[1] = 'k3' AND j.x::UInt64 > 500;"
    done

    echo "-- only the subcolumn is read"
    ${CLICKHOUSE_CLIENT} --query "EXPLAIN header = 1 SELECT sum(arr.size0) FROM ${FUNCTION}" | grep -o -m 1 "arr[.a-z0-9]* [A-Za-z0-9()]*" | head -n 1
done

echo "-- the codes of a Quantized codec"
${CLICKHOUSE_CLIENT} --enable_quantized_codec 1 --query "
    DROP TABLE IF EXISTS mtp_vectors SYNC;
    CREATE TABLE mtp_vectors (id UInt64, v Array(Float32) CODEC(Quantized('product', 4, 2, 1)))
    ENGINE = MergeTree ORDER BY id
    SETTINGS disk = disk(type = local, path = '${DISK_ROOT}/vectors/'),
        index_granularity_bytes = ${INDEX_GRANULARITY_BYTES},
        min_bytes_for_wide_part = 0,
        min_rows_for_wide_part = 0;
    INSERT INTO mtp_vectors SELECT number, [toFloat32(number), 1., 2., 3.] FROM numbers(10);"

PARTS=$(parts_of mtp_vectors)

# The codes depend on the data only, so they are compared with what the table reads, not with constants.
${CLICKHOUSE_CLIENT} --enable_quantized_codec 1 --query "
    WITH
        (SELECT groupArray(hex(c)) FROM (SELECT v.quantized AS c FROM mtp_vectors ORDER BY id)) AS from_table,
        (SELECT groupArray(hex(c)) FROM (
            SELECT v.quantized AS c FROM mergeTreeParts(
                structure('id UInt64, v Array(Float32) CODEC(Quantized(\\'product\\', 4, 2, 1))'),
                parts(${PARTS}),
                disk(type = local, path = '${DISK_ROOT}/'),
                table_settings(index_granularity_bytes = ${INDEX_GRANULARITY_BYTES}))
            ORDER BY id)) AS from_function
    SELECT length(from_table), from_table = from_function"

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE mtp_subcolumns SYNC;
    DROP TABLE mtp_vectors SYNC;"
