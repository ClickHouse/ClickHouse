#!/usr/bin/env bash

# The bounds in the statistics of a part are little-endian on every platform. In the s390x job of CI the server is
# big-endian and `clickhouse-local` is little-endian: there `clickhouse-local` checks what the server writes, and the
# server, which reads the same part, checks that it reads what it writes.

# The server warns that `minmax` statistics are deprecated.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

types=(
    "Float32" "Float64" "Decimal32(0)" "Decimal64(3)" "Decimal128(3)" "Decimal256(3)" "Decimal512(3)" "DateTime64(3, 'UTC')"
    "Int128" "UInt128" "Int256" "UInt256" "Int512" "UInt512" "IPv4"
)

definitions="minmax_Float64 Float64 STATISTICS(minmax)"
values="number"
columns=("minmax_Float64 Float64")
for type in "${types[@]}"
do
    name="basic_${type%%(*}"
    definitions+=", ${name} ${type} STATISTICS(basic)"
    values+=", CAST(toUInt32(number) AS ${type})"
    columns+=("${name} ${type}")
done

# By default a part of this size is not pruned by its statistics.
check="
    SET min_marks_per_part_to_load_statistics = 0;
    SET use_statistics_for_part_pruning = 1, use_statistics_for_min_max_aggregation = 1;"
for column in "${columns[@]}"
do
    name="${column%% *}"
    middle="CAST(toUInt32(500) AS ${column#* })"
    check+="
    SELECT '${name}', (SELECT count() FROM t WHERE ${name} <= ${middle}),
        (SELECT count() FROM t WHERE ${middle} < ${name}), (SELECT (min(${name}), max(${name})) FROM t);"
done

echo "Read by the server"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t (${definitions}) ENGINE = MergeTree ORDER BY tuple()
        SETTINGS auto_statistics_types = '', serialize_statistics_bounds_with_column_type = 0;
    INSERT INTO t SELECT ${values} FROM numbers(1, 1000);
    -- After an insert the server has the statistics in memory. It reads them from the part when the table is attached again.
    DETACH TABLE t SYNC;
    ATTACH TABLE t;
    BACKUP TABLE t TO Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}') SETTINGS decrypt_files_from_encrypted_disks = 1 FORMAT Null;
    ${check}
    DROP TABLE t;"

echo "Read by clickhouse-local"
backups_dir=$($CLICKHOUSE_CLIENT -q "SELECT path FROM system.disks WHERE name = 'backups'")
$CLICKHOUSE_LOCAL -q "
    RESTORE TABLE ${CLICKHOUSE_DATABASE}.t AS t FROM File('${backups_dir}/${CLICKHOUSE_TEST_UNIQUE_NAME}') FORMAT Null;
    ${check}" -- --backups.allowed_path="${backups_dir}"
