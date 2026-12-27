#!/usr/bin/env bash
# Tags: no-fasttest

# With `output_format_parquet_parallel_encoding` (the default), a Parquet row group reaches the data file only when
# its encoding in background threads finishes, so the size of the file lags behind the data. The files must still be
# cut by `iceberg_insert_max_bytes_in_data_file` at the same row groups as when every row group is encoded in the
# writing thread, however fast the encoding goes: https://github.com/ClickHouse/ClickHouse/issues/127862
#
# The data is not compressed, so that a row group has the same size in every run, and each limit is in the middle
# of a row group, far from the sizes at which a file is cut.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LAKEHOUSE_PATH="${CLICKHOUSE_USER_FILES}/lakehouses/${CLICKHOUSE_DATABASE}"
TABLES="different_serial different_parallel repeated_serial repeated_parallel"

function remove_files()
{
    local table
    for table in ${TABLES}
    do
        rm -rf "${LAKEHOUSE_PATH}_${table}"
    done
}

remove_files

# Usage: write_both <name> <limit in bytes> <rows> <expression of the string column>
# Writes the same data, one row group per block of 100 rows, into the tables `<name>_serial` and `<name>_parallel`.
function write_both()
{
    local name=$1
    local limit=$2
    local rows=$3
    local expression=$4

    local parallel_encoding
    for parallel_encoding in 0 1
    do
        local table="${name}_serial"
        [ "${parallel_encoding}" = 1 ] && table="${name}_parallel"

        ${CLICKHOUSE_CLIENT} --query "
            SET allow_experimental_insert_into_iceberg = 1;
            SET max_threads = 8, max_insert_threads = 1, max_block_size = 100, max_insert_block_size = 100;
            SET min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
            SET iceberg_insert_max_rows_in_data_file = 1000000000;
            SET iceberg_insert_max_bytes_in_data_file = ${limit};
            CREATE TABLE ${table} (id Int64, s String)
            ENGINE = IcebergLocal('${LAKEHOUSE_PATH}_${table}', 'Parquet')
            SETTINGS output_format_parquet_row_group_size = 100, output_format_parquet_compression_method = 'none',
                output_format_parquet_parallel_encoding = ${parallel_encoding};
            INSERT INTO ${table} SELECT number, ${expression} FROM numbers(${rows});
        "
    done
}

# Rows of the data files of both tables, as sorted arrays: several files, cut at the same row groups.
function compare()
{
    local name=$1

    ${CLICKHOUSE_CLIENT} --query "
        WITH
            (
                SELECT arraySort(groupArray(record_count)) FROM system.iceberg_files
                WHERE database = currentDatabase() AND table = '${name}_serial' AND content = 0
            ) AS serial,
            (
                SELECT arraySort(groupArray(record_count)) FROM system.iceberg_files
                WHERE database = currentDatabase() AND table = '${name}_parallel' AND content = 0
            ) AS parallel
        SELECT '${name}', length(serial) > 1 AS multiple_files, arraySum(serial) AS rows, serial = parallel AS same_files
        FORMAT TSV;
    "
}

# Different strings: a row group takes in the file about as much as in memory, 105 thousand bytes, and a file has
# 11 of them.
write_both different 1100000 5000 "repeat(hex(sipHash128(number)), 31)"

# Ten different strings: a row group is encoded with a dictionary and takes 15 thousand bytes instead of the 100 thousand
# in memory, so the row groups that are being encoded would be far above the limit if counted by their memory.
# A file has 5 of them.
write_both repeated 70000 3000 "repeat(toString(number % 10), 1000)"

compare different
compare repeated

${CLICKHOUSE_CLIENT} --query "
    DROP TABLE different_serial;
    DROP TABLE different_parallel;
    DROP TABLE repeated_serial;
    DROP TABLE repeated_parallel;
"

remove_files
