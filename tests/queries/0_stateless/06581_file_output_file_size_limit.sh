#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Depends on Parquet.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
DIR=$(mktemp -d "${CLICKHOUSE_TMP}/split_XXXXXX")
trap 'rm -rf "$DIR"' EXIT

${CLICKHOUSE_LOCAL} --query "
    SET max_threads = 1, max_insert_threads = 1, max_block_size = 100, min_insert_block_size_rows = 100, min_insert_block_size_bytes = 0;
    SET output_file_size_limit = 1000, engine_file_truncate_on_insert = 0, engine_file_allow_create_multiple_files = 0;
    INSERT INTO FUNCTION file('${DIR}/data.tsv', TSV, 'x UInt64') SELECT number FROM numbers(1000);
    SELECT _file, count(), min(x), max(x) FROM file('${DIR}/data*.tsv', TSV, 'x UInt64') GROUP BY _file ORDER BY _file;
    SELECT count() FROM file('${DIR}/data.tsv', TSV, 'x UInt64');

    -- Append to each file reached, counting the initial size. A shorter rewrite leaves later files alone.
    INSERT INTO FUNCTION file('${DIR}/data.tsv', TSV, 'x UInt64') SELECT number FROM numbers(200);
    SELECT _file, count() FROM file('${DIR}/data*.tsv', TSV, 'x UInt64') GROUP BY _file ORDER BY _file;
    INSERT INTO FUNCTION file('${DIR}/data.tsv', TSV, 'x UInt64') SELECT 42 SETTINGS engine_file_truncate_on_insert = 1;
    SELECT _file, count(), min(x) FROM file('${DIR}/data*.tsv', TSV, 'x UInt64') GROUP BY _file ORDER BY _file;

    SET output_file_size_limit = 1;
    INSERT INTO FUNCTION file('${DIR}/p_{_partition_id}.tsv', TSV, 'x UInt64') PARTITION BY x % 2 SELECT number FROM numbers(200); -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION file('${DIR}/p_{_partition_id}_{_file_id}.tsv', TSV, 'x UInt64') PARTITION BY x % 2 SELECT number FROM numbers(200);
    SELECT _file, count(), min(x), max(x) FROM file('${DIR}/p_*.tsv', TSV, 'x UInt64') GROUP BY _file ORDER BY _file;

    INSERT INTO FUNCTION file('${DIR}/f_{_file_id}.parquet', Parquet, 'x UInt64') SELECT number FROM numbers(500) SETTINGS output_format_parquet_row_group_size = 100, output_format_parquet_parallel_encoding = 0;
    INSERT INTO FUNCTION file('${DIR}/f_{_file_id}.parquet', Parquet, 'x UInt64') SELECT 1; -- { serverError CANNOT_APPEND_TO_FILE }
    INSERT INTO FUNCTION file('${DIR}/f_{_file_id}.parquet', Parquet, 'x UInt64') SELECT 1 SETTINGS engine_file_allow_create_multiple_files = 1;
    SELECT count(), sum(x), uniqExact(_file) > 2 FROM file('${DIR}/f_*.parquet', Parquet, 'x UInt64');

    -- Only compressed bytes reaching the destination count. The input fits in the gzip buffer.
    INSERT INTO FUNCTION file('${DIR}/data.tsv.gz', TSV, 'x UInt64') SELECT number FROM numbers(500);
    SELECT count(), uniqExact(_file) FROM file('${DIR}/data*.tsv.gz', TSV, 'x UInt64');

    -- Force the compressor to emit data and read back independently finalized files.
    INSERT INTO FUNCTION file('${DIR}/z_{_file_id}.tsv.gz', TSV, 'x String')
        SELECT repeat(toString(number), 10000) FROM numbers(400) SETTINGS max_generic_compression_threads = 1;
    SELECT count(), uniqExact(_file) > 1 FROM file('${DIR}/z_*.tsv.gz', TSV, 'x String');

    CREATE TABLE t (x UInt64) ENGINE = File(TSV, '${DIR}/table.tsv');
    INSERT INTO t SELECT number FROM numbers(300);
    SELECT count(), uniqExact(_file) FROM t;
    INSERT INTO FUNCTION file('${DIR}/single.tsv', TSV, 'x UInt64') SELECT number FROM numbers(300) SETTINGS output_file_size_limit = 0;
    SELECT count() FROM file('${DIR}/single.tsv', TSV, 'x UInt64');
"
