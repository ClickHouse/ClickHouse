#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs the Avro and Parquet libraries, which the fast test does not build.

# Parquet decoders read up to 64 bytes (PADDING_FOR_SIMD) outside a range, so the reader may reference a range inside
# a page cache cell only if the cell has these bytes on both sides, and copies the range otherwise.
# The data file fits in one cell. The column chunk of `k` starts at byte 4 of it, the one of `v` in its middle.
# The file has no dictionary pages, page index and bloom filters, so each query reads one range besides the footer.
# input_format_parquet_footer_read_size is small so that the read of the footer does not fetch the columns.
# The CI server has no page cache, so the test uses a clickhouse-local that has one.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# IcebergLocal refuses a path outside the working directory.
work_dir="${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "./${work_dir}"
mkdir -p "./${work_dir}"
echo "page_cache_max_size: 134217728" > "./${work_dir}/config.yaml"

${CLICKHOUSE_LOCAL} --path "./${work_dir}/db" --allow_insert_into_iceberg 1 \
    --output_format_parquet_max_dictionary_size 0 --output_format_parquet_write_page_index 0 --output_format_parquet_write_bloom_filter 0 --query "
    CREATE TABLE ice ENGINE = IcebergLocal('${work_dir}/ice/')
    AS SELECT toInt64(number) AS k, toInt64(number * 3) AS v FROM numbers(10000)"

for column in k v; do
    ${CLICKHOUSE_LOCAL} --path "./${work_dir}/db" --config-file "./${work_dir}/config.yaml" --print-profile-events \
        --use_page_cache_for_object_storage 1 --page_cache_block_size 1048576 --remote_filesystem_read_method read --input_format_parquet_footer_read_size 1024 \
        --query "SELECT sum(${column}) FROM icebergLocal('${work_dir}/ice/', 'Parquet')" > "./${work_dir}/out.txt" 2> "./${work_dir}/events.txt"
    echo "${column}: $(cat "./${work_dir}/out.txt")"
    grep -F -q "PageCacheMisses:" "./${work_dir}/events.txt" && echo "read through the page cache"
    grep -F -q "ParquetPrefetcherReadZeroCopy:" "./${work_dir}/events.txt" && echo "referenced" || echo "copied"
done

rm -rf "./${work_dir}"
