#!/usr/bin/env bash
# Tags: no-fasttest
# Uses the MinIO fixture for both the S3 and HTTP readers.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -euo pipefail

path="http://127.0.0.1:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/sample.parquet"
s3="s3('$path', 'test', 'testtest', 'Parquet')"
${CLICKHOUSE_LOCAL} --query "
    INSERT INTO FUNCTION $s3 SELECT number AS n FROM numbers(65536)
    SETTINGS max_threads = 1, max_block_size = 65536, output_format_parquet_row_group_size = 1024, s3_truncate_on_insert = 1"

for source in "$s3" "url('$path', 'Parquet')"; do
    # Reading the footer from a cache must not change which file or positions are sampled.
    ${CLICKHOUSE_LOCAL} --query "
        SELECT count() FROM $source;
        SELECT max(n) FROM $source SAMPLE 0 SETTINGS optimize_min_max_from_files = 1;
        SELECT count() > 0 AND count() < 65536,
               count() = (SELECT count() FROM $source SAMPLE 1/2),
               sum(n) = (SELECT sum(n) FROM $source SAMPLE 1/2 SETTINGS use_parquet_metadata_cache = 0)
        FROM $source SAMPLE 1/2;
        SELECT min(c) = 1024 AND max(c) = 1024, count() > 0 AND count() < 64,
               sum(c) = (SELECT count() FROM $source SAMPLE 1/2)
        FROM (SELECT count() AS c FROM $source SAMPLE 1/2 GROUP BY intDiv(n, 1024))
        SETTINGS use_parquet_row_group_sampling = 1;
    "
done
