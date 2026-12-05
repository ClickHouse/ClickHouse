#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# Regression test for https://github.com/ClickHouse/ClickHouse/issues/126287
# gzip rejects compression level 18, so no attempt of the manifest compaction commits, and running out of retries
# must be a regular error, not LOGICAL_ERROR. The table stays readable and can be compacted afterwards.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

ICEBERG_DIR="${CLICKHOUSE_USER_FILES}/lakehouses/${CLICKHOUSE_DATABASE}_05508_manifest_retries"
rm -rf "${ICEBERG_DIR}"

${CLICKHOUSE_CLIENT} --query "
    SET allow_insert_into_iceberg = 1, allow_experimental_iceberg_compaction = 1, iceberg_manifest_min_count_to_compact = 0;
    SET iceberg_metadata_compression_method = 'gzip';
    CREATE TABLE t_05508 (k Int64) ENGINE = IcebergLocal('${ICEBERG_DIR}', 'Parquet');
    INSERT INTO t_05508 VALUES (1);
    INSERT INTO t_05508 VALUES (2);
    INSERT INTO t_05508 VALUES (3);
    OPTIMIZE TABLE t_05508 MANIFEST SETTINGS output_format_compression_level = 18; -- { serverError LIMIT_EXCEEDED }
    SELECT count(), sum(k) FROM t_05508;
    OPTIMIZE TABLE t_05508 MANIFEST;
    SELECT count(), sum(k) FROM t_05508;
    DROP TABLE t_05508;
"

rm -rf "${ICEBERG_DIR}"
