#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Depends on Parquet

# `FirstApplicable` can select different generic codecs for the leaves of a compound column of a data part in `Parquet`
# format, and each leaf is compressed with its own one: here the string leaf of the tuple is compressed with `ZSTD`,
# like a standalone `String` with the same codec, and the integer leaf with `LZ4`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --allow_experimental_parquet_parts=1 -q "
    DROP TABLE IF EXISTS t_parquet_first_applicable_leaves;
    CREATE TABLE t_parquet_first_applicable_leaves
    (
        s String CODEC(FirstApplicable(Multiple(Delta, LZ4), ZSTD(3))),
        v Tuple(n UInt64, s String) CODEC(FirstApplicable(Multiple(Delta, LZ4), ZSTD(3))),
        w Tuple(s String, n UInt64) CODEC(FirstApplicable(Multiple(Delta, LZ4), ZSTD(3)))
    )
    ENGINE = MergeTree ORDER BY tuple()
    SETTINGS min_rows_for_parquet_part = 1, storage_policy = 'default', min_bytes_for_full_part_storage = 0;
    INSERT INTO t_parquet_first_applicable_leaves SELECT repeat('abc', 100), (number, repeat('abc', 100)), (repeat('abc', 100), number) FROM numbers(1000);
"

$CLICKHOUSE_CLIENT -q "SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_first_applicable_leaves' AND active"

part_path=$($CLICKHOUSE_CLIENT -q "SELECT path FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_first_applicable_leaves' AND active")

$CLICKHOUSE_LOCAL -q "
    SELECT c.path, c.compression
    FROM file('${part_path}/data.parquet', ParquetMetadata) ARRAY JOIN columns AS c ORDER BY c.path"

$CLICKHOUSE_CLIENT -q "SELECT count(), sum(length(s)), sum(v.n), sum(length(v.s)), sum(length(w.s)), sum(w.n) FROM t_parquet_first_applicable_leaves"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_parquet_first_applicable_leaves"
