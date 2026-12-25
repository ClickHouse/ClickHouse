#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Depends on Parquet

# The codec of a compound column (`Tuple`, `Map`) of a data part in `Parquet` format applies to the values of each
# of its leaves, like the codec of a primitive column.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --allow_experimental_parquet_parts=1 -q "
    DROP TABLE IF EXISTS t_parquet_compound_codecs;
    CREATE TABLE t_parquet_compound_codecs
    (
        k UInt64 CODEC(Delta, LZ4),
        t Tuple(a UInt64, b Nullable(Int32), c Array(UInt64)) CODEC(Delta, LZ4),
        f Tuple(x Float64, y Float32) CODEC(Gorilla, ZSTD(3)),
        m Map(UInt32, UInt64) CODEC(T64, LZ4)
    )
    ENGINE = MergeTree ORDER BY tuple()
    SETTINGS min_rows_for_parquet_part = 1, storage_policy = 'default', min_bytes_for_full_part_storage = 0;
    INSERT INTO t_parquet_compound_codecs SELECT number, (number, number + 1, [number, number * 2]), (number / 3, number / 7), map(toUInt32(number % 10), number) FROM numbers(1000);
"

$CLICKHOUSE_CLIENT -q "SELECT part_type FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_compound_codecs' AND active"

part_path=$($CLICKHOUSE_CLIENT -q "SELECT path FROM system.parts WHERE database = currentDatabase() AND table = 't_parquet_compound_codecs' AND active")

$CLICKHOUSE_LOCAL -q "
    SELECT c.path, c.compression, has(c.encodings, 'DELTA_BINARY_PACKED'), has(c.encodings, 'BYTE_STREAM_SPLIT')
    FROM file('${part_path}/data.parquet', ParquetMetadata) ARRAY JOIN columns AS c ORDER BY c.path"

$CLICKHOUSE_CLIENT -q "SELECT sum(k), sum(t.a), sum(t.b), sum(arraySum(t.c)), round(sum(f.x), 3), round(sum(f.y), 1), sum(arraySum(mapValues(m))) FROM t_parquet_compound_codecs"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_parquet_compound_codecs"
