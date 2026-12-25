#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# From version 17 the inner samples tables have `min_bytes_for_declared_zstd_tail`, so their small parts are written with `LZ4`
# in place of the final `ZSTD` of the declared codecs.

samples_engine="AggregatingMergeTree SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, ratio_of_defaults_for_sparse_serialization = 1, enable_adaptive_codec_selection = 0,
    auto_statistics_types = '', default_compression_codec = ''"
# 70 years: the fixed timestamps below stay inside the TTL of the recent samples table.
recent_ttl="recent_samples_ttl_seconds = 2207520000"

function show_inner_settings() # table
{
    $CLICKHOUSE_CLIENT --param_table="$1" -q "
        SELECT extract(name, '^\\.inner_id\\.(\\w+)\\.') AS inner_table,
            extract(engine_full, 'min_bytes_for_declared_zstd_tail = (\\d+)') AS min_bytes_for_declared_zstd_tail
        FROM system.tables
        WHERE database = currentDatabase()
            AND endsWith(name, (SELECT toString(uuid) FROM system.tables WHERE database = currentDatabase() AND name = {table:String}))
        ORDER BY inner_table"
}

function insert_and_show_codecs() # table
{
    $CLICKHOUSE_CLIENT --param_table="$1" -q "
        INSERT INTO {table:Identifier} (metric_name, tags, samples)
        SELECT 'float', map('i', toString(number)), [(toDateTime64('2026-01-15 10:00:00', 3, 'UTC'), number / 10)] FROM numbers(100);

        INSERT INTO {table:Identifier} (metric_name, tags, histograms)
        SELECT 'histogram', map('i', toString(number)),
            CAST([(toDateTime64('2026-01-15 10:00:00', 3, 'UTC'), 5, 2.5, [(0, 3), (1, 2)])],
                 'Array(Tuple(timestamp DateTime64(3), count_int Int64, sum Float64, positive_int Array(Tuple(index Int32, count Int64))))')
        FROM numbers(100);"

    uuid=$($CLICKHOUSE_CLIENT --param_table="$1" -q "
        SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = {table:String}")

    for kind in samples recentsamples
    do
        echo "$kind:"
        $CLICKHOUSE_CLIENT --param_inner_table=".inner_id.$kind.$uuid" -q "
            OPTIMIZE TABLE {inner_table:Identifier} FINAL;

            SELECT replaceAll(substream, '%2E', '.') AS stream, arraySort(groupUniqArrayArray(mapKeys(codec_block_counts))) AS codecs
            FROM mergeTreeCodecBlockCounts(currentDatabase(), {inner_table:String})
            WHERE stream IN ('samples.timestamp', 'samples.value', 'histograms.timestamp', 'histograms.sum', 'histograms.count_int',
                             'histograms.positive_int.index', 'bucket')
            GROUP BY stream ORDER BY stream"
    done
}

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ts, ts_16, ts_16_copy, ts_declared"

echo '-- The latest version'
$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_time_series_table = 1;
    CREATE TABLE ts ENGINE = TimeSeries SETTINGS $recent_ttl
        SAMPLES INNER ENGINE = $samples_engine
        RECENT SAMPLES INNER ENGINE = $samples_engine"
show_inner_settings ts
insert_and_show_codecs ts

echo '-- Version 16'
$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_time_series_table = 1;
    CREATE TABLE ts_16 ENGINE = TimeSeries SETTINGS version = 16, $recent_ttl
        SAMPLES INNER ENGINE = $samples_engine
        RECENT SAMPLES INNER ENGINE = $samples_engine"
show_inner_settings ts_16
insert_and_show_codecs ts_16

echo '-- Version 16 created from a table of the latest version'
$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_time_series_table = 1;
    CREATE TABLE ts_16_copy AS ts ENGINE = TimeSeries SETTINGS version = 16"
show_inner_settings ts_16_copy

echo '-- The declared value is kept'
$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_time_series_table = 1;
    CREATE TABLE ts_declared ENGINE = TimeSeries SETTINGS $recent_ttl
        SAMPLES INNER ENGINE = $samples_engine, min_bytes_for_declared_zstd_tail = 0
        RECENT SAMPLES INNER ENGINE = $samples_engine"
show_inner_settings ts_declared
insert_and_show_codecs ts_declared

$CLICKHOUSE_CLIENT -q "DROP TABLE ts, ts_16, ts_16_copy, ts_declared"
