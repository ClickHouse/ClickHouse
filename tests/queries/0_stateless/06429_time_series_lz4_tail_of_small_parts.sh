#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# From version 16 the generated codecs of the timestamps and values end in `Default`, so small parts of the samples tables
# are written with `LZ4`. The earlier versions end them in `ZSTD`, and so do the codecs of the histograms in all versions.

samples_engine="AggregatingMergeTree SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
    min_bytes_for_full_part_storage = 0, ratio_of_defaults_for_sparse_serialization = 1, enable_adaptive_codec_selection = 0,
    auto_statistics_types = ''"
# 70 years: the fixed timestamps below stay inside the TTL of the recent samples table.
recent_ttl="recent_samples_ttl_seconds = 2207520000"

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

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ts, ts_15, ts_declared, ts_declared_copy, ts_default_codec, ts_type_specific_default_codec"

echo '-- The latest version'
$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_time_series_table = 1;
    CREATE TABLE ts ENGINE = TimeSeries SETTINGS $recent_ttl
        SAMPLES INNER ENGINE = $samples_engine, default_compression_codec = ''
        RECENT SAMPLES INNER ENGINE = $samples_engine, default_compression_codec = ''"
insert_and_show_codecs ts

echo '-- Version 15'
$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_time_series_table = 1;
    CREATE TABLE ts_15 ENGINE = TimeSeries SETTINGS version = 15, $recent_ttl
        SAMPLES INNER ENGINE = $samples_engine, default_compression_codec = ''
        RECENT SAMPLES INNER ENGINE = $samples_engine, default_compression_codec = ''"
insert_and_show_codecs ts_15

echo '-- Declared codecs are kept'
$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_time_series_table = 1;
    CREATE TABLE ts_declared ENGINE = TimeSeries SETTINGS $recent_ttl
        SAMPLES INNER COLUMNS (samples SimpleAggregateFunction(timeSeriesGroupArray, Array(Tuple(timestamp DateTime64(3), value Float64))),
                               CODEC samples.timestamp (Delta, T64, Default), CODEC samples.value (ALP, ZSTD(4)))
        SAMPLES INNER ENGINE = $samples_engine, default_compression_codec = ''
        RECENT SAMPLES INNER ENGINE = $samples_engine, default_compression_codec = ''"
insert_and_show_codecs ts_declared

echo '-- Declared codecs are kept by a copy'
$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_time_series_table = 1;
    CREATE TABLE ts_declared_copy AS ts_declared"
insert_and_show_codecs ts_declared_copy

echo '-- The default codec of the inner tables is ZSTD'
$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_time_series_table = 1;
    CREATE TABLE ts_default_codec ENGINE = TimeSeries SETTINGS $recent_ttl
        SAMPLES INNER ENGINE = $samples_engine, default_compression_codec = 'ZSTD(1)'
        RECENT SAMPLES INNER ENGINE = $samples_engine, default_compression_codec = 'ZSTD(1)'"
insert_and_show_codecs ts_default_codec

echo '-- The default codec of the inner tables is type-specific'
$CLICKHOUSE_CLIENT -q "
    SET allow_experimental_time_series_table = 1;
    CREATE TABLE ts_type_specific_default_codec ENGINE = TimeSeries SETTINGS $recent_ttl
        SAMPLES INNER ENGINE = $samples_engine, default_compression_codec = 'FirstApplicable(ALP, ZSTD(3))'
        RECENT SAMPLES INNER ENGINE = $samples_engine, default_compression_codec = 'FirstApplicable(ALP, ZSTD(3))'"
insert_and_show_codecs ts_type_specific_default_codec

$CLICKHOUSE_CLIENT -q "DROP TABLE ts, ts_15, ts_declared, ts_declared_copy, ts_default_codec, ts_type_specific_default_codec"
