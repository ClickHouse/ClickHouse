#pragma once

#include <base/types.h>


namespace DB
{

/// Versioning of TimeSeries tables.
///
/// The set of the target tables and their structure can change between ClickHouse versions, so every TimeSeries
/// table stores its version in the `version` setting, pinned into its CREATE query at creation
/// (see normalizeTimeSeriesDefinition). A definition without the setting is upgraded to version 0 on ATTACH.
/// A definition of version 0 is stored without the setting, as the servers before it wrote it, so that they can still read it.
///
/// Version history:
///   0 - Tables created before the `version` setting was introduced (including "prealpha" tables
///       and tables without the recent samples table).
///   1 - The `version` setting was introduced.
///   2 - The `id_type` setting was introduced: a table with an external tags table records the type of the `id` column
///       in `id_type` and the expression generating identifiers in `id_generator`, so its definition doesn't depend on
///       the external table. `id_type` is also recorded when the `id_generator` setting is set.
///   3 - The outer column `time_series` was renamed to `samples`. The stored data didn't change, and tables of earlier
///       versions keep the old name of the column (see `TimeSeriesColumnNames::getOuterSamples`).
///   4 - The "metrics" target table was renamed to "metric families": the inner table is named
///       `.inner_id.metricfamilies.<uuid>` instead of `.inner_id.metrics.<uuid>`, the same name is used in backups,
///       and the definition is written with the keyword `METRIC FAMILIES` instead of `METRICS`.
///   5 - New inner tags tables with a `MergeTree` family engine get a `keyValuePairs` text index by default.
///   6 - The column `metric_family_name` of the "metric families" target table was renamed to `metric_family`, the name of
///       the corresponding outer column. Tables of earlier versions keep the old name of the column
///       (see `TimeSeriesColumnNames::getInnerMetricFamily`).
///   7 - The deduplication caches of the metric families and tags tables were introduced together with their settings
///       (`metric_families_deduplication_cache_*` and `tags_deduplication_cache_*`). Tables of earlier versions don't use the caches.
///   8 - The columns `min_time` and `max_time` were moved from the "tags" target table to the new optional "time ranges"
///       target table (`.inner_id.timeranges.<uuid>`, the keyword `TIME RANGES`, the `store_time_ranges` setting), so the
///       "tags" table is generated with `ReplacingMergeTree` and uses its deduplication cache by default.
///       The settings `*_min_time_and_max_time` apply to the earlier versions only.
///   9 - The default partition key of an inner recent samples table pins the timezone:
///       `toStartOfInterval(toDateTime(timestamp, 'UTC'), toIntervalHour(5))`. Earlier versions leave it to the
///       server timezone, whose every change moves the meaning of the partition values already written.
///  10 - External target tables are not supported for new tables: every target of a table of this version is an inner table.
///       The settings `id_type` and `id_generator` are not supported either: the type of the `id` column and the expression
///       generating identifiers are declared in the inner columns of the "tags" table. Tables of earlier versions keep
///       their external target tables and these settings.
///  11 - The "samples" and "recent samples" target tables store buckets of samples: a row keeps the samples of one time series
///       within one time bucket as a sorted array in the column `samples`, with the columns `bucket`, `min_time` and `max_time`,
///       and the tables use `AggregatingMergeTree` ordered by `(id, bucket)`. The column `bucket` is the start of the bucket,
///       i.e. the timestamp rounded down to a multiple of the bucket step. The settings `samples_bucket_step_seconds`,
///       `samples_partition_by`, `samples_index_granularity_bytes`, `recent_samples_bucket_step_seconds` and
///       `recent_samples_index_granularity_bytes` were introduced, and the defaults of `samples_index_granularity` and
///       `recent_samples_index_granularity` changed. Tables of earlier versions stored one sample per row in the columns
///       `timestamp` and `value`.
///  12 - The "samples" and "recent samples" target tables store native histogram samples in the column `histograms` of the same
///       rows as the float samples: an array of tuples `(timestamp, is_float, counter_reset_hint, schema, zero_threshold, sum,
///       count_int, zero_count_int, count_float, zero_count_float, positive_int, negative_int, positive_float, negative_float,
///       custom_values)` sorted by timestamp and merged by `timeSeriesGroupArray`. A histogram is stored as it was sent:
///       integer and float histograms keep their own count types, the buckets are pairs of the bucket index and the count.
///       The outer column `histograms` and the setting `native_histogram_bucket_limit` were introduced. Tables of earlier
///       versions store no histograms.
///  13 - The "tags" target table stores a row of a time series for each time bucket with samples of the series (the column
///       `bucket`, the setting `tags_bucket_step_seconds`). The column `bucket` is the start of the bucket, i.e. the timestamp
///       rounded down to a multiple of that setting. An inner "tags" table is partitioned by the month of `bucket`
///       (the setting `tags_partition_by`) and ordered by `(bucket, metric_name, id)`. The time series are filtered by time
///       with the `bucket` column, so there is no "time ranges" target table and no `store_time_ranges` setting.
///  14 - The time buckets of the "samples", "recent samples" and "tags" target tables are left-open and right-closed:
///       a bucket contains the timestamps in `(bucket - step, bucket]`, and the column `bucket` is the end of the bucket,
///       i.e. the timestamp rounded up to a multiple of the step. PromQL reads samples in ranges `(t - window, t]`, so such
///       a range with `t` and `window` aligned to the step covers whole buckets. The generated TTL of an inner
///       "recent samples" table counts from the end of the bucket, and the default partition keys of the inner tables take
///       the time one second before it: `toYYYYMM(toDateTime64(bucket, 0, 'UTC') - 1)` for "samples" and "tags",
///       `toStartOfInterval(toDateTime(bucket, 'UTC') - 1, toIntervalHour(5))` for "recent samples".
///  15 - The default type of the `id` column is `Tuple(UInt64, UUID)`, generated by
///       `tuple(sipHash64(metric_name), reinterpretAsUUID(sipHash128(tags)))`. The earlier versions use
///       `Tuple(UInt64, LowCardinality(UUID))` by default. A table of any version can declare another type of the `id` column
///       in the inner columns of the "tags" table.
///  16 - The setting `samples_downsampling_periods`, which adds `TTL ... GROUP BY` rules to the inner "samples" table.
///  17 - The default `index_granularity` of an inner "tags" table (the setting `tags_index_granularity`) is 1024 instead of 8192,
///       and of an inner "samples" table (the setting `samples_index_granularity`) 720 instead of 256.
///  18 - The `prometheus_remote_write_dynamic_routing_enabled` setting was introduced. Tables of earlier versions can't be
///       targets of the Prometheus remote-write dynamic URL routing.
namespace TimeSeriesVersion
{
    /// The minimum version which can be read with SELECT and whose creation can be replayed on another node.
    /// A table with an older version can still be attached, inspected with SHOW CREATE TABLE and dropped.
    constexpr UInt64 MIN_SUPPORTED = 0;

    /// The minimum version supported by the PromQL execution layer (the `prometheusQuery`, `prometheusQueryRange`
    /// and `timeSeriesSelector` table functions, the `promql` dialect, and the Prometheus HTTP query API).
    /// The PromQL layer may support fewer versions than the table engine itself.
    constexpr UInt64 MIN_SUPPORTED_BY_PROMQL = 0;

    /// The minimum version which can be written into (INSERT, Prometheus remote-write).
    /// Older supported tables are read-only, so the data can be copied out of them with INSERT-SELECT.
    constexpr UInt64 MIN_WRITABLE = 0;

    /// The first version recording the `id_type` setting (see the version history above).
    /// A table of an earlier version must not have the setting: an older server wouldn't understand it.
    constexpr UInt64 MIN_WITH_ID_TYPE_SETTING = 2;

    /// The first version naming the outer column with samples `samples` instead of `time_series` (see the version history above).
    constexpr UInt64 MIN_WITH_SAMPLES_OUTER_COLUMN = 3;

    /// The first version whose "metric families" target is named "metricfamilies" in the names of inner tables
    /// and in backups, and is written with the keyword `METRIC FAMILIES` in the definition.
    /// The earlier versions name it "metrics" and write it with the keyword `METRICS`, so an older server can read them.
    constexpr UInt64 MIN_WITH_METRIC_FAMILIES_TARGET_NAME = 4;

    /// The first version creating a text index on the `tags` map by default.
    constexpr UInt64 MIN_WITH_TAGS_TEXT_INDEX = 5;

    /// The first version naming the column of the "metric families" target table with the name of a metric family
    /// `metric_family` instead of `metric_family_name` (see the version history above).
    constexpr UInt64 MIN_WITH_METRIC_FAMILY_INNER_COLUMN = 6;

    /// The first version with the deduplication caches and their settings (see the version history above).
    /// A table of an earlier version doesn't use the caches and must not have the settings: an older server wouldn't understand them.
    constexpr UInt64 MIN_WITH_DEDUPLICATION_CACHES = 7;

    /// The first version storing the time range of a time series in the "time ranges" target table (see the version history above).
    /// The earlier versions store it in the columns `min_time` and `max_time` of the "tags" target table.
    constexpr UInt64 MIN_WITH_TIME_RANGES_TARGET = 8;

    /// The first version whose default recent-samples partition key names a timezone. The earlier versions
    /// generate it without one, so their tables keep the partition grid they were written on.
    constexpr UInt64 MIN_WITH_UTC_PARTITION_KEY = 9;

    /// The first version whose target tables are all inner (see the version history above).
    /// A new table of this version or later can't refer to external target tables, tables of the earlier versions can.
    constexpr UInt64 MIN_WITHOUT_EXTERNAL_TARGETS = 10;

    /// The first version declaring the type of the `id` column and the expression generating identifiers in the inner columns
    /// of the "tags" table only (see the version history above). The earlier versions could declare them in the settings
    /// `id_type` and `id_generator`, which a table of this version or later can't have.
    constexpr UInt64 MIN_WITHOUT_ID_SETTINGS = 10;

    /// The first version storing buckets of samples in the "samples" and "recent samples" target tables (see the version history above).
    /// The earlier versions stored one sample per row.
    constexpr UInt64 MIN_WITH_BUCKETED_SAMPLES = 11;

    /// The first version storing native histogram samples in the rows of the "samples" and "recent samples" target tables
    /// (see the version history above). The earlier versions store no histograms, and a table of an earlier version must not have
    /// the settings of the histograms: an older server wouldn't understand them.
    constexpr UInt64 MIN_WITH_NATIVE_HISTOGRAMS = 12;

    /// The first version storing a row per time series and time bucket in the "tags" target table (see the version history above).
    /// The earlier versions store one row per time series, and versions 8 to 12 can have the "time ranges" target table.
    constexpr UInt64 MIN_WITH_BUCKETED_TAGS = 13;

    /// The first version whose time buckets include their end, stored in the column `bucket` (see the version history above).
    /// The buckets of the earlier versions include their start, stored in the column `bucket`.
    constexpr UInt64 MIN_WITH_END_INCLUSIVE_BUCKETS = 14;

    /// The first version whose default type of the `id` column is not dictionary-encoded (see the version history above).
    /// The earlier versions wrap the second component of the default type in `LowCardinality`.
    constexpr UInt64 MIN_WITH_PLAIN_DEFAULT_ID = 15;

    /// The first version with the `samples_downsampling_periods` setting.
    constexpr UInt64 MIN_WITH_SAMPLES_DOWNSAMPLING = 16;

    /// The first version whose inner "tags" table is generated with `index_granularity = 1024` by default (see the version history above).
    /// It also changes the default `index_granularity` of the inner "samples" table to 720.
    constexpr UInt64 MIN_WITH_SMALL_TAGS_GRANULES = 17;

    /// The first version with the `prometheus_remote_write_dynamic_routing_enabled` setting (see the version history above).
    /// A table of an earlier version must not have the setting: an older server wouldn't understand it.
    constexpr UInt64 MIN_WITH_REMOTE_WRITE_DYNAMIC_ROUTING_SETTING = 18;

    /// The latest version, new tables get it unless the CREATE query specifies another supported version.
    /// Bump it each time the schema of the target tables or the semantics of the stored data changes;
    /// every version in [MIN_SUPPORTED, LATEST] must stay supported, so either make the schema generation
    /// version-aware or bump MIN_SUPPORTED too.
    constexpr UInt64 LATEST = 18;

    static_assert(MIN_WITH_ID_TYPE_SETTING <= LATEST);
    static_assert(MIN_WITH_SAMPLES_OUTER_COLUMN <= LATEST);
    static_assert(MIN_WITH_TAGS_TEXT_INDEX <= LATEST);
    static_assert(MIN_WITH_METRIC_FAMILIES_TARGET_NAME <= LATEST);
    static_assert(MIN_WITH_METRIC_FAMILY_INNER_COLUMN <= LATEST);
    static_assert(MIN_WITH_DEDUPLICATION_CACHES <= LATEST);
    static_assert(MIN_WITH_TIME_RANGES_TARGET <= LATEST);
    static_assert(MIN_WITH_UTC_PARTITION_KEY <= LATEST);
    static_assert(MIN_WITH_NATIVE_HISTOGRAMS <= LATEST);
    static_assert(MIN_WITH_REMOTE_WRITE_DYNAMIC_ROUTING_SETTING <= LATEST);
    static_assert(MIN_WITHOUT_EXTERNAL_TARGETS <= LATEST);
    static_assert(MIN_WITH_BUCKETED_SAMPLES <= LATEST);
    static_assert((MIN_WITH_TIME_RANGES_TARGET <= MIN_WITH_BUCKETED_TAGS) && (MIN_WITH_BUCKETED_TAGS <= LATEST));
    static_assert((MIN_WITH_BUCKETED_SAMPLES <= MIN_WITH_END_INCLUSIVE_BUCKETS) && (MIN_WITH_END_INCLUSIVE_BUCKETS <= LATEST));
    static_assert((MIN_WITH_ID_TYPE_SETTING <= MIN_WITHOUT_ID_SETTINGS) && (MIN_WITHOUT_ID_SETTINGS <= LATEST));
    static_assert(MIN_WITH_PLAIN_DEFAULT_ID <= LATEST);
    static_assert((MIN_WITH_NATIVE_HISTOGRAMS <= MIN_WITH_SAMPLES_DOWNSAMPLING) && (MIN_WITH_SAMPLES_DOWNSAMPLING <= LATEST));
    static_assert(MIN_WITH_END_INCLUSIVE_BUCKETS <= MIN_WITH_SAMPLES_DOWNSAMPLING);
    static_assert((MIN_WITH_BUCKETED_SAMPLES <= MIN_WITH_SMALL_TAGS_GRANULES) && (MIN_WITH_SMALL_TAGS_GRANULES <= LATEST));

    static_assert(MIN_SUPPORTED <= LATEST);
    static_assert((MIN_SUPPORTED <= MIN_SUPPORTED_BY_PROMQL) && (MIN_SUPPORTED_BY_PROMQL <= LATEST));
    static_assert((MIN_SUPPORTED <= MIN_WRITABLE) && (MIN_WRITABLE <= LATEST));
}

}
