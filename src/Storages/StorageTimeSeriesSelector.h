#pragma once

#include <Common/Logger.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/ConstantValue.h>
#include <Parsers/Prometheus/PrometheusQueryTree.h>
#include <Storages/StorageWithCommonVirtualColumns.h>


namespace DB
{

/// Represents a storage for table function timeSeriesSelector().
class StorageTimeSeriesSelector : public StorageWithCommonVirtualColumns
{
public:
    /// The columns the table function `timeSeriesSelector` returns, chosen by its argument `return_columns`.
    /// A value of the argument lists the returned columns, and a constant is named after its value.
    enum class ReturnColumns
    {
        /// 'id_samples': the columns `id` and `samples` (of type `Configuration::table_samples_type`) with the float samples
        /// of a time series.
        /// With `IDSamples`, `IDHistograms` and `IDSamplesHistograms` the returned rows are those with samples in the time range,
        /// whatever columns a query requests; for a range shorter than a bucket, only those with samples of the returned kinds,
        /// so a longer range can return empty arrays.
        IDSamples,

        /// 'id_histograms': the columns `id` and `histograms` (of type `Configuration::table_histograms_type`)
        /// with the histogram samples of a time series. Only a table storing histogram samples supports it.
        IDHistograms,

        /// 'id_samples_histograms': the columns `id`, `samples` and `histograms` with the samples of both kinds.
        /// Only a table storing histogram samples supports it.
        IDSamplesHistograms,

        /// 'id_timestamp_value': the columns `id`, `timestamp` and `value` with one float sample per row.
        /// It is the layout of the tables before version 11 (`TimeSeriesVersion::MIN_WITH_BUCKETED_SAMPLES`).
        /// A table of version 11 or later should be read with `IDSamples`, otherwise its stored arrays are unfolded.
        IDTimestampValue,

        /// 'id_tags': the columns `id` and `tags` (of type `Map(String, String)`), one row per time series whatever
        /// the kinds of its samples; no samples are read.
        IDTags,

        /// 'tag_name': the column `tag_name` with the names of the tags of the time series, one row per name;
        /// no samples and no values of the tags stored in the map are read.
        TagName,

        /// 'tag_value': the column `tag_value` with the values of the tag `tag_name` of the time series, one row per value;
        /// no samples are read.
        TagValue,
    };

    struct Configuration
    {
        StorageID time_series_storage_id = StorageID::createEmpty();

        /// Data types of the `id` column, the timestamps and the values in the TimeSeries table.
        DataTypePtr table_id_type;
        DataTypePtr table_timestamp_type;
        DataTypePtr table_value_type;

        /// The type of the column `samples` the table function returns (see `ReturnColumns`):
        /// `Array(Tuple(table_timestamp_type, table_value_type))` with unnamed elements.
        DataTypePtr table_samples_type;

        /// Set for a table storing histogram samples (see `TimeSeriesSettings::hasHistogramsInSamples`): the type of the `histograms`
        /// column of its samples table (see TimeSeriesHistogramsColumns::makeHistogramsArrayType), which the table function returns
        /// sliced to the time range (see `ReturnColumns`). Null for a table of an earlier version.
        DataTypePtr table_histograms_type;

        /// The instant selectors (the argument `selector` of the table function: a string or an array of strings).
        /// The table function returns the time series matching at least one of them, each time series once.
        VectorWithMemoryTracking<PrometheusQueryTree> selectors;

        /// The scale of `min_time` and `max_time`: the scale of `table_timestamp_type`, but not less than the scale
        /// of the arguments `min_time` and `max_time` of the table function and not less than 3 (milliseconds).
        /// The time range is converted to the scale of the table when the samples are read.
        UInt32 time_scale = 0;

        /// The bounds of the time range to select the samples by, both inclusive; an absent bound is unlimited.
        std::optional<DateTime64> min_time;
        std::optional<DateTime64> max_time;

        /// The columns the table function returns (its argument `return_columns`).
        ReturnColumns return_columns = ReturnColumns::IDTags;

        /// The name of the tag whose values `ReturnColumns::TagValue` returns (the argument `tag_name` of the table function).
        String tag_name;

        /// Whether the tags of the time series are registered for `timeSeriesIdToTags` (the argument `store_tags_in_context`
        /// of the table function); the returned rows don't depend on it.
        bool store_tags_in_context = false;
    };

    /// The arguments, read without looking the TimeSeries table up: the selectors and the bounds are parsed once the table is checked.
    struct Arguments
    {
        StorageID time_series_storage_id = StorageID::createEmpty();
        std::optional<ConstantValue> selector;
        std::optional<ConstantValue> min_time;
        std::optional<ConstantValue> max_time;
        ReturnColumns return_columns = ReturnColumns::IDTags;
        String tag_name;
        bool store_tags_in_context = false;
    };

    static Arguments parseArgumentsOnly(ASTs & args, const ContextPtr & context, bool stored_definition);
    static Configuration resolveConfiguration(const Arguments & parsed_args, const ContextPtr & context);

    StorageTimeSeriesSelector(const StorageID & table_id_, const ColumnsDescription & columns_, const Configuration & config_);

    std::string getName() const override { return "TimeSeriesSelector"; }

    static VirtualColumnsDescription createVirtuals();

    void readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

private:
    Configuration config;
    LoggerPtr log;
};

/// Returns the value of the argument `return_columns` of the table function `timeSeriesSelector` for a constant, e.g. 'id_samples'.
std::string_view toString(StorageTimeSeriesSelector::ReturnColumns return_columns);

}
