#pragma once

#include <Common/Logger.h>
#include <Core/ConstantValue.h>
#include <Parsers/Prometheus/PrometheusQueryTree.h>
#include <Storages/StorageWithCommonVirtualColumns.h>


namespace DB
{

class StorageTimeSeries;
struct TimeSeriesSettings;

/// Represents a storage for table function timeSeriesSelector().
class StorageTimeSeriesSelector : public StorageWithCommonVirtualColumns
{
public:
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

        /// Whether the samples table stores buckets of samples (see `TimeSeriesSettings::hasBucketedSamples`):
        /// the column `samples` with an array of samples per row, or the columns `timestamp` and `value` with one sample per row.

        PrometheusQueryTree selector;

        /// The scale of `min_time` and `max_time`: the scale of `table_timestamp_type`, but not less than the scale
        /// of the arguments `min_time` and `max_time` of the table function and not less than 3 (milliseconds).
        /// The time range is converted to the scale of the table when the samples are read.
        UInt32 time_scale = 0;

        /// The bounds of the time range to select the samples by, both inclusive; an absent bound is unlimited.
        std::optional<DateTime64> min_time;
        std::optional<DateTime64> max_time;

        /// The columns the table function timeSeriesSelector() returns besides `id`, named by its argument `return_columns`:
        /// `samples` (of type `table_samples_type`), `histograms` (of type `table_histograms_type`, for a table storing histogram
        /// samples only) or both; or `timestamp` and `value` with one float sample per row. The returned rows are those with
        /// samples in the time range, whatever columns a query requests; for a range shorter than a bucket, only those with samples
        /// of the returned kinds, so a longer range can return empty arrays.
        /// `Tags` returns `tags` (of type `Map(String, String)`) instead of samples: one row per time series whatever
        /// the kinds of its samples, no samples are read.
        enum class ReturnColumns
        {
            Samples,
            Histograms,
            SamplesAndHistograms,
            TimestampAndValue,
            Tags,
        };
        ReturnColumns return_columns = ReturnColumns::Tags;

        /// Whether the tags of the time series are registered for `timeSeriesIdToTags` (the argument `store_tags_in_context`
        /// of the table function); the returned rows don't depend on it.
        bool store_tags_in_context = false;
    };

    /// What the arguments of timeSeriesSelector() determine without looking the TimeSeries table up. The selector and the time
    /// bounds stay unparsed: the table is checked first, and the bounds need the scale of its timestamps.
    struct Arguments
    {
        StorageID time_series_storage_id = StorageID::createEmpty();
        String selector;
        std::optional<ConstantValue> min_time;
        std::optional<ConstantValue> max_time;
        Configuration::ReturnColumns return_columns = Configuration::ReturnColumns::Tags;
        bool store_tags_in_context = false;
    };

    /// With `stored_definition` (see `ITableFunction::setReplayedDefinition`) the catalog is not read: a stored
    /// `AS timeSeriesSelector(...)` definition has to load even when the objects it names are gone.
    static Arguments parseArgumentsOnly(ASTs & args, const ContextPtr & context, bool stored_definition);
    static Configuration resolveConfiguration(const Arguments & parsed_args, const ContextPtr & context);

    StorageTimeSeriesSelector(const StorageID & table_id_, const ColumnsDescription & columns_, const Configuration & config_);

    std::string getName() const override { return "TimeSeriesSelector"; }

    static VirtualColumnsDescription createVirtuals();

    /// Makes a SELECT query for the ids (`series_id`) of the series matching the matchers and optional time bounds,
    /// registering their tags for timeSeriesIdToTags(). The time bounds have the scale `time_scale`; they are converted
    /// to the type of the timestamps in the table and applied to the stored time ranges of the series if the table
    /// stores them. The query reads from a `null` table (returns no ids) if no timestamp of the table is in the time range.
    /// The query must be executed with the settings set by applySettingsForSelectIDsQuery.
    static ASTPtr makeSelectIDsQuery(
        const StorageTimeSeries & time_series_storage,
        const StorageID & tags_table_id,
        const TimeSeriesSettings & time_series_settings,
        const DataTypePtr & table_timestamp_type,
        const DataTypePtr & table_id_type,
        const PrometheusQueryTree::MatcherList & matchers,
        const std::optional<DateTime64> & min_time,
        const std::optional<DateTime64> & max_time,
        UInt32 time_scale,
        const ContextPtr & context);

    /// Sets the settings the query made by makeSelectIDsQuery relies on: the time ranges table is joined by a merge join
    /// over tables read in the order of `id`.
    static void applySettingsForSelectIDsQuery(Context & context);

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

}
