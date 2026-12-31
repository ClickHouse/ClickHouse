#pragma once

#include <Common/Logger.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/StorageWithCommonVirtualColumns.h>


namespace DB
{

/// Represents a storage for table function timeSeriesFindMetricFamilies().
class StorageTimeSeriesFindMetricFamilies : public StorageWithCommonVirtualColumns
{
public:
    struct Configuration
    {
        StorageID time_series_storage_id = StorageID::createEmpty();

        /// The metric family to return (the argument `metric_family` of the table function).
        /// Not set if the argument isn't given: all the metric families are returned.
        std::optional<String> metric_family;
    };

    /// Reads the arguments of the table function.
    static Configuration getConfiguration(ASTs & args, const ContextPtr & context);

    /// The columns the table function returns: `metric_family`, `type`, `unit` and `help` of type `String`.
    static ColumnsDescription getColumnsDescription();

    StorageTimeSeriesFindMetricFamilies(const StorageID & table_id_, const Configuration & config_);

    std::string getName() const override { return "TimeSeriesFindMetricFamilies"; }

    /// Reads the rows of the "metric families" target table of the TimeSeries table: the rows of one metric family or of all of them,
    /// converted to plain strings (an empty string instead of NULL) and without duplicates.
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
