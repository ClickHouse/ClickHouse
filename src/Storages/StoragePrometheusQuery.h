#pragma once

#include <Core/ConstantValue.h>
#include <Parsers/Prometheus/PrometheusQueryTree.h>
#include <Storages/StorageWithCommonVirtualColumns.h>
#include <Storages/TimeSeries/PrometheusQueryEvaluationSettings.h>


namespace DB
{

/// Represents a storage for table function prometheusQuery().
class StoragePrometheusQuery : public StorageWithCommonVirtualColumns
{
public:
    struct Configuration
    {
        std::shared_ptr<const PrometheusQueryTree> promql_query;
        PrometheusQueryEvaluationSettings evaluation_settings;
    };

    /// What the arguments of prometheusQuery() / prometheusQueryRange() determine without looking the TimeSeries table up.
    /// The query and the times stay unparsed: parsing them needs the scale of the table's timestamps.
    struct Arguments
    {
        StorageID time_series_storage_id = StorageID::createEmpty();
        String promql_query;
        PrometheusQueryEvaluationMode mode = {};
        std::optional<ConstantValue> start_time;
        /// Only prometheusQueryRange() has an end time and a step.
        std::optional<ConstantValue> end_time;
        std::optional<ConstantValue> step;
    };

    /// With `stored_definition` (see `ITableFunction::setReplayedDefinition`) the catalog is not read: a stored
    /// `AS prometheusQuery(...)` definition has to load even when the objects it names are gone.
    static Arguments parseArgumentsOnly(ASTs & args, const ContextPtr & context, bool over_range, bool stored_definition);
    static Configuration resolveConfiguration(const Arguments & parsed_args, const ContextPtr & context);

    StoragePrometheusQuery(const StorageID & table_id_, const ColumnsDescription & columns_, const Configuration & config_);

    std::string getName() const override { return "PrometheusQuery"; }

    static VirtualColumnsDescription createVirtuals();

    /// Sets the settings the SQL generated from a PromQL query relies on in the context the query is executed with.
    static void applySettingsForPrometheusQuery(Context & context);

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
