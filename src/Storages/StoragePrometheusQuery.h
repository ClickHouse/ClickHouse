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

    /// The arguments, read without looking the TimeSeries table up: parsing the query and the times needs its timestamp scale.
    struct Arguments
    {
        StorageID time_series_storage_id = StorageID::createEmpty();
        String promql_query;
        PrometheusQueryEvaluationMode mode = {};
        std::optional<ConstantValue> start_time;
        std::optional<ConstantValue> end_time;
        std::optional<ConstantValue> step;
    };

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
