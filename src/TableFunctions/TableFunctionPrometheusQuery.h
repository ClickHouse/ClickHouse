#pragma once

#include <Core/ConstantValue.h>
#include <Parsers/StorageID.h>
#include <Storages/StoragePrometheusQuery.h>
#include <TableFunctions/ITableFunction.h>


namespace DB
{

/// Table function prometheusQuery([database, ]table, query, time = ...[, lookback_delta = ...])
/// evaluates a prometheus query at the evaluation time `time`.
/// Table function prometheusQuery([database, ]table, query, start_time = ..., end_time = ..., step = ...[, lookback_delta = ...])
/// evaluates a prometheus query over a range of evaluation times.
/// The arguments after `query` are given by name only (`name = value`); `database`, `table` and `query` can be given by name too.
/// The arguments are described in the documentation of the function. The function has the alias `prometheusQueryRange`.
/// Depending on the type of the specified prometheus query this table function returns either columns (tags, timestamp, values) or
/// (tags, samples) or (scalar) or (string). The `samples` column is named `time_series` for tables of versions before 3
/// (see TimeSeriesVersion.h). Over a table storing native histograms (version TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS or later)
/// an instant vector also has the column `histogram` and a `Nullable` column `value`, a range vector also has the column `histograms`.
class TableFunctionPrometheusQuery : public ITableFunction
{
public:
    static constexpr auto name = "prometheusQuery";

    String getName() const override { return name; }

    VectorWithMemoryTracking<size_t> skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr context) const override;

private:
    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    StoragePtr executeImpl(
        const ASTPtr & ast_function,
        ContextPtr context,
        const std::string & table_name,
        ColumnsDescription cached_columns,
        bool is_insert_query) const override;

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;

    const char * getStorageEngineName() const override
    {
        /// Technically it's PrometheusQuery but it doesn't register itself
        return "";
    }

    /// The arguments, read without looking the TimeSeries table up: parsing the query and the times needs its timestamp scale.
    struct Arguments
    {
        StorageID time_series_storage_id = StorageID::createEmpty();
        String query;
        std::optional<ConstantValue> time;
        std::optional<ConstantValue> start_time;
        std::optional<ConstantValue> end_time;
        std::optional<ConstantValue> step;
        std::optional<ConstantValue> lookback_delta;
    };

    StoragePrometheusQuery::Configuration resolveConfiguration(const ContextPtr & context) const;

    Arguments parsed_args;
    /// Not set for a stored definition: its TimeSeries table is looked up when the table function is executed.
    std::optional<StoragePrometheusQuery::Configuration> config;
};

}
