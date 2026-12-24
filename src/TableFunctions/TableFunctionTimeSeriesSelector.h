#pragma once

#include <Storages/StorageTimeSeriesSelector.h>
#include <TableFunctions/ITableFunction.h>


namespace DB
{

/// Table function timeSeriesSelector([database, ]table, selector[, min_time = ...][, max_time = ...][, return_columns = ...]
/// [, store_tags_in_context = ...]) reads the time series of a TimeSeries table matching an instant selector in PromQL syntax,
/// e.g. 'http_requests{job="prometheus"}': their samples with timestamps in [min_time, max_time], or their tags
/// (return_columns = 'tags', the default). The arguments are described in the documentation of the function.
class TableFunctionTimeSeriesSelector : public ITableFunction
{
public:
    static constexpr auto name = "timeSeriesSelector";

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
        /// Technically it's TimeSeriesSelector but it doesn't register itself
        return "";
    }

    StorageTimeSeriesSelector::Arguments parsed_args;
    /// Not set for a stored definition: its TimeSeries table is looked up when the table function is executed.
    std::optional<StorageTimeSeriesSelector::Configuration> config;
};

}
