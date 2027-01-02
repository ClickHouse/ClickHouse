#pragma once

#include <Storages/StorageTimeSeriesFindMetricFamilies.h>
#include <TableFunctions/ITableFunction.h>


namespace DB
{

/// Table function timeSeriesFindMetricFamilies([database, ]table[, metric_family = ...]) returns the information about
/// one metric family or about all the metric families stored in the "metric families" target table of a TimeSeries table:
/// the columns `metric_family`, `type`, `unit` and `help` as plain strings, without duplicate rows.
/// The arguments are described in the documentation of the function.
class TableFunctionTimeSeriesFindMetricFamilies : public ITableFunction
{
public:
    static constexpr auto name = "timeSeriesFindMetricFamilies";

    String getName() const override { return name; }

    VectorWithMemoryTracking<size_t> skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr context) const override;

private:
    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;
    std::optional<QualifiedArguments> getQualifiedArguments(const ContextPtr &) const override { return qualified_arguments; }

    StoragePtr executeImpl(
        const ASTPtr & ast_function,
        ContextPtr context,
        const std::string & table_name,
        ColumnsDescription cached_columns,
        bool is_insert_query) const override;

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;

    const char * getStorageEngineName() const override
    {
        /// Technically it's TimeSeriesFindMetricFamilies but it doesn't register itself
        return "";
    }

    StorageTimeSeriesFindMetricFamilies::Configuration config;
    std::optional<QualifiedArguments> qualified_arguments;
};

}
