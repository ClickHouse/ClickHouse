#pragma once

#include <Core/ConstantValue.h>
#include <Storages/StorageTimeSeriesSelector.h>
#include <TableFunctions/ITableFunction.h>


namespace DB
{

/// Table function timeSeriesSelector([database, ]table, selector[, min_time = ...][, max_time = ...][, return_columns = ...]
/// [, store_tags_in_context = ...][, tag_name = ...]) reads the time series of a TimeSeries table matching an instant selector
/// in PromQL syntax, e.g. 'http_requests{job="prometheus"}', or at least one of an array of such selectors:
/// their samples with timestamps in [min_time, max_time], their tags (return_columns = 'id_tags', the default),
/// the names of their tags (return_columns = 'tag_name') or the values of their tag `tag_name` (return_columns = 'tag_value').
/// The arguments are described in the documentation of the function.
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

    /// The arguments, read without looking the TimeSeries table up: the selectors and the bounds are parsed once the table is checked.
    struct Arguments
    {
        StorageID time_series_storage_id = StorageID::createEmpty();
        std::optional<ConstantValue> selector;
        std::optional<ConstantValue> min_time;
        std::optional<ConstantValue> max_time;
        StorageTimeSeriesSelector::ReturnColumns return_columns = StorageTimeSeriesSelector::ReturnColumns::IDTags;
        String tag_name;
        bool store_tags_in_context = false;
    };

    StorageTimeSeriesSelector::Configuration resolveConfiguration(const ContextPtr & context) const;

    Arguments parsed_args;
    /// Not set for a stored definition: its TimeSeries table is looked up when the table function is executed.
    std::optional<StorageTimeSeriesSelector::Configuration> config;
};

}
