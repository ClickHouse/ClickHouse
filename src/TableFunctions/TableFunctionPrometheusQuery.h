#pragma once

#include <Parsers/StorageID.h>
#include <Storages/StoragePrometheusQuery.h>
#include <TableFunctions/ITableFunction.h>


namespace DB
{

/// Table functions prometheusQuery('mydb', 'my_ts_table', 'promql_query', evaluation_time) evaluates a prometheus query.
/// Depending on the type of the specified prometheus query this table function returns either columns (tags, timestamp, values) or
/// (tags, samples) or (scalar) or (string). The `samples` column is named `time_series` for tables of versions before 3
/// (see TimeSeriesVersion.h). Over a table storing native histograms (version TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS or later)
/// an instant vector also has the column `histogram` and a `Nullable` column `value`, a range vector also has the column `histograms`.
/// Time series table can be specified either as two arguments 'mydb', 'my_ts_table', or one argument mydb.my_ts_table, or just 'my_ts_table'.
/// Table functions prometheusQueryRange('mydb', 'my_ts_table', 'promql_query', start_time, end_time, step) evaluates a prometheus query
/// over a range of evaluation times.
template <bool over_range>
class TableFunctionPrometheusQuery : public ITableFunction
{
public:
    static constexpr auto name = over_range ? "prometheusQueryRange" : "prometheusQuery";

    String getName() const override { return name; }

private:
    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    std::optional<QualifiedArguments> getQualifiedArguments(const ContextPtr &) const override
    {
        const auto & table_id = config.evaluation_settings.time_series_storage_id;
        return QualifiedArguments{config.num_table_arguments, {table_id.getDatabaseName(), table_id.getTableName()}};
    }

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

    StoragePrometheusQuery::Configuration config;
};

}
