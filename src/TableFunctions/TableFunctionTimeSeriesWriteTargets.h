#pragma once

#include <Interpreters/StorageID.h>
#include <TableFunctions/ITableFunction.h>


namespace DB
{

/// Table function timeSeriesWriteTargets('mydb', 'my_ts_table', 'metric_name', 'tags', 'samples')
/// returns the target tables an INSERT into the TimeSeries table mydb.my_ts_table writes to in-process,
/// with the columns the INSERT names in each of them and whether the current user may INSERT those
/// columns there. The write probe over a Distributed table asks a replica this before it sends the
/// batch to any shard, so a denial is refused before any shard takes its rows.
class TableFunctionTimeSeriesWriteTargets final : public ITableFunction
{
public:
    static constexpr auto name = "timeSeriesWriteTargets";

    String getName() const override { return name; }

    /// The structure does not depend on the arguments.
    bool hasStaticStructure() const override { return true; }

    /// The returned storage is a prepared block, so a persisted table would show a stale snapshot of it.
    bool canBeUsedToCreateTable() const override { return false; }

    /// The returned Values storage is not registered in the storage factory, as with prometheusQuery.
    const char * getStorageEngineName() const override { return ""; }

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;

private:
    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    StoragePtr executeImpl(
        const ASTPtr & ast_function,
        ContextPtr context,
        const std::string & table_name,
        ColumnsDescription cached_columns,
        bool is_insert_query) const override;

    StorageID storage_id = StorageID::createEmpty();
    Names insert_columns;
};

}
