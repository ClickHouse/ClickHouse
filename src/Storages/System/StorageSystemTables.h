#pragma once

#include <unordered_map>
#include <Core/Names.h>
#include <Databases/IDatabase.h>
#include <Storages/StorageWithCommonVirtualColumns.h>
#include <Interpreters/ActionsDAG.h>


namespace DB
{

class Context;
class ContextAccessWrapper;

namespace detail
{

ColumnPtr getFilteredDatabases(const ActionsDAG::Node * predicate, ContextPtr context);

/// Database name -> the names of its tables the user may SHOW that can pass `predicate`. `tables_filter` is
/// what the query asks of the table name column (`name` here, `table` for the detached tables),
/// and lets each database enumerate less than everything it holds.
NameToNameSetMap getFilteredTables(
    const ActionsDAG::Node * predicate,
    const ColumnPtr & filtered_databases_column,
    ContextPtr context,
    bool is_detached,
    const TablesFilter & tables_filter);

/// SHOW TABLES access to the tables of one database, decided once per table.
class ShowTablesAccess
{
public:
    ShowTablesAccess(const ContextPtr & context, const String & database_name_, bool show_tables_granted_globally);

    /// `filter_by_table_name` narrowed to the tables the user may SHOW, to hand to the database so that it does
    /// not resolve the others. Must not outlive this object.
    IDatabase::FilterByNameFunction narrowFilter(IDatabase::FilterByNameFunction filter_by_table_name);

    bool isGranted(const String & table_name);

private:
    std::shared_ptr<const ContextAccessWrapper> access;
    String database_name;
    bool all_tables_granted;
    /// Not a -WithMemoryTracking container: the filter runs inside the best-effort catch (...) of external database iterators.
    std::unordered_map<String, bool> granted_by_table;
};

}


/** Implements the system table `tables`, which allows you to get information about all tables.
  */
class StorageSystemTables final : public StorageWithCommonVirtualColumns
{
public:
    explicit StorageSystemTables(const StorageID & table_id_);

    std::string getName() const override { return "SystemTables"; }

    static VirtualColumnsDescription createVirtuals();

    void readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & /*query_info*/,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    bool isSystemStorage() const override { return true; }
};

}
