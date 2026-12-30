#pragma once

#include <Interpreters/Context_fwd.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/StorageWithCommonVirtualColumns.h>


namespace DB
{

class StorageView final : public StorageWithCommonVirtualColumns
{
    static VirtualColumnsDescription createVirtuals(VirtualsMaterializationPlace place);

public:
    StorageView(
        const StorageID & table_id_,
        const ASTCreateQuery & query,
        const ColumnsDescription & columns_,
        const String & comment,
        bool is_parameterized_view_ = false,
        bool converts_query_result_to_columns_ = false);

    std::string getName() const override { return "View"; }
    bool isView() const override { return true; }
    bool supportsTruncate() const override { return false; }
    bool isParameterizedView() const { return is_parameterized_view; }

    /// It is passed inside the query and solved at its level.
    bool supportsSampling() const override { return true; }
    bool supportsFinal() const override { return true; }
    bool supportsSubcolumns() const override { return true; }
    /// `readImpl` forwards the requested column NAMES into the inner query, whose column types may
    /// differ from the view's declared ones, so a rewritten `arr.size0` may not resolve there.
    bool supportsOptimizationToSubcolumns() const override { return false; }
    bool supportsColumnsWithDynamicStructure() const override { return true; }

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const override;

    StoragePtr getUnderlyingMergeTreeStorageForParallelReplicas(const ContextPtr & context) const;

    /// `EXPLAIN` shows the plan of the query. The plan of a `SQL SECURITY DEFINER` / `NONE` view runs with privileges
    /// the user may not hold and names the tables behind the view, with their indexes and projections. So under `EXPLAIN`
    /// the view is read through an opaque step if the user may not see its plan.
    bool isSealedForExplain(const StorageInMemoryMetadata & metadata, const ContextPtr & context) const;

    /// If this is a trivial view over a Distributed table, returns the underlying StorageDistributed.
    /// Returns nullptr otherwise.
    StoragePtr tryGetUnderlyingDistributed(const StorageSnapshotPtr & snapshot, ContextPtr context) const;

    void readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    void drop() override;
    void alter(const AlterCommands & params, ContextPtr context, AlterLockHolder & table_lock_holder) override;

    static void replaceQueryParametersIfParameterizedView(ASTPtr & outer_query, const NameToNameMap & parameter_values);

    static void replaceWithSubquery(ASTSelectQuery & select_query, ASTPtr & view_name, const StorageMetadataPtr & metadata_snapshot, const bool parameterized_view)
    {
        replaceWithSubquery(select_query, metadata_snapshot->getSelectQuery().inner_query->clone(), view_name, parameterized_view);
    }

    static void replaceWithSubquery(ASTSelectQuery & outer_query, ASTPtr view_query, ASTPtr & view_name, bool parameterized_view);
    static ASTPtr restoreViewName(ASTSelectQuery & select_query, const ASTPtr & view_name);

    static ContextPtr getViewSubqueryContext(ContextPtr context, const StorageSnapshotPtr & storage_snapshot);

    /// Whether the query of the view contains a table function with credentials that `SHOW CREATE` hides.
    static bool readsTableFunctionWithStoredCredentials(const StorageInMemoryMetadata & metadata);

protected:
    bool is_parameterized_view;
    /** The columns are not the ones of the query but chosen for it, e.g. by a table created from the `view` table function,
      * and the result of the query is converted to them. So a `Nullable` column of a join is converted rather than refused.
      * The virtual columns `_table` and `_database` are then the columns of the query of these names if it has them, as for a
      * view whose columns are the ones of the query, so `read` adds them.
      */
    const bool converts_query_result_to_columns;
};

}
