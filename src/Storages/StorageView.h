#pragma once

#include <Interpreters/Context_fwd.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/StorageWithCommonVirtualColumns.h>

#include <functional>
#include <optional>


namespace DB
{

/// Returns `true` if there is a `Nullable` column in `src_block` whose namesake in `dst_block` is not `Nullable`.
bool changedNullabilityOneWay(const Block & src_block, const Block & dst_block);

/// Returns `true` if the query contains, at any level of nesting, a `LEFT ARRAY JOIN` executed with `array_join_use_nulls`
/// enabled. `context` is the context outside the query; the `SETTINGS` clauses of the query and of its subqueries are
/// applied to it in their own scopes, clamped by the settings constraints, as the query tree builder applies them.
bool hasLeftArrayJoinWithUseNulls(const IAST & ast, const ContextPtr & context);

/// Returns `true` if a column of `header` (the result of `query` executed in `context`) is `Nullable` while its namesake
/// in `expected_header` is not, and it is so only because of `array_join_use_nulls`: the column is not `Nullable` when
/// the query is analyzed with the setting disabled in `context` and in every `SETTINGS` clause of the query.
/// `analyze` returns the header of a query in a context; it is called only if the query has a `LEFT ARRAY JOIN`
/// with the setting enabled and the headers mismatch.
bool arrayJoinUseNullsChangedNullability(
    const ASTPtr & query,
    const ContextPtr & context,
    const Block & header,
    const Block & expected_header,
    const std::function<Block(const ASTPtr &, const ContextPtr &)> & analyze);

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
        bool query_is_table_function_argument_ = false,
        bool converts_query_result_to_columns_ = false);

    std::string getName() const override { return "View"; }
    bool isView() const override { return true; }
    bool supportsTruncate() const override { return false; }
    bool isParameterizedView() const { return is_parameterized_view; }
    /// The query is a part of the calling query (a table function such as `view`), not a stored definition.
    bool isQueryTableFunctionArgument() const { return query_is_table_function_argument; }

    /// It is passed inside the query and solved at its level.
    bool supportsSampling() const override { return true; }
    bool supportsFinal() const override { return true; }
    bool supportsSubcolumns() const override { return true; }
    /// `readImpl` forwards the requested column NAMES into the inner query, whose column types may
    /// differ from the view's declared ones, so a rewritten `arr.size0` may not resolve there.
    bool supportsOptimizationToSubcolumns() const override { return false; }
    bool supportsColumnsWithDynamicStructure() const override { return true; }
    bool supportsQuantizedCodec() const override { return true; }

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const override;

    StoragePtr getUnderlyingMergeTreeStorageForParallelReplicas(const ContextPtr & context) const;

    /// A view whose query runs with privileges other than the invoker's (`SQL SECURITY DEFINER` or `NONE`)
    /// can hide rows that the invoker must not see. Such a view is sealed: it is read through an opaque step,
    /// so no optimization of the outer query can evaluate an outer expression on the rows the view drops,
    /// or use an outer predicate to analyze the indexes of the tables behind it.
    /// A plain projection of a `MergeTree` table hides no rows unless the view's context has a row policy on it,
    /// or the invoker has a row policy on the view itself, so it stays transparent.
    /// No view is sealed when `sql_security_view_isolation` is `transparent` in the view's own context.
    bool isSealed(const StorageInMemoryMetadata & metadata, const ContextPtr & context) const;

    /// The same for a caller that has already built the context the query of the view runs with
    /// (see `StorageInMemoryMetadata::getSQLSecurityOverriddenContext`), which is not cheap to build.
    bool isSealed(const StorageInMemoryMetadata & metadata, const ContextPtr & context, const ContextPtr & view_context) const;

    /// A sealed view hides nothing from a query that runs with the identity of the view's own query (its definer,
    /// with the definer's default roles), so such a query reads it transparently.
    bool isReadByDefiner(const StorageInMemoryMetadata & metadata, const ContextPtr & context) const;

    /// `EXPLAIN` shows the plan of the query, so there a view that runs with other privileges and is transparent otherwise
    /// is sealed as well if the user may not see its plan.
    bool isSealedOnlyForExplain(const StorageInMemoryMetadata & metadata, const ContextPtr & context) const;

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
    void alter(const AlterCommands & params, ContextPtr context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;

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
    const bool query_is_table_function_argument;
    /** The columns are not the ones of the query but chosen for it, e.g. by a table created from the `view` table function,
      * and the result of the query is converted to them. So a `Nullable` column of a join is converted rather than refused.
      * The virtual columns `_table` and `_database` are then the columns of the query of these names if it has them, as for a
      * view whose columns are the ones of the query, so `read` adds them.
      */
    const bool converts_query_result_to_columns;
};

}
