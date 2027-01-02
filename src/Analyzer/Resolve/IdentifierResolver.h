#pragma once

#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/Resolve/IdentifierLookup.h>

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Joins.h>

#include <Interpreters/Context_fwd.h>

#include <Storages/IStorage_fwd.h>

namespace DB
{

struct GetColumnsOptions;
struct IdentifierResolveScope;
struct AnalysisTableExpressionData;
struct StorageID;
struct StorageSnapshot;
using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

class QueryNode;
class JoinNode;
class ColumnNode;
class TableNode;

using ProjectionName = String;
using ProjectionNames = std::vector<ProjectionName>;

struct Settings;

/// Checks whether access to a specific side of a SEMI/ANTI JOIN is allowed.
/// Used both during identifier resolution and qualified matcher resolution.
struct SemiAntiJoinSideChecker
{
    bool is_semi = false;
    bool is_anti = false;
    bool skip_left = false;
    bool skip_right = false;

    SemiAntiJoinSideChecker() = default;

    SemiAntiJoinSideChecker(
        const JoinNode & join_node,
        JoinStrictness strictness,
        JoinKind kind,
        const ContextPtr & context,
        const IQueryTreeNode * resolving_join_on_expression);

    [[nodiscard]] bool shouldSkipSide(JoinTableSide side) const;

    /// The side that stays visible when the compatibility settings hide the other one.
    /// Returns nullopt when both sides remain visible.
    [[nodiscard]] std::optional<JoinTableSide> preservedSideOrNone() const;

    /// Throw if access to the given side of a SEMI/ANTI JOIN is denied.
    /// The caller is responsible for determining the correct side (e.g. via isFromJoinTree).
    void throwIfTableAccessDenied(
        JoinTableSide side,
        const IQueryTreeNode & node_for_error_message,
        const IQueryTreeNode & scope_node) const;
};

class IdentifierResolver
{
public:

    explicit IdentifierResolver(std::unordered_map<QueryTreeNodePtr, ProjectionName> & node_to_projection_name_)
        : node_to_projection_name(node_to_projection_name_)
    {}

    /// Utility functions

    static QueryTreeNodePtr convertJoinedColumnTypeToNullIfNeeded(
        const QueryTreeNodePtr & resolved_identifier,
        DataTypePtr result_type,
        const JoinKind & join_kind,
        std::optional<JoinTableSide> resolved_side,
        IdentifierResolveScope & scope);

    /// Resolve identifier functions

    static bool tryBindIdentifierToAliases(
        const IdentifierLookup & identifier_lookup,
        const IdentifierResolveScope & scope);

    static bool tryBindIdentifierToJoinUsingColumn(
        const IdentifierLookup & identifier_lookup,
        const IdentifierResolveScope & scope);

    static bool tryBindIdentifierToTableExpression(
        const IdentifierLookup & identifier_lookup,
        const TableExpressionNodePtr & table_expression_node,
        const IdentifierResolveScope & scope);

    /// Check whether the identifier binds to any table expression of the scope other than `table_expression_node`.
    /// A table expression which a SEMI/ANTI JOIN hides from the current context (see `isTableExpressionHiddenBySemiAntiJoin`)
    /// is not a competing binder: its columns are not visible, so they cannot make another name ambiguous.
    static bool tryBindIdentifierToTableExpressions(
        const IdentifierLookup & identifier_lookup,
        const TableExpressionNodePtr & table_expression_node,
        const IdentifierResolveScope & scope);

    /// Returns true if `table_expression_node` is on the non-preserved side of a SEMI/ANTI JOIN of the nearest
    /// query scope's join tree and a disabled `semi_join_include_columns_from_both_sides` / `anti_join_include_columns_from_both_sides` hides that side from
    /// everything outside that join's own ON expression (see `SemiAntiJoinSideChecker`).
    static bool isTableExpressionHiddenBySemiAntiJoin(
        const IQueryTreeNode * table_expression_node,
        const IdentifierResolveScope & scope);

    static bool tryBindIdentifierToArrayJoinExpressions(
        const IdentifierLookup & identifier_lookup,
        const IdentifierResolveScope & scope);

    /** If the resolved expression is a column (possibly wrapped into a subcolumn or `Nested` accessor function) of a subquery,
      * union or table function that has neither an alias nor a name of its own (a CTE name, the name of a parameterized
      * view or of an inlined view), return that table expression.
      * Columns of such a table expression cannot be qualified with a name. Otherwise return nullptr.
      * A key of a `JOIN ... USING` is owned by the join result and stays unqualifiable with any alias, so nullptr is
      * returned for it too.
      */
    static QueryTreeNodePtr getUnaliasedSubqueryOrTableFunctionSource(const QueryTreeNodePtr & resolved_expression, const IdentifierResolveScope & scope);

    /** For two equally named columns of different table expressions combined by a join, return the unaliased subquery, union
      * or table function (see getUnaliasedSubqueryOrTableFunctionSource) that makes them unqualifiable, or nullptr.
      *
      * `PASTE JOIN` concatenates the operands positionally and allows equally named columns: the duplicate column names of
      * its unaliased subqueries are validated separately (see QueryAnalyzer::checkDuplicateTableNamesOrAliasForPasteJoin),
      * so when `combining_join_node` is a `PASTE JOIN`, an unaliased subquery that is its operand (directly or through nested
      * `PASTE JOIN`s) does not require an alias. That validation does not cover unions, table functions and subqueries
      * behind `ARRAY JOIN`, so they still require it.
      */
    static QueryTreeNodePtr getUnaliasedTableExpressionRequiringAlias(
        const QueryTreeNodePtr & first_resolved_expression,
        const QueryTreeNodePtr & second_resolved_expression,
        const JoinNode * combining_join_node,
        const IdentifierResolveScope & scope);

    /// `replaced_storage` is the view source that the caller swaps into the query tree after the analysis.
    /// Checks access to the table metadata.
    /// `allow_compound_table_identifier_qualification` is the scope's value; the context can forbid it as well.
    /// `allow_case_insensitive_fallback`: a table not found as written is looked up ignoring case (`enable_case_insensitive_syntax`).
    static std::shared_ptr<TableNode> tryResolveTableIdentifier(
        const Identifier & table_identifier,
        const ContextPtr & context,
        bool allow_compound_table_identifier_qualification,
        bool allow_case_insensitive_fallback = false,
        const StoragePtr & replaced_storage = nullptr);

    /// Build a `nested(...)` FunctionNode for the given identifier prefix by combining
    /// per-field Array columns of the table expression (e.g. `loc.x`, `loc.y`).
    /// Returns nullptr if the identifier does not match any nested prefix in the table.
    static QueryTreeNodePtr tryResolveIdentifierAsNestedPrefix(
        const Identifier & identifier,
        const AnalysisTableExpressionData & table_expression_data,
        const ContextPtr & context);

    static IdentifierResolveResult tryResolveTableIdentifierFromDatabaseCatalog(
        const Identifier & table_identifier,
        const ContextPtr & context,
        bool allow_compound_table_identifier_qualification,
        bool allow_case_insensitive_fallback = false,
        const StoragePtr & replaced_storage = nullptr);

    /// True if the user may see at least one column of the table.
    static bool hasAccessToTableMetadata(
        const StoragePtr & storage,
        const StorageID & storage_id,
        const StorageSnapshotPtr & storage_snapshot,
        const ContextPtr & context);

    /// Throw `ACCESS_DENIED` unless the user may see at least one column of the table.
    static void checkAccessToTableMetadata(
        const StoragePtr & storage,
        const StorageID & storage_id,
        const StorageSnapshotPtr & storage_snapshot,
        const ContextPtr & context);

    /// Suggest a same/similar-named table when a table identifier cannot be resolved,
    /// possibly in another database (e.g. `system.functions` for a bare `functions`).
    /// Returns a (database, table) pair, or an empty pair when there is no good hint.
    static std::pair<String, String> tryGetTableNameHint(
        const Identifier & table_identifier,
        const ContextPtr & context);

    /// Called for a table identifier that could not be resolved. If its database can tell why the table
    /// is missing (see `IDatabase::throwIfCanExplainMissingTable`), the exception of the database reaches
    /// the user. For example, in clickhouse-local `SELECT * FROM 'data.json'` reports that the file
    /// does not exist, with its resolved path.
    static void throwIfDatabaseCanExplainMissingTable(
        const Identifier & table_identifier,
        const ContextPtr & context);

    /// E.g. "table with name item (an alias of store_sales)".
    static String describeTableExpressionForErrorMessage(
        const TableExpressionNodePtr & table_expression_node,
        const AnalysisTableExpressionData & table_expression_data);

    struct QualifyingTableExpression
    {
        TableExpressionNodePtr node;
        const AnalysisTableExpressionData * data = nullptr;
    };

    /// The table expression of `scope` or its parent scopes whose alias, table path, materialized CTE name,
    /// or database and table path is a proper prefix of `identifier`.
    /// A database and table match is preferred over an alias, table path or materialized CTE name match.
    /// Returns an empty `node` when there is none.
    static QualifyingTableExpression tryFindTableExpressionByQualifier(
        const Identifier & identifier,
        const IdentifierResolveScope & scope);

    QueryTreeNodePtr tryResolveIdentifierFromCompoundExpression(
        const IdentifierLookup & identifier_lookup,
        size_t identifier_bind_size,
        const QueryTreeNodePtr & compound_expression,
        const String & compound_expression_source,
        IdentifierResolveScope & scope,
        bool can_be_not_found = false);

    IdentifierResolveResult tryResolveIdentifierFromExpressionArguments(
        const IdentifierLookup & identifier_lookup,
        IdentifierResolveScope & scope);

    QueryTreeNodePtr tryResolveExpressionFromArrayJoinExpressions(
        const QueryTreeNodePtr & resolved_expression,
        const QueryTreeNodePtr & table_expression_node,
        IdentifierResolveScope & scope);

    IdentifierResolveResult tryResolveIdentifierFromJoinTreeNode(
        const IdentifierLookup & identifier_lookup,
        const TableExpressionNodePtr & join_tree_node,
        IdentifierResolveScope & scope);

    IdentifierResolveResult tryResolveIdentifierFromJoinTree(
        const IdentifierLookup & identifier_lookup,
        IdentifierResolveScope & scope);

private:
    QueryTreeNodePtr tryResolveIdentifierFromTableColumns(const IdentifierLookup & identifier_lookup, IdentifierResolveScope & scope);

    static std::shared_ptr<TableNode> tryResolveTableIdentifier(
        const std::string & database_name,
        const std::string & table_name,
        const ContextPtr & context,
        const StoragePtr & replaced_storage);

    /// The only visible table whose name is equal ignoring case; `database_names`, if not empty, are the real names of its database.
    static std::shared_ptr<TableNode> tryResolveTableIdentifierCaseInsensitive(
        const Identifier & table_identifier,
        VectorWithMemoryTracking<String> database_names,
        const ContextPtr & context,
        const StoragePtr & replaced_storage);

    /// Returns an empty result when the table expression has no such column, subcolumn or Nested prefix.
    IdentifierResolveResult tryResolveIdentifierFromStorage(
        const IdentifierLookup & identifier_lookup,
        const TableExpressionNodePtr & table_expression_node,
        const AnalysisTableExpressionData & table_expression_data,
        IdentifierResolveScope & scope,
        size_t identifier_column_qualifier_parts);

    IdentifierResolveResult tryResolveIdentifierFromTableExpression(
        const IdentifierLookup & identifier_lookup,
        const TableExpressionNodePtr & table_expression_node,
        IdentifierResolveScope & scope);

    IdentifierResolveResult tryResolveIdentifierFromCrossJoin(
        const IdentifierLookup & identifier_lookup,
        const TableExpressionNodePtr & table_expression_node,
        IdentifierResolveScope & scope);

    IdentifierResolveResult tryResolveIdentifierFromJoin(
        const IdentifierLookup & identifier_lookup,
        const TableExpressionNodePtr & table_expression_node,
        IdentifierResolveScope & scope);

    QueryTreeNodePtr matchArrayJoinSubcolumns(
        const QueryTreeNodePtr & array_join_column_inner_expression,
        const ColumnNode & array_join_column_expression_typed,
        const QueryTreeNodePtr & resolved_expression,
        IdentifierResolveScope & scope);

    IdentifierResolveResult tryResolveIdentifierFromArrayJoin(
        const IdentifierLookup & identifier_lookup,
        const TableExpressionNodePtr & table_expression_node,
        IdentifierResolveScope & scope);

    QueryTreeNodePtr tryResolveExpressionFromArrayJoinNestedExpression(
        const QueryTreeNodePtr & resolved_expression,
        IdentifierResolveScope & scope,
        ColumnNode & array_join_column_expression_typed,
        QueryTreeNodePtr & array_join_column_inner_expression);

    /// Global expression node to projection name map
    std::unordered_map<QueryTreeNodePtr, ProjectionName> & node_to_projection_name;
};

}
