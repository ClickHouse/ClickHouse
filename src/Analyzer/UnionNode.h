#pragma once

#include <Common/SettingsChanges.h>

#include <Core/NamesAndTypes.h>

#include <Parsers/SelectUnionMode.h>

#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/RecursiveCTE.h>

#include <Interpreters/Context_fwd.h>

#include <vector>

namespace DB
{

/** Union node represents union of queries in query tree.
  * Union node must be initialized with normalized union mode.
  *
  * Example: (SELECT id FROM test_table) UNION ALL (SELECT id FROM test_table_2);
  * Example: (SELECT id FROM test_table) UNION DISTINCT (SELECT id FROM test_table_2);
  * Example: (SELECT id FROM test_table) EXCEPT ALL (SELECT id FROM test_table_2);
  * Example: (SELECT id FROM test_table) EXCEPT DISTINCT (SELECT id FROM test_table_2);
  * Example: (SELECT id FROM test_table) INTERSECT ALL (SELECT id FROM test_table_2);
  * Example: (SELECT id FROM test_table) INTERSECT DISTINCT (SELECT id FROM test_table_2);
  *
  * Union node can be used as CTE.
  * Example: WITH cte_subquery AS ((SELECT id FROM test_table) UNION ALL (SELECT id FROM test_table_2)) SELECT * FROM cte_subquery;
  *
  * Union node can be used as scalar subquery.
  * Example: SELECT (SELECT 1 UNION DISTINCT SELECT 1);
  *
  * During query analysis pass union node queries must be resolved.
  */
class UnionNode;
using UnionNodePtr = std::shared_ptr<UnionNode>;

class ColumnNode;
using ColumnNodePtr = std::shared_ptr<ColumnNode>;

class QueryNode;
using QueryNodePtr = std::shared_ptr<QueryNode>;

class UnionNode final : public ITableExpressionNode
{
public:
    /// Construct union node with context and normalized union mode, and with the query-level
    /// `SETTINGS` clause of the union (changed settings, settings reset to their default value and
    /// query parameters), see `getSettingsChanges`.
    explicit UnionNode(
        ContextMutablePtr context_,
        SelectUnionMode union_mode_,
        SettingsChanges settings_changes_ = {},
        std::vector<String> default_settings_ = {},
        NameToNameVector query_parameters_ = {});

    /// Get context
    [[nodiscard]] ContextPtr getContext() const
    {
        return context;
    }

    /// Get mutable context
    [[nodiscard]] const ContextMutablePtr & getMutableContext() const
    {
        return context;
    }

    /// Get mutable context
    ContextMutablePtr & getMutableContext()
    {
        return context;
    }

    /// Returns true if the union has a query-level `SETTINGS` clause of its own, false otherwise.
    [[nodiscard]] bool hasSettingsChanges() const
    {
        return !settings_changes.empty() || !default_settings.empty() || !query_parameters.empty();
    }

    /// Get the settings changed by the union's own query-level `SETTINGS` clause
    [[nodiscard]] const SettingsChanges & getSettingsChanges() const
    {
        return settings_changes;
    }

    /// Get the settings reset to their default value by the union's own query-level `SETTINGS` clause
    [[nodiscard]] const std::vector<String> & getDefaultSettings() const
    {
        return default_settings;
    }

    /// Get the query parameters set in the union's own query-level `SETTINGS` clause
    [[nodiscard]] const NameToNameVector & getQueryParameters() const
    {
        return query_parameters;
    }

    void clearSettingsChanges()
    {
        settings_changes.clear();
        default_settings.clear();
        query_parameters.clear();
    }

    /// Returns true if union node is subquery, false otherwise
    [[nodiscard]] bool isSubquery() const
    {
        return is_subquery;
    }

    /// Set union node is subquery value
    void setIsSubquery(bool is_subquery_value)
    {
        is_subquery = is_subquery_value;
    }

    /// Returns true if union node is CTE, false otherwise
    [[nodiscard]] bool isCTE() const
    {
        return is_cte;
    }

    /// Set union node is CTE
    void setIsCTE(bool is_cte_value)
    {
        is_cte = is_cte_value;
    }

    /// Returns true if union node is a MATERIALIZED CTE, false otherwise
    [[nodiscard]] bool isMaterialized() const noexcept
    {
        return is_materialized;
    }

    /// Set union node is MATERIALIZED CTE value
    void setIsMaterialized(bool is_materialized_value) noexcept
    {
        is_materialized = is_materialized_value;
    }

    /// Returns true if union node CTE is specified in WITH RECURSIVE, false otherwise
    [[nodiscard]] bool isRecursiveCTE() const
    {
        return is_recursive_cte;
    }

    /// Set union node is recursive CTE value
    void setIsRecursiveCTE(bool is_recursive_cte_value)
    {
        is_recursive_cte = is_recursive_cte_value;
    }

    /// The same as `QueryNode::isRemovalOfUnusedColumnsDeferred`.
    [[nodiscard]] bool isRemovalOfUnusedColumnsDeferred() const
    {
        return is_removal_of_unused_columns_deferred;
    }

    void setIsRemovalOfUnusedColumnsDeferred(bool value)
    {
        is_removal_of_unused_columns_deferred = value;
    }

    /// Returns true if union node has recursive CTE table, false otherwise
    [[nodiscard]] bool hasRecursiveCTETable() const
    {
        return recursive_cte_table.has_value();
    }

    /// Returns optional recursive CTE table
    [[nodiscard]] const std::optional<RecursiveCTETable> & getRecursiveCTETable() const
    {
        return recursive_cte_table;
    }

    /// Returns optional recursive CTE table
    std::optional<RecursiveCTETable> & getRecursiveCTETable()
    {
        return recursive_cte_table;
    }

    /// Set union node recursive CTE table value
    void setRecursiveCTETable(RecursiveCTETable recursive_cte_table_value)
    {
        recursive_cte_table.emplace(std::move(recursive_cte_table_value));
    }

    /// Returns true if union node is a keyed recursive CTE (WITH RECURSIVE name USING KEY (...) AS), false otherwise
    [[nodiscard]] bool hasRecursiveCTEKeyColumns() const
    {
        return !recursive_cte_key_columns.empty();
    }

    /// Get keyed recursive CTE key column names
    [[nodiscard]] const Names & getRecursiveCTEKeyColumns() const
    {
        return recursive_cte_key_columns;
    }

    /// Set keyed recursive CTE key column names
    void setRecursiveCTEKeyColumns(Names recursive_cte_key_columns_value)
    {
        recursive_cte_key_columns = std::move(recursive_cte_key_columns_value);
    }

    /// Get union node CTE name
    [[nodiscard]] const std::string & getCTEName() const
    {
        return cte_name;
    }

    /// Get quoting of the CTE name as written in the query
    [[nodiscard]] IdentifierPartQuote getCTENameQuote() const
    {
        return cte_name_quote;
    }

    /// Set union node CTE name. The quote flag is always updated together with the name.
    void setCTEName(std::string cte_name_value, IdentifierPartQuote cte_name_quote_value = IdentifierPartQuote::Unquoted)
    {
        cte_name = std::move(cte_name_value);
        cte_name_quote = cte_name_quote_value;
    }

    /// Get union mode
    [[nodiscard]] SelectUnionMode getUnionMode() const
    {
        return union_mode;
    }

    /// Get union node queries
    [[nodiscard]] const ListNode & getQueries() const
    {
        return children[queries_child_index]->as<const ListNode &>();
    }

    /// Get union node queries
    ListNode & getQueries()
    {
        return children[queries_child_index]->as<ListNode &>();
    }

    /// Get union node queries node
    [[nodiscard]] const QueryTreeNodePtr & getQueriesNode() const
    {
        return children[queries_child_index];
    }

    /// Get union node queries node
    QueryTreeNodePtr & getQueriesNode()
    {
        return children[queries_child_index];
    }

    /// Returns true if union node is resolved, false otherwise
    [[nodiscard]] bool isResolved() const;

    /// Compute union node projection columns
    [[nodiscard]] NamesAndTypes computeProjectionColumns() const;

    /// Display names parallel to `computeProjectionColumns()` when the first branch's duplicate names were
    /// made internally unique. Empty otherwise.
    [[nodiscard]] const Names & getProjectionColumnDisplayNames() const
    {
        return projection_column_display_names;
    }

    void setProjectionColumnDisplayNames(Names display_names)
    {
        projection_column_display_names = std::move(display_names);
    }

    /// Remove unused projection columns
    void removeUnusedProjectionColumns(const std::unordered_set<size_t> & used_projection_columns_indexes);

    [[nodiscard]] bool isCorrelated() const
    {
        return !children[correlated_columns_list_index]->as<ListNode>()->getNodes().empty();
    }

    QueryTreeNodePtr & getCorrelatedColumnsNode()
    {
        return children[correlated_columns_list_index];
    }

    ListNode & getCorrelatedColumns()
    {
        return children[correlated_columns_list_index]->as<ListNode &>();
    }

    [[nodiscard]] const ListNode & getCorrelatedColumns() const
    {
        return children[correlated_columns_list_index]->as<ListNode &>();
    }

    void addCorrelatedColumn(const QueryTreeNodePtr & correlated_column);

    void dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const override;

protected:
    [[nodiscard]] bool isEqualImpl(const IQueryTreeNode & rhs, CompareOptions) const override;

    void updateTreeHashImpl(HashState &, CompareOptions) const override;

    [[nodiscard]] QueryTreeNodePtr cloneImpl() const override;

    [[nodiscard]] ASTPtr toASTImpl(const ConvertToASTOptions & options) const override;

private:
    bool is_subquery = false;
    bool is_cte = false;
    bool is_materialized = false;
    bool is_recursive_cte = false;
    bool is_removal_of_unused_columns_deferred = false;
    std::optional<RecursiveCTETable> recursive_cte_table;
    Names recursive_cte_key_columns;
    std::string cte_name;
    /// Double quotes pin the CTE name to exact-case matching under `standard` name matching.
    IdentifierPartQuote cte_name_quote = IdentifierPartQuote::Unquoted;
    Names projection_column_display_names;
    ContextMutablePtr context;
    SelectUnionMode union_mode;
    SettingsChanges settings_changes;
    std::vector<String> default_settings;
    NameToNameVector query_parameters;

    static constexpr size_t queries_child_index = 0;
    static constexpr size_t correlated_columns_list_index = 1;
    static constexpr size_t children_size = correlated_columns_list_index + 1;
};

}
