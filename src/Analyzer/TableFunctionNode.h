#pragma once

#include <Common/SettingsChanges.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Columns/IColumn_fwd.h>
#include <Core/Names.h>

#include <Storages/IStorage_fwd.h>
#include <Storages/TableLockHolder.h>
#include <Storages/StorageSnapshot.h>

#include <Interpreters/Context_fwd.h>
#include <Parsers/StorageID.h>

#include <Parsers/IAST_fwd.h>

#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/ListNode.h>
#include <Analyzer/TableExpressionModifiers.h>

namespace DB
{

struct StorageSnapshot;
using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/** Table function node represents table function in query tree.
  * Example: SELECT a FROM table_function(arguments...).
  *
  * In query tree table function arguments are represented by ListNode.
  *
  * Table function resolution must be done during query analysis pass.
  */
class ITableFunction;
using TableFunctionPtr = std::shared_ptr<ITableFunction>;

class TableFunctionNode;
using TableFunctionNodePtr = std::shared_ptr<TableFunctionNode>;

class TableFunctionNode : public ITableExpressionNode
{
public:
    /// Construct table function node with table function name
    explicit TableFunctionNode(String table_function_name);

    /// Get table function name
    [[nodiscard]] const String & getTableFunctionName() const
    {
        return table_function_name;
    }

    /// Get arguments
    [[nodiscard]] const ListNode & getArguments() const
    {
        return children[arguments_child_index]->as<const ListNode &>();
    }

    /// Get arguments
    ListNode & getArguments()
    {
        return children[arguments_child_index]->as<ListNode &>();
    }

    /// Get arguments node
    [[nodiscard]] const QueryTreeNodePtr & getArgumentsNode() const
    {
        return children[arguments_child_index];
    }

    /// Get arguments node
    QueryTreeNodePtr & getArgumentsNode()
    {
        return children[arguments_child_index];
    }

    /// Returns true, if table function is resolved, false otherwise
    [[nodiscard]] bool isResolved() const
    {
        return storage != nullptr;
    }

    /// Get table function, returns nullptr if table function node is not resolved
    [[nodiscard]] const TableFunctionPtr & getTableFunction() const
    {
        return table_function;
    }

    /// Get storage, returns nullptr if table function node is not resolved
    [[nodiscard]] const StoragePtr & getStorage() const
    {
        return storage;
    }

    /// Get storage, throws exception if table function node is not resolved
    [[nodiscard]] const StoragePtr & getStorageOrThrow() const
    {
        if (!storage)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function node is not resolved");

        return storage;
    }

    /// True for a parameterized view call resolved into its `StorageView` (no real table function behind it)
    [[nodiscard]] bool isParameterizedView() const;

    /// Resolve table function with table function, storage and context
    void resolve(TableFunctionPtr table_function_value, StoragePtr storage_value, ContextPtr context, VectorWithMemoryTracking<size_t> unresolved_arguments_indexes_);

    /// Get storage id, throws exception if function node is not resolved
    [[nodiscard]] const StorageID & getStorageID() const;

    /// Get storage snapshot, throws exception if function node is not resolved
    [[nodiscard]] const StorageSnapshotPtr & getStorageSnapshot() const;

    /// See `ITableFunction::getParallelReplicasReadID`. Resolved once and stored, rather than asked of
    /// `table_function`, because a cloned node does not carry the `ITableFunction` object.
    [[nodiscard]] const std::optional<String> & getParallelReplicasReadID() const { return parallel_replicas_read_id; }

    [[nodiscard]] const VectorWithMemoryTracking<size_t> & getUnresolvedArgumentIndexes() const
    {
        return unresolved_arguments_indexes;
    }

    /// Return true if table function node has table expression modifiers, false otherwise
    [[nodiscard]] bool hasTableExpressionModifiers() const
    {
        return table_expression_modifiers.has_value();
    }

    /// Get table expression modifiers
    [[nodiscard]] const std::optional<TableExpressionModifiers> & getTableExpressionModifiers() const
    {
        return table_expression_modifiers;
    }

    /// Get table expression modifiers
    std::optional<TableExpressionModifiers> & getTableExpressionModifiers()
    {
        return table_expression_modifiers;
    }

    /// Get settings changes passed to table function
    [[nodiscard]] const SettingsChanges & getSettingsChanges() const
    {
        return settings_changes;
    }

    /// Set settings changes passed as last argument to table function
    void setSettingsChanges(SettingsChanges settings_changes_)
    {
        settings_changes = std::move(settings_changes_);
    }

    /// Written as compound `db.view(...)`, see `ASTFunction::isCompoundName`
    [[nodiscard]] bool isCompoundName() const { return is_compound_name; }
    void setIsCompoundName(bool value) { is_compound_name = value; }

    /** The table function is `values` that stands for a chain of `UNION` of queries with no `FROM`
      * (see `tryBuildValuesFromUnionOfConstants`): its rows are constants of the query, not data that the query reads.
      * It is planned as the chain was, as far as reading is concerned:
      * - the limits on reading (`max_rows_to_read`, `max_execution_speed` and the like) do not apply to the rows;
      * - a row is counted in the progress of reading as one row of `system.one`, which a query with no `FROM` reads;
      * - a query that reads nothing else is exempt from quotas, as a query that reads only `system.one` is.
      *
      * The call of the table function is what the node is resolved and read by, and it is not what the node is
      * in the text of a query: a call of `values` there is a table function that is read as usual. So in a query
      * the chain is written: the `UNION` whose only query reads the node is written as the queries of the chain
      * (see `tryConvertValuesToUnionOfConstants`), and the node in any other query is written as the chain
      * in a subquery (see `getUnionOfConstantsAsSubquery`). Whoever builds a query tree from that query again,
      * this server or another one, gets what the chain is for them.
      *
      * It does not take part in the comparison and in the hash of the node: the arguments tell all about its rows.
      *
      * The mark belongs to the node and to nothing that the node refers to: the storage is shared with the identical
      * calls of `values` that are written in the query (see `Context::executeTableFunction`), and they are read as before.
      */
    [[nodiscard]] bool isUnionOfConstants() const { return union_of_constants != nullptr; }

    /** The rows of the chain are read in a stream each, as its queries were (see `StorageValues::read`). It is so if any query
      * of the query tree the chain is built in, or the context the tree is built in, has a limit on sorting, on `GROUP BY` or on `DISTINCT`: such a limit
      * is checked for every stream on its own, after what the queries that read the chain do with its rows (an expression
      * can make a row larger, and `ARRAY JOIN` can make several rows of it), so with fewer streams it could be exceeded
      * where it was not before. Any query, not only those around the chain, because the chain can be read far from where
      * it is written (a common table expression is read where it is referred to). The chains in the query of a view are
      * always read so: the query of a view is built on its own when the view is read, where the queries around the one
      * that reads the view are not seen. See `QueryTreeBuilder::finishUnionsOfConstants`.
      */
    [[nodiscard]] bool isUnionOfConstantsReadRowPerStream() const { return union_of_constants_read_row_per_stream; }
    void setUnionOfConstantsReadRowPerStream() { union_of_constants_read_row_per_stream = true; }

    /// A column of the chain whose literals are the same in all the queries. The query that reads the table function
    /// selects the constant of this value and of this type instead of the column, see `tryBuildValuesFromUnionOfConstants`.
    struct UnionOfConstantsConstantColumn
    {
        size_t column_index = 0;
        /// The name of the column in the chain: the constant is selected under it.
        String name;
        /// The constant, as a column of one row: it is compared with `isSameValue`, as the constants of `UNION` are
        /// (`Field` equality does not tell `0.` from `-0.`).
        ColumnPtr column;
        String type_name;
    };

    using UnionOfConstantsConstantColumns = VectorWithMemoryTracking<UnionOfConstantsConstantColumn>;

    /// `list_of_selects` is the list of the queries of the chain as they are written: every query has a list of literals
    /// and nothing else, except for the `SETTINGS` clause of the last one. `column_names` are the names of the columns
    /// of the table function.
    void setUnionOfConstants(ASTPtr list_of_selects, VectorWithMemoryTracking<String> column_names, UnionOfConstantsConstantColumns constant_columns);

    /// A column of the queries of the chain, when they are written.
    struct UnionOfConstantsColumn
    {
        /// The column of the table function, by its index: every query has its literal.
        /// It is not looked at if `expression` is set.
        size_t column_index = 0;
        /// An expression that every query selects instead: what a constant of the single query has become
        /// if it is not the constant that was built for a column of the same literals.
        ASTPtr expression;
        /// The name of the column: its alias in the first query.
        String alias;
    };

    using UnionOfConstantsColumns = VectorWithMemoryTracking<UnionOfConstantsColumn>;

    /// The index of the column of the table function with this name, if the node stands for a chain and has such a column.
    [[nodiscard]] std::optional<size_t> tryGetUnionOfConstantsColumnIndex(std::string_view column_name) const;

    /// The index of a column of the chain whose literals are all this constant, if the node stands for a chain
    /// and has such a column. If it has several of them, their literals are the same, and it is the one
    /// with this name in the chain, or else the first of them. `column` has the constant in its first row.
    [[nodiscard]] std::optional<size_t> tryGetUnionOfConstantsColumnIndex(const IColumn & column, const DataTypePtr & type, std::string_view name) const;

    /// The literal that the first query of the chain selects for the column. The alias of it, if it has one,
    /// is the name of the column of the chain.
    [[nodiscard]] const ASTPtr & getUnionOfConstantsFirstLiteral(size_t column_index) const;

    /// The queries of the chain that select the given columns, as a list for `ASTSelectWithUnionQuery`:
    ///     SELECT 1 AS id, 'a' AS name
    ///     SELECT 2, 'b'
    ///     ...
    /// The literals are copies of the literals of the chain, and the `SETTINGS` clause of the chain is left out.
    [[nodiscard]] ASTPtr getUnionOfConstantsQueries(const UnionOfConstantsColumns & columns) const;

    /// The chain as a query of `UNION ALL` that selects the columns of the table function with these names, under these names:
    ///     SELECT 1 AS c1, 'a' AS c2 UNION ALL SELECT 2, 'b' UNION ALL ...
    [[nodiscard]] ASTPtr getUnionOfConstantsAsQuery(const Names & names) const;

    /// The chain as a subquery of `UNION ALL`, whose columns are named as the columns of the table function:
    ///     (SELECT 1 AS c1, 'a' AS c2 UNION ALL SELECT 2, 'b' UNION ALL ...)
    [[nodiscard]] ASTPtr getUnionOfConstantsAsSubquery() const;

    /// Set table expression modifiers and update the storage snapshot metadata accordingly
    void setTableExpressionModifiers(TableExpressionModifiers table_expression_modifiers_value);

    void dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const override;

protected:
    [[nodiscard]] bool isEqualImpl(const IQueryTreeNode & rhs, CompareOptions) const override;

    void updateTreeHashImpl(HashState & state, CompareOptions) const override;

    [[nodiscard]] QueryTreeNodePtr cloneImpl() const override;

    [[nodiscard]] ASTPtr toASTImpl(const ConvertToASTOptions & options) const override;

private:
    String table_function_name;
    TableFunctionPtr table_function;
    StoragePtr storage;
    StorageID storage_id;
    std::optional<String> parallel_replicas_read_id;
    StorageSnapshotPtr storage_snapshot;
    VectorWithMemoryTracking<size_t> unresolved_arguments_indexes;
    std::optional<TableExpressionModifiers> table_expression_modifiers;
    SettingsChanges settings_changes;
    bool is_compound_name = false;

    struct UnionOfConstants
    {
        ASTPtr list_of_selects;
        VectorWithMemoryTracking<String> column_names;
        UnionOfConstantsConstantColumns constant_columns;
    };

    /// It is not changed once it is set, so the clones of the node share it.
    std::shared_ptr<const UnionOfConstants> union_of_constants;
    bool union_of_constants_read_row_per_stream = false;

    static constexpr size_t arguments_child_index = 0;
    static constexpr size_t children_size = arguments_child_index + 1;
};

}

