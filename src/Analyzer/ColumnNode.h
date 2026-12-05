#pragma once

#include <Core/NamesAndTypes.h>

#include <Analyzer/IQueryTreeNode.h>
#include <DataTypes/DataTypeNullable.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/** Column node represents column in query tree.
  * Column node can have weak pointer to its column source.
  * Column source can be table expression, lambda, subquery.
  *
  * For table ALIAS columns. Column node must contain expression.
  * For ARRAY JOIN join expression column. Column node must contain expression.
  *
  * During query analysis pass identifier node is resolved into column. See IdentifierNode.h.
  *
  * Examples:
  * SELECT id FROM test_table. id is identifier that must be resolved to column node during query analysis pass.
  * SELECT lambda(x -> x + 1, [1,2,3]). x is identifier inside lambda that must be resolved to column node during query analysis pass.
  *
  * Column node is initialized with column name, type and column source weak pointer.
  * In case of ALIAS column node is initialized with column name, type, alias expression and column source weak pointer.
  */
class ColumnNode;
using ColumnNodePtr = std::shared_ptr<ColumnNode>;

class ColumnNode final : public IQueryTreeNode
{
public:
    /// Construct column node with column name, type, column expression and column source weak pointer
    ColumnNode(NameAndTypePair column_, QueryTreeNodePtr expression_node_, TableExpressionNodeWeakPtr column_source_);

    /// Construct column node with column name, type and column source weak pointer
    ColumnNode(NameAndTypePair column_, TableExpressionNodeWeakPtr column_source_);

    /// Get column
    [[nodiscard]] const NameAndTypePair & getColumn() const
    {
        return column;
    }

    /// Get column name
    [[nodiscard]] const String & getColumnName() const
    {
        return column.name;
    }

    /// Get column type
    [[nodiscard]] const DataTypePtr & getColumnType() const
    {
        return column.type;
    }

    /// Set column type
    void setColumnType(DataTypePtr column_type)
    {
        column.type = std::move(column_type);
    }

    /// Returns true if column node has expression, false otherwise
    [[nodiscard]] bool hasExpression() const
    {
        return children[expression_child_index] != nullptr;
    }

    /// Get column node expression node
    [[nodiscard]] const QueryTreeNodePtr & getExpression() const
    {
        return children[expression_child_index];
    }

    /// Get column node expression node
    QueryTreeNodePtr & getExpression()
    {
        return children[expression_child_index];
    }

    /// Get column node expression node, if there are no expression node exception is thrown
    QueryTreeNodePtr & getExpressionOrThrow()
    {
        if (!children[expression_child_index])
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Column expression is not initialized");

        return children[expression_child_index];
    }

    /// Set column node expression node
    void setExpression(QueryTreeNodePtr expression_value)
    {
        children[expression_child_index] = std::move(expression_value);
    }

    /** Get column source.
      * If column source is not valid logical exception is thrown.
      */
    [[nodiscard]] TableExpressionNodePtr getColumnSource() const;

    /** Get column source.
      * If column source is not valid null is returned.
      * Only columns for which `mayHaveNoSource` holds are allowed to return null here,
      * every other null source means a broken query tree.
      */
    [[nodiscard]] TableExpressionNodePtr getColumnSourceOrNull() const;

    /** Get the weak pointer to the column source.
      * It identifies the column source also after the column source is destroyed.
      */
    [[nodiscard]] const TableExpressionNodeWeakPtr & getColumnSourceWeak() const { return source; }

    /** Name of the virtual column that `GroupingFunctionsResolvePass` prepends to the arguments of the
      * specialized `GROUPING` functions (`groupingForRollup`, `groupingForCube`, `groupingForGroupingSets`).
      * It does not come from any table expression, it is materialized by the aggregation step itself.
      */
    static constexpr std::string_view GROUPING_SET_COLUMN_NAME = "__grouping_set";

    /** The query tree invariant is that every column node has a source, with exactly one exception:
      * the virtual `__grouping_set` column is deliberately constructed with an empty source
      * (see `GroupingFunctionsResolvePass`), because it has no originating table expression.
      *
      * So a null source is legal if and only if this predicate holds; the invariant is checked after
      * every pass by `ValidationChecker` in `QueryTreePassManager`, and asserted by the code that
      * tolerates a null source.
      */
    [[nodiscard]] bool mayHaveNoSource() const
    {
        return column.name == GROUPING_SET_COLUMN_NAME;
    }

    void setColumnSource(const TableExpressionNodePtr & source_)
    {
        source = source_;
    }

    struct PushdownMetadata
    {
        String access_check_column_name;
        QueryTreeNodePtr original_node;
    };

    /// Optional table column name whose SELECT privilege authorizes this synthetic ALIAS node
    /// and the original expression node to use when formatting ASTs.
    [[nodiscard]] const String * getAccessCheckColumnName() const
    {
        return pushdown_metadata ? &pushdown_metadata->access_check_column_name : nullptr;
    }

    [[nodiscard]] const String & getEffectiveAccessCheckColumnName() const
    {
        return pushdown_metadata ? pushdown_metadata->access_check_column_name : column.name;
    }

    void setPushdownMetadata(String access_check_column_name_, QueryTreeNodePtr original_node_)
    {
        pushdown_metadata = std::make_unique<PushdownMetadata>(PushdownMetadata{
            std::move(access_check_column_name_), std::move(original_node_)});
    }

    [[nodiscard]] QueryTreeNodeType getNodeType() const override
    {
        return QueryTreeNodeType::COLUMN;
    }

    [[nodiscard]] DataTypePtr getResultType() const override
    {
        return column.type;
    }

    void convertToNullable() override
    {
        column.type = makeNullableOrLowCardinalityNullableSafe(column.type);
    }

    void dumpTreeImpl(WriteBuffer & buffer, FormatState & state, size_t indent) const override;

protected:
    [[nodiscard]] bool isEqualImpl(const IQueryTreeNode & rhs, CompareOptions) const override;

    void updateTreeHashImpl(HashState & hash_state, CompareOptions) const override;

    [[nodiscard]] QueryTreeNodePtr cloneImpl() const override;

    [[nodiscard]] ASTPtr toASTImpl(const ConvertToASTOptions & options) const override;

private:

    NameAndTypePair column;
    TableExpressionNodeWeakPtr source;
    std::unique_ptr<PushdownMetadata> pushdown_metadata;

    static constexpr size_t expression_child_index = 0;
    static constexpr size_t children_size = expression_child_index + 1;
};

}
