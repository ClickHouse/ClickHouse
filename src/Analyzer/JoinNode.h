#pragma once

#include <Core/Joins.h>

#include <Storages/IStorage_fwd.h>
#include <Storages/TableLockHolder.h>
#include <Storages/StorageSnapshot.h>

#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>

#include <Analyzer/IQueryTreeNode.h>
#include <Common/assert_cast.h>

namespace DB
{

/** Join node represents join in query tree.
  *
  * For JOIN without join expression, JOIN expression is null.
  * Example: SELECT id FROM test_table_1 AS t1, test_table_2 AS t2;
  *
  * For JOIN with USING, JOIN expression contains list of identifier nodes. These nodes must be resolved
  * during query analysis pass.
  * Example: SELECT id FROM test_table_1 AS t1 INNER JOIN test_table_2 AS t2 USING (id);
  *
  * For JOIN with ON, JOIN expression contains single expression.
  * Example: SELECT id FROM test_table_1 AS t1 INNER JOIN test_table_2 AS t2 ON t1.id = t2.id;
  */
class JoinNode;
using JoinNodePtr = std::shared_ptr<JoinNode>;

class JoinNode final : public ITableExpressionNode
{
public:
    /** Construct join node with left table expression, right table expression and join expression.
      * Example: SELECT id FROM test_table_1 INNER JOIN test_table_2 ON expression.
      *
      * test_table_1 - left table expression.
      * test_table_2 - right table expression.
      * expression - join expression.
      */
    JoinNode(QueryTreeNodePtr left_table_expression_,
        QueryTreeNodePtr right_table_expression_,
        QueryTreeNodePtr join_expression_,
        JoinLocality locality_,
        JoinStrictness strictness_,
        JoinKind kind_,
        bool is_using_join_expression_);

    /// Get left table expression
    [[nodiscard]] const ITableExpressionNode & getLeftTableExpression() const
    {
        return children[left_table_expression_child_index]->assertTableExpression();
    }

    /// Get left table expression
    QueryTreeNodePtr & getLeftTableExpressionNode()
    {
        return children[left_table_expression_child_index];
    }

    [[nodiscard]] const QueryTreeNodePtr & getLeftTableExpressionNode() const
    {
        return children[left_table_expression_child_index];
    }

    /// Get left table expression
    [[nodiscard]] TableExpressionNodePtr getLeftTableExpressionNodeTyped() const
    {
        children[left_table_expression_child_index]->assertTableExpression();
        return static_pointer_cast<ITableExpressionNode>(children[left_table_expression_child_index]);
    }

    /// Get right table expression
    [[nodiscard]] const ITableExpressionNode & getRightTableExpression() const
    {
        return children[right_table_expression_child_index]->assertTableExpression();
    }

    /// Get right table expression
    QueryTreeNodePtr & getRightTableExpressionNode()
    {
        return children[right_table_expression_child_index];
    }

    /// Get right table expression
    [[nodiscard]] const QueryTreeNodePtr & getRightTableExpressionNode() const
    {
        return children[right_table_expression_child_index];
    }

    /// Get right table expression
    [[nodiscard]] TableExpressionNodePtr getRightTableExpressionNodeTyped() const
    {
        children[right_table_expression_child_index]->assertTableExpression();
        return static_pointer_cast<ITableExpressionNode>(children[right_table_expression_child_index]);
    }

    /// Returns true if join has join expression, false otherwise
    [[nodiscard]] bool hasJoinExpression() const
    {
        return children[join_expression_child_index] != nullptr;
    }

    /// Get join expression
    [[nodiscard]] const QueryTreeNodePtr & getJoinExpression() const
    {
        return children[join_expression_child_index];
    }

    /// Get join expression
    QueryTreeNodePtr & getJoinExpression()
    {
        return children[join_expression_child_index];
    }

    /// Returns true if join has USING join expression, false otherwise
    [[nodiscard]] bool isUsingJoinExpression() const
    {
        return hasJoinExpression() && is_using_join_expression;
    }

    /// Returns true if join has ON join expression, false otherwise
    [[nodiscard]] bool isOnJoinExpression() const
    {
        return hasJoinExpression() && !is_using_join_expression;
    }

    /// Returns true if this is a NATURAL JOIN (USING columns are derived from common column names)
    [[nodiscard]] bool isNaturalJoin() const
    {
        return is_natural;
    }

    /// Set the natural join flag (used during analysis to inject a synthesized USING expression)
    void setNatural(bool value)
    {
        is_natural = value;
    }

    [[nodiscard]] bool hasTolerance() const
    {
        return children[tolerance_child_index] != nullptr;
    }

    [[nodiscard]] const QueryTreeNodePtr & getTolerance() const
    {
        return children[tolerance_child_index];
    }

    [[nodiscard]] QueryTreeNodePtr & getTolerance()
    {
        return children[tolerance_child_index];
    }

    /// Mark this join as a USING-style join (used when synthesizing USING from NATURAL JOIN)
    void setUsingJoinExpression()
    {
        is_using_join_expression = true;
    }

    /// Get join locality
    [[nodiscard]] JoinLocality getLocality() const
    {
        return locality;
    }

    /// Set join locality
    void setLocality(JoinLocality locality_value)
    {
        locality = locality_value;
    }

    /// Get join strictness
    [[nodiscard]] JoinStrictness getStrictness() const
    {
        return strictness;
    }

    /// Get join kind
    [[nodiscard]] JoinKind getKind() const
    {
        return kind;
    }

    /// Set join kind
    void setKind(JoinKind kind_value)
    {
        kind = kind_value;
    }

    /// Returns true if join is LATERAL, false otherwise
    [[nodiscard]] bool isLateral() const
    {
        return lateral;
    }

    /// Set join lateral flag
    void setLateral(bool lateral_value)
    {
        lateral = lateral_value;
    }

    /// Convert join node to ASTTableJoin
    [[nodiscard]] ASTPtr toASTTableJoin() const;

    [[nodiscard]] QueryTreeNodeType getNodeType() const override
    {
        return QueryTreeNodeType::JOIN;
    }

    /*
     * Convert CROSS to INNER JOIN - changes JOIN kind and sets a new join expression
     * (that was moved from WHERE clause).
     * Expects the current kind to be CROSS (and join expression to be null because of that).
     */
    void crossToInner(const QueryTreeNodePtr & join_expression_);

    void dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const override;

protected:
    [[nodiscard]] bool isEqualImpl(const IQueryTreeNode & rhs, CompareOptions) const override;

    void updateTreeHashImpl(HashState & state, CompareOptions) const override;

    [[nodiscard]] QueryTreeNodePtr cloneImpl() const override;

    [[nodiscard]] ASTPtr toASTImpl(const ConvertToASTOptions & options) const override;

private:
    JoinLocality locality = JoinLocality::Unspecified;
    JoinStrictness strictness = JoinStrictness::Unspecified;
    JoinKind kind = JoinKind::Inner;
    bool is_using_join_expression;
    bool is_natural = false;
    bool lateral = false;

    static constexpr size_t left_table_expression_child_index = 0;
    static constexpr size_t right_table_expression_child_index = 1;
    static constexpr size_t join_expression_child_index = 2;
    static constexpr size_t tolerance_child_index = 3;
    static constexpr size_t children_size = tolerance_child_index + 1;
};

class CrossJoinNode;
using CrossJoinNodePtr = std::shared_ptr<CrossJoinNode>;

/** CrossJoin node represents cross/comma join in query tree.
  * Example: SELECT * FROM t1, t2, t3
  */
class CrossJoinNode final : public ITableExpressionNode
{
public:
    struct JoinType
    {
        /// Only Comma or Cross Join allowed.
        /// This is only needed to support cross_to_inner_join_rewrite.
        bool is_comma = false;
        JoinLocality locality = JoinLocality::Unspecified;
    };

    using JoinTypes = std::vector<JoinType>;

    /// Construct a cross join node starting from the first table.
    /// Other tables are added with appendTable method.
    explicit CrossJoinNode(QueryTreeNodePtr table_expression);

    /// Construct a cross join with a list of table expressions,
    /// together with join types.
    /// It's expected that join_types.size() + 1 == table_expressions.size()
    CrossJoinNode(QueryTreeNodes table_expressions, JoinTypes join_types_);

    void appendTable(QueryTreeNodePtr table_expression, JoinType join_type);

    QueryTreeNodes & getTableExpressions()
    {
        return children;
    }

    [[nodiscard]] const QueryTreeNodes & getTableExpressions() const
    {
        return children;
    }

    const ITableExpressionNode & getTableExpressionAt(size_t pos)
    {
        auto & child = children.at(pos);
        return child->assertTableExpression();
    }

    [[nodiscard]] TableExpressionNodePtr getTableExpressionTypedAt(size_t pos) const
    {
        const auto & child = children.at(pos);
        child->assertTableExpression();
        return static_pointer_cast<ITableExpressionNode>(child);
    }

    /// The size is getTableExpressions.size() - 1
    const JoinTypes & getJoinTypes() { return join_types; }

    [[nodiscard]] QueryTreeNodeType getNodeType() const override
    {
        return QueryTreeNodeType::CROSS_JOIN;
    }

    void dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const override;

protected:
    [[nodiscard]] bool isEqualImpl(const IQueryTreeNode & rhs, CompareOptions) const override;

    void updateTreeHashImpl(HashState & state, CompareOptions) const override;

    [[nodiscard]] QueryTreeNodePtr cloneImpl() const override;

    [[nodiscard]] ASTPtr toASTImpl(const ConvertToASTOptions & options) const override;

    JoinTypes join_types;
};

}

