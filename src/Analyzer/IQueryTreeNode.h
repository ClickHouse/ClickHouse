#pragma once

#include <memory>
#include <vector>

#include <DataTypes/DataTypePtr_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Common/Exception.h>
#include <Common/TypePromotion.h>

#include <city.h>

class SipHash;

namespace DB
{

namespace ErrorCodes
{
extern const int UNSUPPORTED_METHOD;
extern const int LOGICAL_ERROR;
}

class IDataType;

class WriteBuffer;

/// Query tree node type
enum class QueryTreeNodeType : uint8_t
{
    IDENTIFIER,
    MATCHER,
    TRANSFORMER,
    LIST,
    CONSTANT,
    FUNCTION,
    COLUMN,
    LAMBDA,
    LAMBDA_ARGS,
    SORT,
    INTERPOLATE,
    WINDOW,
    TABLE,
    TABLE_FUNCTION,
    QUERY,
    ARRAY_JOIN,
    CROSS_JOIN,
    JOIN,
    UNION,
};

/// Convert query tree node type to string
const char * toString(QueryTreeNodeType type);

/** Query tree is a semantic representation of query.
  * Query tree node represent node in query tree.
  * IQueryTreeNode is base class for all query tree nodes.
  *
  * Important property of query tree is that each query tree node can contain weak pointers to other
  * query tree nodes. Keeping weak pointer to other query tree nodes can be useful for example for column
  * to keep weak pointer to column source, column source can be table, lambda, subquery and preserving of
  * such information can significantly simplify query planning.
  *
  * Another important property of query tree it must be convertible to AST without losing information.
  */
class IQueryTreeNode;
using QueryTreeNodePtr = std::shared_ptr<IQueryTreeNode>;
using QueryTreeNodes = std::vector<QueryTreeNodePtr>;

class ITableExpressionNode;
using TableExpressionNodePtr = std::shared_ptr<ITableExpressionNode>;
using TableExpressionNodeWeakPtr = std::weak_ptr<ITableExpressionNode>;
using TableExpressionNodes = std::vector<TableExpressionNodePtr>;

struct ConvertToASTOptions
{
    /// Add _CAST if constant literal type is different from column type
    bool add_cast_for_constants = true;

    /// Render a `DateTime` constant as its raw Unix timestamp instead of local date-time text, which two
    /// instants share across a DST overlap. Valid wherever the consumer re-applies the literal's declared
    /// type; clear it for a consumer that parses the text itself, such as an external database.
    bool date_time_constants_as_numbers = true;

    bool use_source_expression_for_constants = false;

    /// Identifiers are fully qualified (`database.table.column`), otherwise names are just column names (`column`)
    bool fully_qualified_identifiers = true;

    /// Identifiers are qualified but database name is not added (`table.column`) if set to false.
    bool qualify_indentifiers_with_database = true;

    /// Set CTE name in ASTSubquery field.
    bool set_subquery_cte_name = true;
};

/** The part of a query tree node that is the same for all node types: the type, the children, the aliases and the
  * original AST. It has no virtual functions.
  */
class QueryTreeNodeBase
{
public:
    /// Get query tree node type
    [[nodiscard]] QueryTreeNodeType getNodeType() const
    {
        return node_type;
    }

    /// Get query tree node type name
    [[nodiscard]] const char * getNodeTypeName() const
    {
        return toString(node_type);
    }

    /// Returns true if node has alias, false otherwise
    [[nodiscard]] bool hasAlias() const
    {
        return !alias.empty();
    }

    /// Get node alias
    [[nodiscard]] const String & getAlias() const
    {
        return alias;
    }

    [[nodiscard]] const String & getOriginalAlias() const
    {
        return original_alias.empty() ? alias : original_alias;
    }

    /// Set node alias
    void setAlias(String alias_value)
    {
        if (original_alias.empty())
            original_alias = std::move(alias);

        alias = std::move(alias_value);
    }

    /// Remove node alias
    void removeAlias()
    {
        alias = {};
    }

    /// Returns true if the expression was parenthesized in the original query
    [[nodiscard]] bool isParenthesized() const
    {
        return parenthesized;
    }

    /// Set parenthesized flag
    void setParenthesized(bool value)
    {
        parenthesized = value;
    }

    /// Returns true if query tree node has original AST, false otherwise
    [[nodiscard]] bool hasOriginalAST() const
    {
        return original_ast != nullptr;
    }

    /// Get query tree node original AST
    [[nodiscard]] const ASTPtr & getOriginalAST() const
    {
        return original_ast;
    }

    /** Set query tree node original AST.
      * This AST will not be modified later.
      */
    void setOriginalAST(ASTPtr original_ast_value)
    {
        original_ast = std::move(original_ast_value);
    }

    /// Get query tree node children
    QueryTreeNodes & getChildren()
    {
        return children;
    }

    /// Get query tree node children
    [[nodiscard]] const QueryTreeNodes & getChildren() const
    {
        return children;
    }

protected:
    explicit QueryTreeNodeBase(QueryTreeNodeType node_type_)
        : node_type(node_type_)
    {
    }

    QueryTreeNodes children;

private:
    friend class IQueryTreeNode;

    QueryTreeNodeType node_type;
    String alias;
    /// An alias from query. Alias can be replaced by query passes,
    /// but we need to keep the original one to support additional_table_filters.
    String original_alias;
    ASTPtr original_ast;
    /// If the expression has extra parentheses around it in the original query
    bool parenthesized = false;
};

class IQueryTreeNode : public QueryTreeNodeBase, public TypePromotion<IQueryTreeNode>
{
public:
    virtual ~IQueryTreeNode();

    /** Get result type of query tree node that can be used as part of expression.
      * If node does not support this method exception is thrown.
      * TODO: Maybe this can be a part of ExpressionQueryTreeNode.
      */
    [[nodiscard]] virtual DataTypePtr getResultType() const
    {
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Method getResultType is not supported for {} query tree node", getNodeTypeName());
    }

    virtual void convertToNullable()
    {
        throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Method convertToNullable is not supported for {} query tree node", getNodeTypeName());
    }

    struct CompareOptions
    {
        bool compare_aliases = true;
        /// Do not compare the cte name or check the is_cte flag for the query node.
        /// Calculate a hash as if is_cte is false and cte_name is empty.
        bool ignore_cte = false;
    };

    /** Is tree equal to other tree with node root.
      *
      * With default compare options aliases of query tree nodes are compared during isEqual call.
      * Original ASTs of query tree nodes are not compared during isEqual call.
      */
    [[nodiscard]] bool isEqual(const IQueryTreeNode & rhs, CompareOptions compare_options = { .compare_aliases = true, .ignore_cte = false }) const;

    /** Is tree equal to other tree with node root, when both trees are parts of the same query tree.
      *
      * `isEqual` compares the column sources by content, so it does not distinguish two table expressions
      * with the same content, for example, the two sides of a join of a table with itself.
      * It is the right comparison for trees that belong to different query trees.
      *
      * `isEqualLocal` compares the column sources by identity: two columns are equal only if they refer
      * to the same table expression node. The exception is a column source that is inside of the compared trees
      * (the arguments of a lambda, or a table expression of a subquery that is used as an expression).
      * Such column sources are different nodes in the two trees, and they are equal if they are
      * at the same position of the trees. The comparison does not go from a column to its column source.
      */
    [[nodiscard]] bool isEqualLocal(const IQueryTreeNode & rhs, CompareOptions compare_options = { .compare_aliases = true, .ignore_cte = false }) const;

    using Hash = CityHash_v1_0_2::uint128;
    using HashState = SipHash;

    /** Get tree hash identifying current tree
      *
      * Alias of query tree node is part of query tree hash.
      * Original AST is not part of query tree hash.
      *
      * The result is not cached (except for a tree rooted at a `ConstantNode`): every call traverses the whole subtree, so the cost is
      * proportional to the subtree size. Nodes referenced through weak pointers are hashed too:
      * for example, hashing a `ColumnNode` also hashes its column source (a `TableNode` or
      * `QueryNode` with all its columns). Because of that, computing the hash per node — e.g.
      * looking up each projection node in a container keyed by tree hash, such as
      * `QueryTreeNodePtrWithHashSet` — can make query analysis quadratic in the number of
      * columns for queries over wide tables. When such a container is usually empty, skip
      * the lookup explicitly for the empty case (see `QueryAnalyzer::resolveExpressionNode`
      * and `PlannerActionsVisitorImpl::visitColumn`).
      */
    [[nodiscard]] Hash getTreeHash(CompareOptions compare_options = { .compare_aliases = true, .ignore_cte = false }) const;

    /** Get tree hash that is consistent with `isEqualLocal`: equal trees have equal hashes.
      *
      * The content of the column sources is not hashed, so it is cheaper than `getTreeHash`.
      * Only the alias of a column source that is outside of the tree is hashed, so the columns with the same name
      * of different table expressions of a query have different hashes.
      * The hash must be used only together with `isEqualLocal`.
      */
    [[nodiscard]] Hash getTreeHashLocal(CompareOptions compare_options = { .compare_aliases = true, .ignore_cte = false }) const;

    /// Get a deep copy of the query tree
    [[nodiscard]] QueryTreeNodePtr clone() const;

    /** Get a deep copy of the query tree.
      * If node to clone is key in replacement map, then instead of clone it
      * use value node from replacement map.
      */
    using ReplacementMap = std::unordered_map<const ITableExpressionNode *, TableExpressionNodePtr>;
    [[nodiscard]] QueryTreeNodePtr cloneAndReplace(const ReplacementMap & replacement_map) const;

    /** Get a deep copy of the query tree.
      * If node to clone is node to replace, then instead of clone it use replacement node.
      */
    [[nodiscard]] QueryTreeNodePtr cloneAndReplace(const TableExpressionNodePtr & node_to_replace, TableExpressionNodePtr replacement_node) const;

    /** Get a deep copy of the query tree, substituting nodes of any type.
      *
      * `cloneAndReplace` is restricted to table expressions because that is all its callers swap.
      * Rebinding a constant in a cached query-tree template needs the same machinery for
      * `ConstantNode`, and must go through a clone rather than mutating the stored template: a
      * replacement node built from scratch carries no alias or original AST unless the clone step
      * carries them over, and a cloned subtree's column sources must be re-pointed at the clone.
      */
    /** Path-addressed clone used to restore a cached analyzed query tree.
      *
      * Only the branches that lead to a changed node are copied; every other subtree is shared
      * with the template. A `ColumnNode` whose source table is replaced is cloned and re-pointed
      * in the same pass, so a table refresh and the constant rebinding cost one walk over the
      * recorded positions instead of a full deep clone plus a separate refresh walk.
      *
      * `path` is a child-index path from the root. A replacement with `is_source = true` does not
      * replace the node itself: the node (a `ColumnNode`) is cloned and gets `node` as its new
      * column source.
      */
    struct PathReplacement
    {
        std::vector<UInt32> path;
        QueryTreeNodePtr node;
        bool is_source = false;
    };
    static QueryTreeNodePtr cloneWithPathChanges(
        const QueryTreeNodePtr & root,
        std::vector<PathReplacement> replacements);

    /// Returns true if node has alias, false otherwise
    [[nodiscard]] bool hasAlias() const
    {
        return !alias.empty();
    }

    /// Get node alias
    [[nodiscard]] const String & getAlias() const
    {
        return alias;
    }

    [[nodiscard]] const String & getOriginalAlias() const
    {
        return original_alias.empty() ? alias : original_alias;
    }

    /// Set node alias
    void setAlias(String alias_value)
    {
        if (original_alias.empty())
            original_alias = std::move(alias);

        alias = std::move(alias_value);
    }

    /// Remove node alias
    void removeAlias()
    {
        alias = {};
    }

    /// Returns true if the expression was parenthesized in the original query
    [[nodiscard]] bool isParenthesized() const
    {
        return parenthesized;
    }

    /// Set parenthesized flag
    void setParenthesized(bool value)
    {
        parenthesized = value;
    }

    /// Returns true if query tree node has original AST, false otherwise
    [[nodiscard]] bool hasOriginalAST() const
    {
        return original_ast != nullptr;
    }

    /// Get query tree node original AST
    [[nodiscard]] const ASTPtr & getOriginalAST() const
    {
        return original_ast;
    }

    /** Set query tree node original AST.
      * This AST will not be modified later.
      */
    void setOriginalAST(ASTPtr original_ast_value)
    {
        original_ast = std::move(original_ast_value);
    }

    /** If query tree has original AST format it for error message.
      * Otherwise exception is thrown.
      */
    [[nodiscard]] String formatOriginalASTForErrorMessage() const;

    /// Convert query tree to AST
    [[nodiscard]] ASTPtr toAST(const ConvertToASTOptions & options = {}) const;

    /// Convert query tree to AST and then format it for error message.
    [[nodiscard]] String formatConvertedASTForErrorMessage() const;

    /** Format AST for error message.
      * If original AST exists use `formatOriginalASTForErrorMessage`.
      * Otherwise use `formatConvertedASTForErrorMessage`.
      */
    [[nodiscard]] String formatASTForErrorMessage() const
    {
        if (original_ast)
            return formatOriginalASTForErrorMessage();

        return formatConvertedASTForErrorMessage();
    }

    /// Dump query tree to string
    [[nodiscard]] String dumpTree() const;

    /// Dump query tree to buffer
    void dumpTree(WriteBuffer & buffer) const;

    class FormatState
    {
    public:
        size_t getNodeId(const IQueryTreeNode * node);

    private:
        std::unordered_map<const IQueryTreeNode *, size_t> node_to_id;
    };

    /** Dump query tree to buffer starting with indent.
      *
      * Node must also dump its children.
      */
    virtual void dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const = 0;

    [[nodiscard]] virtual const ITableExpressionNode * asTableExpression() const { return nullptr; }

    const ITableExpressionNode & assertTableExpression() const /// NOLINT(modernize-use-nodiscard): often called only for its side effect
    {
        const auto * ptr = asTableExpression();
        if (!ptr)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "{} is not a table expression", getNodeTypeName());

        return *ptr;
    }

protected:
    /// Construct query tree node of type `node_type` and resize children to children size
    IQueryTreeNode(QueryTreeNodeType node_type, size_t children_size);

    /** Subclass must compare its internal state with rhs node internal state and do not compare children or weak pointers to other
      * query tree nodes.
      */
    [[nodiscard]] virtual bool isEqualImpl(const IQueryTreeNode & rhs, CompareOptions compare_options) const = 0;

    /** Subclass must update tree hash with its internal state and do not update tree hash for children or weak pointers to other
      * query tree nodes.
      */
    virtual void updateTreeHashImpl(HashState & hash_state, CompareOptions compare_options) const = 0;

    /** Subclass must clone its internal state and do not clone children or weak pointers to other
      * query tree nodes.
      */
    [[nodiscard]] virtual QueryTreeNodePtr cloneImpl() const = 0;

    /// Subclass must convert its internal state and its children to AST
    [[nodiscard]] virtual ASTPtr toASTImpl(const ConvertToASTOptions & options) const = 0;

private:
    /// How the column sources are compared in `isEqual` / `isEqualLocal` and hashed in `getTreeHash` / `getTreeHashLocal`.
    enum class ColumnSourcesComparison : uint8_t
    {
        ByContent,
        ByIdentity,
    };

    [[nodiscard]] bool isEqualWithColumnSources(const IQueryTreeNode & rhs, CompareOptions compare_options, ColumnSourcesComparison column_sources_comparison) const;
    [[nodiscard]] Hash getTreeHashWithColumnSources(CompareOptions compare_options, ColumnSourcesComparison column_sources_comparison) const;

};

class ITableExpressionNode : public IQueryTreeNode
{
public:
    using IQueryTreeNode::IQueryTreeNode;

    [[nodiscard]] const ITableExpressionNode * asTableExpression() const final { return this; }
};

}
