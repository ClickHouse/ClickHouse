#pragma once

#include <memory>
#include <optional>
#include <AggregateFunctions/IAggregateFunction_fwd.h>
#include <WindowFunctions/IGeneralWindowFunction_fwd.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/ListNode.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <Core/IResolvedFunction.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/IFunction.h>
#include <Parsers/NullsAction.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int UNSUPPORTED_METHOD;
    extern const int LOGICAL_ERROR;
}

class IFunctionOverloadResolver;
using FunctionOverloadResolverPtr = std::shared_ptr<IFunctionOverloadResolver>;

/** Function node represents function in query tree.
  * Function syntax: function_name(parameter_1, ...)(argument_1, ...).
  * If function does not have parameters its syntax is function_name(argument_1, ...).
  * If function does not have arguments its syntax is function_name().
  *
  * In query tree function parameters and arguments are represented by ListNode.
  *
  * Function can be:
  * 1. Aggregate function. Example: quantile(0.5)(x), sum(x).
  * 2. Non aggregate function. Example: plus(x, x).
  * 3. Window function. Example: sum(x) OVER (PARTITION BY expr ORDER BY expr).
  *
  * Initially function node is initialized with function name.
  * For window function client must initialize function window node.
  *
  * During query analysis pass function must be resolved using `resolveAsFunction`, `resolveAsAggregateFunction`, `resolveAsWindowFunction` methods.
  * Resolved function is function that has result type and is initialized with concrete aggregate or non aggregate function.
  */
class FunctionNode;
using FunctionNodePtr = std::shared_ptr<FunctionNode>;

enum class FunctionKind : UInt8
{
    UNKNOWN,
    ORDINARY,
    AGGREGATE,
    WINDOW,
};

class FunctionNode final : public IQueryTreeNode
{
public:
    /** Initialize function node with function name.
      * Later during query analysis pass function must be resolved.
      */
    explicit FunctionNode(String function_name_);

    /// Get function name
    [[nodiscard]] const String & getFunctionName() const { return function_name; }

    /// Get NullAction modifier
    [[nodiscard]] NullsAction getNullsAction() const { return nulls_action; }
    void setNullsAction(NullsAction action) { nulls_action = action; }

    void markAsOperator(bool val = true) { this->is_operator = val; }

    /// Whether the parser saw operator syntax for this call, e.g. `a + b` rather than `plus(a, b)`.
    /// It normally affects only formatting, but it also tells an operator apart from an ordinary
    /// call to a function of the same name, which matters for an operator whose internal name is
    /// a legal identifier a user can define a function with.
    [[nodiscard]] bool isOperator() const { return is_operator; }

    /// Get parameters
    [[nodiscard]] const ListNode & getParameters() const { return children[parameters_child_index]->as<const ListNode &>(); }

    /// Get parameters
    ListNode & getParameters() { return children[parameters_child_index]->as<ListNode &>(); }

    /// Get parameters node
    [[nodiscard]] const QueryTreeNodePtr & getParametersNode() const { return children[parameters_child_index]; }

    /// Get parameters node
    QueryTreeNodePtr & getParametersNode() { return children[parameters_child_index]; }

    /// Get arguments
    [[nodiscard]] const ListNode & getArguments() const { return children[arguments_child_index]->as<const ListNode &>(); }

    /// Get arguments
    ListNode & getArguments() { return children[arguments_child_index]->as<ListNode &>(); }

    /// Get arguments node
    [[nodiscard]] const QueryTreeNodePtr & getArgumentsNode() const { return children[arguments_child_index]; }

    /// Get arguments node
    QueryTreeNodePtr & getArgumentsNode() { return children[arguments_child_index]; }

    /// Get argument types
    [[nodiscard]] const DataTypes & getArgumentTypes() const;

    /// Get argument columns
    [[nodiscard]] ColumnsWithTypeAndName getArgumentColumns() const;

    /// Returns true if function node has window, false otherwise
    [[nodiscard]] bool hasWindow() const { return children[window_child_index] != nullptr; }

    /// Get function kind: which function object the node holds
    [[nodiscard]] FunctionKind getFunctionKind() const { return kind; }

    /** Get window node.
      * Valid only for window function node.
      * Result window node can be identifier node or window node.
      * 1. It can be identifier node if window function is defined as expr OVER window_name.
      * 2. It can be window node if window function is defined as expr OVER (window_name ...).
      */
    [[nodiscard]] const QueryTreeNodePtr & getWindowNode() const { return children[window_child_index]; }

    /** Get window node.
      * Valid only for window function node.
      */
    QueryTreeNodePtr & getWindowNode() { return children[window_child_index]; }

    /** Check whether the function has an ORDER BY combinator clause.
      * Example: groupArray(x ORDER BY y LIMIT 10) — the ORDER BY clause is stored as a sort list child.
      */
    [[nodiscard]] bool hasOrderByCombinator() const { return children.size() > order_by_columns_child_index; }

    /** Get the ORDER BY combinator sort list (a ListNode of SortNode children).
      * Valid only when hasOrderByCombinator() is true.
      */
    [[nodiscard]] const QueryTreeNodePtr & getOrderByColumnsNode() const { return children.at(order_by_columns_child_index); }

    /** Set the ORDER BY combinator sort list.
      * The child is appended only when the clause is present, so that the tree hash of
      * ordinary functions does not depend on the existence of this feature.
      */
    void setOrderByColumnsNode(QueryTreeNodePtr order_by_columns_node)
    {
        chassert(order_by_columns_node);
        children.resize(order_by_columns_child_index + 1);
        children[order_by_columns_child_index] = std::move(order_by_columns_node);
    }

    /// Remove the ORDER BY combinator sort list and the LIMIT value.
    void clearOrderByCombinator()
    {
        children.resize(children_size);
        order_by_limit.reset();
    }

    /** Get the LIMIT N value of the ORDER BY combinator, if specified.
      * Example: groupArray(x ORDER BY y LIMIT 10) returns 10.
      */
    [[nodiscard]] std::optional<UInt64> getOrderByLimit() const { return order_by_limit; }

    /** Set the LIMIT N value of the ORDER BY combinator.
      */
    void setOrderByLimit(std::optional<UInt64> limit) { order_by_limit = limit; }

    /** Get ordinary function.
      * If function is not resolved or is resolved as non ordinary function nullptr is returned.
      */
    [[nodiscard]] FunctionBasePtr getFunction() const
    {
        if (kind != FunctionKind::ORDINARY)
            return {};
        return std::static_pointer_cast<const IFunctionBase>(function);
    }

    /** Get ordinary function.
      * If function is not resolved or is resolved as non ordinary function exception is thrown.
      */
    [[nodiscard]] FunctionBasePtr getFunctionOrThrow() const
    {
        if (kind != FunctionKind::ORDINARY)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
              "Function node with name '{}' is not resolved as ordinary function",
              function_name);

        return std::static_pointer_cast<const IFunctionBase>(function);
    }

    /** Get aggregate function.
      * If function is not resolved nullptr returned.
      * If function is resolved as non aggregate function nullptr returned.
      */
    [[nodiscard]] AggregateFunctionPtr getAggregateFunction() const;

    /** Get window function.
      * If function is not resolved nullptr returned.
      * If function is resolved as non window function nullptr returned.
      */
    [[nodiscard]] GeneralWindowFunctionPtr getWindowFunction() const;

    /** A resolved node represents window, an aggregation or an ordinary calls.
      */
    [[nodiscard]] bool isResolved() const { return function != nullptr; }
    [[nodiscard]] bool isWindowCall() const { return hasWindow(); }
    [[nodiscard]] bool isAggregationCall() const { return kind == FunctionKind::AGGREGATE && !hasWindow(); }
    [[nodiscard]] bool isOrdinaryCall() const { return kind == FunctionKind::ORDINARY; }

    /** Resolve function node as non aggregate function.
      * It is important that function name is updated with resolved function name.
      * Main motivation for this is query tree optimizations.
      * Assume we have `multiIf` function with single condition, it can be converted to `if` function.
      * Function name must be updated accordingly.
      */
    void resolveAsFunction(FunctionBasePtr function_value);

    void resolveAsFunction(const FunctionOverloadResolverPtr & resolver)
    {
        resolveAsFunction(resolver->build(getArgumentColumns()));
    }

    /** Resolve function node as aggregate function.
      * It is important that function name is updated with resolved function name.
      * Main motivation for this is query tree optimizations.
      */
    void resolveAsAggregateFunction(AggregateFunctionPtr aggregate_function_value);

    /** Resolve function node as window function.
      * It is important that function name is updated with resolved function name.
      * Main motivation for this is query tree optimizations.
      */
    void resolveAsWindowFunction(GeneralWindowFunctionPtr window_function_value);

    [[nodiscard]] QueryTreeNodeType getNodeType() const override { return QueryTreeNodeType::FUNCTION; }

    [[nodiscard]] DataTypePtr getResultType() const override
    {
        if (!function)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
                "Function node with name '{}' is not resolved",
                function_name);
        auto type = function->getResultType();
        if (wrap_with_nullable)
          return makeNullableOrLowCardinalityNullableSafe(type);
        return type;
    }

    void convertToNullable() override
    {
        /// Ignore other function kinds.
        /// We might try to convert aggregate/window function for invalid query
        /// before the validation happened.
        if (kind == FunctionKind::ORDINARY)
            wrap_with_nullable = true;
    }

    /// Whether `convertToNullable` was called, also when the result type cannot be `Nullable` and did not change.
    [[nodiscard]] bool isConvertedToNullable() const { return wrap_with_nullable; }

    void dumpTreeImpl(WriteBuffer & buffer, FormatState & format_state, size_t indent) const override;

protected:
    [[nodiscard]] bool isEqualImpl(const IQueryTreeNode & rhs, CompareOptions compare_options) const override;

    void updateTreeHashImpl(HashState & hash_state, CompareOptions compare_options) const override;

    [[nodiscard]] QueryTreeNodePtr cloneImpl() const override;

    [[nodiscard]] ASTPtr toASTImpl(const ConvertToASTOptions & options) const override;

private:
    String function_name;
    FunctionKind kind = FunctionKind::UNKNOWN;
    NullsAction nulls_action = NullsAction::EMPTY;
    IResolvedFunctionPtr function;
    bool wrap_with_nullable = false;
    /// Function was parsed as operator. This option is only needed to make AST formatting more consistent.
    bool is_operator = false;
    /// LIMIT N for ORDER BY combinator: groupArray(x ORDER BY y LIMIT 10).
    std::optional<UInt64> order_by_limit;

    static constexpr size_t parameters_child_index = 0;
    static constexpr size_t arguments_child_index = 1;
    static constexpr size_t window_child_index = 2;
    static constexpr size_t children_size = window_child_index + 1;
    /// Optional child, present only when the function has the ORDER BY combinator clause.
    static constexpr size_t order_by_columns_child_index = children_size;
};

}
