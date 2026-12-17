#pragma once

#include <ranges>
#include <IO/Operators.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Analyzer/FunctionNode.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

class ExpressionsStack
{
public:
    void push(const QueryTreeNodePtr & node)
    {
        if (node->hasAlias())
        {
            const auto & node_alias = node->getAlias();
            alias_name_to_expressions[node_alias].push_back(node);
        }

        const auto * function = node->as<FunctionNode>();
        bool is_aggregate_function = function && isAggregateFunction(*function);
        if (is_aggregate_function)
            ++aggregate_functions_counter;

        expressions.emplace_back(node);
        expression_is_aggregate_function.push_back(is_aggregate_function);
    }

    void pop()
    {
        const auto & top_expression = expressions.back();
        const auto & top_expression_alias = top_expression->getAlias();

        if (!top_expression_alias.empty())
        {
            auto it = alias_name_to_expressions.find(top_expression_alias);
            auto & alias_expressions = it->second;
            alias_expressions.pop_back();

            if (alias_expressions.empty())
                alias_name_to_expressions.erase(it);
        }

        if (expression_is_aggregate_function.back())
            --aggregate_functions_counter;

        expressions.pop_back();
        expression_is_aggregate_function.pop_back();
    }

    /** The function on the top of the stack has the name of an aggregate function, but it is a lambda with this name:
      *
      * WITH (x -> x + 1) AS sum SELECT sum(number) FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
      *
      * Its arguments are not the arguments of an aggregate function.
      */
    void setTopIsNotAggregateFunction()
    {
        if (expression_is_aggregate_function.back())
        {
            expression_is_aggregate_function.back() = false;
            --aggregate_functions_counter;
        }
    }

    /// Whether the function has the name of an aggregate function, see above.
    static bool isAggregateFunction(const FunctionNode & function)
    {
        return AggregateFunctionFactory::instance().isAggregateFunctionName(function.getFunctionName());
    }

    [[maybe_unused]] const QueryTreeNodePtr & getRoot() const
    {
        return expressions.front();
    }

    const QueryTreeNodePtr & getTop() const
    {
        return expressions.back();
    }

    [[maybe_unused]] const QueryTreeNodePtr & operator[](int32_t n) const
    {
        if (n < 0)
            n = static_cast<int32_t>(expressions.size()) + n - 1;
        return expressions[n];
    }

    [[maybe_unused]] bool hasExpressionWithAlias(const std::string & alias) const
    {
        return alias_name_to_expressions.contains(alias);
    }

    bool hasAggregateFunction() const
    {
        return aggregate_functions_counter > 0;
    }

    QueryTreeNodePtr getExpressionWithAlias(const std::string & alias) const
    {
        auto expression_it = alias_name_to_expressions.find(alias);
        if (expression_it == alias_name_to_expressions.end())
            return {};

        return expression_it->second.front();
    }

    bool has(const IQueryTreeNode * node) const
    {
        return std::ranges::any_of(expressions, [node](const auto & expression) { return expression.get() == node; });
    }

    [[maybe_unused]] size_t size() const
    {
        return expressions.size();
    }

    bool empty() const
    {
        return expressions.empty();
    }

    void dump(WriteBuffer & buffer) const
    {
        buffer << "Expression resolve process stack size: " << expressions.size() << '\n';

        for (const auto & expression : expressions)
        {
            buffer << " Expression ";
            buffer << expression->formatASTForErrorMessage();

            const auto & alias = expression->getAlias();
            if (!alias.empty())
                buffer << " alias " << alias;

            buffer << '\n';
        }
    }

    [[maybe_unused]] String dump() const
    {
        WriteBufferFromOwnString buffer;
        dump(buffer);

        return buffer.str();
    }

private:
    QueryTreeNodes expressions;
    /// For every expression in the stack, whether it is counted in `aggregate_functions_counter`.
    VectorWithMemoryTracking<bool> expression_is_aggregate_function;
    size_t aggregate_functions_counter = 0;
    std::unordered_map<std::string, QueryTreeNodes> alias_name_to_expressions;
};

}
