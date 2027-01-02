#pragma once

#include <ranges>
#include <unordered_set>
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
        bool is_aggregate_or_grouping_function = function && isAggregateOrGroupingFunction(*function);
        if (is_aggregate_or_grouping_function)
            ++aggregate_or_grouping_functions_counter;

        expressions.emplace_back(node);
        expression_is_aggregate_or_grouping_function.push_back(is_aggregate_or_grouping_function);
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

        if (expression_is_aggregate_or_grouping_function.back())
            --aggregate_or_grouping_functions_counter;

        expressions.pop_back();
        expression_is_aggregate_or_grouping_function.pop_back();
    }

    /** `push` decides by the name as written. `resolveFunction` corrects it when it finds the function ignoring case,
      * and when the name of an aggregate function is the name of a lambda, as in
      *
      * WITH (x -> x + 1) AS sum SELECT sum(number) FROM numbers(3) GROUP BY number WITH ROLLUP SETTINGS group_by_use_nulls = 1;
      *
      * because the arguments of the lambda are not the arguments of an aggregate function.
      */
    void setTopIsAggregateOrGroupingFunction(bool value)
    {
        if (value == expression_is_aggregate_or_grouping_function.back())
            return;

        expression_is_aggregate_or_grouping_function.back() = value;
        if (value)
            ++aggregate_or_grouping_functions_counter;
        else
            --aggregate_or_grouping_functions_counter;
    }

    [[nodiscard]] [[maybe_unused]] const QueryTreeNodePtr & getRoot() const
    {
        return expressions.front();
    }

    [[nodiscard]] const QueryTreeNodePtr & getTop() const
    {
        return expressions.back();
    }

    [[maybe_unused]] const QueryTreeNodePtr & operator[](int32_t n) const
    {
        if (n < 0)
            n = static_cast<int32_t>(expressions.size()) + n - 1;
        return expressions[n];
    }

    [[nodiscard]] [[maybe_unused]] bool hasExpressionWithAlias(const std::string & alias) const
    {
        return alias_name_to_expressions.contains(alias);
    }

    /** Returns true if the stack contains an aggregate or `grouping` function.
      *
      * It is used to decide whether an expression equal to a GROUP BY key must be converted
      * to Nullable when `group_by_use_nulls` is enabled. Arguments of aggregate functions are
      * computed before the nullability is applied to the keys, and arguments of the `grouping`
      * function only identify GROUP BY keys and are compared with them in their original form
      * by `GroupingFunctionsResolvePass`.
      */
    [[nodiscard]] bool hasAggregateOrGroupingFunction() const
    {
        return aggregate_or_grouping_functions_counter > 0;
    }

    [[nodiscard]] QueryTreeNodePtr getExpressionWithAlias(const std::string & alias) const
    {
        auto expression_it = alias_name_to_expressions.find(alias);
        if (expression_it == alias_name_to_expressions.end())
            return {};

        return expression_it->second.front();
    }

    /// Remember that `node` is the expression of an alias which was reached through an identifier, and not a subexpression
    /// written in place. It distinguishes `SELECT x + 1 AS y, y + 1 AS x` from `SELECT ((x + 1) AS y) + 1 AS x`.
    void registerAliasLookup(const QueryTreeNodePtr & node)
    {
        alias_lookup_expressions.insert(node);
    }

    /** Returns the aliases on the way from the outermost expression with `alias` to the top of the stack.
      * The result starts with `alias`, and the rest are the aliases which were reached through an identifier.
      */
    Strings getAliasLookupPath(const std::string & alias) const
    {
        Strings result;

        for (const auto & expression : expressions)
        {
            if (result.empty())
            {
                if (expression->getAlias() == alias)
                    result.push_back(alias);
            }
            else if (expression->hasAlias() && alias_lookup_expressions.contains(expression))
            {
                result.push_back(expression->getAlias());
            }
        }

        return result;
    }

    /// Returns the aliases of all expressions on the stack which were reached through an identifier.
    Strings getAliasLookups() const
    {
        Strings result;

        for (const auto & expression : expressions)
        {
            if (expression->hasAlias() && alias_lookup_expressions.contains(expression))
                result.push_back(expression->getAlias());
        }

        return result;
    }

    bool has(const IQueryTreeNode * node) const
    {
        return std::ranges::any_of(expressions, [node](const auto & expression) { return expression.get() == node; });
    }

    [[nodiscard]] [[maybe_unused]] size_t size() const
    {
        return expressions.size();
    }

    [[nodiscard]] bool empty() const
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

    [[nodiscard]] [[maybe_unused]] String dump() const
    {
        WriteBufferFromOwnString buffer;
        dump(buffer);

        return buffer.str();
    }

    /// Whether the function has the name of an aggregate function or of the `grouping` function, see above.
    static bool isAggregateOrGroupingFunction(const FunctionNode & function)
    {
        /// A window function is evaluated after aggregation: its arguments and window specification see GROUP BY keys
        /// already converted to Nullable. `isWindowCall` tests only the window child, so it holds before resolution.
        /// The parser always lowercases the `grouping` function name (see `getFunctionLayer`
        /// in `ExpressionListParsers.cpp`), so the exact comparison is enough.
        return (AggregateFunctionFactory::instance().isAggregateFunctionName(function.getFunctionName())
                && !function.isWindowCall())
            || function.getFunctionName() == "grouping";
    }

private:
    QueryTreeNodes expressions;
    /// For every expression in the stack, whether it is counted in `aggregate_or_grouping_functions_counter`.
    VectorWithMemoryTracking<bool> expression_is_aggregate_or_grouping_function;
    size_t aggregate_or_grouping_functions_counter = 0;
    std::unordered_map<std::string, QueryTreeNodes> alias_name_to_expressions;
    std::unordered_set<QueryTreeNodePtr> alias_lookup_expressions;
};

}
