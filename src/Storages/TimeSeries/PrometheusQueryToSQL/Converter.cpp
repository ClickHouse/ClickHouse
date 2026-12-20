#include <Storages/TimeSeries/PrometheusQueryToSQL/Converter.h>

#include <Common/checkStackSize.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Parsers/ASTIdentifier.h>

#include <fmt/format.h>

#include <optional>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLQueryPiece.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLSubquery.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyAggregationOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyBinaryOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyBinaryOperatorOr.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyFusedAggregationBinaryOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyLabelManipulationFunction.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyOffset.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applySubquery.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyUnaryOperator.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/finalizeSQL.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fromLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/fromSelector.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getResultColumns.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getResultType.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/repeatExpressionResult.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/pushDownLabelMatchers.h>


namespace DB::PrometheusQueryToSQL
{

/// Lets the converter convert a subtree occurring more than once in the query only once (common subexpression elimination).
///
/// The conversion of a subtree depends only on the subtree, its evaluation range (the windows the range getter derives from
/// the parents are a part of the range) and the repeat range of a step-invariant subtree (see NodeEvaluationRangeGetter).
/// So two occurrences of the same subtree with the same ranges, e.g. `x` in `max by (pod) (label_replace(x, ...)) or
/// label_join(x, ...)`, give the same rows, and converting each of them would read the TimeSeries table again, and plan the
/// query of the selector and build its set of identifiers again.
///
/// The first occurrence adds its SELECT query as a named subquery and reads it by name; the next ones read the same subquery,
/// which is then marked as materialized (see SQLSubqueryType::MATERIALIZED_TABLE) to be evaluated once. Only the results with
/// one row per series (vector grids) are shared this way: the raw samples read by a range selector could be too big to keep,
/// and nothing inside a scalar expression is shared (see collect()).
class SubtreeReuse
{
public:
    SubtreeReuse(const Node * root, const ConverterContext & context)
    {
        assignIds(root, *context.promql_tree);

        VectorWithMemoryTracking<Visit> visits;
        UnorderedMapWithMemoryTracking<String, size_t> counts;
        collect(root, context, visits, counts);

        /// Only the largest repeated subtrees are shared: a subtree of a shared subtree is converted only once anyway,
        /// unless it also occurs somewhere else.
        for (auto & visit : visits)
        {
            size_t count = counts.at(visit.key);
            if (count >= 2 && (!visit.parent_key || count > counts.at(*visit.parent_key)))
                keys.emplace(visit.node, std::move(visit.key));
        }
    }

    bool isShared(const Node * node) const { return !keys.empty() && keys.contains(node); }

    /// Returns the result of the first conversion of the same subtree if `node` repeats one.
    std::optional<SQLQueryPiece> tryReuse(const Node * node, ConverterContext & context) const
    {
        auto key_it = keys.find(node);
        if (key_it == keys.end())
            return {};

        auto it = converted.find(key_it->second);
        if (it == converted.end())
            return {};

        const auto & entry = it->second;
        SQLQueryPiece res = entry.piece;
        res.node = node;
        if (entry.subquery_index)
        {
            /// The subquery is read more than once now.
            context.subqueries.at(*entry.subquery_index).subquery_type = SQLSubqueryType::MATERIALIZED_TABLE;
            res.select_query = res.select_query->clone();
        }
        return res;
    }

    /// Called with the result of the first conversion of a subtree. Returns the result to use.
    SQLQueryPiece remember(SQLQueryPiece piece, ConverterContext & context)
    {
        auto key_it = keys.find(piece.node);
        if (key_it == keys.end())
            return piece;

        std::optional<size_t> subquery_index;
        switch (piece.store_method)
        {
            case StoreMethod::EMPTY:
            case StoreMethod::CONST_SCALAR:
            case StoreMethod::CONST_STRING:
                /// No SQL to evaluate, the piece is reused as it is.
                break;

            case StoreMethod::VECTOR_GRID:
            {
                /// SELECT group, values FROM <subquery>
                subquery_index = context.subqueries.size();
                context.subqueries.emplace_back(SQLSubquery{*subquery_index, std::move(piece.select_query), SQLSubqueryType::TABLE});
                SelectQueryBuilder builder;
                builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
                builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));
                builder.from_table = context.subqueries.back().name;
                piece.select_query = builder.getSelectQuery();
                break;
            }

            case StoreMethod::SINGLE_SCALAR:
            case StoreMethod::SCALAR_GRID:
                /// Not shared: a scalar is read through a scalar subquery (see collect()).
            case StoreMethod::SAMPLES:
            case StoreMethod::TIMESTAMP_AND_VALUE:
                return piece;
        }

        Entry entry{piece, subquery_index};
        if (subquery_index)
            entry.piece.select_query = piece.select_query->clone();
        converted.emplace(key_it->second, std::move(entry));
        return piece;
    }

private:
    struct Visit
    {
        const Node * node;
        String key;
        std::optional<String> parent_key;
    };

    struct Entry
    {
        SQLQueryPiece piece;
        std::optional<size_t> subquery_index;
    };

    /// Identifies each subtree by its own text with its children printed as their identifiers, so equal subtrees get equal
    /// identifiers without printing them whole. Iterative, so a deep tree takes no stack here.
    void assignIds(const Node * root, const PrometheusQueryTree & tree)
    {
        UnorderedMapWithMemoryTracking<String, size_t> id_by_text;
        VectorWithMemoryTracking<std::pair<const Node *, size_t>> stack; /// A node and how many of its children are visited.
        stack.emplace_back(root, 0);
        while (!stack.empty())
        {
            auto [node, num_visited] = stack.back();
            if (num_visited < node->children.size())
            {
                ++stack.back().second;
                const Node * child = node->children[num_visited];
                if (!ids.contains(child))
                    stack.emplace_back(child, 0);
                continue;
            }
            stack.pop_back();
            if (ids.contains(node))
                continue;
            String text = fmt::format("{} {}", static_cast<int>(node->node_type),
                                      node->toString(tree, [&](const Node * child) { return fmt::format("#{}", ids.at(child)); }));
            ids[node] = id_by_text.try_emplace(std::move(text), id_by_text.size()).first->second;
        }
    }

    String makeKey(const Node * node, const ConverterContext & context) const
    {
        const auto & range = context.node_range_getter.getEvaluationRange(node);
        String key = fmt::format("{} {} {} {}", range.start_time.value, range.end_time.value, range.step.value, range.window.value);
        if (const auto * repeat_range = context.node_range_getter.tryGetRepeatRange(node))
            key += fmt::format(" {} {} {} {}", repeat_range->start_time.value, repeat_range->end_time.value, repeat_range->step.value,
                               repeat_range->window.value);
        key += '|';
        key += fmt::format("#{}", ids.at(node));
        return key;
    }

    void collect(const Node * root, const ConverterContext & context, VectorWithMemoryTracking<Visit> & visits,
                 UnorderedMapWithMemoryTracking<String, size_t> & counts) const
    {
        VectorWithMemoryTracking<std::pair<const Node *, std::optional<String>>> stack; /// A node and its parent's key.
        stack.emplace_back(root, std::nullopt);
        while (!stack.empty())
        {
            auto [node, parent_key] = std::move(stack.back());
            stack.pop_back();

            /// Nothing inside a scalar expression is shared. A scalar is read through a scalar subquery, which the analyzer evaluates
            /// on its own while it analyzes the rest of the query, and a materialized subquery read both inside and outside scalar
            /// subqueries is not handled correctly (https://github.com/ClickHouse/ClickHouse/issues/129161).
            if (node->result_type == ResultType::SCALAR)
                continue;

            String key = makeKey(node, context);
            ++counts[key];
            visits.push_back(Visit{node, key, std::move(parent_key)});
            forEachVisitedChild(node, context, [&](const Node * child) { stack.emplace_back(child, key); });
        }
    }

    /// Visits the nodes in the same way as visitNodeImpl() does, so a change of the traversal there must be repeated here.
    /// A difference can only make a repeated subtree miss sharing or get a named subquery it doesn't need, because only
    /// occurrences of the same subtree (see assignIds()) with the same ranges are shared.
    template <typename F>
    static void forEachVisitedChild(const Node * node, const ConverterContext & context, F && f)
    {
        switch (node->node_type)
        {
            case NodeType::Scalar:
            case NodeType::StringLiteral:
            case NodeType::InstantSelector:
            case NodeType::RangeSelector:
                return;

            case NodeType::Subquery:
                f(static_cast<const PrometheusQueryTree::Subquery *>(node)->getExpression());
                return;

            case NodeType::Offset:
                f(static_cast<const PrometheusQueryTree::Offset *>(node)->getExpression());
                return;

            case NodeType::Function:
            {
                const auto * function = static_cast<const PrometheusQueryTree::Function *>(node);
                if (isLabelManipulationFunction(function->function_name))
                {
                    for (const auto * argument_node : getLabelManipulationFunctionChain(function).argument_nodes)
                        f(argument_node);
                    return;
                }
                for (const auto * arg_node : function->getArguments())
                    f(arg_node);
                return;
            }

            case NodeType::UnaryOperator:
                f(static_cast<const PrometheusQueryTree::UnaryOperator *>(node)->getArgument());
                return;

            case NodeType::BinaryOperator:
            {
                const auto * binary_operator = static_cast<const PrometheusQueryTree::BinaryOperator *>(node);
                if (canFuseAggregationBinaryOperator(binary_operator, context))
                {
                    const auto * aggregation
                        = static_cast<const PrometheusQueryTree::AggregationOperator *>(binary_operator->getLeftArgument());
                    f(aggregation->getArguments().at(0));
                    return;
                }
                if (isBinaryOperatorOr(binary_operator->operator_name))
                {
                    for (const auto * argument_node : getBinaryOperatorOrChain(binary_operator, context).argument_nodes)
                        f(argument_node);
                    return;
                }
                f(binary_operator->getLeftArgument());
                f(binary_operator->getRightArgument());
                return;
            }

            case NodeType::AggregationOperator:
                for (const auto * arg_node : static_cast<const PrometheusQueryTree::AggregationOperator *>(node)->getArguments())
                    f(arg_node);
                return;
        }
    }

    UnorderedMapWithMemoryTracking<const Node *, size_t> ids;
    UnorderedMapWithMemoryTracking<const Node *, String> keys;
    UnorderedMapWithMemoryTracking<String, Entry> converted;
};

namespace
{
    SQLQueryPiece visitNode(const Node * node, ConverterContext & context, bool share = true);

    SQLQueryPiece visitNodeImpl(const Node * node, ConverterContext & context)
    {
        /// The checks in the parser don't make a tree safe to convert:
        /// a chain of unary operators takes more stack per operator here than in the parser.
        checkStackSize();

        switch (node->node_type)
        {
            case NodeType::Scalar:
            {
                const auto * scalar_node = static_cast<const PrometheusQueryTree::Scalar *>(node);
                return fromLiteral(scalar_node, context);
            }

            case NodeType::StringLiteral:
            {
                const auto * string_node = static_cast<const PrometheusQueryTree::StringLiteral *>(node);
                return fromLiteral(string_node, context);
            }

            case NodeType::InstantSelector:
            {
                const auto * instant_selector = static_cast<const PrometheusQueryTree::InstantSelector *>(node);
                return fromSelector(instant_selector, context);
            }

            case NodeType::RangeSelector:
            {
                const auto * range_selector = static_cast<const PrometheusQueryTree::RangeSelector *>(node);
                return fromSelector(range_selector, context);
            }

            case NodeType::Subquery:
            {
                const auto * subquery_node = static_cast<const PrometheusQueryTree::Subquery *>(node);
                SQLQueryPiece expression = visitNode(subquery_node->getExpression(), context);
                return applySubquery(subquery_node, std::move(expression), context);
            }

            case NodeType::Offset:
            {
                const auto * offset_node = static_cast<const PrometheusQueryTree::Offset *>(node);
                SQLQueryPiece expression = visitNode(offset_node->getExpression(), context);
                return applyOffset(offset_node, std::move(expression), context);
            }

            case NodeType::Function:
            {
                const auto * function = static_cast<const PrometheusQueryTree::Function *>(node);

                if (isLabelManipulationFunction(function->function_name))
                {
                    /// Nested label manipulation functions are applied together.
                    auto chain = getLabelManipulationFunctionChain(function);
                    std::vector<SQLQueryPiece> arguments;
                    for (const auto * argument_node : chain.argument_nodes)
                        arguments.push_back(visitNode(argument_node, context));
                    return applyLabelManipulationFunction(chain.function_nodes, std::move(arguments), context);
                }

                std::vector<SQLQueryPiece> arguments;
                for (const auto * arg_node : function->getArguments())
                {
                    arguments.push_back(visitNode(arg_node, context));
                }
                return applyFunction(function, std::move(arguments), context);
            }

            case NodeType::UnaryOperator:
            {
                const auto * unary_operator = static_cast<const PrometheusQueryTree::UnaryOperator *>(node);
                SQLQueryPiece argument = visitNode(unary_operator->getArgument(), context);
                return applyUnaryOperator(unary_operator, std::move(argument), context);
            }

            case NodeType::BinaryOperator:
            {
                const auto * binary_operator = static_cast<const PrometheusQueryTree::BinaryOperator *>(node);

                if (canFuseAggregationBinaryOperator(binary_operator, context))
                {
                    const auto * aggregation
                        = static_cast<const PrometheusQueryTree::AggregationOperator *>(binary_operator->getLeftArgument());
                    SQLQueryPiece argument = visitNode(aggregation->getArguments().at(0), context);
                    return applyFusedAggregationBinaryOperator(binary_operator, std::move(argument), context);
                }

                if (isBinaryOperatorOr(binary_operator->operator_name))
                {
                    /// Chained operators `or` are applied together.
                    auto chain = getBinaryOperatorOrChain(binary_operator, context);
                    std::vector<SQLQueryPiece> arguments;
                    for (const auto * argument_node : chain.argument_nodes)
                        arguments.push_back(visitNode(argument_node, context));
                    return applyBinaryOperatorOr(chain.operator_nodes, std::move(arguments), context);
                }

                SQLQueryPiece left_argument = visitNode(binary_operator->getLeftArgument(), context);
                SQLQueryPiece right_argument = visitNode(binary_operator->getRightArgument(), context);
                return applyBinaryOperator(binary_operator, std::move(left_argument), std::move(right_argument), context);
            }

            case NodeType::AggregationOperator:
            {
                const auto * aggregation_operator = static_cast<const PrometheusQueryTree::AggregationOperator *>(node);
                std::vector<SQLQueryPiece> arguments;
                for (const auto * arg_node : aggregation_operator->getArguments())
                {
                    arguments.push_back(visitNode(arg_node, context));
                }
                return applyAggregationOperator(aggregation_operator, std::move(arguments), context);
            }
        }

        UNREACHABLE();
    }

    SQLQueryPiece visitSharedNode(const Node * node, ConverterContext & context);

    SQLQueryPiece visitNode(const Node * node, ConverterContext & context, bool share)
    {
        if (share && context.subtree_reuse && context.subtree_reuse->isShared(node))
            return visitSharedNode(node, context);

        auto piece = visitNodeImpl(node, context);
        chassert(piece.node == node);

        const auto * repeat_range = context.node_range_getter.tryGetRepeatRange(node);
        if (!repeat_range)
            return piece;

        return repeatExpressionResult(std::move(piece), *repeat_range, context);
    }

    /// Not inlined: the work for a shared subtree stays out of the stack visitNode() takes per tree level.
    NO_INLINE SQLQueryPiece visitSharedNode(const Node * node, ConverterContext & context)
    {
        auto & reuse = *context.subtree_reuse;
        if (auto reused = reuse.tryReuse(node, context))
            return std::move(*reused);
        return reuse.remember(visitNode(node, context, /* share = */ false), context);
    }
}


Converter::Converter(std::shared_ptr<const PrometheusQueryTree> promql_tree_, PrometheusQueryEvaluationSettings settings_)
    : promql_tree(std::move(promql_tree_))
    , settings(std::move(settings_))
    , result_type(DB::PrometheusQueryToSQL::getResultType(*promql_tree, settings))
{
}


ColumnsDescription Converter::getResultColumns() const
{
    return DB::PrometheusQueryToSQL::getResultColumns(*promql_tree, settings);
}


ASTPtr Converter::getSQL() const
{
    auto promql_tree_to_convert = settings.push_down_label_matchers ? pushDownLabelMatchers(promql_tree) : promql_tree;
    ConverterContext context{promql_tree_to_convert, settings, getResultColumns()};
    SubtreeReuse subtree_reuse{promql_tree_to_convert->getRoot(), context};
    context.subtree_reuse = &subtree_reuse;
    auto query_piece = visitNode(promql_tree_to_convert->getRoot(), context);
    query_piece.type = result_type;
    return finalizeSQL(std::move(query_piece), context);
}

}
