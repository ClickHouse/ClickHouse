#include <Storages/TimeSeries/PrometheusQueryToSQL/applyBinaryOperatorOr.h>

#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTWindowDefinition.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/applyBinaryOperatorSet.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/toVectorGrid.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/transformGroupASTForBinaryOperator.h>
#include <algorithm>


namespace DB::PrometheusQueryToSQL
{

namespace
{
    using BinaryOperatorNode = PrometheusQueryTree::BinaryOperator;

    /// Checks if the types of the specified arguments are valid for a chain of operators `or`.
    /// See `applyBinaryOperatorOr` for `operator_nodes` and `arguments`.
    void checkArgumentTypes(
        const std::vector<const BinaryOperatorNode *> & operator_nodes,
        const std::vector<SQLQueryPiece> & arguments,
        const ConverterContext & context)
    {
        chassert(arguments.size() == operator_nodes.size() + 1);

        /// The check of an argument doesn't depend on the operator, so each operator is checked with two neighbour arguments:
        /// that covers all the operators and all the arguments.
        for (size_t i = 0; i != operator_nodes.size(); ++i)
            checkArgumentTypesForSetBinaryOperator(operator_nodes[i], arguments.at(i), arguments.at(i + 1), context);
    }

    /// Whether two operators match series by the same tags, i.e. they calculate `join_group` in the same way.
    bool haveSameJoinGroup(const BinaryOperatorNode * left, const BinaryOperatorNode * right)
    {
        /// Without `on(tags)` the labels are the tags of `ignoring(tags)`, and there are no labels without `ignoring(tags)`.
        if (left->on != right->on)
            return false;

        auto sorted_labels = [](const Strings & labels)
        {
            std::vector<std::string_view> res{labels.begin(), labels.end()};
            std::sort(res.begin(), res.end());
            res.erase(std::unique(res.begin(), res.end()), res.end());
            return res;
        };

        return sorted_labels(left->labels) == sorted_labels(right->labels);
    }

    /// Returns `argument` of `operator_node` as an operator `or` if it continues the chain, see `getBinaryOperatorOrChain`.
    const BinaryOperatorNode *
    tryGetNestedOperator(const Node * argument, const BinaryOperatorNode * operator_node, const ConverterContext & context)
    {
        if (argument->node_type != NodeType::BinaryOperator)
            return nullptr;

        const auto * nested_operator = static_cast<const BinaryOperatorNode *>(argument);
        if (!isBinaryOperatorOr(nested_operator->operator_name) || !haveSameJoinGroup(nested_operator, operator_node))
            return nullptr;

        /// The root of a step-invariant subtree is calculated for one step, and then its result is repeated.
        if (context.node_range_getter.tryGetRepeatRange(nested_operator))
            return nullptr;

        return nested_operator;
    }

    /// Applies the operator `or` to two arguments, none of which is empty.
    /// The right argument is joined with the left one two times: first to remove the values matched by the left argument,
    /// then to merge both arguments.
    SQLQueryPiece applyOperatorToTwoArguments(
        const BinaryOperatorNode * operator_node,
        SQLQueryPiece && left_argument,
        SQLQueryPiece && right_argument,
        ConverterContext & context)
    {
        left_argument = toVectorGrid(std::move(left_argument), context);
        /// The left grid is read twice - by the per-group presence step (Step 1) and by the final merge join (Step 3) -
        /// so it's added as a materialized CTE to be evaluated once.
        context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(left_argument.select_query), SQLSubqueryType::MATERIALIZED_TABLE});
        String left = context.subqueries.back().name;

        right_argument = toVectorGrid(std::move(right_argument), context);
        context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(right_argument.select_query), SQLSubqueryType::TABLE});
        String right = context.subqueries.back().name;

        /// Step 1: Build the per-step presence mask per `join_group` on the left side.
        ///
        /// SELECT timeSeriesRemoveAllTagsExcept(group, on_tags) AS join_group,
        ///        groupBitOrForEach(arrayMap(x -> isNotNull(x), values)) AS join_presence
        /// GROUP BY join_group
        /// FROM left
        ///
        String step1;
        {
            SelectQueryBuilder builder;

            MetricNameCount left_metric_name_count = left_argument.metric_name_count;
            builder.select_list.push_back(setAlias(
                transformGroupASTForBinaryOperator(
                    operator_node,
                    make_intrusive<ASTIdentifier>(ColumnNames::Group),
                    left_metric_name_count,
                    /* drop_metric_name = */ true),
                ColumnNames::JoinGroup));

            builder.select_list.push_back(setAlias(makePresenceMask(make_intrusive<ASTIdentifier>(ColumnNames::Values)), ColumnNames::JoinPresence));

            builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::JoinGroup));

            builder.from_table = left;

            ASTPtr step1_ast = builder.getSelectQuery();
            context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(step1_ast), SQLSubqueryType::TABLE});
            step1 = context.subqueries.back().name;
        }

        /// Step 2: For each row from the right side, replace values with NULLs at timestamps
        /// where the left side has any value with the matching `join_group`.
        /// Rows whose `join_group` is absent from the left side pass through unchanged.
        ///
        /// SELECT group,
        ///        if(notEmpty(join_presence), arrayMap(x, y -> if(x = 0, y, NULL), join_presence, values), values) AS values
        /// FROM step1 RIGHT ANY JOIN right
        /// ON join_group == timeSeriesRemoveAllTagsExcept(group, on_tags)
        ///
        String step2;
        {
            MetricNameCount right_metric_name_count = right_argument.metric_name_count;
            ASTPtr right_join_key = makeJoinKeyColumn(
                right,
                transformGroupASTForBinaryOperator(
                    operator_node,
                    make_intrusive<ASTIdentifier>(ColumnNames::Group),
                    right_metric_name_count,
                    /* drop_metric_name = */ true),
                context);

            SelectQueryBuilder builder;

            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

            builder.select_list.push_back(setAlias(
                makeASTFunction(
                    "if",
                    makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(ColumnNames::JoinPresence)),
                    makeASTFunction(
                        "arrayMap",
                        makeASTFunction(
                            "lambda",
                            makeASTFunction("tuple", make_intrusive<ASTIdentifier>("x"), make_intrusive<ASTIdentifier>("y")),
                            makeASTFunction(
                                "if",
                                makeASTFunction("equals", make_intrusive<ASTIdentifier>("x"), make_intrusive<ASTLiteral>(0u)),
                                make_intrusive<ASTIdentifier>("y"),
                                make_intrusive<ASTLiteral>(Field{} /* NULL */))),
                        make_intrusive<ASTIdentifier>(ColumnNames::JoinPresence),
                        make_intrusive<ASTIdentifier>(ColumnNames::Values)),
                    make_intrusive<ASTIdentifier>(ColumnNames::Values)),
                ColumnNames::Values));

            builder.from_table = step1;
            builder.join_kind = JoinKind::Right;
            builder.join_strictness = JoinStrictness::Any;
            builder.join_table = right;

            builder.join_on = makeASTFunction(
                "equals",
                make_intrusive<ASTIdentifier>(Strings{step1, ColumnNames::JoinGroup}),
                std::move(right_join_key));

            ASTPtr step2_ast = builder.getSelectQuery();
            context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(step2_ast), SQLSubqueryType::TABLE});
            step2 = context.subqueries.back().name;
        }

        /// Step 3: Merge the original left rows with the filtered right rows from step 2,
        /// picking element-wise non-NULL where both sides have a row.
        ///
        /// SELECT
        ///   if(notEmpty(left.values), left.group, step2.group) AS group,
        ///   multiIf(
        ///     notEmpty(left.values) AND notEmpty(step2.values),
        ///        arrayMap((a, b) -> if(isNotNull(a), a, b), left.values, step2.values),
        ///     notEmpty(left.values),
        ///        left.values,
        ///     step2.values) AS values
        /// FROM left FULL ALL JOIN step2
        /// ON left.group == step2.group
        ///
        ASTPtr step3;
        {
            SelectQueryBuilder builder;

            builder.select_list.push_back(setAlias(
                makeASTFunction(
                    "if",
                    makeASTFunction("empty", make_intrusive<ASTIdentifier>(Strings{left, ColumnNames::Values})),
                    make_intrusive<ASTIdentifier>(Strings{step2, ColumnNames::Group}),
                    make_intrusive<ASTIdentifier>(Strings{left, ColumnNames::Group})),
                ColumnNames::Group));

            builder.select_list.push_back(setAlias(
                makeASTFunction(
                    "multiIf",
                    makeASTFunction(
                        "and",
                        makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(Strings{left, ColumnNames::Values})),
                        makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(Strings{step2, ColumnNames::Values}))),
                    makeASTFunction(
                        "arrayMap",
                        makeASTFunction(
                            "lambda",
                            makeASTFunction("tuple", make_intrusive<ASTIdentifier>("a"), make_intrusive<ASTIdentifier>("b")),
                            makeASTFunction(
                                "if",
                                makeASTFunction("isNotNull", make_intrusive<ASTIdentifier>("a")),
                                make_intrusive<ASTIdentifier>("a"),
                                make_intrusive<ASTIdentifier>("b"))),
                        make_intrusive<ASTIdentifier>(Strings{left, ColumnNames::Values}),
                        make_intrusive<ASTIdentifier>(Strings{step2, ColumnNames::Values})),
                    makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(Strings{left, ColumnNames::Values})),
                    make_intrusive<ASTIdentifier>(Strings{left, ColumnNames::Values}),
                    make_intrusive<ASTIdentifier>(Strings{step2, ColumnNames::Values})),
                ColumnNames::Values));

            /// If the left grid is not materialized (the setting `enable_materialized_cte` is disabled), it's evaluated
            /// here a second time, which is still correct because group ids are the same within one query.
            builder.from_table = left;
            builder.join_kind = JoinKind::Full;
            builder.join_strictness = JoinStrictness::All;
            builder.join_table = step2;

            builder.join_on = makeASTFunction(
                "equals",
                make_intrusive<ASTIdentifier>(Strings{left, ColumnNames::Group}),
                make_intrusive<ASTIdentifier>(Strings{step2, ColumnNames::Group}));

            step3 = builder.getSelectQuery();
        }

        SQLQueryPiece res{operator_node, ResultType::INSTANT_VECTOR, StoreMethod::VECTOR_GRID};
        res.select_query = std::move(step3);
        /// The series of the two sides can have different metric names.
        const bool both_without_metric_name = (left_argument.metric_name_count == MetricNameCount::ZERO)
            && (right_argument.metric_name_count == MetricNameCount::ZERO);
        res.metric_name_count = both_without_metric_name ? MetricNameCount::ZERO : MetricNameCount::UNKNOWN;

        res.start_time = left_argument.start_time;
        res.end_time = left_argument.end_time;
        res.step = left_argument.step;

        return res;
    }
}


BinaryOperatorOrChain getBinaryOperatorOrChain(const BinaryOperatorNode * operator_node, const ConverterContext & context)
{
    BinaryOperatorOrChain chain;

    /// The operators of the chain are walked without recursion: down to a nested operator,
    /// and back to its parent after both arguments of the nested operator are handled.
    const auto * current_operator = operator_node;

    /// The argument of `current_operator` to handle next: 0 is the left one, 1 is the right one, 2 means both are handled.
    size_t next_argument = 0;

    while (true)
    {
        if (next_argument == 2)
        {
            chain.operator_nodes.push_back(current_operator);
            if (current_operator == operator_node)
                return chain;

            const auto * parent_operator = static_cast<const BinaryOperatorNode *>(current_operator->parent);
            next_argument = (parent_operator->getLeftArgument() == current_operator) ? 1 : 2;
            current_operator = parent_operator;
        }
        else if (const auto * nested_operator = tryGetNestedOperator(current_operator->children[next_argument], current_operator, context))
        {
            current_operator = nested_operator;
            next_argument = 0;
        }
        else
        {
            chain.argument_nodes.push_back(current_operator->children[next_argument]);
            ++next_argument;
        }
    }
}


SQLQueryPiece applyBinaryOperatorOr(
    const std::vector<const BinaryOperatorNode *> & operator_nodes,
    std::vector<SQLQueryPiece> && arguments,
    ConverterContext & context)
{
    chassert(!operator_nodes.empty());

    checkArgumentTypes(operator_nodes, arguments, context);

    const auto * operator_node = operator_nodes.back();

    /// Empty arguments don't change the result.
    std::erase_if(arguments, [](const SQLQueryPiece & argument) { return argument.store_method == StoreMethod::EMPTY; });

    if (arguments.empty())
        return SQLQueryPiece{operator_node, ResultType::INSTANT_VECTOR, StoreMethod::EMPTY};

    if (arguments.size() == 1)
    {
        auto res = std::move(arguments.front());
        res.node = operator_node;
        return res;
    }

    /// Two arguments are joined: that takes less memory than the steps below, and less CPU if there are few threads.
    /// More arguments aren't joined, because each next join would read the result of the previous one two times.
    if (arguments.size() == 2)
        return applyOperatorToTwoArguments(operator_node, std::move(arguments[0]), std::move(arguments[1]), context);

    SQLQueryPiece res{operator_node, ResultType::INSTANT_VECTOR, StoreMethod::VECTOR_GRID};
    res.metric_name_count = MetricNameCount::ZERO;

    /// Step 1: Put the rows of all the arguments together. Each argument is read only once.
    ///
    /// SELECT 0 AS operand_index, group, timeSeriesRemoveAllTagsExcept(group, on_tags) AS join_group, values FROM argument_0
    /// UNION ALL
    /// SELECT 1 AS operand_index, group, timeSeriesRemoveAllTagsExcept(group, on_tags) AS join_group, values FROM argument_1
    /// UNION ALL
    /// ...
    String step1;
    {
        ASTs selects;
        for (size_t i = 0; i != arguments.size(); ++i)
        {
            auto argument = toVectorGrid(std::move(arguments[i]), context);

            if (i == 0)
            {
                res.start_time = argument.start_time;
                res.end_time = argument.end_time;
                res.step = argument.step;
            }

            /// The series of the arguments can have different metric names.
            if (argument.metric_name_count != MetricNameCount::ZERO)
                res.metric_name_count = MetricNameCount::UNKNOWN;

            SelectQueryBuilder builder;

            builder.select_list.push_back(setAlias(make_intrusive<ASTLiteral>(i), ColumnNames::OperandIndex));

            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

            MetricNameCount join_group_metric_name_count = argument.metric_name_count;
            builder.select_list.push_back(setAlias(
                transformGroupASTForBinaryOperator(
                    operator_node,
                    make_intrusive<ASTIdentifier>(ColumnNames::Group),
                    join_group_metric_name_count,
                    /* drop_metric_name = */ true),
                ColumnNames::JoinGroup));

            builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));

            context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), std::move(argument.select_query), SQLSubqueryType::TABLE});
            builder.from_table = context.subqueries.back().name;

            selects.push_back(builder.getSelectQuery());
        }

        context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), makeASTUnionAll(std::move(selects)), SQLSubqueryType::TABLE});
        step1 = context.subqueries.back().name;
    }

    /// Step 2: For each `join_group` find the first operand which has a value at each step.
    /// The operator `or` takes a value of a series only at the steps where no previous operand has a value
    /// with the same `join_group`. A step where no operand has a value gets the number of the operands,
    /// which isn't the index of any operand.
    ///
    /// SELECT operand_index, group, values,
    ///        minForEach(arrayMap(x -> if(isNotNull(x), operand_index, <number_of_operands>), values))
    ///            OVER (PARTITION BY join_group) AS first_operand_indexes
    /// FROM step1
    String step2;
    {
        SelectQueryBuilder builder;

        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::OperandIndex));
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Values));

        auto first_operand_indexes = makeASTFunction(
            "minForEach",
            makeASTFunction(
                "arrayMap",
                makeASTFunction(
                    "lambda",
                    makeASTFunction("tuple", make_intrusive<ASTIdentifier>("x")),
                    makeASTFunction(
                        "if",
                        makeASTFunction("isNotNull", make_intrusive<ASTIdentifier>("x")),
                        make_intrusive<ASTIdentifier>(ColumnNames::OperandIndex),
                        make_intrusive<ASTLiteral>(arguments.size()))),
                make_intrusive<ASTIdentifier>(ColumnNames::Values)));

        auto partition_by = make_intrusive<ASTExpressionList>();
        partition_by->children.push_back(make_intrusive<ASTIdentifier>(ColumnNames::JoinGroup));

        auto window_definition = make_intrusive<ASTWindowDefinition>();
        window_definition->partition_by = partition_by;
        window_definition->children.push_back(std::move(partition_by));

        first_operand_indexes->setIsWindowFunction(true);
        first_operand_indexes->setKind(ASTFunction::Kind::WINDOW_FUNCTION);
        first_operand_indexes->window_definition = window_definition;
        first_operand_indexes->children.push_back(std::move(window_definition));

        builder.select_list.push_back(setAlias(std::move(first_operand_indexes), ColumnNames::FirstOperandIndexes));

        builder.from_table = step1;

        context.subqueries.emplace_back(SQLSubquery{context.subqueries.size(), builder.getSelectQuery(), SQLSubqueryType::TABLE});
        step2 = context.subqueries.back().name;
    }

    /// Step 3: Keep the values of each series only at the steps where its operand is the first one.
    /// Series with the same `group` come from different operands and they have the same `join_group`,
    /// so they can't keep values at the same step and they're merged into one series.
    ///
    /// SELECT group,
    ///        anyForEach(arrayMap((x, y) -> if(y = operand_index, x, NULL), values, first_operand_indexes)) AS values
    /// FROM step2
    /// GROUP BY group
    {
        SelectQueryBuilder builder;

        builder.select_list.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

        builder.select_list.push_back(setAlias(
            makeASTFunction(
                "anyForEach",
                makeASTFunction(
                    "arrayMap",
                    makeASTFunction(
                        "lambda",
                        makeASTFunction("tuple", make_intrusive<ASTIdentifier>("x"), make_intrusive<ASTIdentifier>("y")),
                        makeASTFunction(
                            "if",
                            makeASTFunction("equals", make_intrusive<ASTIdentifier>("y"), make_intrusive<ASTIdentifier>(ColumnNames::OperandIndex)),
                            make_intrusive<ASTIdentifier>("x"),
                            make_intrusive<ASTLiteral>(Field{} /* NULL */))),
                    make_intrusive<ASTIdentifier>(ColumnNames::Values),
                    make_intrusive<ASTIdentifier>(ColumnNames::FirstOperandIndexes))),
            ColumnNames::Values));

        builder.group_by.push_back(make_intrusive<ASTIdentifier>(ColumnNames::Group));

        builder.from_table = step2;

        res.select_query = builder.getSelectQuery();
    }

    return res;
}

}
