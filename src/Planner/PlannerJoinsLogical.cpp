#include <Planner/PlannerJoinsLogical.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/Cascades/CascadesParams.h>
#include <Planner/PlannerJoins.h>

#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>

#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>

#include <Storages/IStorage.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageJoin.h>
#include <Storages/StorageDictionary.h>
#include <Storages/StorageSnapshot.h>

#include <Functions/IFunction.h>
#include <Functions/FunctionFactory.h>
#include <Functions/ComparisonNames.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/isNotDistinctFrom.h>

#include <Analyzer/Utils.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/ColumnNode.h>
#include <Analyzer/ConstantNode.h>
#include <Analyzer/TableNode.h>
#include <Analyzer/TableFunctionNode.h>
#include <Analyzer/JoinNode.h>

#include <Dictionaries/IDictionary.h>
#include <Interpreters/ArrayJoinAction.h>
#include <Interpreters/castColumn.h>
#include <Interpreters/Context.h>
#include <Interpreters/DirectJoin.h>
#include <Interpreters/FullSortingMergeJoin.h>
#include <Interpreters/GraceHashJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Interpreters/IKeyValueEntity.h>
#include <Interpreters/JoinSwitcher.h>
#include <Interpreters/MergeJoin.h>
#include <Interpreters/PasteJoin.h>
#include <Interpreters/JoinExpressionActions.h>

#include <Planner/PlannerActionsVisitor.h>
#include <Planner/PlannerContext.h>
#include <Planner/PlannerCorrelatedSubqueries.h>
#include <Planner/Utils.h>

#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/ReadFromDictionaryStep.h>
#include <Processors/QueryPlan/SourceStepWithFilter.h>

#include <Core/Settings.h>
#include <Core/ServerSettings.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/DirectJoinMergeTreeEntity.h>
#include <Processors/QueryPlan/ReadFromTableStep.h>


#include <memory>
#include <stack>
#include <boost/algorithm/string.hpp>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int INVALID_JOIN_ON_EXPRESSION;
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
}

namespace Setting
{
    extern const SettingsBool join_use_nulls;
    extern const SettingsBool allow_general_join_planning;
    extern const SettingsBool query_plan_display_internal_aliases;
    extern const SettingsJoinAlgorithm join_algorithm;
    extern const SettingsBool semi_join_include_columns_from_both_sides;
    extern const SettingsBool anti_join_include_columns_from_both_sides;
}

static const ActionsDAG::Node * appendExpression(
    ActionsDAG & dag,
    const QueryTreeNodePtr & expression,
    const PlannerContextPtr & planner_context,
    const SharedHeader & left_header,
    const SharedHeader & right_header)
{
    size_t input_count = dag.getInputs().size();

    ColumnNodePtrWithLocalHashSet empty_correlated_columns_set;
    PlannerActionsVisitor join_expression_visitor(planner_context, empty_correlated_columns_set);
    auto [join_expression_dag_node_raw_pointers, correlated_subtrees] = join_expression_visitor.visit(dag, expression);
    correlated_subtrees.assertEmpty("in join expression");

    if (join_expression_dag_node_raw_pointers.size() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Expression {} expected be a single node, got {}",
            expression->formatASTForErrorMessage(), dag.dumpDAG());

    if (input_count != dag.getInputs().size())
    {
        /* This is technically a logical error,
         * but there are known cases where queries with parallel replicas return NOT_FOUND_COLUMN_IN_BLOCK.
         * For example:
         *   SELECT count() FROM (SELECT number FROM numbers(10)) as t1 LEFT JOIN t2 ON number = t2.id
         * In this case, the right side of the join returns an aggregated result with the header [`count()`],
         * and we attempt to join it again, resulting in the `id` column not being found.
         * We may try replacing this to LOGICAL_ERROR after https://github.com/ClickHouse/ClickHouse/issues/63984 is resolved.
         */
        auto unknown_inputs = dag.getInputs()
            | std::views::transform([](const auto * input) { return input->result_name; })
            | std::views::filter([&](const auto & name) { return !left_header->has(name) && !right_header->has(name); });
        throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK,
            "Columns [{}] are not found in blocks [{}], [{}]",
            fmt::join(unknown_inputs, ", "), left_header->dumpNames(), right_header->dumpNames());
    }

    return join_expression_dag_node_raw_pointers[0];
}

struct JoinOperatorBuildContext
{
    explicit JoinOperatorBuildContext(
        const JoinNode & join_node_,
        SharedHeader left_header_,
        SharedHeader right_header_,
        const PlannerContextPtr & planner_context_)
        : join_node(join_node_)
        , planner_context(planner_context_)
        , left_table_expression_set(extractTableExpressionsSet(join_node.getLeftTableExpressionNodeTyped()))
        , right_table_expression_set(extractTableExpressionsSet(join_node.getRightTableExpressionNodeTyped()))
        , left_header(std::move(left_header_))
        , right_header(std::move(right_header_))
        , expression_actions(*left_header, *right_header)
        , join_operator(join_node.getKind(), join_node.getStrictness(), join_node.getLocality())
    {
    }

    enum class JoinSource : uint8_t { None, Left, Right, Both };

    JoinSource getExpressionSource(const QueryTreeNodePtr & node)
    {
        auto res = extractJoinTableSidesFromExpression(node.get(), left_table_expression_set, right_table_expression_set, join_node);
        if (res.empty())
            return JoinSource::None;
        if (res.size() == 1)
        {
            if (*res.begin() == JoinTableSide::Left)
                return JoinSource::Left;
            return JoinSource::Right;
        }
        return JoinSource::Both;
    }

    JoinActionRef addExpression(const QueryTreeNodePtr & node)
    {
        auto dag = expression_actions.getActionsDAG();
        const auto * dag_node = appendExpression(*dag, node, planner_context, left_header, right_header);
        return JoinActionRef(dag_node, expression_actions);
    }

    const JoinNode & join_node;
    const PlannerContextPtr & planner_context;

    TableExpressionSet left_table_expression_set;
    TableExpressionSet right_table_expression_set;

    SharedHeader left_header;
    SharedHeader right_header;

    JoinExpressionActions expression_actions;
    JoinOperator join_operator;
};

struct JoinCondition
{
    ActionsDAG::NodeRawConstPtrs conjuncts;

    const ActionsDAG::Node * concat(ActionsDAG & dag)
    {
        if (conjuncts.empty())
            return nullptr;

        if (conjuncts.size() == 1)
            return conjuncts.front();

        auto func_builder_and = std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());

        return &dag.addFunction(func_builder_and, conjuncts, {});
    }
};

/// Whether the default of `from` converted to `to` is the default of `to`, which is not the case for `0` and `Nullable`.
static bool conversionKeepsDefault(const DataTypePtr & from, const DataTypePtr & to)
{
    return castColumn({from->createColumnConstWithDefaultValue(1), from, ""}, to)->isDefaultAt(0);
}

/// Whether a join fills a not-matched row with the column default; not so for an `Enum` whose smallest value is not 0.
static bool fillIsColumnDefault(const DataTypePtr & type)
{
    const auto nested = removeLowCardinality(type);
    auto column = nested->createColumn();
    nested->insertDefaultInto(*column);
    return column->isDefaultAt(0);
}

static UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *>
buildJoinUsingCondition(const QueryTreeNodePtr & node, JoinOperatorBuildContext & builder_context)
{
    JoinActionRef::AddFunction operator_function(JoinConditionOperator::Equals);

    auto & using_nodes = node->as<ListNode &>().getNodes();
    size_t num_nodes = using_nodes.size();
    if (num_nodes == 0)
        throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION, "JOIN USING expression expected at least one column");

    auto & join_operator = builder_context.join_operator;

    UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *> changed_types;

    /** When a disabled `semi_join_include_columns_from_both_sides` / `anti_join_include_columns_from_both_sides` hides one side of the JOIN, only the
      * preserved side is part of the result, so its key column must keep its own type there instead of
      * being widened to the `USING` supertype - the supertype is derived from the hidden side as well.
      * Only the output type is kept: the join condition below still reads the supertype cast.
      */
    const auto & join_query_settings = builder_context.planner_context->getQueryContext()->getSettingsRef();
    const bool hides_non_preserved_side
        = (join_operator.strictness == JoinStrictness::Semi && !join_query_settings[Setting::semi_join_include_columns_from_both_sides])
        || (join_operator.strictness == JoinStrictness::Anti && !join_query_settings[Setting::anti_join_include_columns_from_both_sides]);
    std::optional<JoinTableSide> preserved_side;
    if (hides_non_preserved_side && isLeft(join_operator.kind))
        preserved_side = JoinTableSide::Left;
    else if (hides_non_preserved_side && isRight(join_operator.kind))
        preserved_side = JoinTableSide::Right;

    UnorderedMapWithMemoryTracking<String, JoinActionRef> constant_keys; /// By column: a column can be in several keys.

    JoinActionRef::AddFunction using_concat_function(FunctionFactory::instance().get("firstNonDefault", nullptr));
    for (size_t i = 0; i < num_nodes; ++i)
    {
        auto & using_column_node = using_nodes[i]->as<ColumnNode &>();
        auto & inner_columns_list = using_column_node.getExpressionOrThrow()->as<ListNode &>();

        VectorWithMemoryTracking<JoinActionRef> args;
        const auto & inner_columns = inner_columns_list.getNodes();
        if (inner_columns.size() < 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Using column {} expected to have at least 2 inner columns, in query tree {}",
                using_column_node.getColumnName(), node->dumpTree());

        const auto & result_type = using_column_node.getResultType();
        auto cast_to_super = [&result_type, &changed_types, &builder_context](auto & dag, const auto & nodes)
        {
            auto arg = nodes.at(0);
            const auto & casted = dag.addCast(*arg, result_type, {}, builder_context.planner_context->getQueryContext());
            changed_types[arg->result_name] = &dag.addAlias(casted, arg->result_name);
            return arg;
        };

        /// A default component under a non-default merged key is a lower FULL JOIN fill and must stay the default.
        auto cast_filled_component = [&result_type, &changed_types, &builder_context](auto & dag, const auto & nodes)
        {
            const auto * component = nodes.at(0);
            const auto * merged = nodes.at(1);
            const auto & context = builder_context.planner_context->getQueryContext();
            /// The column default, which `firstNonDefault` skips; the type default is not one for `Date32`.
            auto add_default = [&dag](const DataTypePtr & type)
            {
                auto column = type->createColumn();
                column->insertDefault();
                const auto value = (*column)[0];
                return &dag.addColumn(type->createColumnConst(0, value), type, calculateConstantActionNodeName(value, type));
            };
            auto add_function = [&dag, &context](const String & name, ActionsDAG::NodeRawConstPtrs children)
            {
                return &dag.addFunction(FunctionFactory::instance().get(name, context), std::move(children), {});
            };

            /// `firstNonDefault` tells a default by `isDefaultAt`, which `equals` does not do for `-0.0`.
            auto is_default = [&](const ActionsDAG::Node * key)
            {
                return add_function("isNull", {add_function("firstNonDefault", {key, add_default(makeNullable(removeSimpleAggregateFunction(removeLowCardinality(key->result_type))))})});
            };
            const auto * is_fill = add_function("and", {is_default(component), add_function("not", {is_default(merged)})});
            const auto * value = add_function("if", {is_fill, add_default(result_type), &dag.addCast(*component, result_type, {}, context)});
            if (!value->result_type->equals(*result_type))
                value = &dag.addCast(*value, result_type, {}, context);
            changed_types[component->result_name] = &dag.addAlias(*value, component->result_name);
            return component;
        };

        VectorWithMemoryTracking<JoinActionRef> outputs;
        /// An ALIAS column and its constant can be in one header with different types, so their names must differ.
        auto rename_constant = [](auto & dag, const auto & nodes)
        {
            const auto * constant = nodes.at(0);
            return &dag.addAlias(*constant, calculateConstantActionNodeName((*constant->column)[0], constant->result_type));
        };

        std::vector<size_t> args_to_cast;
        for (size_t inner_column_index = 0; inner_column_index < inner_columns.size(); ++inner_column_index)
        {
            const auto & inner_column = inner_columns[inner_column_index];
            /// The last inner column is the one from the right table expression, the rest are from the left.
            const auto inner_column_side
                = (inner_column_index + 1 == inner_columns.size()) ? JoinTableSide::Right : JoinTableSide::Left;
            const bool keep_original_type = preserved_side == inner_column_side;

            auto & arg = args.emplace_back(builder_context.addExpression(inner_column));
            auto & output = outputs.emplace_back(arg);
            const auto & column_name = arg.getColumnName();
            auto constant_key = constant_keys.find(column_name);
            if (arg.getNode()->column || constant_key != constant_keys.end())
            {
                if (auto input = builder_context.expression_actions.findNode(column_name, /*is_input=*/ true, /*throw_if_not_found=*/ false))
                {
                    output = input;
                    if (constant_key == constant_keys.end())
                        constant_key = constant_keys.emplace(column_name, JoinActionRef::transform({arg}, rename_constant)).first;
                    arg = constant_key->second;
                }
            }
            if (arg.fromNone())
                arg.setSourceRelations(BitSet().set(0));

            const bool needs_cast = !arg.getType()->equals(*result_type) || !output.getType()->equals(*result_type);
            if (needs_cast && !keep_original_type)
                args_to_cast.push_back(inner_column_index);
        }

        auto rhs = args.back();
        VectorWithMemoryTracking<JoinActionRef> left_args(args.begin(), std::prev(args.end()));
        auto lhs = left_args.size() == 1 ? left_args.front() : JoinActionRef::transform(left_args, using_concat_function);

        for (size_t index : args_to_cast)
        {
            const auto & output = outputs[index];
            const auto & output_type = output.getType();
            const bool is_merged_key_component = left_args.size() > 1 && index < left_args.size();
            if (is_merged_key_component
                && removeLowCardinality(output_type)->canBeInsideNullable() && removeLowCardinality(lhs.getType())->canBeInsideNullable()
                && fillIsColumnDefault(output_type) && fillIsColumnDefault(lhs.getType())
                && !conversionKeepsDefault(output_type, result_type))
                JoinActionRef::transform({output, lhs}, cast_filled_component);
            else
                JoinActionRef::transform({output}, cast_to_super);
        }

        /// For ASOF join, the last column in USING list is the ASOF column
        if (join_operator.strictness == JoinStrictness::Asof && i == num_nodes - 1)
            operator_function = JoinActionRef::AddFunction(JoinConditionOperator::GreaterOrEquals);

        auto op = JoinActionRef::transform({lhs, rhs}, operator_function);
        join_operator.expression.emplace_back(op);
    }

    return changed_types;
}

static void buildJoinCondition(const QueryTreeNodePtr & node, JoinOperatorBuildContext & builder_context, JoinCondition & join_condition)
{
    std::string function_name;
    const auto * function_node = node->as<FunctionNode>();
    if (function_node)
    {
        function_name = function_node->getFunctionName();
        if (!function_node->isOrdinaryCall())
        {
            throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                "Unexpected function '{}' in JOIN ON section, only ordinary functions are supported, in expression: {}",
                function_name, function_node->formatASTForErrorMessage());
        }
    }

    if (function_name == "and")
    {
        for (const auto & child : function_node->getArguments())
            buildJoinCondition(child, builder_context, join_condition);
        return;
    }

    join_condition.conjuncts.push_back(builder_context.addExpression(node).getNode());
}

static void buildDisjunctiveJoinConditions(const QueryTreeNodePtr & node, JoinOperatorBuildContext & builder_context, std::vector<JoinCondition> & join_conditions)
{
    auto * function_node = node->as<FunctionNode>();
    if (!function_node)
        throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
            "JOIN {} join expression expected function",
            node->formatASTForErrorMessage());

    const auto & function_name = function_node->getFunctionName();

    if (function_name == "or")
    {
        for (const auto & child : function_node->getArguments())
            buildDisjunctiveJoinConditions(child, builder_context, join_conditions);
        return;
    }
    buildJoinCondition(node, builder_context, join_conditions.emplace_back());
}


static void addConditionsToJoinOperator(JoinOperatorBuildContext & build_context, std::vector<JoinCondition> join_conditions)
{
    if (join_conditions.size() == 1)
    {
        for (const auto * condition : join_conditions.at(0).conjuncts)
            build_context.join_operator.expression.push_back(JoinActionRef(condition, build_context.expression_actions));
        return;
    }

    auto func_builder_or = std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionOr>());

    auto actions_dag = build_context.expression_actions.getActionsDAG();
    auto nodes = std::ranges::to<std::vector>(std::views::transform(join_conditions, [&](JoinCondition & condition) { return condition.concat(*actions_dag); }));
    const auto * result_node = &actions_dag->addFunction(func_builder_or, nodes, {});
    build_context.join_operator.expression.push_back(JoinActionRef(result_node, build_context.expression_actions));
}


static void buildDisjunctiveJoinConditions(const QueryTreeNodePtr & node, JoinOperatorBuildContext & build_context)
{
    std::vector<JoinCondition> join_conditions;
    buildDisjunctiveJoinConditions(node, build_context, join_conditions);
    addConditionsToJoinOperator(build_context, std::move(join_conditions));
}

static bool hasEquiConditions(const JoinCondition & condition)
{
    for (const auto & conjunct : condition.conjuncts)
    {
        String function_name = conjunct->function ? conjunct->function->getName() : String();
        if (function_name == NameEquals::name ||
            function_name == FunctionIsNotDistinctFrom::name)
            return true;
    }
    return false;
}

static bool hasPreJoinCondition(const JoinCondition & condition, const JoinExpressionActions & expression_actions)
{
    return std::ranges::any_of(condition.conjuncts, [&](const ActionsDAG::Node * conjunct)
    {
        JoinActionRef action(conjunct, expression_actions);
        return action.fromLeft() || action.fromRight() || action.fromNone();
    });
}

/// An equality between an expression over the left table and an expression over the right table, which a join
/// algorithm matches on. Unlike `hasEquiConditions`, an equality with a constant or within one table does not count.
static bool hasJoinKeyCondition(const JoinCondition & condition, const JoinExpressionActions & expression_actions)
{
    return std::ranges::any_of(condition.conjuncts, [&](const ActionsDAG::Node * conjunct)
    {
        JoinActionRef action(conjunct, expression_actions);
        auto [op, lhs, rhs] = action.asBinaryPredicate();
        if (op != JoinConditionOperator::Equals && op != JoinConditionOperator::NullSafeEquals)
            return false;
        return (lhs.fromLeft() && rhs.fromRight()) || (lhs.fromRight() && rhs.fromLeft());
    });
}


static JoinCondition concatConditions(const JoinCondition & lhs, const JoinCondition & rhs)
{
    JoinCondition result = lhs;
    result.conjuncts.insert(result.conjuncts.end(), rhs.conjuncts.begin(), rhs.conjuncts.end());
    return result;
}

static std::vector<JoinCondition> makeCrossProduct(const std::vector<JoinCondition> & lhs, const std::vector<JoinCondition> & rhs)
{
    std::vector<JoinCondition> result;
    for (const auto & rhs_clause : rhs)
    {
        for (const auto & lhs_clause : lhs)
        {
            result.emplace_back(concatConditions(lhs_clause, rhs_clause));
        }
    }
    return result;
}


static std::vector<JoinCondition> buildJoinConditionsGeneral(
    const QueryTreeNodePtr & join_expression,
    JoinOperatorBuildContext & builder_context,
    bool inner_join_keeps_or_as_single_clause,
    bool & or_kept_as_single_clause_in_inner_join)
{
    using JoinConditions = std::vector<JoinCondition>;
    if (join_expression->getNodeType() != QueryTreeNodeType::FUNCTION)
    {
        std::vector<JoinCondition> join_conditions;
        buildJoinCondition(join_expression, builder_context, join_conditions.emplace_back());
        return join_conditions;
    }

    std::unordered_map<const IQueryTreeNode *, JoinConditions> built_clauses;
    std::stack<QueryTreeNodePtr> nodes_to_process;
    nodes_to_process.push(join_expression);

    auto get_and_check_built_clause = [&built_clauses](const IQueryTreeNode * node) -> JoinConditions &
    {
        auto it = built_clauses.find(node);
        if (it == built_clauses.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Join clauses are not built for node: {}", node->formatASTForErrorMessage());

        if (it->second.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Join clauses are already used for node: {}", node->formatASTForErrorMessage());

        return it->second;
    };
    while (!nodes_to_process.empty())
    {
        auto node = nodes_to_process.top();
        auto * function_node = node->as<FunctionNode>();
        const auto function_name = function_node ? function_node->getFunctionName() : String();
        auto expression_source = builder_context.getExpressionSource(node);

        // If the expression is a logical expression and it contains expressions from both sides, let's combine the clauses, otherwise let's just build one join clause
        bool is_complex = (function_name == "and" || function_name == "or") && expression_source == JoinOperatorBuildContext::JoinSource::Both;
        if (is_complex)
        {
            auto & arguments = function_node->getArguments().getNodes();
            auto * first_argument = arguments.front().get();
            if (const auto it = built_clauses.find(first_argument); it == built_clauses.end())
            {
                for (auto & argument : arguments)
                    nodes_to_process.push(argument);

                continue;
            }

            nodes_to_process.pop();

            std::vector<JoinCondition> result;
            if (function_name == "or")
            {
                for (auto & argument : arguments)
                {
                    auto & child_res = get_and_check_built_clause(argument.get());
                    result.insert(result.end(), std::make_move_iterator(child_res.begin()), std::make_move_iterator(child_res.end()));
                    child_res.clear();
                }

                // When some expressions have key expressions and some doesn't, then let's plan the whole OR expression as a single clause to eliminate the chance that some clauses might end up without key expressions
                // TODO(antaljanosbenjamin/vdimir): Analyze the expressions first, so join clauses are not built unnecessarily.
                size_t with_key_expression = static_cast<size_t>(std::count_if(result.begin(), result.end(), hasEquiConditions));
                bool plan_as_single_clause = with_key_expression != 0 && with_key_expression < result.size();
                /// Without key expressions a clause narrows the candidate pairs only by the conditions evaluated before
                /// matching. If one clause has none, splitting cannot narrow what an ALL join matches.
                /// An ALL INNER join is not split: the `OR` is evaluated after matching on the keys of the enclosing `AND`, while splitting hides these keys inside one `or` predicate from join reordering.
                /// An outer join is split if every clause has a condition evaluated before matching, because a single clause with a condition on both tables requires the `hash` or `grace_hash` algorithm.
                /// `hasEquiConditions` also counts an equality with a constant, such as `t1.a = 1 OR t2.b = 2`, which is not a join key, so the rules below look for a join key between the two tables.
                if (!plan_as_single_clause && builder_context.join_operator.strictness == JoinStrictness::All
                    && std::ranges::none_of(result, [&](const JoinCondition & clause)
                    {
                        return hasJoinKeyCondition(clause, builder_context.expression_actions);
                    }))
                {
                    if (inner_join_keeps_or_as_single_clause && builder_context.join_operator.kind == JoinKind::Inner)
                    {
                        plan_as_single_clause = true;
                        or_kept_as_single_clause_in_inner_join = true;
                    }
                    else
                        plan_as_single_clause = !std::ranges::all_of(result, [&](const JoinCondition & clause)
                        {
                            return hasPreJoinCondition(clause, builder_context.expression_actions);
                        });
                }

                if (result.size() > 1 && plan_as_single_clause)
                {
                    result.clear();
                    buildJoinCondition(node, builder_context, result.emplace_back());
                }
            }
            else
            {
                auto it = arguments.begin();
                {
                    auto & child_res = get_and_check_built_clause(it->get());

                    result.insert(result.end(), std::make_move_iterator(child_res.begin()), std::make_move_iterator(child_res.end()));
                    child_res.clear();
                }
                it++;

                for (; it != arguments.end(); it++)
                {
                    auto & child_res = get_and_check_built_clause(it->get());
                    result = makeCrossProduct(result, child_res);
                    child_res.clear();
                }
            }
            built_clauses.emplace(node.get(), std::move(result));
        }
        else
        {
            nodes_to_process.pop();
            std::vector<JoinCondition> clauses;
            buildJoinCondition(node, builder_context, clauses.emplace_back());
            built_clauses.emplace(node.get(), std::move(clauses));
        }
    }

    return std::move(built_clauses.at(join_expression.get()));
}

static void buildDisjunctiveJoinConditionsGeneral(
    const QueryTreeNodePtr & join_expression, JoinOperatorBuildContext & builder_context, const std::vector<JoinAlgorithm> & join_algorithms)
{
    bool or_kept_as_single_clause_in_inner_join = false;
    auto join_conditions = buildJoinConditionsGeneral(
        join_expression, builder_context, /* inner_join_keeps_or_as_single_clause= */ true, or_kept_as_single_clause_in_inner_join);
    /// Within one of several clauses such an `OR` is evaluated during matching, which only `hash` and `grace_hash` support.
    if (join_conditions.size() > 1 && or_kept_as_single_clause_in_inner_join
        && !isJoinAlgorithmEnabled(join_algorithms, JoinAlgorithm::HASH)
        && !isJoinAlgorithmEnabled(join_algorithms, JoinAlgorithm::GRACE_HASH))
        join_conditions = buildJoinConditionsGeneral(
            join_expression, builder_context, /* inner_join_keeps_or_as_single_clause= */ false, or_kept_as_single_clause_in_inner_join);
    addConditionsToJoinOperator(builder_context, std::move(join_conditions));
}

String getQueryDisplayLabel(const QueryTreeNodePtr & node, bool display_internal_aliases)
{
    const auto & internal_alias = node->getAlias();

    if (display_internal_aliases && !internal_alias.empty())
        return internal_alias;

    const auto & printable_alias = node->getOriginalAlias();

    if (!printable_alias.empty() && printable_alias != internal_alias)
        return printable_alias;

    if (const auto * table_node = node->as<TableNode>(); table_node && table_node->hasOriginalAST())
    {
        auto result = table_node->getOriginalAST()->formatForLogging();
        boost::trim(result);
        return result;
    }

    return {};
}

static bool shouldForbidReordering(const JoinOperatorBuildContext & build_context)
{
    /// Swapping sides with totals can affect the result
    return std::ranges::any_of(build_context.left_table_expression_set, queryTreeHasWithTotalsInAnySubqueryInJoinTree) ||
           std::ranges::any_of(build_context.right_table_expression_set, queryTreeHasWithTotalsInAnySubqueryInJoinTree);
}

std::unique_ptr<JoinStepLogical> buildJoinStepLogical(
    SharedHeader left_header,
    SharedHeader right_header,
    const NameSet & outer_scope_columns,
    const JoinNode & join_node,
    const PlannerContextPtr & planner_context)
{
    JoinOperatorBuildContext build_context(join_node, left_header, right_header, planner_context);

    const auto & join_on_expression = join_node.getJoinExpression();
    auto join_expression_constant = tryExtractConstantFromConditionNode(join_on_expression);
    if (join_on_expression && join_on_expression->getNodeType() == QueryTreeNodeType::CONSTANT && !join_expression_constant.has_value())
    {
        throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION, "Wrong type {} of JOIN expression {}",
            join_on_expression->getResultType()->getName(), join_on_expression->formatASTForErrorMessage());
    }

    auto join_expression_node = getJoinExpressionFromNode(join_node);

    const auto & query_settings = build_context.planner_context->getQueryContext()->getSettingsRef();
    const auto & join_algorithms = query_settings[Setting::join_algorithm];

    UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *> changed_types;
    /// CROSS/PASTE JOIN: doesn't have expression
    if (join_expression_node == nullptr)
    {
        if (!isCrossOrComma(join_node.getKind()) && !isPaste(join_node.getKind()))
            throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION, "Missing join expression in {}", join_node.formatASTForErrorMessage());
    }
    /// USING
    else if (join_node.isUsingJoinExpression())
    {
        changed_types = buildJoinUsingCondition(join_expression_node, build_context);
    }
    /// JOIN ON non-constant expression
    else if (!join_expression_constant.has_value() || build_context.join_operator.strictness == JoinStrictness::Asof)
    {
        if (join_expression_node->getNodeType() != QueryTreeNodeType::FUNCTION)
            throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                "{} join expression expected function",
                join_node.formatASTForErrorMessage());

        bool use_general_join_planning = (isJoinAlgorithmEnabled(join_algorithms, JoinAlgorithm::HASH)
            || isJoinAlgorithmEnabled(join_algorithms, JoinAlgorithm::AUTO)) && query_settings[Setting::allow_general_join_planning];

        if (use_general_join_planning)
            buildDisjunctiveJoinConditionsGeneral(join_expression_node, build_context, join_algorithms);
        else
            buildDisjunctiveJoinConditions(join_expression_node, build_context);
    }
    else if (join_expression_constant.has_value())
    {
        const bool join_expression_value = *join_expression_constant;
        if (!join_expression_value)
        {
            auto actions_dag = build_context.expression_actions.getActionsDAG();
            auto nothing_type = make_intrusive<DataTypeNullable>(make_intrusive<DataTypeNothing>());
            auto null_column = nothing_type->createColumnConstWithDefaultValue(0);
            JoinActionRef null_action(&actions_dag->addColumn(std::move(null_column), nothing_type, "NULL"), build_context.expression_actions);
            build_context.join_operator.expression.push_back(null_action);
        }
    }

    const auto & query_context = planner_context->getQueryContext();
    const auto & settings = query_context->getSettingsRef();
    auto join_step = std::make_unique<JoinStepLogical>(
        left_header,
        right_header,
        std::move(build_context.join_operator),
        std::move(build_context.expression_actions),
        outer_scope_columns,
        changed_types,
        settings[Setting::join_use_nulls],
        JoinSettings(settings, query_context->getJoinAnalyzeMode()),
        SortingStep::Settings(settings));

    bool display_internal_aliases = settings[Setting::query_plan_display_internal_aliases];
    auto left_table_label = getQueryDisplayLabel(join_node.getLeftTableExpressionNode(), display_internal_aliases);
    auto right_table_label = getQueryDisplayLabel(join_node.getRightTableExpressionNode(), display_internal_aliases);
    join_step->setInputLabels(std::move(left_table_label), std::move(right_table_label));

    {
        const auto & query_params = query_context->getQueryParameters();
        if (auto it = query_params.find(CascadesParams::STAT_HINTS); it != query_params.end())
            join_step->setTableStatsHint(it->second);
    }

    if (shouldForbidReordering(build_context))
        join_step->setOptimized();

    return join_step;
}

static std::shared_ptr<const IKeyValueEntity> getEntityForLookup(const std::shared_ptr<const IDictionary> & dictionary)
{
    /// A lookup by a special key does not find the rows with an equal key, which a JOIN needs.
    if (dictionary->getSpecialKeyType() != DictionarySpecialKeyType::None)
        return nullptr;
    /// NOLINT(storage-cast): a dictionary, which the catalog never hands out behind a proxy.
    return std::dynamic_pointer_cast<const IKeyValueEntity>(dictionary);
}

/// The read of an `Alias` has resolved the target and checked the access. The lookup replaces the plan,
/// so there must be nothing but the renaming of the columns above the read.
static std::shared_ptr<const IKeyValueEntity> tryGetKeyValueStorageOfRead(const QueryPlan & plan)
{
    const auto * root = plan.getRootNode();
    if (!root || !typeid_cast<const ExpressionStep *>(root->step.get()) || root->children.size() != 1)
        return nullptr;

    const auto * read_step = root->children.front()->step.get();
    if (const auto * read_dictionary = typeid_cast<const ReadFromDictionaryStep *>(read_step))
        return getEntityForLookup(read_dictionary->getDictionary());
    if (const auto * read_storage = dynamic_cast<const SourceStepWithFilter *>(read_step))
    {
        /// The storage of a snapshot is a proxy if the table is loaded lazily.
        const auto storage = std::const_pointer_cast<IStorage>(read_storage->getStorageSnapshot()->storage.shared_from_this());
        return castStorage<const IKeyValueEntity>(storage, DeferredTable::Load);
    }
    return nullptr;
}

PreparedJoinStorage tryGetStorageInTableJoin(
    const QueryTreeNodePtr & table_expression, const QueryPlan & plan, const PlannerContextPtr & planner_context)
{
    StoragePtr storage;

    if (auto * table_node = table_expression->as<TableNode>())
        storage = table_node->getStorage();
    else if (auto * table_function = table_expression->as<TableFunctionNode>())
        storage = table_function->getStorage();
    else
        return {};

    PreparedJoinStorage result;
    const auto & table_expression_data = planner_context->getTableExpressionDataOrThrow(table_expression);
    /// `TableExpressionData` owns this mapping as a plain `std::unordered_map`, so copy the entries
    /// across allocators. The assignment copied them anyway.
    const auto & column_identifier_to_column_name = table_expression_data.getColumnIdentifierToColumnName();
    result.column_mapping.insert(column_identifier_to_column_name.begin(), column_identifier_to_column_name.end());

    result.storage_join = castStorage<StorageJoin>(storage, DeferredTable::Load);
    if (result.storage_join)
        return result;

    if (auto storage_dictionary = std::dynamic_pointer_cast<StorageDictionary>(storage))
    {
        /// This runs even if the right table is not read, e.g. for `CREATE VIEW`, so the access must be checked here.
        result.storage_key_value = getEntityForLookup(storage_dictionary->getDictionary(planner_context->getQueryContext()));
        if (result.storage_key_value)
            return result;
    }

    result.storage_key_value = castStorage<IKeyValueEntity>(storage, DeferredTable::Load);
    if (!result.storage_key_value && castStorage<StorageAlias>(storage, DeferredTable::Load))
        result.storage_key_value = tryGetKeyValueStorageOfRead(plan);
    if (result.storage_key_value)
        return result;

    return {};
}

}
