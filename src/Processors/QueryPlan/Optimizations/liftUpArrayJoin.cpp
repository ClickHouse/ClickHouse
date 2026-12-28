#include <Columns/ColumnConst.h>
#include <Columns/ColumnArray.h>
#include <Common/CurrentThread.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeNullable.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionsMiscellaneous.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ActionsDAGTraversal.h>
#include <Interpreters/ArrayJoinAction.h>

namespace DB::QueryPlanOptimizations
{

using NodeSet = UnorderedSetWithMemoryTracking<const ActionsDAG::Node *>;

static bool consumesArray(const ActionsDAG::Node & node)
{
    return node.type == ActionsDAG::ActionType::FUNCTION && !WhichDataType(node.result_type).isFunction()
        && std::ranges::any_of(node.children, [](const auto * child) { return isArray(child->result_type); });
}

/// A lambda with only constant captures can also be folded into a constant ColumnFunction.
/// Check the original body, before compilation hides individual operations.
static bool isSafeArrayLambda(const ActionsDAG::Node & lambda)
{
    if (!std::ranges::all_of(lambda.children, [](const auto * child) { return child->type == ActionsDAG::ActionType::COLUMN; }))
        return false;

    const ActionsDAG * body = nullptr;
    if (const auto * capture = typeid_cast<const FunctionCapture *>(lambda.function_base.get()))
        body = &capture->getActionsDAGForSemanticAnalysis();
    else if (const auto * constant = typeid_cast<const ColumnConst *>(lambda.column.get()))
    {
        const auto * function = typeid_cast<const ColumnFunction *>(&constant->getDataColumn());
        if (function && std::ranges::all_of(function->getCapturedColumns(), [](const auto & arg) { return arg.column->isConst(); }))
        {
            if (const auto * expression = typeid_cast<const FunctionExpression *>(function->getFunction().get()))
                body = &expression->getActionsDAGForSemanticAnalysis();
        }
    }

    if (!body)
        return false;
    for (const auto & node : body->getNodes())
    {
        if (!isNativeNumber(node.result_type) && !isString(node.result_type))
            return false;
        if (node.type == ActionsDAG::ActionType::INPUT || node.type == ActionsDAG::ActionType::COLUMN || node.type == ActionsDAG::ActionType::ALIAS)
            continue;
        if (node.type != ActionsDAG::ActionType::FUNCTION)
            return false;

        /// canThrow can fall back to a short-circuit heuristic. Restrict it to
        /// simple arithmetic, and handle ordinary integer conversions explicitly.
        const auto name = node.function_base->getName();
        if (node.children.size() == 1 && isNativeInteger(node.children.front()->result_type)
            && isNativeInteger(node.result_type) && name == "to" + node.result_type->getName())
            continue;
        if (name == "length" && node.children.size() == 1 && isString(node.children.front()->result_type))
            continue;
        /// Native negation wraps without throwing, unlike decimal negation.
        if (name == "negate" && node.children.size() == 1 && isNativeNumber(node.children.front()->result_type))
            continue;
        if ((name != "plus" && name != "minus" && name != "multiply") || node.functionCanThrow())
            return false;
    }
    return true;
}

static bool findProjectionToLift(const ArrayJoinStep & step, const ActionsDAG & dag, NodeSet & split_nodes, bool & filter_empty)
{
    const auto & columns = step.getColumns();
    if (step.getElementFilter() || columns.empty())
        return false;

    const auto & header = step.getInputHeaders().front();
    bool has_non_const_array = false;
    for (const auto & name : columns)
    {
        const auto & input = header->getByName(name);
        if (!getArrayJoinDataType(input.type))
            return false;
        if (const auto * constant = input.column ? typeid_cast<const ColumnConst *>(input.column.get()) : nullptr)
        {
            const auto * array = getArrayJoinColumnRawPtr(constant->getDataColumnPtr());
            if (!array || array->getData().empty())
                return false;
        }
        else
            has_non_const_array = true;
    }

    /// Keep validation of constant array sizes in ARRAY JOIN.
    if (!has_non_const_array && columns.size() > 1)
        return false;

    if (has_non_const_array)
    {
        if (dag.hasNonDeterministic())
            return false;
        /// Only move projections that can reduce an array before expansion.
        /// A standalone array projection would still need to be replicated.
        if (std::ranges::none_of(dag.getNodes(), [](const auto & node) { return consumesArray(node) && !isArray(node.result_type); }))
            return false;
    }

    if (dag.hasArrayJoin() || dag.hasStatefulFunctions() || dagContainsNonDeterministicFunction(dag))
        return false;

    auto is_joined_input = [&](const ActionsDAG::Node * node)
    {
        return node->type == ActionsDAG::ActionType::INPUT && std::ranges::find(columns, node->result_name) != columns.end();
    };

    /// LEFT ARRAY JOIN emits a default element even for empty arrays.
    /// Validate aligned lengths before evaluating a potentially throwing projection.
    const bool needs_filter = has_non_const_array && (!step.isLeft() || (columns.size() > 1 && !step.isUnaligned()));

    /// Leave short-circuit dependencies intact when the whole projection can move.
    const bool mixed = std::ranges::any_of(dag.getNodes(), [&](const auto & node)
    {
        return std::ranges::any_of(node.children, is_joined_input);
    });
    if (!mixed)
    {
        for (const auto & node : dag.getNodes())
            if (!is_joined_input(&node))
                split_nodes.insert(&node);
        filter_empty = needs_filter;
        return true;
    }

    /// In a mixed projection only lift eager paths. A joined element may guard
    /// a throwing expression, and extracting a shared branch can force its evaluation.
    NodeSet independent;
    auto is_short_circuit = [](const ActionsDAG::Node * node)
    {
        IFunctionBase::ShortCircuitSettings settings;
        return node->type == ActionsDAG::ActionType::FUNCTION && node->function_base->isShortCircuit(settings, node->children.size());
    };
    visitNodesPostOrder(dag.getOutputs(), [&](const ActionsDAG::Node * node)
    {
        if (is_joined_input(node)
            || !std::ranges::all_of(node->children, [&](const auto * child) { return independent.contains(child); }))
            return;

        independent.insert(node);
        /// Include scalar consumers like arraySort(...)[1] to avoid replicating the sorted array.
        if (consumesArray(*node)
            || (!WhichDataType(node->result_type).isFunction()
                && std::ranges::any_of(node->children, [&](const auto * child) { return split_nodes.contains(child); })))
            split_nodes.insert(node);
    }, is_short_circuit);

    /// Across a guard only lift a complete scalar result. A computed array
    /// could throw, and multiple arrays could fail length validation.
    for (const auto & node : dag.getNodes())
    {
        if (node.type != ActionsDAG::ActionType::FUNCTION)
            continue;
        const auto * operation = &node;
        const auto name = node.function_base->getName();
        if (name == "arrayElement" && node.children.size() == 2)
        {
            operation = node.children.front();
            const auto * index = node.children.back();
            if (operation->type != ActionsDAG::ActionType::FUNCTION
                || (operation->function_base->getName() != "arraySort" && operation->function_base->getName() != "arrayReverseSort")
                || index->type != ActionsDAG::ActionType::COLUMN || !isNativeInteger(index->result_type)
                || !index->column || !index->column->isConst() || index->column->getInt(0) == 0)
                continue;
        }
        else if (name != "arrayMin" && name != "arrayMax" && name != "arraySum" && name != "arrayAvg")
            continue;

        const auto & args = operation->children;
        if (args.size() != 1 && (args.size() != 2 || !isSafeArrayLambda(*args.front())))
            continue;
        const auto * input = args.back();
        if (input->type != ActionsDAG::ActionType::INPUT || is_joined_input(input))
            continue;
        const auto * array = typeid_cast<const DataTypeArray *>(input->result_type.get());
        if (!array)
            continue;
        /// Direct reductions handle nulls internally. Keep the original restrictions for lambdas and sorts.
        const auto & nested = array->getNestedType();
        const auto element = operation == &node && args.size() == 1 ? removeNullable(nested) : nested;
        if (isNativeNumber(element) || isString(element))
            split_nodes.insert(&node);
    }

    if (split_nodes.empty())
        return false;
    filter_empty = needs_filter;
    return true;
}

size_t tryLiftUpArrayJoin(QueryPlan::Node * parent_node, QueryPlan::Nodes & nodes, const Optimization::ExtraSettings & settings)
{
    if (parent_node->children.size() != 1)
        return 0;

    QueryPlan::Node * child_node = parent_node->children.front();

    auto & parent = parent_node->step;
    auto & child = child_node->step;
    auto * expression_step = typeid_cast<ExpressionStep *>(parent.get());
    auto * filter_step = typeid_cast<FilterStep *>(parent.get());
    auto * array_join_step = typeid_cast<ArrayJoinStep *>(child.get());

    if (!(expression_step || filter_step) || !array_join_step)
        return 0;

    /// The fused filter reads these too, so treat them like the joined columns.
    Names pinned_columns = array_join_step->getColumns();
    if (const auto & element_filter = array_join_step->getElementFilter())
        for (const auto & name : element_filter->getRequiredColumnsNames())
            pinned_columns.push_back(name);
    const auto & expression = expression_step ? expression_step->getExpression()
                                              : filter_step->getExpression();

    ContextPtr map_context;
    bool filter_empty = false;
    auto split_actions = [&]
    {
        NodeSet split_nodes;
        if (!expression_step || !findProjectionToLift(*array_join_step, expression, split_nodes, filter_empty))
            return expression.splitActionsBeforeArrayJoin(pinned_columns);

        /// mapKeys reads query settings when constructed. Keep the original plan without a query context.
        if (filter_empty && std::ranges::any_of(pinned_columns, [&](const auto & name)
            { return isMap(array_join_step->getInputHeaders().front()->getByName(name).type); }))
        {
            map_context = CurrentThread::tryGetQueryContext();
            if (!map_context)
            {
                filter_empty = false;
                return expression.splitActionsBeforeArrayJoin(pinned_columns);
            }
        }
        return expression.split(split_nodes, /*create_split_nodes_mapping=*/ false, /*avoid_duplicate_inputs=*/ true);
    }();

    /// No actions can be moved before ARRAY JOIN.
    if (split_actions.first.trivial())
        return 0;

    /// Add new expression step before ARRAY JOIN.
    /// Expression/Filter -> ArrayJoin -> Something
    auto & node = nodes.emplace_back();
    node.children.swap(child_node->children);
    child_node->children.emplace_back(&node);
    /// Expression/Filter -> ArrayJoin -> node -> Something

    if (filter_empty)
    {
        /// Keep this as a separate step so even throwing lambda bodies see
        /// only rows that survive the inner ARRAY JOIN.
        auto & filter = nodes.emplace_back();
        filter.children.swap(node.children);
        node.children.emplace_back(&filter);
        const auto & header = filter.children.front()->step->getOutputHeader();
        ActionsDAG actions(header->getColumnsWithTypeAndName());
        String filter_name = "__array_join_not_empty";
        while (header->has(filter_name))
            filter_name += '_';
        ActionsDAG::NodeRawConstPtrs arrays;
        for (const auto & name : pinned_columns)
        {
            const auto & input = actions.findInOutputs(name);
            /// Map keys share the join offsets and avoid padding or zipping the values.
            arrays.push_back(isMap(input.result_type)
                ? &actions.addFunction(FunctionFactory::instance().get("mapKeys", map_context), {&input}, {})
                : &input);
        }

        auto not_empty = FunctionFactory::instance().get("notEmpty", nullptr);
        if (array_join_step->isUnaligned() && arrays.size() > 1)
        {
            /// Any nonempty array produces rows. Check offsets without padding the arrays.
            for (auto & array : arrays)
                array = &actions.addFunction(not_empty, {array}, {});
            const auto & predicate = actions.addFunction(FunctionFactory::instance().get("or", nullptr), std::move(arrays), filter_name);
            actions.getOutputs().push_back(&predicate);
        }
        else
        {
            if (array_join_step->isLeft())
            {
                /// LEFT compares lengths after replacing empty arrays with one default element.
                auto to_single = FunctionFactory::instance().get("emptyArrayToSingle", nullptr);
                for (auto & array : arrays)
                    array = &actions.addFunction(to_single, {array}, {});
            }
            /// arrayZip checks equal offsets before notEmpty can discard a mismatched row.
            const auto & joined = arrays.size() == 1 ? *arrays.front()
                : actions.addFunction(FunctionFactory::instance().get("arrayZip", nullptr), std::move(arrays), {});
            actions.getOutputs().push_back(&actions.addFunction(not_empty, {&joined}, filter_name));
        }
        filter.step = std::make_unique<FilterStep>(header, std::move(actions), filter_name, /*remove_filter_column=*/ true);
    }

    node.step = std::make_unique<ExpressionStep>(node.children.at(0)->step->getOutputHeader(),
                                                 std::move(split_actions.first));
    node.step->setStepDescription(*parent);
    array_join_step->updateInputHeader(node.step->getOutputHeader());

    QueryPlanStepPtr new_step;
    if (expression_step)
        new_step = std::make_unique<ExpressionStep>(array_join_step->getOutputHeader(), std::move(split_actions.second));
    else
    {
        auto new_filter_step = std::make_unique<FilterStep>(array_join_step->getOutputHeader(), std::move(split_actions.second),
                                                            filter_step->getFilterColumnName(), filter_step->removesFilterColumn());
        new_filter_step->setOptimizeConstantColumnsAfterFilter(filter_step->getOptimizeConstantColumnsAfterFilter());
        new_step = std::move(new_filter_step);
    }

    new_step->setStepDescription(fmt::format("{} [split]", parent->getStepDescription()), settings.max_step_description_length);
    parent = std::move(new_step);
    return filter_empty ? 4 : 3;
}

}
