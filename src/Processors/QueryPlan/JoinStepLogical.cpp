#include <Columns/ColumnConst.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <DataTypes/IDataType.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>

#include <base/scope_guard.h>

#include <Common/JSONBuilder.h>
#include <Common/safe_cast.h>
#include <Common/typeid_cast.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Core/ColumnWithTypeAndName.h>

#include <Core/Joins.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <Core/Settings.h>

#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/getLeastSupertype.h>
#include <DataTypes/hasNullable.h>
#include <DataTypes/DataTypeTuple.h>

#include <Functions/FunctionFactory.h>
#include <Functions/ComparisonNames.h>
#include <Functions/FunctionsComparison.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/if.h>
#include <Functions/indexHint.h>
#include <Functions/isNotDistinctFrom.h>
#include <Functions/IsOperation.h>
#include <Functions/tuple.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/BoundJoinPredicate.h>
#include <Interpreters/ConstantJoin.h>
#include <Interpreters/Context.h>
#include <Interpreters/DirectJoinMergeTreeEntity.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/FullSortingMergeJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Processors/QueryPlan/BlockNestedLoopJoinStep.h>
#include <Processors/QueryPlan/BoundActions.h>
#include <Processors/QueryPlan/InequalityJoinStep.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinSpec.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/PasteJoin.h>
#include <Interpreters/JoinParameters.h>
#include <Interpreters/HashTablesStatistics.h>

#include <IO/Operators.h>

#include <Planner/PlannerJoins.h>
#include <Processors/QueryPlan/CreateSetAndFilterOnTheFlyStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/RelationStatisticsEstimator.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Transforms/JoiningTransform.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <QueryPipeline/QueryPipelineBuilder.h>

#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageJoin.h>

#include <Processors/QueryPlan/Optimizations/joinOrder.h>
#include <algorithm>
#include <memory>
#include <optional>
#include <ranges>
#include <stack>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <Common/StackWithMemoryTracking.h>

namespace
{
constexpr std::string_view join_dummy_result_name = "__join_result_dummy";
}
namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int INVALID_JOIN_ON_EXPRESSION;
    extern const int INCORRECT_DATA;
    extern const int ILLEGAL_COLUMN;
    extern const int SUPPORT_IS_DISABLED;
}

static std::optional<ASOFJoinInequality> operatorToAsofInequality(JoinConditionOperator op)
{
    switch (op)
    {
        case JoinConditionOperator::Less: return ASOFJoinInequality::Less;
        case JoinConditionOperator::LessOrEquals: return ASOFJoinInequality::LessOrEquals;
        case JoinConditionOperator::Greater: return ASOFJoinInequality::Greater;
        case JoinConditionOperator::GreaterOrEquals: return ASOFJoinInequality::GreaterOrEquals;
        default: return {};
    }
}

static void addToNullableIfNeeded(
    JoinExpressionActions & expression_actions,
    JoinKind join_kind,
    bool use_nulls,
    const NameSet & required_output_columns,
    ActionsDAG::NodeRawConstPtrs & actions_after_join,
    const UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *> & changed_types)
{
    auto to_nullable = FunctionFactory::instance().get("toNullable", nullptr);

    auto actions_dag = expression_actions.getActionsDAG();
    auto & outputs = actions_dag->getOutputs();
    outputs.clear();

    bool to_null_left = use_nulls && isRightOrFull(join_kind);
    bool to_null_right = use_nulls && isLeftOrFull(join_kind);
    for (const auto * node : actions_dag->getInputs())
    {
        if (!required_output_columns.contains(node->result_name) && node->result_name != join_dummy_result_name)
            continue;

        String original_name = node->result_name;

        /// The `changed_types` map is used to handle type changes occurred in `USING` clause
        if (auto it = changed_types.find(node->result_name); it != changed_types.end())
        {
            node = it->second;
        }

        JoinActionRef input_action(node, expression_actions);
        bool convert_to_nullable = (to_null_left && input_action.fromLeft()) || (to_null_right && input_action.fromRight());
        if (convert_to_nullable && removeLowCardinality(node->result_type)->canBeInsideNullable())
        {
            node = &actions_dag->addFunction(to_nullable, {node}, {});
        }

        if (node->result_name != original_name)
            node = &actions_dag->addAlias(*node, std::move(original_name));

        actions_after_join.push_back(node);
        outputs.push_back(node);
    }

    if (outputs.empty())
    {
        auto column_type = make_intrusive<DataTypeUInt8>();
        auto column = column_type->createColumnConst(0, 0);
        const auto * node = &actions_dag->addColumn(std::move(column), column_type, String(join_dummy_result_name));
        actions_after_join.push_back(node);
        outputs.push_back(node);
    }
}

JoinStepLogical::JoinStepLogical(
    SharedHeader left_header_,
    SharedHeader right_header_,
    JoinOperator join_operator_,
    JoinExpressionActions join_expression_actions_,
    const NameSet & required_output_columns_,
    const UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *> & changed_types,
    bool use_nulls_,
    JoinSettings join_settings_,
    SortingStep::Settings sorting_settings_)
    : expression_actions(std::move(join_expression_actions_))
    , join_operator(std::move(join_operator_))
    , join_settings(std::move(join_settings_))
    , sorting_settings(std::move(sorting_settings_))
{
    if (!changed_types.empty())
    {
        /// FIXME: do not reorder join with `using` clause
        optimized = true;
    }
    addToNullableIfNeeded(expression_actions, join_operator.kind, use_nulls_, required_output_columns_, actions_after_join, changed_types);
    updateInputHeaders({std::move(left_header_), std::move(right_header_)});
}

JoinStepLogical::JoinStepLogical(
    const SharedHeader & left_header_,
    const SharedHeader & right_header_,
    JoinOperator join_operator_,
    JoinExpressionActions join_expression_actions_,
    ActionsDAG::NodeRawConstPtrs actions_after_join_,
    JoinSettings join_settings_,
    SortingStep::Settings sorting_settings_)
    : expression_actions(std::move(join_expression_actions_))
    , join_operator(std::move(join_operator_))
    , join_settings(std::move(join_settings_))
    , sorting_settings(std::move(sorting_settings_))
{
    actions_after_join = std::move(actions_after_join_);
    updateInputHeaders({left_header_, right_header_});

#ifndef NDEBUG
    auto all_nodes_set = std::ranges::to<std::unordered_set>(
        expression_actions.getActionsDAG()->getNodes() | std::views::transform([](const auto & node) { return &node; }));
    for (const auto * node_after_join : actions_after_join)
    {
        if (!all_nodes_set.contains(node_after_join))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A node after join is not in the expression actions dag");
    }
#endif
}

UnorderedSetWithMemoryTracking<JoinTableSide> JoinStepLogical::typeChangingSides() const
{
    UnorderedSetWithMemoryTracking<JoinTableSide> result;
    for (const auto * node_after_join : actions_after_join)
    {
        if (node_after_join->type == ActionsDAG::ActionType::INPUT ||
            node_after_join->type == ActionsDAG::ActionType::COLUMN)
            continue;
        if (JoinActionRef(node_after_join, expression_actions).fromLeft())
            result.insert(JoinTableSide::Left);
        if (JoinActionRef(node_after_join, expression_actions).fromRight())
            result.insert(JoinTableSide::Right);
        if (result.size() == 2)
            break;
    }
    return result;
}

JoinStepLogical::~JoinStepLogical() = default;

QueryPipelineBuilderPtr JoinStepLogical::updatePipeline(QueryPipelineBuilders /* pipelines */, const BuildQueryPipelineSettings & /* settings */)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot execute JoinStepLogical, it should be converted physical step first");
}

void JoinStepLogical::describePipeline(FormatSettings & settings) const
{
    IQueryPlanStep::describePipeline(processors, settings);
}

static String formatJoinCondition(const VectorWithMemoryTracking<JoinActionRef> & predicates)
{
    return fmt::format("{}", fmt::join(predicates | std::views::transform([](const auto & x) { return x.getColumnName(); }), " AND "));
}

std::string_view joinTypePretty(JoinKind join_kind, JoinStrictness strictness)
{
    /*
     * Inner Join: ⋈ (Unicode U+22C8)
     * Left Outer Join: ⟕ (Unicode U+27D5)
     * Right Outer Join: ⟖ (Unicode U+27D6)
     * Full Outer Join: ⟗ (Unicode U+27D7)
     * Semi Join: ⋉ (Unicode U+22C9)
     * Right Semi Join: ⋊ (Unicode U+22CA)
     * Anti Join: ⋉̸ (Unicode U+22C9 U+0338)
     * Right Anti Join: ⋊̸ (Unicode U+22CA U+0338)
     * Cross Join: × (Unicode U+00D7)
     * Paste Join: ⟘ (Unicode U+27D8)
     */

    constexpr auto def_symb = "?";
    auto symbols = std::array{
        ///         Inner     Left            Right           Full      Cross    Comma      Paste
        std::array{"\u22C8", "\u27D5",       "\u27D6",       "\u27D7", "\u00D7", ",",      "\u27D8"},  /// All/Any
        std::array{"\u22C8", "\u22C9",       "\u22CA",       "\u22C8", def_symb, def_symb, def_symb},  /// Semi
        std::array{def_symb, "\u22C9\u0338", "\u22CA\u0338", def_symb, def_symb, def_symb, def_symb},  /// Anti
    };

    size_t row = 0;
    switch (strictness)
    {
        case JoinStrictness::Semi: row = 1; break;
        case JoinStrictness::Anti: row = 2; break;
        default: break;
    }
    size_t col = 0;
    switch (join_kind)
    {
        case JoinKind::Inner: col = 0; break;
        case JoinKind::Left: col = 1; break;
        case JoinKind::Right: col = 2; break;
        case JoinKind::Full: col = 3; break;
        case JoinKind::Cross: col = 4; break;
        case JoinKind::Comma: col = 5; break;
        case JoinKind::Paste: col = 6; break;
    }
    return symbols[row][col];
}

static std::string_view joinTypePretty(const JoinOperator & join_operator)
{
    return joinTypePretty(join_operator.kind, join_operator.strictness);
}

String JoinStepLogical::getReadableRelationName() const
{
    if (left_relation.name.empty() || right_relation.name.empty())
        return "";
    String right_name = right_relation.displayName();
    if (right_relation.composite)
        right_name = fmt::format("({})", right_name);
    return fmt::format("{} {} {}", left_relation.displayName(), joinTypePretty(join_operator), right_name);
}

void JoinStepLogical::swapInputs()
{
    auto inputs = getInputHeaders();
    chassert(inputs.size() == 2);

    /// TODO: any other checks that join sides can be swapped?

    if (join_operator.kind == JoinKind::Left)
        join_operator.kind = JoinKind::Right;
    else if (join_operator.kind == JoinKind::Right)
        join_operator.kind = JoinKind::Left;

    /// The slots of the inputs change before the headers: the header update checks one against the other.
    expression_actions.swapRelations();
    updateInputHeaders({inputs[1], inputs[0]});

    std::swap(left_relation, right_relation);
}

VectorWithMemoryTracking<std::pair<String, String>> JoinStepLogical::describeJoinProperties() const
{
    VectorWithMemoryTracking<std::pair<String, String>> description;

    auto readable_relation_name = getReadableRelationName();
    if (!readable_relation_name.empty())
        description.emplace_back("Join", std::move(readable_relation_name));

    if (imprecise_estimate)
        description.emplace_back("ResultRows", result_rows_estimation ? fmt::format("~~{}", result_rows_estimation.value()) : "unknown");
    else
        description.emplace_back("ResultRows", result_rows_estimation ? toString(result_rows_estimation.value()) : "unknown");

    description.emplace_back("Type", toString(join_operator.kind));
    description.emplace_back("Strictness", toString(join_operator.strictness));
    if (join_operator.set_operation != JoinSetOperation::None)
        description.emplace_back("Set operation", String(toString(join_operator.set_operation)));
    description.emplace_back("Locality", toString(join_operator.locality));
    description.emplace_back("Expression", formatJoinCondition(join_operator.expression));
    return description;
}

JoinEstimation JoinStepLogical::getEstimation() const
{
    return JoinEstimation{
        .output_rows = result_rows_estimation,
        .left_rows = left_relation.estimated_rows,
        .right_rows = right_relation.estimated_rows,
        .cost = estimated_cost,
        .selectivity = estimated_selectivity,
    };
}

void JoinStepLogical::describeActions(FormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;

    for (const auto & [name, value] : describeJoinProperties())
        settings.out << prefix << name << ": " << value << '\n';

    if (!settings.compact)
    {
        settings.out << prefix << "Expression:\n";

        auto actions_dag = expression_actions.getActionsDAG();
        ExpressionActions(actions_dag->clone()).describeActions(settings.out, prefix);

        settings.out << prefix << "Expression Sources:\n";

        for (const auto * input_ptr : actions_dag->getInputs())
            settings.out << prefix << JoinActionRef(input_ptr, expression_actions).dump() << "\n";
    }
}

void JoinStepLogical::describeActions(JSONBuilder::JSONMap & map) const
{
    for (const auto & [name, value] : describeJoinProperties())
        map.add(name, value);

    auto actions_dag = expression_actions.getActionsDAG()->clone();
    map.add("Actions", ExpressionActions(std::move(actions_dag)).toTree());
}

bool JoinStepLogical::canRemoveUnusedColumns() const
{
    return true;
}

/// The inputs with a name clash: a join condition reads the name, and the header of that side has it more than once.
/// The physical join finds its keys by name, so it cannot tell such columns apart, and they are not touched.
static UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> findInputsWithNameClash(
    const JoinOperator & join_operator, const JoinExpressionActions & expression_actions, const SharedHeaders & input_headers)
{
    const auto side_of = [&](const ActionsDAG::Node * input) -> size_t { return JoinActionRef(input, expression_actions).fromLeft() ? 0 : 1; };

    ActionsDAG::NodeRawConstPtrs conditions;
    for (const auto & join_action : join_operator.expression)
        conditions.push_back(join_action.getNode());
    for (const auto & join_action : join_operator.residual_filter)
        conditions.push_back(join_action.getNode());

    std::array<UnorderedSetWithMemoryTracking<std::string_view>, 2> clashing_names;
    for (const auto * node : findReachableNodes(conditions))
    {
        if (node->type != ActionsDAG::ActionType::INPUT)
            continue;

        const size_t side = side_of(node);
        if (std::ranges::count(*input_headers.at(side), node->result_name, &ColumnWithTypeAndName::name) > 1)
            clashing_names[side].insert(node->result_name);
    }

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> inputs;
    for (const auto * input : expression_actions.getActionsDAG()->getInputs())
        if (clashing_names[side_of(input)].contains(input->result_name))
            inputs.insert(input);

    return inputs;
}

static bool readsAnyOf(const ActionsDAG::Node * node, const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & inputs)
{
    return !inputs.empty() && anyReachableNode({node}, [&](const ActionsDAG::Node * child) { return inputs.contains(child); });
}

VectorWithMemoryTracking<size_t> JoinStepLogical::getOutputPositionsWithNameClash() const
{
    const auto name_clash_inputs = findInputsWithNameClash(join_operator, expression_actions, input_headers);

    VectorWithMemoryTracking<size_t> positions;
    const auto & outputs = expression_actions.getActionsDAG()->getOutputs();
    for (size_t position = 0; position < outputs.size(); ++position)
        if (readsAnyOf(outputs[position], name_clash_inputs))
            positions.push_back(position);

    return positions;
}

JoinStepLogical::UnneededColumnsPlan
JoinStepLogical::analyzeUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const
{
    const auto & actions_dag = *expression_actions.getActionsDAG();

    UnneededColumnsPlan plan;

    /// For JoinStepLogical, the output header maps directly to DAG outputs (no pass-throughs).
    const SetWithMemoryTracking<size_t> unneeded_positions_set(unneeded_output_positions.begin(), unneeded_output_positions.end());

    /// Columns with a name clash are not touched: the join keeps all the inputs of such a name and what it outputs of them.
    const auto name_clash_inputs = findInputsWithNameClash(join_operator, expression_actions, input_headers);

    ActionsDAG::NodeRawConstPtrs kept_output_nodes;
    const auto & dag_outputs = actions_dag.getOutputs();
    if (!unneeded_positions_set.empty() && *unneeded_positions_set.rbegin() >= dag_outputs.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Unneeded output position {} is out of range for the {} outputs of the join",
            *unneeded_positions_set.rbegin(), dag_outputs.size());
    for (size_t position = 0; position < dag_outputs.size(); ++position)
    {
        const auto * output_node = dag_outputs[position];
        /// Do not remove join_dummy_result from the outputs, because it was added to ensure at least one
        /// output column, so it is kept even when it is not required.
        if (!unneeded_positions_set.contains(position) || isDummyColumnOfThisStep(output_node) || readsAnyOf(output_node, name_clash_inputs))
            kept_output_nodes.push_back(output_node);
        else
            plan.dropped_output_positions.push_back(position);
    }

    /// Nothing is left to output, so a dummy column takes the place of the removed ones.
    plan.adds_dummy_output = kept_output_nodes.empty();

    /// The join conditions have to be computed whether or not anything reads them.
    for (const auto & join_action : join_operator.expression)
        plan.extra_pruning_roots.push_back(join_action.getNode());

    for (const auto & join_action : join_operator.residual_filter)
        plan.extra_pruning_roots.push_back(join_action.getNode());

    for (const auto * input : actions_dag.getInputs())
        if (name_clash_inputs.contains(input))
            plan.extra_pruning_roots.push_back(input);

    bool has_required_input_from_left = false;
    bool has_required_input_from_right = false;
    for (const auto * required_node : std::array{&kept_output_nodes, &plan.extra_pruning_roots})
    {
        for (const auto * node : *required_node)
        {
            const auto source_relations = JoinActionRef(node, expression_actions).getSourceRelations();
            has_required_input_from_left |= source_relations.test(0);
            has_required_input_from_right |= source_relations.test(1);
        }
    }

    /// Keep one input of a side that nothing else needs, so that the side does not lose every column. The first input
    /// of the side is taken: the inputs are not always all of the left side and then all of the right one, as an input
    /// added later, such as one consuming a column a side appended, comes after all the others.
    const auto & inputs = actions_dag.getInputs();
    const auto keep_first_input_of = [&](size_t side)
    {
        if (getInputHeaders().at(side)->empty())
            return;

        const auto it = std::ranges::find_if(inputs, [&](const auto * input)
        {
            const JoinActionRef ref(input, expression_actions);
            return side == 0 ? ref.fromLeft() : ref.fromRight();
        });

        if (it != inputs.end())
            plan.extra_pruning_roots.push_back(*it);
    };

    if (!has_required_input_from_left)
        keep_first_input_of(0);
    if (!has_required_input_from_right)
        keep_first_input_of(1);

    if (kept_output_nodes.empty() && plan.extra_pruning_roots.empty() && !plan.adds_dummy_output)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No required output nodes, actions_dag: {}", actions_dag.dumpDAG());

    /// What removeUnusedActions would keep. It folds constants before it collects the nodes to keep, and
    /// folding clears the children of a folded node, so stop at such a node to see the same set.
    /// ARRAY_JOIN is always a root there, and so is every input while inputs may not be removed.
    auto roots = kept_output_nodes;
    roots.insert(roots.end(), plan.extra_pruning_roots.begin(), plan.extra_pruning_roots.end());
    for (const auto & node : actions_dag.getNodes())
        if (node.isArrayJoin())
            roots.push_back(&node);
    const auto is_folded_constant = [](const ActionsDAG::Node * node) { return node->column && !node->children.empty(); };
    auto surviving_nodes = findReachableNodes(roots, is_folded_constant);

    /// What the join returns, `actions_after_join`, loses the values that do not survive, such as the input under a
    /// dropped alias. The join has to return a column still, so if none would survive, the first one stays.
    if (!plan.adds_dummy_output && !actions_after_join.empty()
        && std::ranges::none_of(actions_after_join, [&](const auto * action) { return surviving_nodes.contains(action); }))
    {
        plan.extra_pruning_roots.push_back(actions_after_join.front());
        roots.push_back(actions_after_join.front());
        surviving_nodes = findReachableNodes(roots, is_folded_constant);
    }

    plan.removes_any_action = surviving_nodes.size() < actions_dag.getNodes().size();

    if (!plan.removes_any_action && plan.dropped_output_positions.empty())
    {
        plan.unneeded_input_positions.resize(input_headers.size());
        return plan;
    }

    /// A column is needed when the input that reads it survives.
    for (const auto & side_inputs : expression_actions.inputsByRelation(input_headers))
    {
        VectorWithMemoryTracking<size_t> positions;
        for (size_t position = 0; position < side_inputs.size(); ++position)
            if (!side_inputs[position] || !surviving_nodes.contains(side_inputs[position]))
                positions.push_back(position);

        plan.unneeded_input_positions.push_back(std::move(positions));
    }

    return plan;
}

JoinStepLogical::UnneededInputPositions JoinStepLogical::getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const
{
    return analyzeUnneededColumns(unneeded_output_positions).unneeded_input_positions;
}

/// The nodes whose values the join returns. An `ALIAS` returns its argument, see `buildPhysicalJoinImpl`.
static UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> getReturnedNodes(const ActionsDAG::NodeRawConstPtrs & actions_after_join)
{
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> nodes(actions_after_join.begin(), actions_after_join.end());
    for (const auto * action : actions_after_join)
        if (action->type == ActionsDAG::ActionType::ALIAS)
            nodes.insert(action->children.at(0));
    return nodes;
}

JoinStepLogical::RemoveUnusedColumnsResult
JoinStepLogical::removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs)
{
    const auto plan = analyzeUnneededColumns(unneeded_output_positions);

    auto & actions_dag = *expression_actions.getActionsDAG();
    auto & dag_outputs = actions_dag.getOutputs();

    /// A dropped output goes away, and is erased from `actions_after_join` as well, unless an output that stays is the
    /// same node or is computed from it. The dropped positions are sorted, so one walk over the outputs finds them.
    const auto & dropped_positions = plan.dropped_output_positions;
    ActionsDAG::NodeRawConstPtrs new_actions_after_join = actions_after_join;
    ActionsDAG::NodeRawConstPtrs new_outputs;
    new_outputs.reserve(dag_outputs.size() - dropped_positions.size() + (plan.adds_dummy_output ? 1 : 0));
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> dropped_nodes;

    size_t next_dropped = 0;
    for (size_t position = 0; position < dag_outputs.size(); ++position)
    {
        const auto * output_node = dag_outputs[position];
        if (next_dropped < dropped_positions.size() && dropped_positions[next_dropped] == position)
        {
            ++next_dropped;
            dropped_nodes.insert(output_node);
            continue;
        }

        new_outputs.push_back(output_node);
    }

    /// The join still returns what a kept output reads: the output itself, or a node that it is computed from.
    const auto returned_nodes = getReturnedNodes(actions_after_join);
    const auto read_nodes = findReachableNodes(new_outputs, [&](const auto * node) { return returned_nodes.contains(node); });
    /// The argument of an `ALIAS` that nothing reads any more is returned itself.
    for (const auto * & action : new_actions_after_join)
        if (action->type == ActionsDAG::ActionType::ALIAS && !read_nodes.contains(action) && read_nodes.contains(action->children.at(0)))
            action = action->children.at(0);
    std::erase_if(new_actions_after_join, [&](const auto * action) { return dropped_nodes.contains(action) && !read_nodes.contains(action); });

    if (plan.adds_dummy_output)
    {
        auto column_type = make_intrusive<DataTypeUInt8>();
        auto column = column_type->createColumnConst(0, 0);
        const auto * node = &actions_dag.addColumn(std::move(column), column_type, String(join_dummy_result_name));
        new_actions_after_join.push_back(node);
        new_outputs.push_back(node);
        dag_outputs.push_back(node);
    }

    const bool changes_outputs = !dropped_positions.empty() || plan.adds_dummy_output;

    /// An input reading a column its side keeps stays, also where nothing needs it any more; one reading a
    /// column the side dropped goes. A column a side keeps beyond what the join reads, or appends, is
    /// consumed by an input of its own, so that it stops here.
    const auto inputs_by_side = expression_actions.inputsByRelation(input_headers);

    /// The slots of the kept inputs in the pruned headers: a header keeps the order of its remaining columns.
    JoinExpressionActions::InputSlots new_slots;
    std::array<ColumnsWithTypeAndName, 2> to_consume;
    std::array<size_t, 2> kept_counts{};
    for (size_t side = 0; side < 2; ++side)
    {
        const auto & old_header = *input_headers[side];
        const auto & pruned = inputs.at(side);

        VectorWithMemoryTracking<bool> kept(old_header.columns(), true);
        for (size_t position : pruned.dropped_positions)
            kept.at(position) = false;

        for (size_t position : pruned.dropped_positions)
            if (!std::ranges::binary_search(plan.unneeded_input_positions.at(side), position))
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The {} side of the join dropped column {}, which the join reads",
                    side == 0 ? "left" : "right", old_header.getByPosition(position).name);

        size_t & kept_count = kept_counts[side];
        for (size_t position = 0; position < old_header.columns(); ++position)
        {
            if (!kept[position])
                continue;

            if (const auto * input = inputs_by_side[side][position])
                new_slots[input] = {side, kept_count};
            ++kept_count;
        }

        for (size_t position = kept_count; position < pruned.header->columns(); ++position)
            to_consume[side].push_back(pruned.header->getByPosition(position));
    }

    auto required_nodes = new_outputs;
    required_nodes.insert(required_nodes.end(), plan.extra_pruning_roots.begin(), plan.extra_pruning_roots.end());

    const auto removed_any_action = std::invoke(
        [&]()
        {
            dag_outputs.swap(required_nodes);
            SCOPE_EXIT({ dag_outputs.swap(required_nodes); });
            /// The slots of the removed inputs go away before a new input can take the address of one of them.
            return expression_actions.removeUnusedActions(std::move(new_slots));
        });

    dag_outputs.swap(new_outputs);

    /// Removing the unused actions may remove a value the join returns without outputting it, such as the input under
    /// a dropped alias.
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> remaining_nodes;
    for (const auto & node : actions_dag.getNodes())
        remaining_nodes.insert(&node);
    std::erase_if(new_actions_after_join, [&](const auto * action) { return !remaining_nodes.contains(action); });
    actions_after_join = std::move(new_actions_after_join);

    for (size_t side = 0; side < 2; ++side)
        for (size_t i = 0; i < to_consume[side].size(); ++i)
            expression_actions.addInput(to_consume[side][i].name, to_consume[side][i].type, {side, kept_counts[side] + i});

    RemoveUnusedColumnsResult result;
    result.dropped_output_positions = dropped_positions;
    result.step_changed = changes_outputs || removed_any_action || !to_consume[0].empty() || !to_consume[1].empty()
        || !blocksHaveEqualStructure(*input_headers[0], *inputs[0].header)
        || !blocksHaveEqualStructure(*input_headers[1], *inputs[1].header);

    if (result.step_changed)
        updateInputHeaders({inputs[0].header, inputs[1].header});

    return result;
}

void JoinStepLogical::addPassThroughColumn(const ColumnWithTypeAndName & column, JoinTableSide side, size_t position)
{
    const auto * input = expression_actions.addInput(column.name, column.type, {side == JoinTableSide::Left ? 0uz : 1uz, position}).getNode();
    actions_after_join.push_back(input);
    expression_actions.getActionsDAG()->getOutputs().push_back(input);
}

void JoinStepLogical::permuteInputHeader(size_t side, SharedHeader header, const VectorWithMemoryTracking<size_t> & old_positions)
{
    const size_t columns = input_headers.at(side)->columns();
    if (old_positions.size() != columns || header->columns() != columns)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The new header [{}] of a join input is not a permutation of [{}]", header->dumpNames(), input_headers[side]->dumpNames());

    constexpr size_t no_position = std::numeric_limits<size_t>::max();
    VectorWithMemoryTracking<size_t> new_positions(columns, no_position);
    for (size_t position = 0; position < columns; ++position)
    {
        const size_t old_position = old_positions[position];
        if (old_position >= columns || new_positions[old_position] != no_position)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The new header [{}] of a join input is not a permutation of [{}]", header->dumpNames(), input_headers[side]->dumpNames());
        new_positions[old_position] = position;
    }

    auto slots = expression_actions.getInputSlots();
    for (auto & [input, slot] : slots)
        if (slot.relation == side)
            slot.position = new_positions.at(slot.position);

    expression_actions.rebindInputs(std::move(slots));
    updateInputHeader(std::move(header), side);
}

void JoinStepLogical::addInputToOutputs(const ActionsDAG::Node * input)
{
    if (input->type != ActionsDAG::ActionType::INPUT
        || std::ranges::find(expression_actions.getActionsDAG()->getInputs(), input) == expression_actions.getActionsDAG()->getInputs().end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} is not an input of the join", input->result_name);

    actions_after_join.push_back(input);
    expression_actions.getActionsDAG()->getOutputs().push_back(input);
}

void JoinStepLogical::updateOutputHeader()
{
    /// A header update keeps the slots of the inputs, so each column must be where its input reads it.
    /// A change of the layout of an input comes with the new slots, see `permuteInputHeader`.
    expression_actions.checkInputSlots(input_headers);

    auto actions_dag = expression_actions.getActionsDAG();
    Block header(actions_dag->getResultColumns());

    for (auto & column : header)
    {
        if (!column.column)
            column.column = column.type->createColumn();
    }

    if (!header.columns())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Output header is empty, actions_dag: {}", actions_dag->dumpDAG());

    /// Materialize constant columns because we need a non-constant dummy column as result
    const auto & outputs = actions_dag->getOutputs();
    for (const auto * node : outputs)
    {
        if (isDummyColumnOfThisStep(node))
        {
            materializeBlockInplace(header);
            break;
        }
    }

    output_header = std::make_shared<const Block>(std::move(header));
}

bool JoinStepLogical::isDummyResultColumn(const ActionsDAG::Node & node)
{
    return node.result_name == join_dummy_result_name;
}

bool JoinStepLogical::isDummyColumnOfThisStep(const ActionsDAG::Node * node) const
{
    return isDummyResultColumn(*node) && JoinActionRef(node, expression_actions).fromNone();
}

JoinStepLogicalLookup::JoinStepLogicalLookup(QueryPlan child_plan_, PreparedJoinStorage prepared_join_storage_, bool use_nulls_)
    : ISourceStep(child_plan_.getCurrentHeader())
    , prepared_join_storage(std::move(prepared_join_storage_))
    , child_plan(std::move(child_plan_))
    , use_nulls(use_nulls_)
{
}

void JoinStepLogicalLookup::initializePipeline(QueryPipelineBuilder & pipeline_builder, const BuildQueryPipelineSettings & build_pipeline_settings)
{
    QueryPlanOptimizationSettings optimization_settings({}, {}, {}, {}, {});
    pipeline_builder = std::move(*child_plan.buildQueryPipeline(optimization_settings, build_pipeline_settings, /* do_optimize */ false));
}

QueryPlanRawPtrs JoinStepLogicalLookup::getChildPlans(bool /*for_explain*/)
{
    return {&child_plan};
}

QueryPlanRawPtrs JoinStepLogicalLookup::getBuiltChildPlans()
{
    /// The plan is held, not built on demand, so observing it costs nothing.
    return {&child_plan};
}

void JoinStepLogicalLookup::optimize(const QueryPlanOptimizationSettings & optimization_settings)
{
    if (optimized)
        return;
    optimized = true;
    auto child_optimization_settings = optimization_settings;
    /// It builds a plan of the whole query, while the child plan is only a part of it.
    child_optimization_settings.query_plan_with_parallel_replicas_builder = nullptr;
    child_plan.optimize(child_optimization_settings);
}

/// Splitting `a AND b` into separate conditions loses the boolean conversion `AND` applied to each
/// side, so a non-boolean one has to be converted explicitly to read the same way.
static JoinActionRef toBoolIfNeeded(JoinActionRef condition)
{
    const auto & condition_type = condition.getType();
    if (WhichDataType(removeNullable(condition_type)).isUInt8())
        return condition;

    DataTypePtr bool_type = make_intrusive<DataTypeUInt8>();
    if (isNullableOrLowCardinalityNullable(condition_type))
        bool_type = makeNullable(bool_type);

    return JoinActionRef::transform({condition}, [&bool_type](auto & dag, auto && nodes)
    {
        return &dag.addBooleanCondition(*nodes.at(0), bool_type, nullptr);
    });
}

/// If side is not specified, check if filter can be executed after JOIN itself.
static bool canPushDownFromOn(const JoinOperator & join_operator, std::optional<JoinTableSide> side = {})
{
    switch (join_operator.strictness)
    {
        case JoinStrictness::Any:
            /// We cannot push down to either side for ANY JOIN.
            /// Let's say we have LEFT ANY JOIN:
            /// 1. If we push down filter to the right side,
            /// we may filter out rows that would otherwise match the left side rows,
            /// resulting in different join results.
            /// 2. If we push down filter to the left side,
            /// we may filter out rows that should be included in the join result
            /// with defaults or NULLs.
            return false;
        case JoinStrictness::All:
        {
            /// Filter pushdown for PASTE JOIN is *disabled* to preserve positional alignment
            bool is_suitable_kind = join_operator.kind == JoinKind::Inner
                || join_operator.kind == JoinKind::Cross
                || join_operator.kind == JoinKind::Comma
                || (side == JoinTableSide::Left && join_operator.kind == JoinKind::Right)
                || (side == JoinTableSide::Right && join_operator.kind == JoinKind::Left);

            return is_suitable_kind;
        }
        case JoinStrictness::Semi:
            /// We can push down to both sides for LEFT SEMI and RIGHT SEMI joins
            return side.has_value();
        case JoinStrictness::Anti:
            /// We can push down to only to opposite sides for LEFT ANTI and RIGHT ANTI joins
            /// See https://github.com/ClickHouse/ClickHouse/issues/93483
            return (side == JoinTableSide::Left && join_operator.kind == JoinKind::Right)
                || (side == JoinTableSide::Right && join_operator.kind == JoinKind::Left);
        default:
            /// TODO: Support RightAny strictness?
            return false;
    }
}

using NameViewToNodeMapping = UnorderedMapWithMemoryTracking<std::string_view, const ActionsDAG::Node *>;


struct JoinPlanningContext
{
    NameViewToNodeMapping actions_after_join_map;
    bool is_storage_join{};
    /// Per-side column statistics of the join inputs, keyed by input header column name.
    /// Filled only when the InequalityJoin key condition choice needs them; empty otherwise.
    UnorderedMapWithMemoryTracking<String, ColumnStats> left_column_stats;
    UnorderedMapWithMemoryTracking<String, ColumnStats> right_column_stats;
    bool is_prebuilt_hash_join{};
};

/// The comparison functions compare `FixedString` with `String` as if the shorter value were padded with zero bytes,
/// so values that differ only in trailing zero bytes are equal (`toFixedString('a', 3) = 'a'`). The cast to the common
/// type `String` drops the trailing zero bytes of the `FixedString` operand; the `String` operand needs the same
/// normalization, otherwise the keys would order `'a'` before `'a\0\0'` where the operator sees a tie.
/// The same holds for the elements of tuples, see `hasAlignedStringVsFixedStringElement`: this trims every `String`
/// it finds in `node`. A rebuilt tuple loses its element names, so the caller casts the result to the common type.
static const ActionsDAG::Node * addTrimZeroBytes(ActionsDAG & dag, const ActionsDAG::Node * node, const DataTypePtr & other_type)
{
    if (!hasAlignedStringVsFixedStringElement(node->result_type, other_type))
        return node;

    const auto & factory = FunctionFactory::instance();
    if (!isTuple(removeNullable(node->result_type)))
    {
        auto string_type = make_intrusive<DataTypeString>();
        const auto & zero_byte = dag.addColumn(string_type->createColumnConst(1, String(1, '\0')), string_type, "'\\0'_String");
        return &dag.addFunction(factory.get("trimRight", nullptr), {node, &zero_byte}, {});
    }

    const bool is_nullable = node->result_type->isNullable();
    const auto * tuple_node = is_nullable ? &dag.addFunction(factory.get("assumeNotNull", nullptr), {node}, {}) : node;

    const auto other_tuple_type = removeLowCardinalityAndNullable(other_type);
    const auto & other_elements = assert_cast<const DataTypeTuple &>(*other_tuple_type).getElements();
    auto index_type = make_intrusive<DataTypeUInt64>();
    ActionsDAG::NodeRawConstPtrs elements;
    for (size_t i = 0; i < other_elements.size(); ++i)
    {
        const auto & index = dag.addColumn(index_type->createColumnConst(1, i + 1), index_type, fmt::format("{}_UInt64", i + 1));
        const auto & element = dag.addFunction(factory.get("tupleElement", nullptr), {tuple_node, &index}, {});
        elements.push_back(addTrimZeroBytes(dag, &element, other_elements[i]));
    }

    const auto * result = &dag.addFunction(std::make_shared<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionTuple>()), elements, {});
    if (!is_nullable)
        return result;

    /// A NULL tuple stays NULL.
    const auto & is_null = dag.addFunction(factory.get("isNull", nullptr), {node}, {});
    return &dag.addFunction(
        createInternalFunctionIfOverloadResolver(/*use_variant_as_common_type=*/ false, /*allow_lossy_numeric_supertype=*/ false, /*use_low_cardinality_optimisation=*/ false),
        {&is_null, node, result},
        {});
}

/** Convert the operands of an equality (or ASOF inequality) predicate in the JOIN ON section to a common type.
  * `allow_conversion_to_subtype` enables the fallback described in `JoinCommon::tryGetCommonSubtypeForJoinKeys`.
  * It is not applicable to null-safe comparisons, because there NULL matches NULL,
  * and to ASOF inequalities, because there the order of the values matters, not only their equality.
  */
static void predicateOperandsToCommonType(
    JoinActionRef & left_node,
    JoinActionRef & right_node,
    const JoinSettings & join_settings,
    const JoinPlanningContext & planning_context,
    bool allow_conversion_to_subtype)
{
    const auto & left_type = left_node.getType();
    const auto & right_type = right_node.getType();

    if (!join_settings.allow_dynamic_type_in_join_keys)
    {
        bool is_left_key_dynamic = hasDynamicType(left_type);
        bool is_right_key_dynamic = hasDynamicType(right_type);

        if (is_left_key_dynamic || is_right_key_dynamic)
        {
            throw DB::Exception(
                ErrorCodes::ILLEGAL_COLUMN,
                "JOIN on keys with Dynamic type is not supported: key {} has type {}. In order to use this key in JOIN you should cast it to any other type",
                is_left_key_dynamic ? left_node.getColumnName() : right_node.getColumnName(),
                is_left_key_dynamic ? left_type->getName() : right_type->getName());
        }
    }

    if (left_type->equals(*right_type))
        return;

    DataTypePtr common_type;
    bool cast_to_subtype = false;
    try
    {
        common_type = promoteBoolForComparison(getLeastSupertype(DataTypes{left_type, right_type}), {left_type, right_type});
    }
    catch (Exception & ex)
    {
        if (allow_conversion_to_subtype)
        {
            if (auto subtype = JoinCommon::tryGetCommonSubtypeForJoinKeys(left_type, right_type))
            {
                /// A converted key must report a NULL at the top level; see `removeNullableInsideTuple`.
                subtype = JoinCommon::removeNullableInsideTuple(promoteBoolForComparison(subtype, {left_type, right_type}));

                /// The `Join` table engine holds a hash table prebuilt over the original key columns, and its reuse
                /// path cannot remap a key rewritten to a derived expression (see `chooseJoinAlgorithm`). The fallback
                /// applies only when the storage key itself is the subtype, so that only the probe side is converted.
                /// The comparison ignores the `LowCardinality` and `Nullable` wrappers, same as `JoinCommon::checkTypesOfKeys`:
                /// the hash table serves a probe key that differs from the build key only in these wrappers as is.
                if (!planning_context.is_prebuilt_hash_join || removeNullable(recursiveRemoveLowCardinality(right_type))->equals(*subtype))
                    common_type = makeNullable(subtype);
            }
        }

        if (!common_type)
        {
            ex.addMessage("JOIN cannot infer common type in ON section for keys. Left key '{}' type {}. Right key '{}' type {}",
                left_node.getColumnName(), left_type->getName(),
                right_node.getColumnName(), right_type->getName());
            throw;
        }
        cast_to_subtype = true;
    }

    auto cast_transform = [&common_type, &planning_context, cast_to_subtype](auto & dag, auto && nodes)
    {
        auto arg = nodes.at(0);
        /// The nodes in `actions_after_join_map` are plain `CAST`s (from `buildJoinUsingCondition`),
        /// which wrap the values that are out of the range of the target type instead of turning them into NULL,
        /// so they cannot be reused as the key conversions for the subtype fallback.
        if (cast_to_subtype)
            return &dag.addAccurateCastOrNull(*arg, common_type, {}, nullptr);
        auto mapped_it = planning_context.actions_after_join_map.find(arg->result_name);
        /// By name: a cast into Bool equals one into UInt8, but it maps 2 to true.
        if (mapped_it != planning_context.actions_after_join_map.end() && mapped_it->second->result_type->getName() == common_type->getName())
            return mapped_it->second;
        return &dag.addCast(*arg, common_type, {}, nullptr);
    };

    /// The trim goes before the cast: it rebuilds a tuple without its element names, and the cast restores them.
    auto trim_transform = [](const DataTypePtr & other_type)
    {
        return [&other_type](ActionsDAG & dag, auto && nodes) { return addTrimZeroBytes(dag, nodes.at(0), other_type); };
    };

    if (!cast_to_subtype && hasAlignedStringVsFixedStringElement(left_type, right_type))
        left_node = JoinActionRef::transform({left_node}, trim_transform(right_type));
    if (!left_node.getType()->equals(*common_type))
        left_node = JoinActionRef::transform({left_node}, cast_transform);

    if (planning_context.is_prebuilt_hash_join)
    {
        /// A `Join` table engine keeps the key declared by its storage. Under the subtype fallback
        /// the check above guarantees that a prebuilt hash table uses the subtype modulo the
        /// `LowCardinality` and `Nullable` wrappers, so its key must not be rewritten at all.
        /// The same holds for the zero-byte normalization: the hash table is already built over the raw keys.
        if (!cast_to_subtype && !right_type->equals(*removeNullableOrLowCardinalityNullable(common_type)))
            right_node = JoinActionRef::transform({right_node}, cast_transform);
    }
    else if (planning_context.is_storage_join
        && (!cast_to_subtype || removeNullable(recursiveRemoveLowCardinality(right_type))->equals(*removeNullable(common_type))))
    {
        /// A direct dictionary lookup accepts its declared key type for an ordinary promotion or
        /// a subtype fallback where only the probe needs an accurate conversion. In particular,
        /// a nullable probe key does not require converting the dictionary key to `Nullable`,
        /// which would turn it into a derived expression and disable the direct algorithm.
        if (!removeNullable(recursiveRemoveLowCardinality(right_type))->equals(*removeNullable(common_type)))
            right_node = JoinActionRef::transform({right_node}, cast_transform);
    }
    else
    {
        if (!cast_to_subtype && hasAlignedStringVsFixedStringElement(right_type, left_type))
            right_node = JoinActionRef::transform({right_node}, trim_transform(left_type));
        if (!right_node.getType()->equals(*common_type))
            right_node = JoinActionRef::transform({right_node}, cast_transform);
    }
}

/// Under `join_use_nulls`, a right column selected from a LEFT or FULL JOIN is output through `toNullable(x)`
/// (see `addToNullableIfNeeded`). When that column is also a join key, joining on the `Nullable` node makes
/// it the single right column that is both the key and the output, which the join restores from the left
/// key. Joining on the plain input instead leaves the `Nullable` wrapper as a payload column next to the
/// key: a whole extra column where the join keeps keys only in its arena, and a second count of the same
/// bytes toward the spill threshold where it saves the key columns too.
static void preferNullableRightKey(JoinActionRef & right_node, const JoinPlanningContext & planning_context)
{
    /// The `Join` engine and a dictionary are looked up by the key they declare.
    if (planning_context.is_storage_join || planning_context.is_prebuilt_hash_join)
        return;

    const auto * input = right_node.getNode();
    if (input->type != ActionsDAG::ActionType::INPUT)
        return;

    auto it = planning_context.actions_after_join_map.find(input->result_name);
    if (it == planning_context.actions_after_join_map.end())
        return;

    const auto * to_nullable = it->second;
    if (to_nullable->type != ActionsDAG::ActionType::FUNCTION || to_nullable->children.size() != 1
        || to_nullable->children.front() != input || to_nullable->function_base->getName() != "toNullable")
        return;

    right_node = JoinActionRef::transform({right_node}, [to_nullable](auto &, auto &&) { return to_nullable; });
}

/// A null-safe key `a` as two plain keys, `isNull(a)` and `if(isNull(a), d, assumeNotNull(a))`, with `d` the default value
/// of the nested type. NULL matches NULL through the `isNull` key, and the value key is not nullable, so the join skips
/// no row for it, and a fixed-width key stays fixed-width instead of being serialized in a tuple.
static std::pair<JoinActionRef, JoinActionRef> splitNullSafeKey(const JoinActionRef & key)
{
    const auto value_type = removeLowCardinalityAndNullable(key.getType());
    auto is_null = JoinActionRef::transform({key}, JoinActionRef::AddFunction(FunctionFactory::instance().get("isNull", nullptr)));
    auto value = JoinActionRef::transform(
        {is_null, key},
        [&value_type](ActionsDAG & dag, ActionsDAG::NodeRawConstPtrs nodes)
        {
            const auto & default_value
                = dag.addColumn(value_type->createColumnConstWithDefaultValue(1), value_type, "__null_safe_key_default_" + value_type->getName());
            const auto & not_null = dag.addFunction(FunctionFactory::instance().get("assumeNotNull", nullptr), {nodes[1]}, {});
            return &dag.addFunction(
                createInternalFunctionIfOverloadResolver(/*use_variant_as_common_type=*/ false, /*allow_lossy_numeric_supertype=*/ false, /*use_low_cardinality_optimisation=*/ false),
                {nodes[0], &default_value, &not_null},
                {});
        });
    return {std::move(is_null), std::move(value)};
}

/// An equality key before it is added to a join clause.
struct JoinKey
{
    JoinActionRef lhs;
    JoinActionRef rhs;
    bool null_safe_comparison;
    /// A null-safe comparison of nullable keys, which is either split or wrapped in a tuple.
    bool null_safe_nullable;
};

/// The bytes a key takes in the packed fixed-width hash key of `HashJoin`, which joins on the nested values of `Nullable`
/// keys; std::nullopt for a key without a fixed width. A `LowCardinality` column is not fixed-width, but the split key
/// is: its value is the full column `if` returns.
static std::optional<size_t> getFixedKeyWidth(const JoinKey & key)
{
    const auto & type = key.lhs.getType();
    if (!key.null_safe_nullable && type->lowCardinality())
        return std::nullopt;

    const auto value_type = removeLowCardinalityAndNullable(type);
    if (!value_type->isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion())
        return std::nullopt;
    return value_type->getSizeOfValueInMemory();
}

/// `HashJoin` packs the keys of a clause into one fixed-width key only if all of them are fixed-width and fit into
/// `HashJoin::max_packed_keys_bytes` together, otherwise it hashes their serialized values. A split null-safe key adds the
/// byte of `isNull`, so it pays off only if every key of the clause still fits: a split that does not escape the
/// serialized path only adds work, and `if` copies a `String` value. A tuple is never fixed-width, so either every
/// null-safe key of the clause is split or none is.
///
/// A null-safe key of a compound nested type, which only a function like `if` produces under `Nullable`, is not
/// fixed-width and keeps the tuple: the hash join compares nested values with the bytes under their NULLs, which `if`
/// over a tuple does not reset, so equal NULLs would hash differently. `Nothing` has no value either.
static bool shouldSplitNullSafeKeys(const VectorWithMemoryTracking<JoinKey> & keys)
{
    bool has_null_safe_nullable_key = false;
    size_t keys_bytes = 0;
    for (const auto & key : keys)
    {
        const auto width = getFixedKeyWidth(key);
        if (!width)
            return false;

        keys_bytes += *width;
        if (key.null_safe_nullable)
        {
            has_null_safe_nullable_key = true;
            keys_bytes += 1;
        }
    }
    return has_null_safe_nullable_key && keys_bytes <= HashJoin::max_packed_keys_bytes;
}

/// One disjunct of `ON` by the nodes of the join expression. The columns get their positions later, when the pre-join
/// actions are built.
struct JoinClauseNodes
{
    struct Key
    {
        const ActionsDAG::Node * left = nullptr;
        const ActionsDAG::Node * right = nullptr;
        bool null_safe = false;
    };

    struct RuntimeFilter
    {
        SharedRuntimeFilterDescriptor descriptor;
        const ActionsDAG::Node * right_key = nullptr;
    };

    VectorWithMemoryTracking<Key> keys;
    const ActionsDAG::Node * left_condition = nullptr;
    const ActionsDAG::Node * right_condition = nullptr;
    VectorWithMemoryTracking<RuntimeFilter> runtime_filters;
};

/// Adds the filters of the equality `original_left = original_right` to the clause, which compares the right side as
/// `right_key`. Another equality can compare the same right column after another conversion.
static void addRuntimeFiltersOfKey(
    JoinClauseNodes & clause,
    const VectorWithMemoryTracking<SharedRuntimeFilterDescriptor> & descriptors,
    const JoinActionRef & original_left,
    const JoinActionRef & original_right,
    const JoinActionRef & right_key,
    bool is_key_converted)
{
    for (const auto & descriptor : descriptors)
    {
        if (descriptor.build_key_name != original_right.getColumnName() || descriptor.probe_key_name != original_left.getColumnName())
            continue;

        /// The condition can repeat the equality.
        const bool is_added = std::ranges::contains(
            clause.runtime_filters, descriptor.filter_key,
            [](const auto & filter) -> const String & { return filter.descriptor.filter_key; });
        if (is_added)
            continue;

        auto & filter = clause.runtime_filters.emplace_back(descriptor, right_key.getNode());
        if (is_key_converted)
            filter.descriptor.common_type = right_key.getType();
    }
}

static bool addJoinPredicatesToClause(VectorWithMemoryTracking<JoinActionRef> & predicates, JoinClauseNodes & clause,
    VectorWithMemoryTracking<JoinActionRef> & used_expressions, const JoinSettings & join_settings, const JoinPlanningContext & planning_context,
    const VectorWithMemoryTracking<SharedRuntimeFilterDescriptor> & shared_runtime_filter_descriptors)
{
    VectorWithMemoryTracking<JoinActionRef> new_predicates;
    VectorWithMemoryTracking<JoinKey> keys;

    for (auto & pred : predicates)
    {
        auto [predicate_op, lhs, rhs] = pred.asBinaryPredicate();
        if (predicate_op != JoinConditionOperator::Equals && predicate_op != JoinConditionOperator::NullSafeEquals)
        {
            new_predicates.emplace_back(std::move(pred));
            continue;
        }

        if (lhs.fromRight() && rhs.fromLeft())
            std::swap(lhs, rhs);
        else if (!lhs.fromLeft() || !rhs.fromRight())
        {
            new_predicates.emplace_back(std::move(pred));
            continue;
        }

        bool null_safe_comparison = JoinConditionOperator::NullSafeEquals == predicate_op;
        const auto original_lhs = lhs;
        const auto original_rhs = rhs;
        predicateOperandsToCommonType(
            lhs, rhs, join_settings, planning_context, /* allow_conversion_to_subtype= */ !null_safe_comparison);
        const bool is_rhs_converted = rhs.getNode() != original_rhs.getNode();
        if (!null_safe_comparison)
            preferNullableRightKey(rhs, planning_context);

        /// We applied predicate, do not add it to residual conditions; the keys are added below, once the clause is known.
        bool null_safe_nullable = null_safe_comparison && isNullableOrLowCardinalityNullable(lhs.getType())
            && isNullableOrLowCardinalityNullable(rhs.getType());
        if (!null_safe_comparison)
            addRuntimeFiltersOfKey(
                clause, shared_runtime_filter_descriptors, original_lhs, original_rhs, rhs, is_rhs_converted);
        keys.push_back({std::move(lhs), std::move(rhs), null_safe_comparison, null_safe_nullable});
    }

    /// Keep the tuple for `StorageJoin` and key-value storages: a split key would probe the prebuilt table
    /// with a derived key.
    const bool split_null_safe_keys = !planning_context.is_storage_join && shouldSplitNullSafeKeys(keys);
    for (auto & [lhs, rhs, null_safe_comparison, null_safe_nullable] : keys)
    {
        if (null_safe_nullable && split_null_safe_keys)
        {
            auto [lhs_null, lhs_value] = splitNullSafeKey(lhs);
            auto [rhs_null, rhs_value] = splitNullSafeKey(rhs);
            /// The value key goes first: merge joins skip runs of rows only by the first key, and `isNull` is constant on non-NULL rows.
            clause.keys.push_back({lhs_value.getNode(), rhs_value.getNode(), /*null_safe=*/ false});
            used_expressions.insert(used_expressions.end(), {lhs_value, rhs_value});
            lhs = std::move(lhs_null);
            rhs = std::move(rhs_null);
            null_safe_comparison = false;
        }
        else if (null_safe_nullable)
        {
            /**
                * In case of null-safe comparison (a IS NOT DISTINCT FROM b),
                * we need to wrap keys with a non-nullable type.
                * The type `tuple` can be used for this purpose,
                * because value tuple(NULL) is not NULL itself (moreover it has type Tuple(Nullable(T) which is not Nullable).
                * Thus, join algorithm will match keys with values tuple(NULL).
                * Example:
                *   SELECT * FROM t1 JOIN t2 ON t1.a <=> t2.b
                * This will be semantically transformed to:
                *   SELECT * FROM t1 JOIN t2 ON tuple(t1.a) == tuple(t2.b)
                */

            JoinActionRef::AddFunction wrap_nullsafe_function(std::make_shared<FunctionTuple>());
            lhs = JoinActionRef::transform({lhs}, wrap_nullsafe_function);
            rhs = JoinActionRef::transform({rhs}, wrap_nullsafe_function);
        }

        clause.keys.push_back({lhs.getNode(), rhs.getNode(), null_safe_comparison});
        used_expressions.push_back(lhs);
        used_expressions.push_back(rhs);
    }

    predicates = std::move(new_predicates);

    return !keys.empty();
}

/// An inequality (`<`, `<=`, `>`, `>=`) between an expression over the left table and an
/// expression over the right table, normalized so that the left operand comes from the left
/// table; std::nullopt when the condition has a different shape.
static std::optional<std::tuple<JoinConditionOperator, JoinActionRef, JoinActionRef>> tryGetInequalityBetweenTables(const JoinActionRef & condition)
{
    auto [predicate_op, lhs, rhs] = condition.asBinaryPredicate();
    if (predicate_op != JoinConditionOperator::Less && predicate_op != JoinConditionOperator::LessOrEquals
        && predicate_op != JoinConditionOperator::Greater && predicate_op != JoinConditionOperator::GreaterOrEquals)
        return {};

    if (lhs.fromRight() && rhs.fromLeft())
    {
        predicate_op = reverseInequalityOperator(predicate_op);
        std::swap(lhs, rhs);
    }
    else if (!lhs.fromLeft() || !rhs.fromRight())
        return {};

    return {{predicate_op, std::move(lhs), std::move(rhs)}};
}

/// Two inequality conditions extracted from the JOIN ON expression for the InequalityJoin algorithm,
/// in the query orientation.
struct InequalityJoinPlanDescription
{
    /// The nodes of the join expression that compute the keys.
    ActionsDAG::NodeRawConstPtrs key_nodes_left;
    ActionsDAG::NodeRawConstPtrs key_nodes_right;
    std::array<JoinConditionOperator, 2> operators = {};
};

/// Whether SQL comparison of the type diverges from the `IColumn::compareAt` total order the
/// InequalityJoin operator matches by: comparison of `Tuple` decomposes elementwise (IEEE NaN, NULL
/// propagation), and comparison of `Dynamic` and `Variant` unwraps the underlying values
/// (NULL values and mismatched alternatives yield NULL or throw, while `compareAt` orders them).
/// Other types (including `Array`) compare via `compareAt` itself; the operator handles the
/// top-level NULL/NaN divergence by excluding such rows from matching.
static bool hasInequalityJoinIncompatibleComparison(const DataTypePtr & type)
{
    return anyInTypeTree(*type, [](const IDataType & t) { return isTuple(t) || isDynamic(t) || isVariant(t); });
}

/// An inequality between the two tables that the InequalityJoin operator can use as one of its two key
/// conditions, or std::nullopt when the condition has a different shape or compares operands the
/// operator cannot handle. Pure: the caller commits the condition by casting its operands.
static std::optional<std::tuple<JoinConditionOperator, JoinActionRef, JoinActionRef>>
tryGetInequalityJoinKeyCondition(const JoinActionRef & condition)
{
    auto inequality = tryGetInequalityBetweenTables(condition);
    if (!inequality)
        return {};

    /// The commit in `tryExtractInequalityJoinDescription` casts both sides of the condition to a common
    /// type; probe that here, so that a combination `predicateOperandsToCommonType` cannot handle
    /// makes the caller fall back to the generic handling (which compares such operands in a
    /// filter) instead of throwing.
    const auto & [predicate_op, lhs, rhs] = *inequality;
    const auto & lhs_type = lhs.getType();
    const auto & rhs_type = rhs.getType();
    if (hasInequalityJoinIncompatibleComparison(lhs_type) || hasInequalityJoinIncompatibleComparison(rhs_type))
        return {};
    if (!lhs_type->equals(*rhs_type) && !tryGetLeastSupertype(DataTypes{lhs_type, rhs_type}))
        return {};

    return inequality;
}

using InequalityJoinKeyCandidate = std::tuple<JoinConditionOperator, JoinActionRef, JoinActionRef>;

/// P(x < y) (strict) or P(x <= y) for independent x ~ U[min_x, max_x] and y ~ U[min_y, max_y].
/// Under the continuous model boundary ties have measure zero and strictness is ignored, except
/// when both ranges degenerate to the same point: there the comparison always ties, so the strict
/// probability is 0 and the non-strict one is 1.
static Float64 uniformLessProbability(Float64 min_x, Float64 max_x, Float64 min_y, Float64 max_y, bool strict)
{
    if (min_x == max_x && min_y == max_y && min_x == min_y)
        return strict ? 0.0 : 1.0;
    if (max_x <= min_y)
        return 1.0;
    if (max_y <= min_x)
        return 0.0;

    /// The ranges properly overlap: min_x < max_y and min_y < max_x, and at most one is a point.
    const Float64 width_x = max_x - min_x;
    const Float64 width_y = max_y - min_y;
    if (width_x <= 0)
        return (max_y - min_x) / width_y;
    if (width_y <= 0)
        return (min_y - min_x) / width_x;

    /// (x, y) is a uniform point in the rectangle [min_x, max_x] x [min_y, max_y], and
    /// P(x < y) is the share of the rectangle above the line x = y. Summing that share
    /// slice by slice in y: a slice with y < min_x adds 0, a slice with y > max_x adds 1,
    /// and in between the share grows linearly with y, which sums to the quadratic term
    /// over the overlap [lo, hi].
    const Float64 lo = std::max(min_x, min_y);
    const Float64 hi = std::min(max_x, max_y);
    Float64 integral = ((hi - min_x) * (hi - min_x) - (lo - min_x) * (lo - min_x)) / (2 * width_x);
    integral += std::max(0.0, max_y - std::max(min_y, max_x));
    return std::clamp(integral / width_y, 0.0, 1.0);
}

/// The statistics min/max of a key operand as raw numbers, with the fraction of NULL values.
struct InequalityJoinOperandRange
{
    Float64 min;
    Float64 max;
    std::optional<Float64> null_fraction;
};

/// The numeric value of a statistics min/max Field. Basic statistics keep min/max only for
/// values represented by numbers (`hasNumericMinMax`), so only the numeric Field types occur;
/// anything else (e.g. a Decimal) yields no estimate rather than a wrong one.
static std::optional<Float64> statisticsFieldToFloat64(const Field & value)
{
    switch (value.getType())
    {
        case Field::Types::UInt64:
            return static_cast<Float64>(value.safeGet<UInt64>());
        case Field::Types::Int64:
            return static_cast<Float64>(value.safeGet<Int64>());
        case Field::Types::Float64:
            return value.safeGet<Float64>();
        default:
            return {};
    }
}

/// The statistics range of a key operand, or std::nullopt when it is missing, not numeric, or
/// does not give `guarantee`.
static std::optional<InequalityJoinOperandRange> getInequalityJoinOperandRange(
    const UnorderedMapWithMemoryTracking<String, ColumnStats> & column_stats, const JoinActionRef & operand, ValueRangeGuarantee guarantee)
{
    auto it = column_stats.find(operand.getColumnName());
    if (it == column_stats.end())
        return {};
    const auto range = it->second.valueRange(guarantee);
    if (!range)
        return {};
    auto min_value = statisticsFieldToFloat64(range->min);
    auto max_value = statisticsFieldToFloat64(range->max);
    if (!min_value || !max_value || !std::isfinite(*min_value) || !std::isfinite(*max_value))
        return {};
    return InequalityJoinOperandRange{.min = *min_value, .max = *max_value, .null_fraction = range->null_fraction};
}

/// The fraction of row pairs satisfying the condition, estimated from per-column min/max
/// statistics under a uniformity assumption, or std::nullopt when the statistics do not cover
/// the operands.
static std::optional<Float64> estimateInequalityJoinConditionSelectivity(
    JoinConditionOperator predicate_op,
    const JoinActionRef & lhs,
    const JoinActionRef & rhs,
    const JoinPlanningContext & planning_context)
{
    /// The two ranges are compared as raw numbers, so the sides need a shared unit: the same
    /// underlying type (e.g. two DateTime columns), or plain numbers, which all share one axis.
    const DataTypePtr left_type = removeNullable(removeLowCardinality(lhs.getType()));
    const DataTypePtr right_type = removeNullable(removeLowCardinality(rhs.getType()));
    if (!left_type->equals(*right_type) && !(isNumber(left_type) && isNumber(right_type)))
        return {};

    /// Uniform interpolation tolerates inexact endpoints, but the values must be spread over the range.
    auto left_range = getInequalityJoinOperandRange(planning_context.left_column_stats, lhs, ValueRangeGuarantee::Representative);
    auto right_range = getInequalityJoinOperandRange(planning_context.right_column_stats, rhs, ValueRangeGuarantee::Representative);
    if (!left_range || !right_range)
        return {};

    /// The Greater family goes through the complement, which flips strictness:
    /// P(x > y) = 1 - P(x <= y) and P(x >= y) = 1 - P(x < y).
    bool strict = predicate_op == JoinConditionOperator::Less || predicate_op == JoinConditionOperator::GreaterOrEquals;
    Float64 result = uniformLessProbability(left_range->min, left_range->max, right_range->min, right_range->max, strict);
    if (predicate_op == JoinConditionOperator::Greater || predicate_op == JoinConditionOperator::GreaterOrEquals)
        result = 1.0 - result;

    /// A NULL operand fails any inequality; an unknown NULL fraction leaves the estimate uncorrected.
    result *= (1.0 - left_range->null_fraction.value_or(0.0)) * (1.0 - right_range->null_fraction.value_or(0.0));
    return std::clamp(result, 0.0, 1.0);
}

static bool isLessFamily(JoinConditionOperator op)
{
    return op == JoinConditionOperator::Less || op == JoinConditionOperator::LessOrEquals;
}

/// Joint selectivity of a pair of key conditions. Unrelated conditions are treated as
/// independent: P(A) * P(B). Two conditions on the same column `x` are not independent:
/// - same direction (`x < lo AND x < hi`): one mostly implies the other, so min(P(A), P(B));
/// - opposite directions (`lo < x AND x < hi`): if `lo <= hi` on every row, no row pair fails
///   both conditions, so exactly P(A) + P(B) - 1.
/// When `lo` and `hi` are unrelated columns the last formula counts the pairs failing both
/// conditions twice and can reach 0 for a pair that passes plenty. Statistics cannot prove
/// `lo <= hi`, but they refute it when the marginals sum to at most 1 or when the min or max
/// of `lo` exceeds that of `hi`; a refuted pair is scored as independent.
static Float64 estimateInequalityJoinKeyPairSelectivity(
    const InequalityJoinKeyCandidate & first, Float64 first_selectivity,
    const InequalityJoinKeyCandidate & second, Float64 second_selectivity,
    const JoinPlanningContext & planning_context)
{
    const auto & [first_op, first_lhs, first_rhs] = first;
    const auto & [second_op, second_lhs, second_rhs] = second;

    bool shared_column_on_left = first_lhs.getColumnName() == second_lhs.getColumnName();
    bool shared_column_on_right = first_rhs.getColumnName() == second_rhs.getColumnName();
    if (!shared_column_on_left && !shared_column_on_right)
        return first_selectivity * second_selectivity;

    /// Candidates are oriented `left op right`, so the directions compare whichever side the shared column is on.
    if (isLessFamily(first_op) == isLessFamily(second_op))
        return std::min(first_selectivity, second_selectivity);

    /// The bounds of the band are the operands opposite the shared column: `x < r` makes `r` the
    /// upper bound, `l < x` makes `l` the lower bound.
    const auto & bounds_stats = shared_column_on_left ? planning_context.right_column_stats : planning_context.left_column_stats;
    const auto & first_bound = shared_column_on_left ? first_rhs : first_lhs;
    const auto & second_bound = shared_column_on_left ? second_rhs : second_lhs;
    bool first_bound_is_upper = shared_column_on_left ? isLessFamily(first_op) : !isLessFamily(first_op);
    const auto & lower_bound = first_bound_is_upper ? second_bound : first_bound;
    const auto & upper_bound = first_bound_is_upper ? first_bound : second_bound;
    /// Refuting `lo <= hi` from min/max needs the true extremes of the joined rows; without them the
    /// pair is scored as independent.
    auto lower_bound_range = getInequalityJoinOperandRange(bounds_stats, lower_bound, ValueRangeGuarantee::Exact);
    auto upper_bound_range = getInequalityJoinOperandRange(bounds_stats, upper_bound, ValueRangeGuarantee::Exact);
    bool bounds_ordered = lower_bound_range && upper_bound_range
        && lower_bound_range->min <= upper_bound_range->min && lower_bound_range->max <= upper_bound_range->max;

    /// Rounding in the marginals can leave a sum of exactly 1 slightly above it.
    static constexpr Float64 rounding_tolerance = 1e-12;
    Float64 band_selectivity = first_selectivity + second_selectivity - 1.0;
    if (bounds_ordered && band_selectivity > rounding_tolerance)
        return band_selectivity;
    return first_selectivity * second_selectivity;
}

/// Positions of the two eligible conditions with the smallest estimated joint selectivity,
/// or std::nullopt when an estimate is unavailable for any candidate (the caller keeps the
/// syntax order then).
static std::optional<std::pair<size_t, size_t>> chooseInequalityJoinKeyConditions(
    const VectorWithMemoryTracking<InequalityJoinKeyCandidate> & candidates, const JoinPlanningContext & planning_context)
{
    VectorWithMemoryTracking<Float64> selectivities(candidates.size());
    for (size_t i = 0; i < candidates.size(); ++i)
    {
        const auto & [predicate_op, lhs, rhs] = candidates[i];
        auto selectivity = estimateInequalityJoinConditionSelectivity(predicate_op, lhs, rhs, planning_context);
        if (!selectivity)
            return {};
        selectivities[i] = *selectivity;
    }

    std::pair<size_t, size_t> best{0, 1};
    Float64 best_selectivity = std::numeric_limits<Float64>::infinity();

    /// The exact pair enumeration is quadratic. A handwritten ON clause has a handful of
    /// conjuncts, but a machine-generated one can have many: beyond the cap, take the two
    /// smallest marginal selectivities independently, forgoing only the correlation
    /// correction for pairs reading the same column.
    static constexpr size_t max_candidates_to_rank_pairwise = 64;
    if (candidates.size() > max_candidates_to_rank_pairwise)
    {
        /// Strict improvement only, here and below: ties resolve to the earliest in syntax order.
        size_t first = 0;
        for (size_t i = 1; i < selectivities.size(); ++i)
            if (selectivities[i] < selectivities[first])
                first = i;
        size_t second = first == 0 ? 1 : 0;
        for (size_t i = 0; i < selectivities.size(); ++i)
            if (i != first && selectivities[i] < selectivities[second])
                second = i;
        best = std::minmax(first, second);
        best_selectivity = selectivities[first] * selectivities[second];
    }
    else
    {
        for (size_t i = 0; i < candidates.size(); ++i)
        {
            for (size_t j = i + 1; j < candidates.size(); ++j)
            {
                Float64 pair_selectivity
                    = estimateInequalityJoinKeyPairSelectivity(candidates[i], selectivities[i], candidates[j], selectivities[j], planning_context);
                if (pair_selectivity < best_selectivity)
                {
                    best = {i, j};
                    best_selectivity = pair_selectivity;
                }
            }
        }
    }

    LOG_TRACE(getLogger("JoinStepLogical"), "Selected InequalityJoin key conditions {} and {} of {} eligible, estimated joint selectivity {}",
        best.first, best.second, candidates.size(), best_selectivity);
    return best;
}

/// Try to interpret the JOIN ON expression as two inequality conditions between the two tables
/// to execute the join with the InequalityJoin algorithm. Returns std::nullopt when the join has a different shape.
/// On success the conditions are consumed from `join_expression`: key expressions are casted
/// to common types and registered in `used_expressions`. Extra conjuncts (including equalities)
/// are left in `join_expression`; the caller has to apply them as a filter over the join result when
/// that is equivalent (ALL INNER), and as a residual condition inside the operator otherwise
/// (the ON conditions of the other kinds affect matching: unmatched rows are emitted padded,
/// not dropped).
static std::optional<InequalityJoinPlanDescription> tryExtractInequalityJoinDescription(
    VectorWithMemoryTracking<JoinActionRef> & join_expression,
    JoinOperator & join_operator,
    VectorWithMemoryTracking<JoinActionRef> & used_expressions,
    const JoinSettings & join_settings,
    const JoinPlanningContext & planning_context)
{
    if (!InequalityJoinStep::isSupportedJoinType(join_operator.kind, join_operator.strictness))
        return {};

    if (planning_context.is_storage_join)
        return {};

    VectorWithMemoryTracking<InequalityJoinKeyCandidate> candidates;
    VectorWithMemoryTracking<size_t> candidate_positions;
    for (size_t i = 0; i < join_expression.size(); ++i)
    {
        if (auto inequality = tryGetInequalityJoinKeyCondition(join_expression[i]))
        {
            candidates.push_back(std::move(*inequality));
            candidate_positions.push_back(i);
        }
    }

    if (candidates.size() < 2)
        return {};

    /// Which two of the eligible conditions become the InequalityJoin conditions is a planner degree
    /// of freedom: the conditions not chosen as keys are evaluated per pair of rows passing both
    /// key conditions, so the pair with the smallest estimated joint selectivity minimizes that
    /// work. Without an estimate for every candidate, the first two in syntax order are used.
    std::pair<size_t, size_t> chosen{0, 1};
    if (candidates.size() > 2)
    {
        if (auto best = chooseInequalityJoinKeyConditions(candidates, planning_context))
            chosen = *best;
    }

    std::array<InequalityJoinKeyCandidate, 2> keys{std::move(candidates[chosen.first]), std::move(candidates[chosen.second])};
    VectorWithMemoryTracking<JoinActionRef> residual_conditions;
    for (size_t i = 0; i < join_expression.size(); ++i)
    {
        if (i != candidate_positions[chosen.first] && i != candidate_positions[chosen.second])
            residual_conditions.push_back(join_expression[i]);
    }

    /// Both conditions are validated, commit: mutate the DAG.
    InequalityJoinPlanDescription description;
    for (size_t i = 0; i < keys.size(); ++i)
    {
        auto & [predicate_op, lhs, rhs] = keys[i];
        /// The subtype fallback is not applicable: the InequalityJoin key conditions are inequalities,
        /// where the order of the values matters, not only their equality.
        predicateOperandsToCommonType(
            lhs, rhs, join_settings, planning_context, /* allow_conversion_to_subtype= */ false);

        description.operators[i] = predicate_op;
        description.key_nodes_left.push_back(lhs.getNode());
        description.key_nodes_right.push_back(rhs.getNode());

        used_expressions.push_back(lhs);
        used_expressions.push_back(rhs);
    }

    join_expression = std::move(residual_conditions);
    return description;
}

bool isInequalityJoinPreferred(const JoinOperator & join_operator, const JoinSettings & join_settings)
{
    const auto & join_algorithms = join_settings.join_algorithms;
    if (join_algorithms.empty() || join_algorithms.front() != JoinAlgorithm::INEQUALITY)
        return false;

    if (!InequalityJoinStep::isSupportedJoinType(join_operator.kind, join_operator.strictness))
        return false;

    size_t inequality_conditions = 0;
    for (const auto & condition : join_operator.expression)
    {
        if (tryGetInequalityJoinKeyCondition(condition))
            ++inequality_conditions;
    }
    return inequality_conditions >= 2;
}


static SharedHeader blockWithActionsDAGOutput(const ActionsDAG & actions_dag)
{
    ColumnsWithTypeAndName columns;
    columns.reserve(actions_dag.getOutputs().size());
    for (const auto & node : actions_dag.getOutputs())
    {
        ColumnPtr column = node->column ? ColumnPtr(node->column) : ColumnPtr(node->result_type->createColumn());
        columns.emplace_back(std::move(column), node->result_type, node->result_name);
    }
    return std::make_shared<const Block>(Block{columns});
}

using QueryPlanNode = QueryPlan::Node;
using QueryPlanNodePtr = QueryPlanNode *;

static JoinActionRef concatConditions(
    VectorWithMemoryTracking<JoinActionRef> & conditions,
    std::optional<JoinTableSide> side = {}
)
{
    auto matching_point = std::ranges::partition(conditions,
        [side](const auto & node)
        {
            if (side == JoinTableSide::Left)
                return node.fromLeft() || node.fromNone();
            else if (side == JoinTableSide::Right)
                return node.fromRight();
            else
                return true;
        });

    JoinActionRef result(nullptr);

    VectorWithMemoryTracking<JoinActionRef> matching(conditions.begin(), matching_point.begin());
    if (matching.empty())
        return result;

    if (matching.size() == 1)
        result = toBoolIfNeeded(matching.front());
    else if (matching.size() > 1)
        result = toBoolIfNeeded(JoinActionRef::transform({matching}, JoinActionRef::AddFunction(JoinConditionOperator::And)));

    conditions.erase(conditions.begin(), matching_point.begin());
    return result;
}

static bool tryAddDisjunctiveConditions(
    VectorWithMemoryTracking<JoinActionRef> & join_expressions,
    VectorWithMemoryTracking<JoinClauseNodes> & join_clauses,
    VectorWithMemoryTracking<JoinActionRef> & used_expressions,
    const JoinSettings & join_settings,
    const JoinPlanningContext & planning_context,
    const VectorWithMemoryTracking<SharedRuntimeFilterDescriptor> & shared_runtime_filter_descriptors,
    bool throw_on_error,
    std::string_view error_hint)
{
    if (join_expressions.size() != 1)
        return false;

    auto & join_expression = join_expressions.front();
    if (!join_expression.isFunction(JoinConditionOperator::Or))
        return false;

    size_t initial_clauses_num = join_clauses.size();
    /// Rolled back together with the clauses: the casts and pre-filters of the disjuncts processed
    /// before the attempt was abandoned would otherwise stay in the pre-join actions, and the
    /// operator that takes the join over would materialize columns nothing reads.
    size_t initial_used_expressions_num = used_expressions.size();
    VectorWithMemoryTracking<JoinActionRef> disjunctive_conditions = join_expression.getArguments();
    bool has_residual_condition = false;
    for (const auto & expr : disjunctive_conditions)
    {
        VectorWithMemoryTracking<JoinActionRef> join_condition = {expr};
        if (expr.isFunction(JoinConditionOperator::And))
            join_condition = expr.getArguments();

        auto & clause = join_clauses.emplace_back();
        bool has_keys = addJoinPredicatesToClause(
            join_condition, clause, used_expressions, join_settings, planning_context, shared_runtime_filter_descriptors);
        if (!has_keys)
        {
            join_clauses.resize(initial_clauses_num);
            used_expressions.erase(used_expressions.begin() + initial_used_expressions_num, used_expressions.end());
            if (!throw_on_error)
                return false;

            throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION, "Cannot determine join keys in JOIN ON expression {}{}",
                formatJoinCondition({expr}), error_hint);
        }

        if (auto left_pre_filter_condition = concatConditions(join_condition, JoinTableSide::Left))
        {
            clause.left_condition = left_pre_filter_condition.getNode();
            used_expressions.push_back(left_pre_filter_condition);
        }

        if (auto right_pre_filter_condition = concatConditions(join_condition, JoinTableSide::Right))
        {
            clause.right_condition = right_pre_filter_condition.getNode();
            used_expressions.push_back(right_pre_filter_condition);
        }

        if (!join_condition.empty())
            has_residual_condition = true;
    }

    /// Clear join_expressions if there is no unhandled conditions, no need to calculate residual filter
    if (!has_residual_condition)
        join_expressions.clear();

    return true;
}

static void addSortingForMergeJoin(
    const JoinSpec & join_spec,
    QueryPlan::Node *& left_node,
    QueryPlan::Node *& right_node,
    QueryPlan::Nodes & nodes,
    const SortingStep::Settings & sort_settings,
    const JoinSettings & join_settings,
    size_t max_step_description_length)
{
    auto join_kind = join_spec.kind;
    auto join_strictness = join_spec.strictness;
    auto add_sorting = [&] (QueryPlan::Node *& node, const Names & key_names, JoinTableSide join_table_side)
    {
        SortDescription sort_description;
        sort_description.reserve(key_names.size());
        for (const auto & key_name : key_names)
            sort_description.emplace_back(key_name);

        auto sorting_step = std::make_unique<SortingStep>(
            node->step->getOutputHeader(), std::move(sort_description), 0 /*limit*/, sort_settings, true /*is_sorting_for_merge_join*/);
        sorting_step->setStepDescription(fmt::format("Sort {} before JOIN", join_table_side), max_step_description_length);
        node = &nodes.emplace_back(QueryPlan::Node{std::move(sorting_step), {node}});
    };

    auto crosswise_connection = CreateSetAndFilterOnTheFlyStep::createCrossConnection();
    auto add_create_set = [&](QueryPlan::Node *& node, const Names & key_names, JoinTableSide join_table_side)
    {
        auto creating_set_step = std::make_unique<CreateSetAndFilterOnTheFlyStep>(
            node->step->getOutputHeader(), key_names, join_settings.max_rows_in_set_to_optimize_join, crosswise_connection, join_table_side);
        creating_set_step->setStepDescription(fmt::format("Create set and filter {} joined stream", join_table_side), max_step_description_length);

        node = &nodes.emplace_back(QueryPlan::Node{std::move(creating_set_step), {node}});
        return static_cast<CreateSetAndFilterOnTheFlyStep *>(node->step.get());
    };

    const auto & clause = join_spec.getOnlyClause();
    const auto left_keys = join_spec.getKeyNames(clause, JoinTableSide::Left);
    const auto right_keys = join_spec.getKeyNames(clause, JoinTableSide::Right);

    bool join_type_allows_filtering = (join_strictness == JoinStrictness::All || join_strictness == JoinStrictness::Any)
                                    && (isInner(join_kind) || isLeft(join_kind) || isRight(join_kind));

    auto has_non_const = [](const Block & block, const auto & keys)
    {
        for (const auto & key : keys)
        {
            const auto & column = block.getByName(key).column;
            if (column && !isColumnConst(*column))
                return true;
        }
        return false;
    };

    /// This optimization relies on the sorting that should buffer data from both streams before emitting any rows.
    /// Sorting on a stream with const keys can start returning rows immediately and pipeline may stuck.
    /// Note: it's also doesn't work with the read-in-order optimization.
    /// No checks here because read in order is not applied if we have `CreateSetAndFilterOnTheFlyStep` in the pipeline between the reading and sorting steps.
    bool has_non_const_keys = has_non_const(*left_node->step->getOutputHeader(), left_keys)
        && has_non_const(*right_node->step->getOutputHeader() , right_keys);
    if (join_settings.max_rows_in_set_to_optimize_join > 0 && join_type_allows_filtering && has_non_const_keys)
    {
        auto * left_set = add_create_set(left_node, left_keys, JoinTableSide::Left);
        auto * right_set = add_create_set(right_node, right_keys, JoinTableSide::Right);

        if (isInnerOrLeft(join_kind))
            right_set->setFiltering(left_set->getSet());

        if (isInnerOrRight(join_kind))
            left_set->setFiltering(right_set->getSet());
    }

    add_sorting(left_node, left_keys, JoinTableSide::Left);
    add_sorting(right_node, right_keys, JoinTableSide::Right);
}

/// `actions` in a form that the rule of names binds to `header`. Input `i` of `actions` reads the column
/// `positions[i]`. When the names do not give these positions, the result has one input for each column, in the
/// order of the header. An input whose column has another name, a private label, becomes an alias of the column.
/// A step returns the columns that its actions do not read after the outputs, and so does the result.
static ActionsDAG bindActionsByNames(ActionsDAG actions, const InputPositions & positions, const Block & header)
{
    const auto & inputs = actions.getInputs();
    if (ActionsDAG::bindInputsByNames(inputs, header) == positions)
        return actions;

    ActionsDAG result;
    ActionsDAG::NodeRawConstPtrs columns;
    columns.reserve(header.columns());
    for (const auto & column : header)
        columns.push_back(&result.addInput(column.name, column.type));

    VectorWithMemoryTracking<UInt8> is_read(header.columns());
    ActionsDAG::NodeMapping substitutions;
    for (size_t index = 0; index < inputs.size(); ++index)
    {
        const size_t position = positions[index].value();
        is_read.at(position) = true;
        const auto * column = columns[position];
        if (column->result_name != inputs[index]->result_name)
            column = &result.addAlias(*column, inputs[index]->result_name);
        substitutions.emplace(inputs[index], column);
    }

    auto outputs = actions.getOutputs();
    for (size_t position = 0; position < header.columns(); ++position)
        if (!is_read[position])
            outputs.push_back(columns[position]);
    result.splice(std::move(actions), substitutions, std::move(outputs));
    return result;
}

/// Puts the post-join actions on `node`. Input `i` of the actions reads the column `positions[i]` of the header of
/// `node`. The step returns only the outputs of the actions, so the actions read the other columns too.
static void makePostJoinNode(
    QueryPlanNode & node,
    ActionsDAG post_join_actions,
    InputPositions positions,
    const std::pair<String, bool> & residual_filter_condition,
    QueryPlan::Nodes & nodes)
{
    const auto & header = *node.step->getOutputHeader();

    VectorWithMemoryTracking<UInt8> is_read(header.columns());
    for (const auto & position : positions)
        is_read.at(position.value()) = true;
    for (size_t position = 0; position < header.columns(); ++position)
    {
        if (is_read[position])
            continue;
        const auto & column = header.getByPosition(position);
        post_join_actions.addInput(column.name, column.type);
        positions.emplace_back(position);
    }

    makeFilterNodeOnTopOf(
        node, bindActionsByNames(std::move(post_join_actions), positions, header),
        residual_filter_condition.first, residual_filter_condition.second,
        nodes, makeDescription("Post Join Actions"));
}

/// What an input of the post-join actions of a filled join reads: a pre-join column, or the result of a correction.
struct FilledJoinPostInput
{
    std::optional<JoinColumnSource> source;
    size_t correction = 0;
};

/// A filled join returns the columns in the order of its algorithm. Input `i` of `right_type_corrections` reads the
/// pre-join column `correction_sources[i]`, and input `i` of `post_join_actions` reads `post_join_inputs[i]`.
static void constructPhysicalStep(
    QueryPlanNode & node,
    ActionsDAG left_pre_join_actions,
    ActionsDAG right_type_corrections,
    const VectorWithMemoryTracking<JoinColumnSource> & correction_sources,
    ActionsDAG post_join_actions,
    const VectorWithMemoryTracking<FilledJoinPostInput> & post_join_inputs,
    const std::pair<String, bool> & residual_filter_condition,
    JoinPtr join_ptr,
    bool has_private_labels,
    const JoinSettings & join_settings,
    QueryPlan::Nodes & nodes,
    bool disjunctions_optimization_applied)
{
    if (!join_ptr->isFilled())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Join is not filled");

    node.children.resize(1);

    auto * join_left_node = node.children[0];
    makeExpressionNodeOnTopOf(*join_left_node, std::move(left_pre_join_actions), nodes, makeDescription("Left Join Actions"));

    auto filled_join_step = std::make_unique<FilledJoinStep>(
        join_left_node->step->getOutputHeader(), join_ptr, join_settings.max_block_size);
    filled_join_step->setDisjunctionsOptimizationApplied(disjunctions_optimization_applied);
    filled_join_step->setHasPrivateLabels(has_private_labels);
    node.step = std::move(filled_join_step);
    node.step->setStepDescription("Filled JOIN");

    const auto & join_header = *node.step->getOutputHeader();
    const auto sources = join_ptr->getResultSources();
    const auto get_join_position = [&](const JoinColumnSource & source) -> size_t
    {
        const auto it = std::ranges::find(sources, source);
        if (it == sources.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The filled join does not return column {} of its {} input",
                source.position, source.side == JoinTableSide::Left ? "left" : "right");
        return it - sources.begin();
    };

    InputPositions post_join_positions;
    if (right_type_corrections.getNodes().empty())
    {
        for (const auto & input : post_join_inputs)
            post_join_positions.emplace_back(get_join_position(input.source.value()));
    }
    else
    {
        /// The step of the corrections returns their results, and then the columns of the join that they do not read.
        InputPositions correction_positions;
        VectorWithMemoryTracking<std::optional<size_t>> position_after_corrections(join_header.columns());
        for (const auto & source : correction_sources)
            correction_positions.emplace_back(get_join_position(source));
        size_t columns_after_corrections = right_type_corrections.getOutputs().size();
        for (size_t position = 0; position < join_header.columns(); ++position)
        {
            if (!std::ranges::contains(correction_positions, position))
            {
                position_after_corrections[position] = columns_after_corrections;
                ++columns_after_corrections;
            }
        }

        for (const auto & input : post_join_inputs)
        {
            if (!input.source)
            {
                post_join_positions.emplace_back(input.correction);
                continue;
            }

            const auto position = position_after_corrections[get_join_position(*input.source)];
            if (!position)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The post-join actions read column {} of the {} input of a filled join, which a type correction replaces",
                    input.source->position, input.source->side == JoinTableSide::Left ? "left" : "right");
            post_join_positions.emplace_back(*position);
        }

        makeExpressionNodeOnTopOf(
            node, bindActionsByNames(std::move(right_type_corrections), correction_positions, join_header),
            nodes, makeDescription("Right Type Conversion Actions"));
    }

    makePostJoinNode(node, std::move(post_join_actions), std::move(post_join_positions), residual_filter_condition, nodes);
}

static void constructPhysicalStep(
    QueryPlanNode & node,
    ActionsDAG left_pre_join_actions,
    ActionsDAG right_pre_join_actions,
    ActionsDAG post_join_actions,
    const std::pair<String, bool> & residual_filter_condition,
    JoinPtr join_ptr,
    const QueryPlanOptimizationSettings & optimization_settings,
    const JoinSettings & join_settings,
    const SortingStep::Settings & sorting_settings,
    QueryPlan::Nodes & nodes,
    LogicalJoinInfo && logical_join_info,
    bool disjunctions_optimization_applied,
    const VectorWithMemoryTracking<JoinColumnSource> & post_join_sources,
    bool has_private_labels)
{
    if (node.children.size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected 2 children, got {}", node.children.size());

    if (join_ptr->isFilled())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Join is already filled");

    auto * join_left_node = node.children[0];
    auto * join_right_node = node.children[1];

    makeExpressionNodeOnTopOf(*join_left_node, std::move(left_pre_join_actions), nodes, makeDescription("Left Pre Join Actions"));

    makeExpressionNodeOnTopOf(*join_right_node, std::move(right_pre_join_actions), nodes, makeDescription("Right Pre Join Actions"));

    if (dynamic_cast<const FullSortingMergeJoin *>(join_ptr.get()))
        addSortingForMergeJoin(join_ptr->getJoinSpec(), join_left_node, join_right_node, nodes,
            sorting_settings, join_settings, optimization_settings.max_step_description_length);

    /// The join returns each column that the post-join actions read once, in the order of `outputs`.
    InputPositions post_join_positions;
    {
        std::array<VectorWithMemoryTracking<size_t>, 2> output_positions;
        const auto & join_spec = join_ptr->getJoinSpec();
        output_positions[0].resize(join_spec.left_header->columns());
        output_positions[1].resize(join_spec.right_header->columns());
        for (size_t position = 0; position < join_spec.outputs.size(); ++position)
            output_positions[join_spec.outputs[position].inputIndex()][join_spec.outputs[position].position] = position;
        for (const auto & source : post_join_sources)
            post_join_positions.emplace_back(output_positions[source.inputIndex()][source.position]);
    }

    auto join_step = std::make_unique<JoinStep>(
        join_left_node->step->getOutputHeader(),
        join_right_node->step->getOutputHeader(),
        join_ptr,
        join_settings.max_block_size,
        join_settings.min_joined_block_size_rows,
        join_settings.min_joined_block_size_bytes,
        optimization_settings.max_threads);
    join_step->setLogicalJoinInfo(std::move(logical_join_info));
    join_step->setDisjunctionsOptimizationApplied(disjunctions_optimization_applied);
    join_step->setHasPrivateLabels(has_private_labels);
    join_step->setStepDescription(fmt::format("JOIN {}", join_ptr->pipelineType()), optimization_settings.max_step_description_length);
    node.step = std::move(join_step);

    node.children = {join_left_node, join_right_node};

    makePostJoinNode(node, std::move(post_join_actions), std::move(post_join_positions), residual_filter_condition, nodes);
}

/// The side and the position of each node that the pre-join actions return.
using PreJoinColumns = UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, JoinColumnSource>;

/// For each input of `clone`, the node that it copies. `copy_map` is the map that `ActionsDAG::cloneSubDAG` filled.
static ActionsDAG::NodeRawConstPtrs getOriginsOfInputs(const ActionsDAG & clone, const ActionsDAG::NodeMapping & copy_map)
{
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> origins;
    for (const auto & [origin, copy] : copy_map)
        if (copy->type == ActionsDAG::ActionType::INPUT)
            origins.emplace(copy, origin);

    ActionsDAG::NodeRawConstPtrs result;
    for (const auto * input : clone.getInputs())
        result.push_back(origins.at(input));
    return result;
}

/// A predicate over the outputs of the pre-join actions. `input_origins` has, for each required column of `actions`,
/// the node of the join expression that this column reads.
static BoundJoinPredicate bindJoinPredicate(
    ExpressionActionsPtr actions, const ActionsDAG::NodeRawConstPtrs & input_origins, const PreJoinColumns & pre_join_columns)
{
    if (input_origins.size() != actions->getRequiredColumnsWithTypes().size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A join predicate has {} bound nodes for its {} inputs", input_origins.size(), actions->getRequiredColumnsWithTypes().size());

    BoundJoinPredicate predicate;
    predicate.actions = std::move(actions);
    for (const auto * origin : input_origins)
    {
        auto it = pre_join_columns.find(origin);
        if (it == pre_join_columns.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Input {} of a join predicate is not an output of the pre-join actions", origin->result_name);
        predicate.inputs.push_back(it->second);
    }
    return predicate;
}

/// The position of a key or of a condition in the pre-join output of its side.
static size_t getPreJoinPosition(const ActionsDAG::Node * node, JoinTableSide side, const PreJoinColumns & pre_join_columns)
{
    auto it = pre_join_columns.find(node);
    if (it == pre_join_columns.end() || it->second.side != side)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Join column {} is not an output of the pre-join actions of the {} input", node->result_name, toString(side));
    return it->second.position;
}

/// The name that a reader by name finds a column of a join input by.
static const String & getSlotLabel(const Block & header, size_t position)
{
    return header.getByPosition(position).name;
}

/// Equal expressions of one side with the same name share one pre-join column: two equalities can have the same key.
static void mergeEqualPreJoinColumns(ActionsDAG & dag, JoinTableSide side, PreJoinColumns & pre_join_columns)
{
    UnorderedSetWithMemoryTracking<std::string_view> names;
    if (std::ranges::all_of(dag.getOutputs(), [&](const auto * output) { return names.insert(output->result_name).second; }))
        return;

    dag.deduplicateSubtrees();

    ActionsDAG::NodeRawConstPtrs outputs;
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> position_of_output;
    VectorWithMemoryTracking<size_t> new_positions;
    for (const auto * output : dag.getOutputs())
    {
        const auto [it, inserted] = position_of_output.emplace(output, outputs.size());
        if (inserted)
            outputs.push_back(output);
        new_positions.push_back(it->second);
    }
    dag.getOutputs() = std::move(outputs);

    for (auto & [_, source] : pre_join_columns)
        if (source.side == side)
            source.position = new_positions.at(source.position);
}

/// Gives a private label to each column of the two pre-join outputs whose name is not unique in them. A reader by
/// name of the join then finds every column. The post-join actions restore the names.
/// Returns false when no name repeats.
static bool labelRepeatedNames(ActionsDAG & left_dag, ActionsDAG & right_dag)
{
    UnorderedMapWithMemoryTracking<std::string_view, size_t> name_count;
    for (const auto * output : left_dag.getOutputs())
        ++name_count[output->result_name];
    for (const auto * output : right_dag.getOutputs())
        ++name_count[output->result_name];

    bool has_labels = false;
    const auto add_labels = [&](ActionsDAG & dag, std::string_view prefix)
    {
        auto & outputs = dag.getOutputs();
        for (size_t position = 0; position < outputs.size(); ++position)
        {
            const auto & name = outputs[position]->result_name;
            if (name_count.at(name) == 1)
                continue;

            String label = fmt::format("{}{}", prefix, position);
            while (name_count.contains(label))
                label += '_';
            outputs[position] = &dag.addAlias(*outputs[position], std::move(label));
            has_labels = true;
        }
    };
    add_labels(left_dag, "__join_left_");
    add_labels(right_dag, "__join_right_");
    return has_labels;
}

/// The name by which a filter step finds output `filter_output` of `actions`. A filter step reads the first output of
/// a name, so a column with an earlier output of its name gets a private name. The step removes such a private column.
static String namePostJoinFilterColumn(ActionsDAG & actions, size_t filter_output, bool & remove_filter_column)
{
    auto & outputs = actions.getOutputs();
    const auto * filter_column = outputs.at(filter_output);
    if (*std::ranges::find(outputs, filter_column->result_name, &ActionsDAG::Node::result_name) == filter_column)
        return filter_column->result_name;

    String name = "__join_filter";
    while (std::ranges::contains(outputs, name, &ActionsDAG::Node::result_name))
        name += '_';

    const auto * private_column = &actions.addAlias(*filter_column, name);
    if (remove_filter_column)
        outputs[filter_output] = private_column;
    else
        outputs.push_back(private_column);
    remove_filter_column = true;
    return name;
}

/// `predicate` with each input under the name of the pre-join column that it reads. `input_origins` has, for each
/// input, the node of the join expression that this input reads.
static ActionsDAG readPreJoinColumns(
    ActionsDAG predicate, const ActionsDAG::NodeRawConstPtrs & input_origins, const PreJoinColumns & pre_join_columns,
    const Block & left_header, const Block & right_header)
{
    const auto & inputs = predicate.getInputs();
    VectorWithMemoryTracking<const String *> labels;
    bool has_label = false;
    for (size_t index = 0; index < inputs.size(); ++index)
    {
        auto it = pre_join_columns.find(input_origins.at(index));
        if (it == pre_join_columns.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Input {} of a join predicate is not an output of the pre-join actions", inputs[index]->result_name);
        const auto & header = it->second.side == JoinTableSide::Left ? left_header : right_header;
        labels.push_back(&getSlotLabel(header, it->second.position));
        has_label |= *labels.back() != inputs[index]->result_name;
    }
    if (!has_label)
        return predicate;

    /// A function keeps the names of its arguments: an input with a label is read through an alias.
    ActionsDAG result;
    ActionsDAG::NodeMapping substitutions;
    for (size_t index = 0; index < inputs.size(); ++index)
    {
        const auto * column = &result.addInput(*labels[index], inputs[index]->result_type);
        if (column->result_name != inputs[index]->result_name)
            column = &result.addAlias(*column, inputs[index]->result_name);
        substitutions.emplace(inputs[index], column);
    }

    auto outputs = predicate.getOutputs();
    result.splice(std::move(predicate), substitutions, std::move(outputs));
    return result;
}

/// The position of each column of `sources` in a result that has the columns of the left input and then the columns
/// of the right input.
static InputPositions getPositionsInBothInputs(const VectorWithMemoryTracking<JoinColumnSource> & sources, size_t left_columns)
{
    InputPositions positions;
    positions.reserve(sources.size());
    for (const auto & source : sources)
        positions.emplace_back(source.side == JoinTableSide::Left ? source.position : left_columns + source.position);
    return positions;
}

static void constructInequalityJoinStep(
    QueryPlanNode & node,
    ActionsDAG left_pre_join_actions,
    ActionsDAG right_pre_join_actions,
    ActionsDAG post_join_actions,
    const std::pair<String, bool> & residual_filter_condition,
    InequalityJoinPlanDescription description,
    std::optional<BoundJoinPredicate> residual_condition,
    const PreJoinColumns & pre_join_columns,
    const VectorWithMemoryTracking<JoinColumnSource> & post_join_sources,
    JoinKind kind,
    JoinStrictness strictness,
    const JoinSettings & join_settings,
    const SortingStep::Settings & sort_settings,
    size_t max_step_description_length,
    QueryPlan::Nodes & nodes)
{
    if (node.children.size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected 2 children, got {}", node.children.size());

    auto * join_left_node = node.children[0];
    auto * join_right_node = node.children[1];

    makeExpressionNodeOnTopOf(*join_left_node, std::move(left_pre_join_actions), nodes, makeDescription("Left Pre Join Actions"));

    makeExpressionNodeOnTopOf(*join_right_node, std::move(right_pre_join_actions), nodes, makeDescription("Right Pre Join Actions"));

    /// Pre-sort each input by its first-condition key: the operator then builds the L1 order
    /// with an O(n) merge of two sorted runs instead of sorting the whole union. The sort is
    /// always ascending with NULLS LAST regardless of the operator (a descending L1 iterates
    /// the materialized inputs backwards), which lets `optimizeReadInOrder` relax or elide it
    /// when the table is already ordered by the key. Which condition gets the sort is a
    /// planner degree of freedom; fixed to the first condition for now.
    auto add_sorting = [&](QueryPlan::Node *& sort_node, const String & key_name, JoinTableSide join_table_side)
    {
        SortDescription sort_description;
        sort_description.emplace_back(key_name);

        auto sorting_step = std::make_unique<SortingStep>(
            sort_node->step->getOutputHeader(), std::move(sort_description), 0 /*limit*/, sort_settings, true /*is_sorting_for_merge_join*/);
        sorting_step->setStepDescription(fmt::format("Sort {} before JOIN", join_table_side), max_step_description_length);
        sort_node = &nodes.emplace_back(QueryPlan::Node{std::move(sorting_step), {sort_node}});
    };

    InequalityJoinConditions conditions;
    {
        const auto & left_pre_join_header = *join_left_node->step->getOutputHeader();
        const auto & right_pre_join_header = *join_right_node->step->getOutputHeader();
        for (size_t i = 0; i < 2; ++i)
        {
            conditions[i].op = description.operators[i];
            conditions[i].left_key_position = getPreJoinPosition(description.key_nodes_left[i], JoinTableSide::Left, pre_join_columns);
            conditions[i].right_key_position = getPreJoinPosition(description.key_nodes_right[i], JoinTableSide::Right, pre_join_columns);
        }

        add_sorting(join_left_node, getSlotLabel(left_pre_join_header, conditions[0].left_key_position), JoinTableSide::Left);
        add_sorting(join_right_node, getSlotLabel(right_pre_join_header, conditions[0].right_key_position), JoinTableSide::Right);
    }

    const auto & left_header = join_left_node->step->getOutputHeader();
    const auto & right_header = join_right_node->step->getOutputHeader();

    /// `max_joined_block_size_rows = 0` means the result block size is bound by `max_block_size` alone.
    size_t max_block_size = join_settings.max_joined_block_size_rows
        ? std::min<size_t>(join_settings.max_block_size, join_settings.max_joined_block_size_rows)
        : join_settings.max_block_size;

    SizeLimits size_limits(join_settings.max_rows_in_join, join_settings.max_bytes_in_join, join_settings.join_overflow_mode);
    node.step = std::make_unique<InequalityJoinStep>(
        left_header, right_header, conditions, std::move(residual_condition), kind, strictness,
        /*inputs_sorted_by_first_key=*/ true, size_limits, max_block_size, join_settings.max_joined_block_size_bytes);

    node.children = {join_left_node, join_right_node};

    makePostJoinNode(
        node, std::move(post_join_actions), getPositionsInBothInputs(post_join_sources, left_header->columns()),
        residual_filter_condition, nodes);
}

static void constructBlockNestedLoopJoinStep(
    QueryPlanNode & node,
    ActionsDAG left_pre_join_actions,
    ActionsDAG right_pre_join_actions,
    ActionsDAG post_join_actions,
    const std::pair<String, bool> & residual_filter_condition,
    BoundJoinPredicate predicate,
    const VectorWithMemoryTracking<JoinColumnSource> & post_join_sources,
    JoinKind kind,
    JoinStrictness strictness,
    const JoinSettings & join_settings,
    TemporaryDataOnDiskScopePtr tmp_data,
    QueryPlan::Nodes & nodes)
{
    if (node.children.size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected 2 children, got {}", node.children.size());

    auto * join_left_node = node.children[0];
    auto * join_right_node = node.children[1];

    makeExpressionNodeOnTopOf(*join_left_node, std::move(left_pre_join_actions), nodes, makeDescription("Left Pre Join Actions"));

    makeExpressionNodeOnTopOf(*join_right_node, std::move(right_pre_join_actions), nodes, makeDescription("Right Pre Join Actions"));

    const size_t left_columns = join_left_node->step->getOutputHeader()->columns();

    /// `max_joined_block_size_rows = 0` means the result block size is bound by `max_block_size` alone.
    size_t max_block_size = join_settings.max_joined_block_size_rows
        ? std::min<size_t>(join_settings.max_block_size, join_settings.max_joined_block_size_rows)
        : join_settings.max_block_size;

    /// The build side is a materialized cross-join side with a predicate on top, so it is kept the
    /// way a cross join keeps one: compressed past the same thresholds, and streamed to disk once
    /// it no longer fits. `max_rows_in_join` / `max_bytes_in_join` stay a hard limit on it, so that
    /// spilling does not quietly change what `join_overflow_mode` means.
    BlockNestedLoopStoreSettings store_settings{
        .min_rows_to_compress = join_settings.cross_join_min_rows_to_compress,
        .min_bytes_to_compress = join_settings.cross_join_min_bytes_to_compress,
        .max_bytes_in_memory = join_settings.getEffectiveMaxBytesBeforeExternalJoin(),
        .tmp_data = std::move(tmp_data),
        .temporary_files_codec = join_settings.temporary_files_codec,
        .temporary_files_buffer_size = join_settings.temporary_files_buffer_size,
    };

    SizeLimits size_limits(join_settings.max_rows_in_join, join_settings.max_bytes_in_join, join_settings.join_overflow_mode);
    node.step = std::make_unique<BlockNestedLoopJoinStep>(
        join_left_node->step->getOutputHeader(), join_right_node->step->getOutputHeader(),
        std::move(predicate), kind, strictness,
        size_limits, std::move(store_settings), max_block_size, join_settings.max_joined_block_size_bytes,
        join_settings.min_joined_block_size_rows, join_settings.min_joined_block_size_bytes,
        join_settings.join_analyze_mode);

    node.children = {join_left_node, join_right_node};

    makePostJoinNode(
        node, std::move(post_join_actions), getPositionsInBothInputs(post_join_sources, left_columns),
        residual_filter_condition, nodes);
}

/// `INTERSECT` compares all columns, so a joined row has the same values on both sides, except for the sign of a float zero.
/// Outputs the probe side columns, except for floats, under the names of the build side ones, so nothing after the join changes.
static void outputFromProbe(
    const JoinOperator & join_operator, JoinExpressionActions & expression_actions, ActionsDAG::NodeRawConstPtrs & actions_after_join)
{
    /// For each build side column, find the probe side column that its key compares it with.
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> probe_column_for;
    for (const auto & key : join_operator.expression)
    {
        auto [op, left, right] = key.asBinaryPredicate();
        if (left.fromRight())
            std::swap(left, right);
        const bool input_columns
            = left.getNode()->type == ActionsDAG::ActionType::INPUT && right.getNode()->type == ActionsDAG::ActionType::INPUT;
        if (op != JoinConditionOperator::NullSafeEquals || !left.fromLeft() || !right.fromRight() || !input_columns)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "A key of the join that executes `INTERSECT` does not compare a column of each side: {}", key.dump());
        probe_column_for[right.getNode()] = left.getNode();
    }

    /// Replace each build side output by the probe side column with the same values. Other outputs, such as a constant
    /// left when nothing of the result is used, stay.
    auto dag = expression_actions.getActionsDAG();
    for (auto & output : actions_after_join)
    {
        if (!JoinActionRef(output, expression_actions).fromRight())
            continue;

        const auto * column = output->type == ActionsDAG::ActionType::ALIAS ? output->children.front() : output;
        auto it = probe_column_for.find(column);
        if (it == probe_column_for.end() || !it->second->result_type->equals(*output->result_type))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "The output {} of the join that executes `INTERSECT` has no key with a probe side column of the same type",
                output->result_name);

        /// `-0.` matches `0.`, so only the build side row has the right sign of zero.
        if (hasTypeThatCanContainFloat(output->result_type))
            continue;

        const auto * from_probe = &dag->addAlias(*it->second, output->result_name);
        std::ranges::replace(dag->getOutputs(), output, from_probe);
        output = from_probe;
    }
}

static VectorWithMemoryTracking<JoinClauseSpec> bindJoinClauses(
    const VectorWithMemoryTracking<JoinClauseNodes> & join_clauses, const PreJoinColumns & pre_join_columns)
{
    VectorWithMemoryTracking<JoinClauseSpec> clauses;
    for (const auto & clause_nodes : join_clauses)
    {
        auto & clause = clauses.emplace_back();
        for (const auto & key : clause_nodes.keys)
            clause.keys.push_back({
                getPreJoinPosition(key.left, JoinTableSide::Left, pre_join_columns),
                getPreJoinPosition(key.right, JoinTableSide::Right, pre_join_columns),
                key.null_safe});
        if (clause_nodes.left_condition)
            clause.left_condition = getPreJoinPosition(clause_nodes.left_condition, JoinTableSide::Left, pre_join_columns);
        if (clause_nodes.right_condition)
            clause.right_condition = getPreJoinPosition(clause_nodes.right_condition, JoinTableSide::Right, pre_join_columns);
    }
    return clauses;
}

/// A join returns one column when nothing reads its result, so that a block has its number of rows.
static std::optional<JoinColumnSource> getColumnForRowCount(const Block & left_header, const Block & right_header)
{
    if (left_header.columns())
        return JoinColumnSource{JoinTableSide::Left, 0};
    if (right_header.columns())
        return JoinColumnSource{JoinTableSide::Right, 0};
    return {};
}

/// The pre-join column that each input of the post-join actions reads. `post_join_inputs` has the node that each
/// input reads.
static VectorWithMemoryTracking<JoinColumnSource> getPostJoinSources(
    const ActionsDAG & post_join_actions,
    const UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> & post_join_inputs,
    const PreJoinColumns & pre_join_columns)
{
    VectorWithMemoryTracking<JoinColumnSource> sources;
    for (const auto * input : post_join_actions.getInputs())
    {
        auto origin = post_join_inputs.find(input);
        auto source = origin == post_join_inputs.end() ? pre_join_columns.end() : pre_join_columns.find(origin->second);
        if (source == pre_join_columns.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Input {} of the post-join actions is not an output of the pre-join actions", input->result_name);
        sources.push_back(source->second);
    }
    return sources;
}

/// The columns that the post-join actions read, in the order in which the join returns them: the columns of the left
/// input in its order, then the columns of the right input.
static VectorWithMemoryTracking<JoinColumnSource> getJoinOutputs(
    const VectorWithMemoryTracking<JoinColumnSource> & post_join_sources, const Block & left_header, const Block & right_header)
{
    const size_t left_columns = left_header.columns();
    const size_t right_columns = right_header.columns();
    VectorWithMemoryTracking<UInt8> is_left_column_read(left_columns);
    VectorWithMemoryTracking<UInt8> is_right_column_read(right_columns);
    for (const auto & source : post_join_sources)
    {
        auto & is_read = source.side == JoinTableSide::Left ? is_left_column_read : is_right_column_read;
        is_read.at(source.position) = true;
    }

    VectorWithMemoryTracking<JoinColumnSource> outputs;
    for (size_t position = 0; position < left_columns; ++position)
        if (is_left_column_read[position])
            outputs.push_back({JoinTableSide::Left, position});
    for (size_t position = 0; position < right_columns; ++position)
        if (is_right_column_read[position])
            outputs.push_back({JoinTableSide::Right, position});

    if (outputs.empty())
        if (auto source = getColumnForRowCount(left_header, right_header))
            outputs.push_back(*source);
    return outputs;
}

static SharedHeader getJoinResultHeader(
    const VectorWithMemoryTracking<JoinColumnSource> & outputs, const Block & left_header, const Block & right_header)
{
    ColumnsWithTypeAndName columns;
    columns.reserve(outputs.size());
    for (const auto & source : outputs)
        columns.push_back((source.side == JoinTableSide::Left ? left_header : right_header).getByPosition(source.position));
    return std::make_shared<const Block>(std::move(columns));
}

static bool readsNode(const ActionsDAG::Node * action, const ActionsDAG::Node * node)
{
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    StackWithMemoryTracking<const ActionsDAG::Node *> stack;
    stack.push(action);
    while (!stack.empty())
    {
        const auto * current = stack.top();
        stack.pop();
        if (current == node)
            return true;
        if (!visited.insert(current).second)
            continue;
        for (const auto * child : current->children)
            stack.push(child);
    }
    return false;
}

/// Merges `actions`, the actions of the right side that follow the join, into the pre-join actions of the right
/// input. The right input then returns `actions` first, and after them its columns that `actions` do not read.
/// A reader of a column that `actions` read gets the action that has the name of the column and reads it:
/// the planner gives a converted column the name of its source.
static void mergeActionsAfterJoinIntoRightInput(
    ActionsDAG & right_dag, const ActionsDAG::NodeRawConstPtrs & actions, PreJoinColumns & pre_join_columns)
{
    const auto old_outputs = right_dag.getOutputs();
    ActionsDAG::NodeRawConstPtrs old_origins(old_outputs.size());
    for (const auto & [origin, source] : pre_join_columns)
        if (source.side == JoinTableSide::Right)
            old_origins.at(source.position) = origin;

    /// An input of the merged actions reads the pre-join column of its origin.
    /// An input whose origin the right input does not return stays an input.
    ActionsDAG::NodeMapping copy_map;
    auto merged_actions = ActionsDAG::cloneSubDAG(actions, copy_map, /*remove_aliases=*/ false);
    const auto origins = getOriginsOfInputs(merged_actions, copy_map);
    ActionsDAG::NodeMapping substitutions;
    VectorWithMemoryTracking<bool> is_read(old_outputs.size(), false);
    for (size_t input = 0; input < origins.size(); ++input)
    {
        auto source = pre_join_columns.find(origins[input]);
        if (source == pre_join_columns.end() || source->second.side != JoinTableSide::Right)
            continue;
        substitutions.emplace(merged_actions.getInputs()[input], old_outputs[source->second.position]);
        is_read[source->second.position] = true;
    }
    std::erase_if(pre_join_columns, [](const auto & column) { return column.second.side == JoinTableSide::Right; });

    auto outputs = merged_actions.getOutputs();
    for (size_t position = 0; position < actions.size(); ++position)
        pre_join_columns.emplace(actions[position], JoinColumnSource{JoinTableSide::Right, position});

    for (size_t old_position = 0; old_position < old_outputs.size(); ++old_position)
    {
        const auto * origin = old_origins[old_position];
        if (!is_read[old_position])
        {
            if (origin)
                pre_join_columns.emplace(origin, JoinColumnSource{JoinTableSide::Right, outputs.size()});
            outputs.push_back(old_outputs[old_position]);
            continue;
        }

        if (!origin || pre_join_columns.contains(origin))
            continue;

        for (size_t position = 0; position < actions.size(); ++position)
        {
            if (actions[position]->result_name == origin->result_name && readsNode(actions[position], origin))
            {
                pre_join_columns.emplace(origin, JoinColumnSource{JoinTableSide::Right, position});
                break;
            }
        }
    }

    right_dag.splice(std::move(merged_actions), substitutions, std::move(outputs));
}

/// The right header of a join with a table of the `Join` engine: the labels of the query with the types that the
/// table returns. `storage_columns` has the column of the table for each column of `right_header`.
/// A key that `is_promoted_key` marks is `Nullable` when its left key is: an unmatched left row then has `NULL` in it
/// and not the default value of the table, which `firstNonDefault` would prefer over the `NULL` of the left key.
static SharedHeader getRightHeaderOfStorageJoin(
    const Block & right_header,
    const VectorWithMemoryTracking<String> & storage_columns,
    const Block & storage_header,
    const VectorWithMemoryTracking<bool> & is_promoted_key,
    JoinKind kind,
    const VectorWithMemoryTracking<JoinClauseSpec> & clauses,
    const Block & left_header)
{
    ColumnsWithTypeAndName columns = right_header.getColumnsWithTypeAndName();
    for (size_t position = 0; position < columns.size(); ++position)
    {
        const auto * storage_column = storage_header.findByName(storage_columns[position]);
        if (!storage_column)
            continue;

        auto & column = columns[position];
        column.type = storage_column->type;
        column.column = nullptr;

        if (!is_promoted_key[position] || !isLeftOrFull(kind) || clauses.size() != 1
            || isNullableOrLowCardinalityNullable(column.type) || !JoinCommon::canBecomeNullable(column.type))
            continue;

        /// The first equality that reads the key of the table gives the left key.
        for (const auto & key : clauses.front().keys)
        {
            if (storage_columns[key.right] != storage_columns[position])
                continue;
            if (isNullableOrLowCardinalityNullable(left_header.getByPosition(key.left).type))
                column.type = JoinCommon::convertTypeToNullable(column.type);
            break;
        }
    }
    return std::make_shared<const Block>(std::move(columns));
}

/// `indexHint` is always 1 and only index analysis reads its argument, which a condition still in `ON` never reaches.
static bool isIndexHint(const JoinActionRef & condition)
{
    const auto * node = condition.getNode();
    return node->type == ActionsDAG::ActionType::FUNCTION && FunctionIndexHint::tryGet(node->function_base);
}

static QueryPlanNode buildPhysicalJoinImpl(
    VectorWithMemoryTracking<QueryPlanNode *> children,
    JoinOperator join_operator,
    JoinExpressionActions expression_actions,
    JoinSettings join_settings,
    JoinAlgorithmParams join_algorithm_params,
    const SortingStep::Settings & sorting_settings,
    ActionsDAG::NodeRawConstPtrs actions_after_join,
    const QueryPlanOptimizationSettings & optimization_settings,
    QueryPlan::Nodes & nodes,
    LogicalJoinInfo && logical_join_info,
    bool disjunctions_optimization_applied,
    const UnorderedMapWithMemoryTracking<String, ColumnStats> & right_relation_column_stats)
{
    auto * logical_lookup = typeid_cast<JoinStepLogicalLookup *>(children.back()->step.get());

    /// The size limits of a join would truncate the result of a set operation. `Dynamic` keys are hashed the same way as
    /// in the set operation.
    if (join_operator.set_operation != JoinSetOperation::None)
    {
        join_settings.join_algorithms = {JoinAlgorithm::HASH};
        join_settings.allow_dynamic_type_in_join_keys = true;
        join_settings.max_rows_in_join = 0;
        join_settings.max_bytes_in_join = 0;
    }

    JoinParameters parameters;
    parameters.settings = join_settings;
    parameters.join_use_nulls = logical_lookup && logical_lookup->useNulls();
    parameters.max_bytes_before_external_join = join_settings.getEffectiveMaxBytesBeforeExternalJoin();
    parameters.tmp_data = Context::getGlobalContextInstance()->getTempDataOnDisk();

    PreparedJoinStorage prepared_join_storage;
    if (logical_lookup)
    {
        prepared_join_storage = std::move(logical_lookup->getPreparedJoinStorage());
        parameters.storage_join = prepared_join_storage.storage_join;
        parameters.storage_key_value = prepared_join_storage.storage_key_value;
    }

    auto & join_expression = join_operator.expression;

    std::erase_if(join_expression, isIndexHint);

    const bool is_join_without_expression = isCrossOrComma(join_operator.kind) || isPaste(join_operator.kind);

    const bool is_always_true_predicate = !is_join_without_expression && join_expression.empty();
    const bool is_always_false_predicate = join_expression.size() == 1
        && join_expression[0].getType()->onlyNull()
        && std::get<0>(join_expression[0].asBinaryPredicate()) == JoinConditionOperator::Unknown;
    /// When we do JOIN ON NULL or JOIN ON 1 we create dummy columns and in fact joining on 1 = 0 or 1 = 1.
    /// For INNER JOIN we could just do CROSS, but for OUTER result depends on whether any table is empty or not.
    /// ASOF JOIN is excluded: a constant expression cannot contain the required inequality predicate,
    /// and marking the join as a join with constant would leave `join_clauses` empty.
    /// Instead, it is rejected below with INVALID_JOIN_ON_EXPRESSION.
    std::optional<bool> folded_predicate_value;
    if (join_operator.strictness != JoinStrictness::Asof && (is_always_true_predicate || is_always_false_predicate))
    {
        folded_predicate_value = join_expression.empty();
        join_expression.clear();
    }

    VectorWithMemoryTracking<JoinActionRef> used_expressions;

    JoinPlanningContext planning_context;
    planning_context.is_storage_join = bool(prepared_join_storage);
    planning_context.is_prebuilt_hash_join = bool(prepared_join_storage.storage_join);
    for (const auto * node : actions_after_join)
    {
        if (node->type == ActionsDAG::ActionType::ALIAS)
        planning_context.actions_after_join_map[node->result_name] = node->children.at(0);
    }

    if (join_operator.set_operation == JoinSetOperation::IntersectDistinct)
    {
        /// The outputs are columns of the first arm, or only a constant when nothing of the result is used.
        const bool first_arm_is_left = std::ranges::none_of(
            actions_after_join, [&](const auto * output) { return JoinActionRef(output, expression_actions).fromRight(); });

        /// The build side of `INTERSECT` is needed only for the keys if the rows come from the probe side.
        if (!first_arm_is_left)
            outputFromProbe(join_operator, expression_actions, actions_after_join);
    }

    /// Selectivity estimates for the InequalityJoin key condition choice; only needed when the choice is
    /// not forced, i.e. there are more eligible inequality conditions than the two the operator
    /// uses as keys.
    if (!planning_context.is_storage_join
        && children.size() == 2
        && join_settings.isAlgorithmEnabled(JoinAlgorithm::INEQUALITY)
        && InequalityJoinStep::isSupportedJoinType(join_operator.kind, join_operator.strictness))
    {
        size_t eligible_conditions = 0;
        for (const auto & condition : join_operator.expression)
            eligible_conditions += tryGetInequalityJoinKeyCondition(condition).has_value();
        if (eligible_conditions > 2)
        {
            const QueryPlanOptimizations::RelationStatsOptions stats_options{
                .find_single_node_read = &optimization_settings.find_single_node_read};
            planning_context.left_column_stats = QueryPlanOptimizations::estimateReadRowsCount(*children[0], stats_options).column_stats;
            planning_context.right_column_stats = QueryPlanOptimizations::estimateReadRowsCount(*children[1], stats_options).column_stats;
        }
    }


    bool is_disjunctive_condition = false;
    bool use_block_nested_loop = false;
    std::optional<InequalityJoinPlanDescription> inequality_join_description;
    VectorWithMemoryTracking<JoinClauseNodes> join_clauses;
    ASOFJoinInequality asof_inequality = ASOFJoinInequality::None;
    if (!is_join_without_expression && !folded_predicate_value)
    {
        /// The position of `inequality` in the `join_algorithm` list sets its priority: listed first,
        /// it claims the join before the equality conditions are claimed as hash join keys
        /// (they become a filter over the join result for ALL INNER, or a residual condition
        /// inside the operator for the other kinds); listed after other algorithms, it is used
        /// only when no equality conditions are found.
        if (isInequalityJoinPreferred(join_operator, join_settings))
            inequality_join_description = tryExtractInequalityJoinDescription(
                join_expression, join_operator, used_expressions, join_settings, planning_context);

        bool has_keys = !inequality_join_description
            && addJoinPredicatesToClause(
                join_expression, join_clauses.emplace_back(), used_expressions, join_settings, planning_context,
                join_operator.shared_runtime_filter_descriptors);

        if (!inequality_join_description && !has_keys && join_operator.strictness != JoinStrictness::Asof)
        {
            /// No equality keys were found: drop the empty clause added above; the disjunctive
            /// path below builds its own clauses, InequalityJoin does not use them at all.
            join_clauses.pop_back();

            if (join_settings.isAlgorithmEnabled(JoinAlgorithm::INEQUALITY))
                inequality_join_description = tryExtractInequalityJoinDescription(
                    join_expression, join_operator, used_expressions, join_settings, planning_context);

            if (!inequality_join_description)
            {
                bool can_convert_to_cross = (isInner(join_operator.kind) || isCrossOrComma(join_operator.kind))
                    && join_settings.isAlgorithmEnabled(JoinAlgorithm::HASH)
                    && join_operator.strictness == JoinStrictness::All;

                /// The last resort, which needs nothing to be determined about the keys: the whole
                /// condition is evaluated on candidate pairs inside the nested loop operator.
                /// TODO: the operator could also take over the two paths below - the cartesian
                /// product with a filter on top, and the disjunction of equi-clauses - both of which
                /// it subsumes. Both work today, so taking them over needs perf validation first.
                /// TODO: build the smaller side rather than always the right one, which means
                /// swapping the inputs here as `InequalityJoinStep::swap_inputs` does.
                const bool is_supported_by_block_nested_loop = BlockNestedLoopJoinStep::isSupportedJoinType(
                    join_operator.kind, join_operator.strictness);
                bool can_use_block_nested_loop = is_supported_by_block_nested_loop && join_settings.allow_block_nested_loop_join;

                /// Point at the setting only when it is what stands in the way, and not when the
                /// join type is one the operator cannot express anyway.
                const std::string_view error_hint = is_supported_by_block_nested_loop
                    ? ", set allow_block_nested_loop_join = 1 to execute it as a block nested loop join"
                    : "";

                is_disjunctive_condition = tryAddDisjunctiveConditions(
                    join_expression, join_clauses, used_expressions, join_settings, planning_context,
                    join_operator.shared_runtime_filter_descriptors, !can_convert_to_cross && !can_use_block_nested_loop,
                    error_hint);

                if (!is_disjunctive_condition)
                {
                    if (can_convert_to_cross)
                    {
                        join_operator.kind = JoinKind::Cross;
                        join_operator.residual_filter.append_range(join_expression);
                        join_expression.clear();
                    }
                    else if (can_use_block_nested_loop)
                        use_block_nested_loop = true;
                    else
                        throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION, "Cannot determine join keys in JOIN ON expression {}{}",
                            formatJoinCondition(join_expression), error_hint);
                }
            }
        }
    }
    else if (!join_expression.empty())
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected JOIN ON expression {} for {} JOIN",
            formatJoinCondition(join_expression), toString(join_operator.kind));
    }

    if (join_operator.strictness == JoinStrictness::Asof)
    {
        if (is_disjunctive_condition)
            throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION, "ASOF join does not support multiple disjuncts in JOIN ON expression");

        /// Find strictly only one inequality in predicate list for ASOF join
        chassert(join_clauses.size() == 1);
        auto found_asof_predicate_it = join_expression.end();
        for (auto it = join_expression.begin(); it != join_expression.end(); ++it)
        {
            auto [predicate_op, lhs, rhs] = it->asBinaryPredicate();
            auto asof_inequality_op = operatorToAsofInequality(predicate_op);
            if (!asof_inequality_op)
                continue;

            if (lhs.fromRight() && rhs.fromLeft())
            {
                *asof_inequality_op = reverseASOFJoinInequality(*asof_inequality_op);
                std::swap(lhs, rhs);
            }
            else if (!lhs.fromLeft() || !rhs.fromRight())
                continue;

            if (found_asof_predicate_it != join_expression.end())
                throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION, "ASOF join does not support multiple inequality predicates in JOIN ON expression");
            found_asof_predicate_it = it;

            predicateOperandsToCommonType(
                lhs, rhs, join_settings, planning_context, /* allow_conversion_to_subtype= */ false);

            used_expressions.push_back(lhs);
            used_expressions.push_back(rhs);

            asof_inequality = *asof_inequality_op;
            join_clauses.front().keys.push_back({lhs.getNode(), rhs.getNode(), /*null_safe=*/ false});
        }
        if (found_asof_predicate_it == join_expression.end())
        {
            /// The equality predicates have already been taken out of `join_expression` by the loop above,
            /// so for the common mistake - `ASOF JOIN ... ON l.a = r.a`, with no inequality at all - what is
            /// left to print is nothing, and the message used to end in ", in .".
            const auto remaining_condition = formatJoinCondition(join_expression);
            /// Equality predicates are optional for an ASOF join, so mention them only when there are some.
            const bool has_equality_keys = !join_clauses.front().keys.empty();
            throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                "ASOF join requires one inequality predicate (<, <=, > or >=) in the JOIN ON expression{}{}",
                has_equality_keys ? ", in addition to the equality predicates" : "",
                remaining_condition.empty() ? "" : fmt::format(", but only found: {}", remaining_condition));
        }

        join_expression.erase(found_asof_predicate_it);
    }

    /// For InequalityJoin and the block nested loop join there is no join clause to attach single-side
    /// conditions to; conditions remaining in `join_expression` become a filter over the join
    /// result (ALL INNER) or the operator's own condition (the other kinds) below. Attaching
    /// eligible single-side conditions as pre-join filters is a possible follow-up optimization.
    if (!inequality_join_description && !use_block_nested_loop)
    {
        if (auto left_pre_filter_condition = concatConditions(join_expression, JoinTableSide::Left))
        {
            join_clauses.at(join_clauses.size() - 1).left_condition = left_pre_filter_condition.getNode();
            used_expressions.push_back(left_pre_filter_condition);
        }

        /// A `StorageJoin` right side is a prebuilt join read by stored column name rather than a
        /// stream, so no query-specific filter can be evaluated over it. The other two terms negate
        /// `build_mixed_join_expression` below, so such a condition becomes a post-join filter.
        const bool right_condition_is_applied_after_join
            = prepared_join_storage.storage_join && !is_disjunctive_condition && canPushDownFromOn(join_operator);

        if (!right_condition_is_applied_after_join)
        {
            if (auto right_pre_filter_condition = concatConditions(join_expression, JoinTableSide::Right))
            {
                join_clauses.at(join_clauses.size() - 1).right_condition = right_pre_filter_condition.getNode();
                used_expressions.push_back(right_pre_filter_condition);
            }
        }
    }

    /// Conditions left in `join_expression` belong to the JOIN ON clause, while
    /// `join_operator.residual_filter` is a WHERE-like filter applied to the join result
    /// (e.g. an inner-join predicate placed above an outer join by join reordering).
    /// For INNER and CROSS joins the two are equivalent and both can be applied as a filter
    /// after the join. For OUTER joins ON conditions affect matching (non-matching rows are
    /// NULL-extended, not dropped), so they are evaluated during the join as a mixed join
    /// expression, while the residual filter still drops rows from the result.
    JoinActionRef on_clause_condition = concatConditions(join_expression);
    JoinActionRef residual_filter_condition = concatConditions(join_operator.residual_filter);

    /// The block nested loop operator evaluates the whole ON condition itself, so `canPushDownFromOn`
    /// is bypassed for it: turning the condition into a filter over the join result is exactly the
    /// cartesian product materialization the operator exists to avoid.
    const bool build_mixed_join_expression = on_clause_condition
        && (is_disjunctive_condition || use_block_nested_loop || !canPushDownFromOn(join_operator));

    /// A prepared storage delivers its columns already converted to `Nullable`, so the conversion is
    /// dropped from the right-side expression below and the aliased `Nullable` node is what the join
    /// is expected to output. The exceptions are the joins that read the prepared storage as an
    /// ordinary stream and apply `join_use_nulls` themselves.
    ///
    /// The block nested loop operator is one: it pads unmatched rows with the type's default, so for
    /// it the conversion has to stay where every other right input has it: in the right pre-join
    /// actions.
    ///
    /// A mixed join expression is the other, for a key-value storage: it is evaluated during the
    /// join, over the right columns as they were stored, and only the hash family evaluates it at all.
    /// `DirectKeyValueJoin` declines a mixed condition, so such a join always runs an algorithm that
    /// reads the key-value storage as an ordinary stream. Handing it a pre-converted right side would
    /// replace the non-`Nullable` columns the mixed condition is built on with `Nullable` ones, and
    /// the condition would then read columns of other types.
    const bool right_nullable_from_prepared_storage = prepared_join_storage && !use_block_nested_loop
        && !(prepared_join_storage.storage_key_value && build_mixed_join_expression);

    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> actions_after_join_fold;
    for (const auto * action : actions_after_join)
    {
        if (action->type == ActionsDAG::ActionType::ALIAS)
        {
            if (right_nullable_from_prepared_storage && JoinActionRef(action, expression_actions).fromRight())
            {
                /// StorageJoin should convert to nullable by itself.
            }
            else
            {
                /// x (Alias) -> toNullable(x) -> x (Input)
                action = action->children.at(0);
                /// toNullable(x) -> x (Input)
            }
        }

        actions_after_join_fold[action] = action;
    }

    VectorWithMemoryTracking<const ActionsDAG::Node *> required_residual_nodes;
    /// A condition can share nodes (`x + x` in a chain), so each node is visited once: the number of paths is exponential.
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited_condition_nodes;
    auto collect_required_input_nodes = [&](const JoinActionRef & condition)
    {
        if (!condition)
            return;
        StackWithMemoryTracking<const ActionsDAG::Node *> stack;
        stack.push(condition.getNode());
        while (!stack.empty())
        {
            const auto * node = stack.top();
            stack.pop();
            if (!visited_condition_nodes.insert(node).second)
                continue;
            if (node->type == ActionsDAG::ActionType::INPUT)
            {
                if (actions_after_join_fold.contains(node))
                    continue;
                actions_after_join_fold[node] = node;
                required_residual_nodes.push_back(node);
            }
            for (const auto * child : node->children)
                stack.push(child);
        }
    };
    collect_required_input_nodes(on_clause_condition);
    collect_required_input_nodes(residual_filter_condition);

    /// The condition that the join evaluates on pairs of rows, and the node that each of its inputs reads.
    std::optional<ActionsDAG> mixed_join_dag;
    ActionsDAG::NodeRawConstPtrs mixed_join_expression_inputs;
    if (build_mixed_join_expression)
    {
        ActionsDAG::NodeMapping copy_map;
        mixed_join_dag = ActionsDAG::cloneSubDAG({on_clause_condition.getNode()}, copy_map, /*remove_aliases=*/ false);
        mixed_join_expression_inputs = getOriginsOfInputs(*mixed_join_dag, copy_map);
        /// InequalityJoin evaluates this condition per batch of candidate pairs and indexes the result by
        /// a pair's position in that batch, so it must preserve the number of rows.
        if (inequality_join_description && mixed_join_dag->hasArrayJoin())
        {
            throw Exception(
                ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                "Condition '{}' from JOIN ON section contains 'arrayJoin', which changes the number of rows. "
                "If the expansion depends on one side only, use ARRAY JOIN in a subquery before the JOIN",
                on_clause_condition.getColumnName());
        }
        on_clause_condition = JoinActionRef(nullptr);
    }

    if (on_clause_condition)
    {
        /// ON-clause conditions of an inner-like join are equivalent to a filter after the join.
        VectorWithMemoryTracking<JoinActionRef> filter_conditions;
        filter_conditions.push_back(on_clause_condition);
        if (residual_filter_condition)
            filter_conditions.push_back(residual_filter_condition);
        residual_filter_condition = concatConditions(filter_conditions);
    }

    for (const auto * action : actions_after_join)
    {
        if (action->type == ActionsDAG::ActionType::ALIAS)
        {
            if (right_nullable_from_prepared_storage && JoinActionRef(action, expression_actions).fromRight())
            {
                if (prepared_join_storage.storage_key_value)
                {
                    /// The whole action is merged into the right-side DAG below, so the DAG gets only its inputs.
                    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
                    StackWithMemoryTracking<const ActionsDAG::Node *> stack;
                    stack.push(action);
                    while (!stack.empty())
                    {
                        const auto * node = stack.top();
                        stack.pop();
                        if (!visited.insert(node).second)
                            continue;
                        if (node->type == ActionsDAG::ActionType::INPUT)
                            used_expressions.emplace_back(node, expression_actions);
                        for (const auto * child : node->children)
                            stack.push(child);
                    }
                    continue;
                }
                /// x (Alias) -> toNullable(x) -> x (Input)
                action = action->children.at(0)->children.at(0);
                /// toNullable(x) -> x (Input)
            }
            else
                action = action->children.at(0);
        }
        used_expressions.emplace_back(action, expression_actions);
    }

    for (const auto * action : required_residual_nodes)
        used_expressions.emplace_back(action, expression_actions);

    /// An input that only feeds a used expression, such as the `toNullable(x)` key under `join_use_nulls`
    /// or a key cast to a common type, is not passed to the join as a column of its own: the join would
    /// keep it as payload for nothing. `ActionsDAG::updateHeader` drops such consumed inputs anyway.
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> consumed_inputs;
    {
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> used_nodes;
        for (const auto & expression : used_expressions)
            used_nodes.insert(expression.getNode());

        /// The used expressions can share nodes (`p1 = p0 AND p0` chains), so each node is visited once,
        /// not once per path: otherwise the walk takes exponential time in the depth of such a chain.
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
        StackWithMemoryTracking<const ActionsDAG::Node *> stack;
        for (const auto * node : used_nodes)
            for (const auto * child : node->children)
                stack.push(child);
        while (!stack.empty())
        {
            const auto * node = stack.top();
            stack.pop();
            if (!visited.insert(node).second)
                continue;
            if (node->type == ActionsDAG::ActionType::INPUT)
            {
                if (!used_nodes.contains(node))
                    consumed_inputs.insert(node);
                continue;
            }
            for (const auto * child : node->children)
                stack.push(child);
        }
    }

    if (children.size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected 2 children, got {}", children.size());
    const SharedHeaders child_headers{children[0]->step->getOutputHeader(), children[1]->step->getOutputHeader()};

    /// The join passes each column of a child on. The slot of an input says which column the input reads.
    for (const auto & child_inputs : expression_actions.inputsByRelation(child_headers))
    {
        for (const auto * input : child_inputs)
        {
            if (!input)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "A column of the inputs [{}] and [{}] has no input in the join expressions:\n{}",
                    child_headers[0]->dumpNames(), child_headers[1]->dumpNames(), expression_actions.getActionsDAG()->dumpDAG());

            if (!consumed_inputs.contains(input))
                used_expressions.emplace_back(input, expression_actions);
        }
    }

    {
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> seen_used_expressions;
        auto it = std::remove_if(used_expressions.begin(), used_expressions.end(),
            [&](const JoinActionRef & x) { return !seen_used_expressions.insert(x.getNode()).second; });
        used_expressions.erase(it, used_expressions.end());
    }

    const auto is_left_expression = [](const auto & node) { return node.fromLeft() || node.fromNone(); };
    const auto is_right_expression = [](const auto & node) { return node.fromRight(); };

    /// The pre-join actions of a side read the columns of its child that the slots of the inputs give.
    const auto get_pre_join_actions = [&](const auto & is_side_expression, const Block & child_header)
    {
        ActionsDAG::NodeRawConstPtrs side_expressions;
        for (const auto & expression : used_expressions)
            if (is_side_expression(expression))
                side_expressions.push_back(expression.getNode());

        ActionsDAG::NodeMapping copy_map;
        auto dag = ActionsDAG::cloneSubDAG(side_expressions, copy_map, /*remove_aliases=*/ false);
        InputPositions positions;
        for (const auto * origin : getOriginsOfInputs(dag, copy_map))
            positions.emplace_back(expression_actions.getInputSlot(origin).position);
        return bindActionsByNames(std::move(dag), positions, child_header);
    };
    ActionsDAG left_dag = get_pre_join_actions(is_left_expression, *child_headers[0]);
    ActionsDAG right_dag = get_pre_join_actions(is_right_expression, *child_headers[1]);

    /// The pre-join actions of a side return its used expressions first, in their order.
    PreJoinColumns pre_join_columns;
    {
        size_t left_position = 0;
        size_t right_position = 0;
        for (const auto & expression : used_expressions)
        {
            if (is_left_expression(expression))
            {
                pre_join_columns[expression.getNode()] = {JoinTableSide::Left, left_position};
                ++left_position;
            }
            else if (is_right_expression(expression))
            {
                pre_join_columns[expression.getNode()] = {JoinTableSide::Right, right_position};
                ++right_position;
            }
        }
    }

    mergeEqualPreJoinColumns(left_dag, JoinTableSide::Left, pre_join_columns);
    /// The columns of a prepared storage correspond one to one to the pre-join columns of the right side.
    if (!prepared_join_storage)
        mergeEqualPreJoinColumns(right_dag, JoinTableSide::Right, pre_join_columns);

    const auto is_right_action = [&](const auto * action) { return JoinActionRef(action, expression_actions).fromRight(); };

    if (logical_lookup && prepared_join_storage.storage_key_value && right_nullable_from_prepared_storage)
    {
        ActionsDAG::NodeRawConstPtrs right_actions_after_join;
        std::ranges::copy_if(actions_after_join, std::back_inserter(right_actions_after_join), is_right_action);
        mergeActionsAfterJoinIntoRightInput(right_dag, right_actions_after_join, pre_join_columns);
    }

    auto & right_storage_columns = parameters.right_storage_columns;
    if (prepared_join_storage)
    {
        for (const auto * output : right_dag.getOutputs())
        {
            auto it = prepared_join_storage.column_mapping.find(output->result_name);
            right_storage_columns.push_back(it == prepared_join_storage.column_mapping.end() ? String() : it->second);
        }
    }

    const bool has_private_labels = labelRepeatedNames(left_dag, right_dag);

    SharedHeader left_sample_block = blockWithActionsDAGOutput(left_dag);
    SharedHeader right_sample_block = blockWithActionsDAGOutput(right_dag);

    ExpressionActionsPtr mixed_join_expression;
    if (mixed_join_dag)
    {
        mixed_join_dag = readPreJoinColumns(
            std::move(*mixed_join_dag), mixed_join_expression_inputs, pre_join_columns, *left_sample_block, *right_sample_block);
        mixed_join_expression = std::make_shared<ExpressionActions>(std::move(*mixed_join_dag), optimization_settings.actions_settings);
    }

    auto common_dag = expression_actions.getActionsDAG();

    bool can_remove_residual_filter = false;
    auto & required_output_nodes = common_dag->getOutputs();
    if (residual_filter_condition && !std::ranges::contains(required_output_nodes, residual_filter_condition.getNode()))
    {
        can_remove_residual_filter = true;
        required_output_nodes.emplace_back(residual_filter_condition.getNode());
    }

    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, const ActionsDAG::Node *> residual_dag_inputs;
    ActionsDAG residual_dag = ActionsDAG::foldActionsByProjection(actions_after_join_fold, required_output_nodes, /*substitutions=*/ {}, &residual_dag_inputs);

    /// Output `i` of the post-join actions computes `required_output_nodes[i]`.
    String residual_filter_condition_name;
    if (residual_filter_condition)
    {
        const size_t filter_output = std::ranges::find(required_output_nodes, residual_filter_condition.getNode()) - required_output_nodes.begin();
        residual_filter_condition_name = namePostJoinFilterColumn(residual_dag, filter_output, can_remove_residual_filter);
    }

    /// A table of the `Join` engine returns its columns as it has them. The actions of the right side that follow
    /// the join then run on the result of the join, and the post-join actions read their results.
    ActionsDAG::NodeRawConstPtrs right_type_corrections;
    if (logical_lookup && prepared_join_storage.storage_join && !use_block_nested_loop)
        std::ranges::copy_if(actions_after_join, std::back_inserter(right_type_corrections), [&](const auto * action)
        {
            return action->type != ActionsDAG::ActionType::INPUT && is_right_action(action);
        });

    /// The pre-join columns that the steps above the join read. The first ones are the inputs of the post-join
    /// actions, except the inputs that read a correction.
    VectorWithMemoryTracking<JoinColumnSource> post_join_sources;
    /// With corrections: what each input of the post-join actions reads.
    VectorWithMemoryTracking<FilledJoinPostInput> post_join_inputs;
    /// The pre-join column that each input of `right_type_correction_actions` reads.
    VectorWithMemoryTracking<JoinColumnSource> correction_sources;
    ActionsDAG right_type_correction_actions;
    if (right_type_corrections.empty())
        post_join_sources = getPostJoinSources(residual_dag, residual_dag_inputs, pre_join_columns);

    if (use_block_nested_loop)
    {
        QueryPlanNode node;
        node.children = std::move(children);
        constructBlockNestedLoopJoinStep(
            node, std::move(left_dag), std::move(right_dag), std::move(residual_dag),
            std::make_pair(residual_filter_condition_name, can_remove_residual_filter),
            bindJoinPredicate(std::move(mixed_join_expression), mixed_join_expression_inputs, pre_join_columns),
            post_join_sources, join_operator.kind, join_operator.strictness,
            join_settings, parameters.getTempDataOnDisk(), nodes);
        return node;
    }

    if (inequality_join_description)
    {
        QueryPlanNode node;
        node.children = std::move(children);
        std::optional<BoundJoinPredicate> inequality_join_residual;
        if (mixed_join_expression)
            inequality_join_residual = bindJoinPredicate(
                std::move(mixed_join_expression), mixed_join_expression_inputs, pre_join_columns);
        constructInequalityJoinStep(
            node, std::move(left_dag), std::move(right_dag), std::move(residual_dag),
            std::make_pair(residual_filter_condition_name, can_remove_residual_filter),
            std::move(*inequality_join_description), std::move(inequality_join_residual), pre_join_columns,
            post_join_sources, join_operator.kind, join_operator.strictness,
            join_settings, sorting_settings,
            optimization_settings.max_step_description_length, nodes);
        return node;
    }

    /// Only a join with a table of the `Join` engine has corrections, and it takes neither of the two paths above.
    if (!right_type_corrections.empty())
    {
        /// A computed key can consume the input that a correction reads. The table rejects such a key with its
        /// own error, so the checks of the algorithm choice come before the corrections look for their inputs.
        checkJoinBeforeAlgorithmChoice(parameters, mixed_join_expression != nullptr, *right_sample_block);

        for (const auto * input : residual_dag.getInputs())
        {
            auto origin = residual_dag_inputs.find(input);
            if (origin == residual_dag_inputs.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Input {} of the post-join actions reads no node", input->result_name);

            if (auto source = pre_join_columns.find(origin->second); source != pre_join_columns.end())
            {
                post_join_sources.push_back(source->second);
                post_join_inputs.push_back({.source = source->second, .correction = 0});
            }
            else if (auto correction = std::ranges::find(right_type_corrections, origin->second); correction != right_type_corrections.end())
                post_join_inputs.push_back(
                    {.source = std::nullopt, .correction = static_cast<size_t>(correction - right_type_corrections.begin())});
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Input {} of the post-join actions is not an output of the pre-join actions", input->result_name);
        }

        ActionsDAG::NodeMapping copy_map;
        auto corrections = ActionsDAG::cloneSubDAG(right_type_corrections, copy_map, /*remove_aliases=*/ false);
        const auto correction_inputs = getOriginsOfInputs(corrections, copy_map);
        for (const auto * origin : correction_inputs)
        {
            correction_sources.push_back({JoinTableSide::Right, getPreJoinPosition(origin, JoinTableSide::Right, pre_join_columns)});
            post_join_sources.push_back(correction_sources.back());
        }
        right_type_correction_actions = std::move(corrections);
    }

    /// Right keys of the Join engine whose output type is corrected after the join (USING
    /// common-type promotion). For a LEFT/FULL join these must be emitted as Nullable so an
    /// unmatched-left row fills NULL; the raw right key of a `JOIN ... ON` is not corrected here
    /// and must keep its storage type.
    VectorWithMemoryTracking<bool> using_promoted_right_keys(right_sample_block->columns(), false);
    for (const auto & source : correction_sources)
        using_promoted_right_keys[source.position] = true;

    {
        auto spec = std::make_shared<JoinSpec>();
        spec->left_header = left_sample_block;
        spec->right_header = right_sample_block;
        spec->kind = join_operator.kind;
        spec->strictness = join_operator.strictness;
        spec->set_operation = join_operator.set_operation;
        spec->clauses = bindJoinClauses(join_clauses, pre_join_columns);
        spec->asof = asof_inequality;
        if (mixed_join_expression)
            spec->mixed = bindJoinPredicate(std::move(mixed_join_expression), mixed_join_expression_inputs, pre_join_columns);
        if (prepared_join_storage.storage_join)
            spec->right_header = getRightHeaderOfStorageJoin(
                *right_sample_block, right_storage_columns, prepared_join_storage.storage_join->getStorageHeader(),
                using_promoted_right_keys, spec->kind, spec->clauses, *left_sample_block);
        spec->outputs = getJoinOutputs(post_join_sources, *left_sample_block, *right_sample_block);
        spec->result_header = getJoinResultHeader(spec->outputs, *left_sample_block, *spec->right_header);
        /// A table of the `Join` engine checks the join itself first, with its own errors.
        if (!prepared_join_storage.storage_join)
            spec->validate();

        parameters.spec = std::move(spec);
    }

    for (const auto & clause : join_clauses)
        for (const auto & filter : clause.runtime_filters)
            parameters.runtime_filters.push_back(
                {filter.descriptor, getPreJoinPosition(filter.right_key, JoinTableSide::Right, pre_join_columns)});

    const bool right_has_strings = !QueryPlanOptimizations::getStringColumnNames(*right_sample_block).empty();
    /// The row store and the packed `String` keys need the average sizes of the right columns.
    const bool needs_right_column_avg_bytes
        = join_settings.enable_hash_join_row_store || join_settings.enable_packed_string_keys_in_hash_join;
    if (needs_right_column_avg_bytes && !planning_context.is_storage_join && children.size() == 2 && right_has_strings)
    {
        /// A step taken over the wire has neither the statistics nor the row estimate of the right side. This host
        /// estimates the read of the right side itself. The rows are used only for the choice of packed `String` keys.
        const bool needs_local_rows = join_settings.enable_packed_string_keys_in_hash_join && !join_algorithm_params.rhs_size_estimation;
        auto right_column_stats = right_relation_column_stats;
        if (right_column_stats.empty() || needs_local_rows)
        {
            const NameSet string_columns = QueryPlanOptimizations::getStringColumnNames(*children[1]->step->getOutputHeader());
            auto local_estimate = QueryPlanOptimizations::estimateReadRowsCount(
                *children[1],
                QueryPlanOptimizations::RelationStatsOptions{
                    .find_single_node_read = &optimization_settings.find_single_node_read, .required_columns = &string_columns});
            if (needs_local_rows)
                join_algorithm_params.local_rhs_rows_estimation = local_estimate.estimated_rows;
            if (right_column_stats.empty())
                right_column_stats = std::move(local_estimate.column_stats);
        }
        QueryPlanOptimizations::remapColumnStats(right_column_stats, right_dag);
        auto & avg_bytes = join_algorithm_params.right_column_avg_bytes;
        for (const auto * output : right_dag.getOutputs())
        {
            auto stats = right_column_stats.find(output->result_name);
            avg_bytes.push_back(stats == right_column_stats.end() ? 0 : stats->second.avg_bytes);
        }

        const auto & spec = *parameters.spec;
        if (spec.hasOneClause())
        {
            const auto & keys = spec.getOnlyClause().keys;
            const size_t hash_keys = keys.size() - (spec.strictness == JoinStrictness::Asof);
            if (hash_keys == 1 && holdsInputValues(*right_dag.getOutputs()[keys.front().right]))
                join_algorithm_params.right_hash_key_avg_bytes = avg_bytes[keys.front().right];
        }
    }

    /// A cartesian join, a join with a folded `ON` and a `PASTE JOIN` have one implementation each, so the `join_algorithm`
    /// setting does not apply to them. A table of the `Join` engine checks the join itself.
    JoinPtr join_algorithm_ptr;
    if (!parameters.storage_join)
    {
        if (isCrossOrComma(join_operator.kind))
            join_algorithm_ptr = std::make_shared<ConstantJoin>(
                std::make_shared<const JoinParameters>(parameters), right_sample_block, /*predicate_value_=*/ true, join_algorithm_params.join_any_take_last_row);
        else if (folded_predicate_value)
            join_algorithm_ptr = std::make_shared<ConstantJoin>(
                std::make_shared<const JoinParameters>(parameters), right_sample_block, *folded_predicate_value, join_algorithm_params.join_any_take_last_row);
        else if (isPaste(join_operator.kind))
            join_algorithm_ptr = std::make_shared<PasteJoin>(std::make_shared<const JoinParameters>(parameters));
    }

    if (!join_algorithm_ptr)
        join_algorithm_ptr = chooseJoinAlgorithm(std::move(parameters), join_algorithm_params);
    if (prepared_join_storage.storage_join)
        join_algorithm_ptr->getJoinSpec().validate();

    QueryPlanNode node;
    node.children = std::move(children);
    if (!join_algorithm_ptr->isFilled())
    {
        if (!right_type_corrections.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A join with a table of the Join engine is not filled");

        constructPhysicalStep(
            node, std::move(left_dag), std::move(right_dag), std::move(residual_dag), std::make_pair(residual_filter_condition_name, can_remove_residual_filter),
            std::move(join_algorithm_ptr), optimization_settings, join_settings, sorting_settings, nodes, std::move(logical_join_info),
            disjunctions_optimization_applied, post_join_sources, has_private_labels);
    }
    else
    {
        if (right_type_corrections.empty())
            for (const auto & source : post_join_sources)
                post_join_inputs.push_back({.source = source, .correction = 0});

        constructPhysicalStep(
            node,
            std::move(left_dag),
            std::move(right_type_correction_actions),
            correction_sources,
            std::move(residual_dag),
            post_join_inputs,
            std::make_pair(residual_filter_condition_name, can_remove_residual_filter),
            std::move(join_algorithm_ptr),
            has_private_labels,
            join_settings,
            nodes,
            disjunctions_optimization_applied);
    }
    return node;
}

void JoinStepLogical::buildPhysicalJoin(
    QueryPlanNode & node,
    const QueryPlanOptimizationSettings & optimization_settings,
    QueryPlan::Nodes & nodes)
{
    auto * join_step = typeid_cast<JoinStepLogical *>(node.step.get());
    if (!join_step || node.children.empty())
    {
        if (node.step)
        {
            const auto & step = *node.step;
            auto type_name = demangle(typeid(step).name());
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected JoinStepLogical, got '{}' of type {} with {} children", node.step->getName(), type_name, node.children.size());
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected JoinStepLogical, got {}", !join_step ? "nullptr" : "empty children");
    }

    /// The planned algorithm goes first, the user's list stays its fallback.
    auto join_settings = join_step->join_settings;
    if (const auto planned = join_step->planned_algorithm)
    {
        std::erase(join_settings.join_algorithms, *planned);
        join_settings.join_algorithms.insert(join_settings.join_algorithms.begin(), *planned);
    }

    /// A subquery can disable the statistics of its joins: the setting of the query is not enough.
    const bool collect_hash_table_stats
        = optimization_settings.collect_hash_table_stats_during_joins && join_settings.collect_hash_table_stats_during_joins;
    UInt64 hash_table_key_hash = collect_hash_table_stats ? join_step->getRightHashTableCacheKey() : 0;
    UInt64 join_output_key_hash = collect_hash_table_stats ? join_step->getJoinOutputCacheKey() : 0;

    if (!join_step->join_algorithm_params)
    {
        join_step->join_algorithm_params = std::make_unique<JoinAlgorithmParams>(
            join_settings,
            optimization_settings.max_threads,
            hash_table_key_hash,
            join_output_key_hash,
            optimization_settings.max_entries_for_hash_table_stats,
            optimization_settings.initial_query_id,
            optimization_settings.lock_acquire_timeout);

        if (join_step->right_relation.estimated_rows)
            join_step->join_algorithm_params->rhs_size_estimation = join_step->right_relation.estimated_rows;

        if (join_output_key_hash)
            join_step->join_algorithm_params->previous_run = getHashJoinMatchHint(StatsCollectingParams{
                /*key_=*/join_output_key_hash,
                /*enable=*/optimization_settings.collect_hash_table_stats_during_joins,
                optimization_settings.max_entries_for_hash_table_stats,
                optimization_settings.max_size_to_preallocate_for_joins});

        const auto & probe = join_step->left_relation;
        const auto & build = join_step->right_relation;
        const auto & op = join_step->getJoinOperator();
        const auto & previous_run = join_step->join_algorithm_params->previous_run;
        size_t & probe_streams_cutoff = join_step->join_algorithm_params->probe_streams_cutoff;
        if (build.rows_exact && build.estimated_rows == 0 && isEmptyForEmptyRightSide(op.kind, op.strictness))
            probe_streams_cutoff = 0;
        else if (previous_run)
            probe_streams_cutoff
                = previous_run->probe_rows > join_settings.max_block_size ? optimization_settings.max_threads : previous_run->probe_blocks;
        /// An exact or index-derived count bounds the rows read; a statistics estimate does not. An estimate of
        /// at most one row is trusted anyway: if it is wrong, the probe only keeps its single stream.
        else if (probe.estimated_rows
                 && (*probe.estimated_rows <= 1
                     || ((probe.rows_exact || probe.source == RowEstimateSource::PrimaryIndex)
                         && *probe.estimated_rows <= join_settings.max_block_size)))
            probe_streams_cutoff = 0;
        else
            probe_streams_cutoff = 2;

        join_step->join_algorithm_params->sender_estimated_small_right_side = join_step->sender_estimated_small_right_side;
        join_step->join_algorithm_params->runtime_filter_keeps_matching_rows = join_step->runtime_filter_keeps_matching_rows;

        if (join_step->result_rows_estimation)
            join_step->join_algorithm_params->result_rows_estimation = join_step->result_rows_estimation;

        join_step->join_algorithm_params->inputs_sorted_by_join_key = join_step->inputs_sorted_by_key;

        if (hash_table_key_hash)
        {
            StatsCollectingParams params{
                /*key_=*/hash_table_key_hash,
                /*enable=*/ optimization_settings.collect_hash_table_stats_during_joins,
                optimization_settings.max_entries_for_hash_table_stats,
                optimization_settings.max_size_to_preallocate_for_joins};
            auto & hash_table_stats = getHashTablesStatistics<HashJoinEntry>();
            if (auto hint = hash_table_stats.getSizeHint(params))
                join_step->join_algorithm_params->rhs_size_estimation = hint->source_rows;
        }
    }

    LogicalJoinInfo logical_join_info{
        .readable_relation_name = join_step->getReadableRelationName(),
        .estimation = join_step->getEstimation(),
        .locality = join_step->join_operator.locality,
        .cluster_id = join_step->getClusterId(),
        .has_runtime_filters = join_step->hasRuntimeFilters(),
    };

    auto new_node = buildPhysicalJoinImpl(
        node.children,
        join_step->join_operator,
        std::move(join_step->expression_actions),
        join_settings,
        *join_step->join_algorithm_params,
        join_step->sorting_settings,
        join_step->actions_after_join,
        optimization_settings,
        nodes,
        std::move(logical_join_info),
        /// The physical step inherits the guard. `tryPushDownFilter` runs a second time over the tree
        /// once join runtime filters have been added, and by then this join is physical, so it is the
        /// physical step the guard is read off. That read is inert today - `JoinStep` is built without
        /// `use_join_disjunctions_push_down`, so the push-down cannot run on it either way - but the
        /// field is what decides it if that ever changes, and a default `false` would decide it wrong.
        join_step->isDisjunctionsOptimizationApplied(),
        join_step->right_relation.column_stats
    );

    new_node.cost_estimation = node.cost_estimation;

    node = std::move(new_node);
}

using NameToColumnMap = UnorderedMapWithMemoryTracking<std::string_view, ColumnWithTypeAndName>;

static const ColumnConst * findInlinableConstant(const ActionsDAG::Node * node, const NameToColumnMap & constants)
{
    if (node->type != ActionsDAG::ActionType::INPUT)
        return nullptr;

    auto it = constants.find(node->result_name);
    if (it == constants.end() || !it->second.type->equals(*node->result_type))
        return nullptr;

    return typeid_cast<const ColumnConst *>(it->second.column.get());
}

static void inlineConstantInputs(ActionsDAG & dag, const NameToColumnMap & constants)
{
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> bound_inputs(dag.getInputs().begin(), dag.getInputs().end());

    for (const auto & node : dag.getNodes())
    {
        if (node.type != ActionsDAG::ActionType::INPUT || bound_inputs.contains(&node))
            continue;

        const auto * constant = findInlinableConstant(&node, constants);
        if (!constant)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Cannot evaluate condition, column {} is neither available in the stream nor a known constant",
                node.result_name);

        ActionsDAG::Node const_node;
        const_node.type = ActionsDAG::ActionType::COLUMN;
        const_node.result_name = node.result_name;
        const_node.result_type = node.result_type;
        const_node.column = ColumnConst::create(constant->getDataColumnPtr(), 0);

        const_cast<ActionsDAG::Node &>(node) = std::move(const_node);
    }
}

static bool areOppositeJoinSides(const JoinActionRef & lhs, const JoinActionRef & rhs)
{
    return (lhs.fromLeft() && rhs.fromRight()) || (lhs.fromRight() && rhs.fromLeft());
}

static bool canBeEvaluatedOnSide(
    const JoinActionRef & condition, JoinTableSide side, const NameToColumnMap & constants)
{
    if (side == JoinTableSide::Left && (condition.fromLeft() || condition.fromNone()))
        return true;
    if (side == JoinTableSide::Right && condition.fromRight())
        return true;

    if (constants.empty())
        return false;

    /// Skip evalutation of equiality conditions, since it's used for join key extraction
    auto [op, lhs, rhs] = condition.asBinaryPredicate();
    bool is_equality = op == JoinConditionOperator::Equals || op == JoinConditionOperator::NullSafeEquals;
    if (is_equality && areOppositeJoinSides(lhs, rhs))
        return false;

    bool reads_own_column = false;
    StackWithMemoryTracking<JoinActionRef> stack;
    stack.push(condition);

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    while (!stack.empty())
    {
        auto action = stack.top();
        stack.pop();

        const auto * raw_node = action.getNode();
        if (!visited.insert(raw_node).second)
            continue;

        if (raw_node->type == ActionsDAG::ActionType::INPUT)
        {
            if (side == JoinTableSide::Left ? action.fromLeft() : action.fromRight())
                reads_own_column = true;
            else if (!findInlinableConstant(raw_node, constants))
                return false;
        }
        else if (raw_node->type == ActionsDAG::ActionType::ALIAS)
        {
            for (const auto & argument : action.getArguments())
                stack.push(argument);
        }
        else if (raw_node->type == ActionsDAG::ActionType::FUNCTION
            && raw_node->function_base
            && raw_node->function_base->isDeterministic())
        {
            for (const auto & argument : action.getArguments())
                stack.push(argument);
        }
        else if (raw_node->type == ActionsDAG::ActionType::COLUMN)
        {
            /// Column represent a constant value, so it can be evaluated on any side
            continue;
        }
        else
        {
            return false;
        }
    }

    return reads_own_column;
}

std::optional<ActionsDAG::ActionsForFilterPushDown> JoinStepLogical::getFilterActions(
    JoinTableSide side, const SharedHeader & left_header, const SharedHeader & right_header)
{
    if (!canPushDownFromOn(join_operator, side))
        return {};

    const auto & stream_header = side == JoinTableSide::Left ? left_header : right_header;
    const auto & opposite_header = side == JoinTableSide::Right ? left_header : right_header;

    NameToColumnMap header_constants;
    {
        for (const auto & column : opposite_header->getColumnsWithTypeAndName())
            if (column.column && isColumnConst(*column.column))
                header_constants.emplace(column.name, column);
    }

    ActionsDAG::NodeRawConstPtrs extracted;
    VectorWithMemoryTracking<JoinActionRef> kept;
    kept.reserve(join_operator.expression.size());
    for (const auto & condition : join_operator.expression)
    {
        if (canBeEvaluatedOnSide(condition, side, header_constants))
            extracted.push_back(toBoolIfNeeded(condition).getNode());
        else
            kept.push_back(condition);
    }

    if (extracted.empty())
        return {};

    auto filter_actions = ActionsDAG::createActionsForConjunction(extracted, stream_header->getColumnsWithTypeAndName());
    if (!filter_actions)
        return {};

    inlineConstantInputs(filter_actions->dag, header_constants);

    join_operator.expression = std::move(kept);
    return filter_actions;
}

static void remapNodes(ActionsDAG::NodeRawConstPtrs & keys, const ActionsDAG::NodeMapping & node_map)
{
    for (const auto *& key : keys)
    {
        if (auto it = node_map.find(key); it != node_map.end())
            key = it->second;
    }
}

/// The DAG that calculates `keys` of one side from the columns of that side: the columns of `stream_header`, then
/// the calculated keys. An input of a key reads the column at its slot. `keys` become nodes of the result.
static ActionsDAG cloneSubdagWithInputs(
    const SharedHeader & stream_header, ActionsDAG::NodeRawConstPtrs & keys, const JoinExpressionActions & expression_actions, size_t side)
{
    ActionsDAG dag(stream_header->getColumnsWithTypeAndName(), /* duplicate_const_columns */ false);
    const auto & header_inputs = dag.getInputs();

    ActionsDAG::NodeMapping node_map;
    auto second_dag = ActionsDAG::cloneSubDAG(keys, node_map, false);
    remapNodes(keys, node_map);

    ActionsDAG::NodeMapping substitutions;
    for (const auto & [original, cloned] : node_map)
    {
        if (original->type != ActionsDAG::ActionType::INPUT)
            continue;

        const auto slot = expression_actions.getInputSlot(original);
        if (slot.relation != side || slot.position >= header_inputs.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Input {} of a join key reads position {} of relation {}, expected a column of relation {} with the header [{}]",
                original->result_name, slot.position, slot.relation, side, stream_header->dumpNames());

        substitutions.emplace(cloned, header_inputs[slot.position]);
    }

    remapNodes(keys, substitutions);

    auto outputs = header_inputs;
    outputs.append_range(keys | std::views::filter([&](const auto * node) { return node->type != ActionsDAG::ActionType::INPUT; }));
    dag.splice(std::move(second_dag), substitutions, std::move(outputs));

    return dag;
}

std::optional<std::pair<JoinStepLogical::ActionsDAGWithKeys, JoinStepLogical::ActionsDAGWithKeys>>
JoinStepLogical::preCalculateKeys(const SharedHeader & left_header, const SharedHeader & right_header)
{
    auto & join_expression = join_operator.expression;

    ActionsDAG::NodeRawConstPtrs left_keys;
    ActionsDAG::NodeRawConstPtrs right_keys;

    /// A calculated key is a new column after the columns of its side, in the order of `cloneSubdagWithInputs`.
    std::array<size_t, 2> next_key_position{left_header->columns(), right_header->columns()};
    const auto add_key_input = [&](const JoinActionRef & key)
    {
        const size_t side = key.fromLeft() ? 0 : 1;
        const size_t position = next_key_position[side];
        ++next_key_position[side];
        return expression_actions.addInput(key.getColumnName(), key.getType(), {side, position});
    };

    for (auto & expr : join_expression)
    {
        auto [predicate_op, lhs, rhs] = expr.asBinaryPredicate();
        if (predicate_op != JoinConditionOperator::Equals)
            continue;

        bool is_key_pair = (lhs.fromLeft() && rhs.fromRight()) || (lhs.fromRight() && rhs.fromLeft());

        /// The callers compare the extracted keys at their least supertype, so `FixedString` vs `String` values, also as
        /// tuple elements, leave here normalized: the `String` ones trimmed, the others by the cast to the common type.
        const auto lhs_type = lhs.getType();
        const auto rhs_type = rhs.getType();
        const bool has_strings_to_trim = is_key_pair
            && (hasAlignedStringVsFixedStringElement(lhs_type, rhs_type) || hasAlignedStringVsFixedStringElement(rhs_type, lhs_type));
        /// Without a common type the join reports the mismatch itself.
        if (auto common_type = has_strings_to_trim ? tryGetLeastSupertype(DataTypes{lhs_type, rhs_type}) : nullptr)
        {
            common_type = promoteBoolForComparison(common_type, {lhs_type, rhs_type});
            auto normalize = [&](JoinActionRef & operand, const DataTypePtr & other_type)
            {
                operand = JoinActionRef::transform({operand}, [&](ActionsDAG & dag, auto && nodes)
                {
                    const auto * node = addTrimZeroBytes(dag, nodes.at(0), other_type);
                    return node->result_type->equals(*common_type) ? node : &dag.addCast(*node, common_type, {}, nullptr);
                });
            };
            normalize(lhs, rhs_type);
            normalize(rhs, lhs_type);
            expr = JoinActionRef::transform({lhs, rhs}, JoinActionRef::AddFunction(predicate_op));
        }

        const auto * left_node = lhs.getNode();
        const auto * right_node = rhs.getNode();
        if (lhs.fromLeft() && rhs.fromRight())
        {
            left_keys.push_back(left_node);
            right_keys.push_back(right_node);
        }
        else if (lhs.fromRight() && rhs.fromLeft())
        {
            left_keys.push_back(right_node);
            right_keys.push_back(left_node);
        }
        else
        {
            continue;
        }

        /// Replace keys expression with calculated inputs. The replaced expression and the inputs only it read stay
        /// unused in the DAG; the unused-columns pass after the runtime filters prunes them and the columns they read.
        if (left_node->type != ActionsDAG::ActionType::INPUT ||
            right_node->type != ActionsDAG::ActionType::INPUT)
        {
            if (left_node->type != ActionsDAG::ActionType::INPUT)
                lhs = add_key_input(lhs);
            if (right_node->type != ActionsDAG::ActionType::INPUT)
                rhs = add_key_input(rhs);
            expr = JoinActionRef::transform({lhs, rhs}, JoinActionRef::AddFunction(predicate_op));
        }
    }

    if (left_keys.empty() || right_keys.empty())
        return {};

    auto left_dag = cloneSubdagWithInputs(left_header, left_keys, expression_actions, 0);
    auto right_dag = cloneSubdagWithInputs(right_header, right_keys, expression_actions, 1);

    /// Both headers change together: the inputs of the calculated keys of both sides are in the DAG already.
    updateInputHeaders({std::make_shared<Block>(left_dag.getResultColumns()), std::make_shared<Block>(right_dag.getResultColumns())});

    return std::make_optional(std::pair{
        ActionsDAGWithKeys{std::move(left_dag), std::move(left_keys)},
        ActionsDAGWithKeys{std::move(right_dag), std::move(right_keys)},
    });
}

VectorWithMemoryTracking<JoinActionRef> JoinStepLogical::getInputActions() const
{
    VectorWithMemoryTracking<JoinActionRef> input_actions;
    const auto & raw_inputs = expression_actions.getActionsDAG()->getInputs();
    for (const auto * node : raw_inputs)
        input_actions.emplace_back(node, expression_actions);
    return input_actions;
}


VectorWithMemoryTracking<JoinActionRef> JoinStepLogical::getOutputActions() const
{
    VectorWithMemoryTracking<JoinActionRef> output_actions;
    const auto & raw_outputs = expression_actions.getActionsDAG()->getOutputs();
    for (const auto * node : raw_outputs)
        output_actions.emplace_back(node, expression_actions);
    return output_actions;
}


void JoinStepLogical::serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const
{
    join_settings.updatePlanSettings(settings, version);
    sorting_settings.updatePlanSettings(settings, version);
}

static void serializeNodeList(
    WriteBuffer & out,
    const UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> & node_to_id,
    const ActionsDAG::NodeRawConstPtrs & nodes)
{
    writeVarUInt(nodes.size(), out);
    for (const auto * node : nodes)
    {
        if (auto it = node_to_id.find(node); it != node_to_id.end())
            writeVarUInt(it->second, out);
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find node '{}' in node map", node->result_name);
    }
}

bool JoinStepLogical::headersShareColumnName(const Block & left_header, const Block & right_header)
{
    return std::ranges::any_of(left_header, [&right_header](const auto & column) { return right_header.has(column.name); });
}

/// Step versions 2 and 3 have only the side of each input. Their reader gives the n-th input of a name on a side
/// the n-th column of that name. A step with other slots cannot be written for them.
static void checkReaderRecoversInputSlots(const JoinExpressionActions & expression_actions, const SharedHeaders & input_headers)
{
    std::array<ActionsDAG::NodeRawConstPtrs, 2> side_inputs;
    for (const auto * input : expression_actions.getActionsDAG()->getInputs())
    {
        const size_t side = expression_actions.getInputSlot(input).relation;
        if (side > 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Input {} of the join has no single source side", input->result_name);
        side_inputs[side].push_back(input);
    }

    for (size_t side = 0; side < 2; ++side)
    {
        const auto header_columns = mapHeaderColumnsToInputs(side_inputs[side], *input_headers[side]);
        for (size_t position = 0; position < header_columns.size(); ++position)
        {
            if (header_columns.passesThrough(position))
                continue;

            const auto * input = side_inputs[side][header_columns.read_by[position]];
            if (expression_actions.getInputSlot(input).position != position)
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "Serializing a join whose input {} reads position {} of [{}], where the name finds position {}, "
                    "requires query plan serialization version >= {}",
                    input->result_name, expression_actions.getInputSlot(input).position, input_headers[side]->dumpNames(), position,
                    DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_JOIN_INPUT_POSITIONS);
        }
    }
}

/// The source assignments of the join expressions as pairs of a node id and a mask of the relations 0 and 1,
/// in the order of the node ids.
static VectorWithMemoryTracking<std::pair<size_t, UInt64>> getSerializedSourceAssignments(
    const JoinExpressionActions & expression_actions, const UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> & node_to_id)
{
    VectorWithMemoryTracking<std::pair<size_t, UInt64>> assignments;
    for (const auto & [node, sources] : expression_actions.getSourceAssignments())
    {
        auto it = node_to_id.find(node);
        if (it == node_to_id.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A source assignment of a join is for a node that is not in its actions DAG");

        UInt64 mask = 0;
        for (size_t relation : sources)
        {
            if (relation > 1)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Expression {} of a join has the source relations {}, expected only 0 and 1", node->result_name, toString(sources));
            mask |= UInt64(1) << relation;
        }
        assignments.emplace_back(it->second, mask);
    }
    std::ranges::sort(assignments);
    return assignments;
}

/// Bits of the flags byte written by `JoinStepLogical::serialize`. A reader that does not know the first bit
/// ignores it. The second bit adds bytes to the step, so only step version 3 and above writes it.
static constexpr UInt8 JOIN_LOGICAL_FLAG_DISJUNCTIONS_OPTIMIZATION_APPLIED = 1 << 0;
static constexpr UInt8 JOIN_LOGICAL_FLAG_HAS_SOURCE_ASSIGNMENTS = 1 << 1;

void JoinStepLogical::serialize(Serialization & ctx) const
{
    auto actions_dag = expression_actions.getActionsDAG();
    const auto node_to_id = actions_dag->getNodeToIdMap();

    /// The checks of the input bindings and of the peer run before the first byte.
    expression_actions.checkInputSlots(input_headers);
    if (ctx.step_version < 4)
        checkReaderRecoversInputSlots(expression_actions, input_headers);
    if (ctx.step_version < 2 && headersShareColumnName(*input_headers.front(), *input_headers.back()))
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Serializing a join whose two inputs share a column name requires query plan serialization version >= {}",
            DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_JOIN_INPUT_SIDES);

    const auto source_assignments = getSerializedSourceAssignments(expression_actions, node_to_id);
    if (ctx.step_version < 3 && !source_assignments.empty())
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Serializing a join with a source relation assigned to an expression that reads no input "
            "requires query plan serialization version >= {}",
            DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_JOIN_SOURCE_ASSIGNMENTS);

    UInt8 flags = 0;
    if (disjunctions_optimization_applied)
        flags |= JOIN_LOGICAL_FLAG_DISJUNCTIONS_OPTIMIZATION_APPLIED;
    if (!source_assignments.empty())
        flags |= JOIN_LOGICAL_FLAG_HAS_SOURCE_ASSIGNMENTS;
    writeIntBinary(flags, ctx.out);

    writeVarUInt(1, ctx.out);
    actions_dag->serialize(ctx.out, ctx.actions_dag_version, ctx.registry);

    /// Inputs of both sides can share a name (`__join_result_dummy`), so the side cannot be inferred from it.
    /// Two columns of one side can share a name too, so version 4 adds the position on the side.
    if (ctx.step_version >= 2)
    {
        for (const auto * input : actions_dag->getInputs())
        {
            const auto slot = expression_actions.getInputSlot(input);
            writeIntBinary(UInt8(slot.relation), ctx.out);
            if (ctx.step_version >= 4)
                writeVarUInt(slot.position, ctx.out);
        }
    }

    /// The DAG does not have the relations assigned to a node that reads no input. Every assignment is written,
    /// because the reader can have other children for a node (see `__getScalar` in `ActionsDAG::serializeNodes`).
    if (!source_assignments.empty())
    {
        writeVarUInt(source_assignments.size(), ctx.out);
        for (const auto & [node_id, relations] : source_assignments)
        {
            writeVarUInt(node_id, ctx.out);
            writeVarUInt(relations, ctx.out);
        }
    }

    join_operator.serialize(ctx.out, actions_dag.get(), ctx.step_version);
    serializeNodeList(ctx.out, node_to_id, actions_after_join);

    /// A step that crosses the wire tells the receiver which decisions were already taken on it, so
    /// that the receiver does not take them again. Both bits stand for a decision that reads a row
    /// estimate, and estimates are deliberately not part of the plan format, so a receiver that
    /// decided for itself would decide from an empty estimate and could decide differently. The one
    /// exception is the packed-key bit: a receiver that has a row estimate of its own, from the
    /// optimizer or from its read of the right side, decides from it and ignores the bit. The byte
    /// is left out of a plan cache key because it differs between the single-node and the
    /// parallel-replicas plan build, and those two builds have to hash alike.
    if (!ctx.for_cache_key)
    {
        UInt8 optimizer_flags = 0;
        if (optimized)
            optimizer_flags |= 1;
        if (runtime_filter_declined_small_probe)
            optimizer_flags |= 2;
        /// Only `full_sorting_merge` is ever planned.
        if (planned_algorithm == JoinAlgorithm::FULL_SORTING_MERGE)
            optimizer_flags |= 4;
        /// `min_rows_for_packed_string_keys_in_hash_join` compares against the right side's estimate. A step that came
        /// over the wire has no estimate, so it passes on the bit it received.
        if (join_settings.enable_packed_string_keys_in_hash_join
            && (sender_estimated_small_right_side
                || (right_relation.estimated_rows
                    && *right_relation.estimated_rows < join_settings.min_rows_for_packed_string_keys_in_hash_join)))
            optimizer_flags |= 8;
        if (has_runtime_filters)
            optimizer_flags |= 16;
        if (inputs_sorted_by_key)
            optimizer_flags |= 32;
        writeIntBinary(optimizer_flags, ctx.out);
    }
}

static ActionsDAG::NodeRawConstPtrs deserializeNodeList(ReadBuffer & in, const ActionsDAG::NodeRawConstPtrs & id_to_node)
{
    size_t num_nodes = 0;
    readVarUInt(num_nodes, in);

    size_t max_node_id = id_to_node.size();

    ActionsDAG::NodeRawConstPtrs nodes;
    for (size_t i = 0; i < num_nodes; ++i)
    {
        size_t node_id = 0;
        readVarUInt(node_id, in);
        if (node_id >= max_node_id)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Node id {} is out of range, must be less than {}", node_id, max_node_id);

        nodes.push_back(id_to_node[node_id]);
    }
    return nodes;
}

static JoinExpressionActions::NodeToSourceMapping deserializeSourceAssignments(ReadBuffer & in, const ActionsDAG::NodeRawConstPtrs & id_to_node)
{
    size_t num_assignments = 0;
    readVarUInt(num_assignments, in);
    if (num_assignments > id_to_node.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "A join has {} source assignments for {} nodes", num_assignments, id_to_node.size());

    /// `id_to_node` has every node after its children.
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> nodes_that_read_input;
    for (const auto * node : id_to_node)
    {
        if (node->type == ActionsDAG::ActionType::INPUT
            || std::ranges::any_of(node->children, [&](const auto * child) { return nodes_that_read_input.contains(child); }))
            nodes_that_read_input.insert(node);
    }

    JoinExpressionActions::NodeToSourceMapping assignments;
    size_t min_node_id = 0;
    for (size_t i = 0; i < num_assignments; ++i)
    {
        size_t node_id = 0;
        readVarUInt(node_id, in);
        if (node_id < min_node_id || node_id >= id_to_node.size())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Node id {} of a source assignment of a join must be at least {} and less than {}", node_id, min_node_id, id_to_node.size());
        min_node_id = node_id + 1;

        UInt64 relations = 0;
        readVarUInt(relations, in);
        if (relations > 3)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid mask {} of the source relations of a join expression", relations);

        const auto * node = id_to_node[node_id];
        if (nodes_that_read_input.contains(node))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "A join has a source assignment for expression {}, which reads an input", node->result_name);

        assignments.emplace(node, BitSet(2, relations));
    }
    return assignments;
}

QueryPlanStepPtr JoinStepLogical::deserialize(Deserialization & ctx)
{
    if (ctx.input_headers.size() != 2)
        throw Exception(ErrorCodes::INCORRECT_DATA, "JoinStepLogical must have two input streams");

    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);

    ActionsDAG actions_dag;
    {
        UInt64 num_dags = 0;
        readVarUInt(num_dags, ctx.in);

        if (num_dags != 1)
            throw Exception(ErrorCodes::INCORRECT_DATA, "JoinStepLogical deserialization expect 3 DAGs, got {}", num_dags);

        actions_dag = ActionsDAG::deserialize(ctx.in, ctx.actions_dag_version, ctx.registry, ctx.context, ctx.max_type_complexity);
    }
    auto id_to_node = actions_dag.getIdToNode();

    auto left_header = ctx.input_headers.front();
    auto right_header = ctx.input_headers.back();
    if (actions_dag.getInputs().size() != left_header->columns() + right_header->columns())
        throw Exception(ErrorCodes::INCORRECT_DATA, "A join has {} inputs for the {} columns of its input headers [{}] and [{}]",
            actions_dag.getInputs().size(), left_header->columns() + right_header->columns(), left_header->dumpNames(), right_header->dumpNames());

    JoinExpressionActions expression_actions;
    if (ctx.step_version >= 4)
    {
        const SharedHeaders headers{left_header, right_header};
        std::array<VectorWithMemoryTracking<bool>, 2> is_read;
        is_read[0].resize(left_header->columns(), false);
        is_read[1].resize(right_header->columns(), false);

        /// The slots are distinct and inside the headers, and their count is the number of columns (checked above),
        /// so an input reads every column.
        JoinExpressionActions::InputSlots input_slots;
        for (const auto * input : actions_dag.getInputs())
        {
            UInt8 side = 0;
            readIntBinary(side, ctx.in);
            if (side > 1)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid side {} of a join input", UInt32(side));

            UInt64 position = 0;
            readVarUInt(position, ctx.in);
            if (position >= headers[side]->columns() || is_read[side][position]
                || headers[side]->getByPosition(position).name != input->result_name)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Input {} of a join cannot read position {} of the header [{}] of the {} side",
                    input->result_name, position, headers[side]->dumpNames(), side == 0 ? "left" : "right");

            is_read[side][position] = true;
            input_slots[input] = {side, position};
        }
        expression_actions = JoinExpressionActions(std::move(actions_dag), std::move(input_slots));
    }
    else if (ctx.step_version >= 2)
    {
        const auto & inputs = actions_dag.getInputs();
        VectorWithMemoryTracking<JoinTableSide> input_sides(inputs.size());

        /// The n-th input of a name reads the n-th column of that name, so each input needs a column of its own.
        std::array<UnorderedMapWithMemoryTracking<std::string_view, size_t>, 2> unread_columns;
        for (const auto & column : *left_header)
            ++unread_columns[0][column.name];
        for (const auto & column : *right_header)
            ++unread_columns[1][column.name];

        for (size_t i = 0; i < inputs.size(); ++i)
        {
            UInt8 value = 0;
            readIntBinary(value, ctx.in);
            if (value > 1)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid side {} of a join input", UInt32(value));
            input_sides[i] = value == 0 ? JoinTableSide::Left : JoinTableSide::Right;
            auto unread = unread_columns[value].find(inputs[i]->result_name);
            if (unread == unread_columns[value].end() || unread->second == 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Input {} of a join is not in the header of the {} side",
                                inputs[i]->result_name, toString(input_sides[i]));
            --unread->second;
        }
        expression_actions = JoinExpressionActions(*left_header, *right_header, std::move(actions_dag), input_sides);
    }
    else
    {
        if (headersShareColumnName(*left_header, *right_header))
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Deserializing a join whose two inputs share a column name requires query plan serialization version >= {}",
                DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_JOIN_INPUT_SIDES);
        expression_actions = JoinExpressionActions(*left_header, *right_header, std::move(actions_dag));
    }

    if (ctx.step_version >= 3 && (flags & JOIN_LOGICAL_FLAG_HAS_SOURCE_ASSIGNMENTS))
        expression_actions.addSourceAssignments(deserializeSourceAssignments(ctx.in, id_to_node));

    /// The DAG and the headers arrive separately, so nothing else compares the types of an input and of its column.
    for (const auto & [input, slot] : expression_actions.getInputSlots())
    {
        const auto & column = (slot.relation == 0 ? left_header : right_header)->getByPosition(slot.position);
        if (!input->result_type->equals(*column.type))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Input {} of a join has type {}, and its column has type {}",
                input->result_name, input->result_type->getName(), column.type->getName());
    }

    auto join_operator = JoinOperator::deserialize(ctx.in, expression_actions, ctx.step_version);
    auto actions_after_join = deserializeNodeList(ctx.in, id_to_node);

    if ((isCrossOrComma(join_operator.kind) || isPaste(join_operator.kind)) && !std::ranges::all_of(join_operator.expression, isIndexHint))
        throw Exception(ErrorCodes::INCORRECT_DATA, "A {} join has a condition", toString(join_operator.kind));

    for (const auto * action : actions_after_join)
        if (JoinActionRef(action, expression_actions).getSourceRelations().count() > 1)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Action {} after a join reads both sides of the join", action->result_name);

    /// The outputs are computed from what the join returns.
    const auto returned_nodes = getReturnedNodes(actions_after_join);
    const auto is_returned = [&](const auto * node) { return returned_nodes.contains(node); };
    for (const auto * node : findReachableNodes(expression_actions.getActionsDAG()->getOutputs(), is_returned))
        if (node->type == ActionsDAG::ActionType::INPUT && !is_returned(node))
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "The outputs of a join read its input {}, which is not in the actions after the join", node->result_name);

    SortingStep::Settings sort_settings(ctx.settings);
    JoinSettings join_settings(ctx.settings, ctx.version);

    auto step = std::make_unique<JoinStepLogical>(
        std::move(left_header),
        std::move(right_header),
        std::move(join_operator),
        std::move(expression_actions),
        std::move(actions_after_join),
        std::move(join_settings),
        std::move(sort_settings));

    /// The remote side optimizes the plan it receives, so the guard has to survive the wire: without it
    /// the disjunction push-down runs a second time there and duplicates a predicate the read already
    /// applies through PREWHERE.
    step->setDisjunctionsOptimizationApplied(flags & JOIN_LOGICAL_FLAG_DISJUNCTIONS_OPTIMIZATION_APPLIED);
    UInt8 optimizer_flags = 0;
    readIntBinary(optimizer_flags, ctx.in);

    step->optimized = bool(optimizer_flags & 1);
    /// Until the join order is chosen, an output is a constant or an input, as is or with a changed type, and no input is returned twice.
    if (!step->optimized)
    {
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> tracked_outputs;
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> returned_inputs;
        for (const auto * output : step->getActionsDAG().getOutputs())
        {
            /// The same output may be listed many times.
            if (output->type == ActionsDAG::ActionType::COLUMN || !tracked_outputs.insert(output).second)
                continue;
            const auto * input = QueryPlanOptimizations::tryTrackInputColumn(output);
            if (!input || !returned_inputs.insert(input).second)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Output {} of a join whose order is not chosen is an expression or repeats an input", output->result_name);
        }
    }
    step->runtime_filter_declined_small_probe = bool(optimizer_flags & 2);
    if (optimizer_flags & 4)
        step->planned_algorithm = JoinAlgorithm::FULL_SORTING_MERGE;
    step->sender_estimated_small_right_side = bool(optimizer_flags & 8);
    step->has_runtime_filters = bool(optimizer_flags & 16);
    step->inputs_sorted_by_key = bool(optimizer_flags & 32);
    return step;
}

QueryPlanStepPtr JoinStepLogical::clone() const
{
    auto new_join_operator = join_operator;
    ActionsDAG::NodeMapping node_map;
    auto new_expression_actions = expression_actions.clone(node_map);

    auto remap = [&](const auto * node)
    {
        auto it = node_map.find(node);
        if (it == node_map.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find node in node map");
        return it->second;
    };

    auto new_actions_dag = new_expression_actions.getActionsDAG();
    auto new_actions_after_join = actions_after_join;
    for (const auto * & action : new_actions_after_join)
        action = remap(action);
    for (auto & action : new_join_operator.expression)
        action = JoinActionRef(remap(action.getNode()), new_expression_actions);
    for (auto & action : new_join_operator.residual_filter)
        action = JoinActionRef(remap(action.getNode()), new_expression_actions);

    auto result_step = std::make_unique<JoinStepLogical>(
        getInputHeaders().front(), getInputHeaders().back(),
        std::move(new_join_operator),
        std::move(new_expression_actions),
        std::move(new_actions_after_join),
        join_settings,
        sorting_settings);
    result_step->setStepDescription(*this);

    /// Preserve the optimizer state. The `optimized` flag is load-bearing: correlated subquery
    /// decorrelation pins the layout of its result join (see PlannerCorrelatedSubqueries) because
    /// only that layout guarantees that the in-memory buffer of the common subplan is fully written
    /// before it is read. If a clone dropped the flag, optimizing the cloned plan could swap the
    /// join sides and schedule the buffer reader before the writers, failing with the logical error
    /// "Trying to extract chunk from ChunkBuffer before all inputs are finished".
    result_step->optimized = optimized;
    result_step->runtime_filter_declined_small_probe = runtime_filter_declined_small_probe;
    result_step->sender_estimated_small_right_side = sender_estimated_small_right_side;
    result_step->runtime_filter_keeps_matching_rows = runtime_filter_keeps_matching_rows;
    result_step->has_runtime_filters = has_runtime_filters;
    result_step->result_rows_estimation = result_rows_estimation;
    result_step->estimated_cost = estimated_cost;
    result_step->estimated_selectivity = estimated_selectivity;
    result_step->cluster_id = cluster_id;
    result_step->imprecise_estimate = imprecise_estimate;
    result_step->estimate_assumes_unique_key = estimate_assumes_unique_key;
    result_step->estimated_without_statistics = estimated_without_statistics;
    result_step->result_column_stats = result_column_stats;
    result_step->right_hash_table_cache_key = right_hash_table_cache_key;
    result_step->join_output_cache_key = join_output_cache_key;
    result_step->left_relation = left_relation;
    result_step->right_relation = right_relation;
    result_step->table_stats_hint = table_stats_hint;
    result_step->disjunctions_optimization_applied = disjunctions_optimization_applied;
    result_step->planned_algorithm = planned_algorithm;
    result_step->inputs_sorted_by_key = inputs_sorted_by_key;
    result_step->planned_merge_order = planned_merge_order;

    return result_step;
}

void JoinStepLogical::addConditions(ActionsDAG actions_dag)
{
    ActionsDAG::NodeRawConstPtrs conditions;
    auto & dag = *expression_actions.getActionsDAG();
    const size_t inputs_before = dag.getInputs().size();
    dag.mergeNodes(std::move(actions_dag), &conditions);
    /// `mergeNodes` imports an input that matches no node of the join by name. Such an input reads no column.
    if (dag.getInputs().size() != inputs_before)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "A condition added to the join reads column {}, which the join does not have", dag.getInputs().back()->result_name);
    for (const auto * node : conditions)
        join_operator.expression.emplace_back(node, expression_actions);
}

std::optional<UInt64> JoinStepLogical::getInputRowsEstimation(JoinTableSide side) const
{
    if (side == JoinTableSide::Left)
        return left_relation.estimated_rows;
    else
        return right_relation.estimated_rows;
}

void registerJoinStep(QueryPlanStepRegistry & registry);

void registerJoinStep(QueryPlanStepRegistry & registry)
{
    /// Version 1 adds the set operation of the join. Version 2 adds the side of every input of the join.
    /// Version 3 adds the source relations assigned to expressions that read no input.
    /// Version 4 adds the position of the column that each input reads on its side.
    const QueryPlanStepRegistry::StepVersions versions{
        {0, 0},
        {1, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_SET_OPERATION_AS_JOIN},
        {2, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_JOIN_INPUT_SIDES},
        {3, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_JOIN_SOURCE_ASSIGNMENTS},
        {4, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_JOIN_INPUT_POSITIONS}};
    registry.registerStep("Join", JoinStepLogical::deserialize, versions);
}


}
