#include <Columns/ColumnConst.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/DequeWithMemoryTracking.h>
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
#include <Core/ProtocolDefines.h>
#include <Core/Settings.h>

#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/TypeTree.h>
#include <DataTypes/getLeastSupertype.h>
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
#include <Interpreters/Context.h>
#include <Interpreters/DirectJoinMergeTreeEntity.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/FullSortingMergeJoin.h>
#include <Interpreters/MergeJoin.h>
#include <Interpreters/HashJoin/HashJoin.h>
#include <Processors/QueryPlan/BlockNestedLoopJoinStep.h>
#include <Processors/QueryPlan/InequalityJoinStep.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinUtils.h>
#include <Interpreters/PasteJoin.h>
#include <Interpreters/TableJoin.h>
#include <Interpreters/HashTablesStatistics.h>

#include <IO/Operators.h>

#include <Planner/PlannerJoins.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/CreateSetAndFilterOnTheFlyStep.h>
#include <Processors/QueryPlan/CreatingSetsStep.h>
#include <Processors/QueryPlan/DistinctStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/RelationStatisticsEstimator.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/Optimizations/optimizeReadInOrder.h>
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
        auto column_type = std::make_shared<DataTypeUInt8>();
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
    updateInputHeaders({left_header_, right_header_});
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

    updateInputHeaders({inputs[1], inputs[0]});

    if (join_operator.kind == JoinKind::Left)
        join_operator.kind = JoinKind::Right;
    else if (join_operator.kind == JoinKind::Right)
        join_operator.kind = JoinKind::Left;

    expression_actions.swapExpressionSources();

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
        if (node.type == ActionsDAG::ActionType::ARRAY_JOIN)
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

    /// Rebuild input headers from the surviving inputs. Every input reads a header column of its own,
    /// so record the position each one reads rather than re-deriving it from the name once the others
    /// are gone: a side whose header repeats a name would otherwise be rebuilt around the wrong column.
    /// The positions of each side are collected in header order, which is the order of the new header.
    std::array<ActionsDAG::NodeRawConstPtrs, 2> side_inputs;
    for (const auto * input : inputs)
    {
        const auto ref = JoinActionRef(input, expression_actions);
        chassert(ref.fromLeft() || ref.fromRight());
        side_inputs[ref.fromLeft() ? 0 : 1].push_back(input);
    }

    for (size_t side = 0; side < 2; ++side)
    {
        const auto & header = *input_headers[side];
        const auto header_columns = mapHeaderColumnsToInputs(side_inputs[side], header);

        VectorWithMemoryTracking<bool> is_required_input(header.columns(), false);
        for (size_t position = 0; position < header_columns.size(); ++position)
        {
            if (header_columns.passesThrough(position))
                continue;

            if (!surviving_nodes.contains(side_inputs[side][header_columns.read_by[position]]))
                continue;

            is_required_input[position] = true;
        }

        VectorWithMemoryTracking<size_t> positions;
        for (size_t position = 0; position < is_required_input.size(); ++position)
            if (!is_required_input[position])
                positions.push_back(position);

        plan.unneeded_input_positions.push_back(std::move(positions));
    }

    return plan;
}

JoinStepLogical::UnneededInputPositions JoinStepLogical::getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const
{
    return analyzeUnneededColumns(unneeded_output_positions).unneeded_input_positions;
}

JoinStepLogical::RemoveUnusedColumnsResult
JoinStepLogical::removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs)
{
    const auto plan = analyzeUnneededColumns(unneeded_output_positions);

    auto & actions_dag = *expression_actions.getActionsDAG();
    auto & dag_outputs = actions_dag.getOutputs();

    /// A dropped output goes away, and is erased from `actions_after_join` as well. The dropped positions are sorted,
    /// so one walk over the outputs finds them.
    const auto & dropped_positions = plan.dropped_output_positions;
    ActionsDAG::NodeRawConstPtrs new_actions_after_join = actions_after_join;
    ActionsDAG::NodeRawConstPtrs new_outputs;
    new_outputs.reserve(dag_outputs.size() - dropped_positions.size() + (plan.adds_dummy_output ? 1 : 0));

    size_t next_dropped = 0;
    for (size_t position = 0; position < dag_outputs.size(); ++position)
    {
        const auto * output_node = dag_outputs[position];
        if (next_dropped < dropped_positions.size() && dropped_positions[next_dropped] == position)
        {
            ++next_dropped;
            new_actions_after_join.erase(
                std::remove(new_actions_after_join.begin(), new_actions_after_join.end(), output_node), new_actions_after_join.end());
            continue;
        }

        new_outputs.push_back(output_node);
    }

    if (plan.adds_dummy_output)
    {
        auto column_type = std::make_shared<DataTypeUInt8>();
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
    std::array<ActionsDAG::NodeRawConstPtrs, 2> side_inputs;
    for (const auto * input : actions_dag.getInputs())
        side_inputs[JoinActionRef(input, expression_actions).fromLeft() ? 0 : 1].push_back(input);

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> kept_inputs;
    std::array<ColumnsWithTypeAndName, 2> to_consume;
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

        const auto header_columns = mapHeaderColumnsToInputs(side_inputs[side], old_header);
        for (size_t position = 0; position < header_columns.size(); ++position)
            if (kept[position] && !header_columns.passesThrough(position))
                kept_inputs.insert(side_inputs[side][header_columns.read_by[position]]);

        const size_t kept_count = old_header.columns() - pruned.dropped_positions.size();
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
            return actions_dag.removeUnusedActions(kept_inputs);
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
        for (const auto & column : to_consume[side])
            expression_actions.addInput(column.name, column.type, side);

    /// Update source mapping since nodes may have been removed.
    {
        JoinExpressionActions::NodeToSourceMapping node_sources;
        for (const auto & node : actions_dag.getNodes())
        {
            const auto action_ref = JoinActionRef(&node, expression_actions);
            node_sources[&node] = action_ref.getSourceRelations();
        }
        expression_actions.resetNodeSources(std::move(node_sources));
    }

    RemoveUnusedColumnsResult result;
    result.dropped_output_positions = dropped_positions;
    result.step_changed = changes_outputs || removed_any_action || !to_consume[0].empty() || !to_consume[1].empty()
        || !blocksHaveEqualStructure(*input_headers[0], *inputs[0].header)
        || !blocksHaveEqualStructure(*input_headers[1], *inputs[1].header);

    if (result.step_changed)
        updateInputHeaders({inputs[0].header, inputs[1].header});

    return result;
}

void JoinStepLogical::addPassThroughColumn(const ColumnWithTypeAndName & column, JoinTableSide side)
{
    const auto * input = expression_actions.addInput(column.name, column.type, side == JoinTableSide::Left ? 0 : 1).getNode();
    actions_after_join.push_back(input);
    expression_actions.getActionsDAG()->getOutputs().push_back(input);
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
    child_plan.optimize(optimization_settings);
}

/// Splitting `a AND b` into separate conditions loses the boolean conversion `AND` applied to each
/// side, so a non-boolean one has to be converted explicitly to read the same way.
static JoinActionRef toBoolIfNeeded(JoinActionRef condition)
{
    const auto & condition_type = condition.getType();
    if (WhichDataType(removeNullable(condition_type)).isUInt8())
        return condition;

    DataTypePtr bool_type = std::make_shared<DataTypeUInt8>();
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
        auto string_type = std::make_shared<DataTypeString>();
        const auto & zero_byte = dag.addColumn(string_type->createColumnConst(1, String(1, '\0')), string_type, "'\\0'_String");
        return &dag.addFunction(factory.get("trimRight", nullptr), {node, &zero_byte}, {});
    }

    const bool is_nullable = node->result_type->isNullable();
    const auto * tuple_node = is_nullable ? &dag.addFunction(factory.get("assumeNotNull", nullptr), {node}, {}) : node;

    const auto other_tuple_type = removeLowCardinalityAndNullable(other_type);
    const auto & other_elements = assert_cast<const DataTypeTuple &>(*other_tuple_type).getElements();
    auto index_type = std::make_shared<DataTypeUInt64>();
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
    VectorWithMemoryTracking<SharedRuntimeFilterDescriptor> & shared_runtime_filter_descriptors,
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
        common_type = JoinCommon::compareBoolKeysAsUInt8(getLeastSupertype(DataTypes{left_type, right_type}), left_type, right_type);
    }
    catch (Exception & ex)
    {
        if (allow_conversion_to_subtype)
        {
            if (auto subtype = JoinCommon::tryGetCommonSubtypeForJoinKeys(left_type, right_type))
            {
                /// A converted key must report a NULL at the top level; see `removeNullableInsideTuple`.
                subtype = JoinCommon::removeNullableInsideTuple(JoinCommon::compareBoolKeysAsUInt8(subtype, left_type, right_type));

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

    auto transform_right_node = [&](auto && transform)
    {
        /// The build-side key name is the rendezvous between the shared runtime filter descriptors
        /// registered by the joinRuntimeFilter optimization and `HashJoin::publishSharedRuntimeFilters`;
        /// keep the descriptors pointing at the rewritten key the join clause will use.
        String name_before = right_node.getColumnName();
        right_node = JoinActionRef::transform({right_node}, transform);
        for (auto & descriptor : shared_runtime_filter_descriptors)
        {
            if (descriptor.build_key_name == name_before)
            {
                descriptor.build_key_name = right_node.getColumnName();
                descriptor.common_type = common_type;
            }
        }
    };

    if (planning_context.is_prebuilt_hash_join)
    {
        /// A `Join` table engine keeps the key declared by its storage. Under the subtype fallback
        /// the check above guarantees that a prebuilt hash table uses the subtype modulo the
        /// `LowCardinality` and `Nullable` wrappers, so its key must not be rewritten at all.
        /// The same holds for the zero-byte normalization: the hash table is already built over the raw keys.
        if (!cast_to_subtype && !right_type->equals(*removeNullableOrLowCardinalityNullable(common_type)))
            transform_right_node(cast_transform);
    }
    else if (planning_context.is_storage_join
        && (!cast_to_subtype || removeNullable(recursiveRemoveLowCardinality(right_type))->equals(*removeNullable(common_type))))
    {
        /// A direct dictionary lookup accepts its declared key type for an ordinary promotion or
        /// a subtype fallback where only the probe needs an accurate conversion. In particular,
        /// a nullable probe key does not require converting the dictionary key to `Nullable`,
        /// which would turn it into a derived expression and disable the direct algorithm.
        if (!removeNullable(recursiveRemoveLowCardinality(right_type))->equals(*removeNullable(common_type)))
            transform_right_node(cast_transform);
    }
    else
    {
        if (!cast_to_subtype && hasAlignedStringVsFixedStringElement(right_type, left_type))
            transform_right_node(trim_transform(left_type));
        if (!right_node.getType()->equals(*common_type))
            transform_right_node(cast_transform);
    }
}

/// Under `join_use_nulls`, a right column selected from a LEFT or FULL JOIN is output through `toNullable(x)`
/// (see `addToNullableIfNeeded`). When that column is also a join key, joining on the `Nullable` node makes
/// it the single right column that is both the key and the output, which the join restores from the left
/// key. Joining on the plain input instead leaves the `Nullable` wrapper as a payload column next to the
/// key: a whole extra column where the join keeps keys only in its arena, and a second count of the same
/// bytes toward the spill threshold where it saves the key columns too.
static void preferNullableRightKey(
    JoinActionRef & right_node,
    const JoinPlanningContext & planning_context,
    VectorWithMemoryTracking<SharedRuntimeFilterDescriptor> & shared_runtime_filter_descriptors)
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

    /// The build-side key name is the rendezvous with the shared runtime filter descriptors, as in
    /// `predicateOperandsToCommonType`.
    String name_before = right_node.getColumnName();
    right_node = JoinActionRef::transform({right_node}, [to_nullable](auto &, auto &&) { return to_nullable; });
    for (auto & descriptor : shared_runtime_filter_descriptors)
    {
        if (descriptor.build_key_name == name_before)
            descriptor.build_key_name = right_node.getColumnName();
    }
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

/// An equality key of a join clause before it is added to `TableJoin`.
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

static bool addJoinPredicatesToTableJoin(VectorWithMemoryTracking<JoinActionRef> & predicates, TableJoin::JoinOnClause & table_join_clause,
    VectorWithMemoryTracking<JoinActionRef> & used_expressions, const JoinSettings & join_settings, const JoinPlanningContext & planning_context,
    VectorWithMemoryTracking<SharedRuntimeFilterDescriptor> & shared_runtime_filter_descriptors)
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
        predicateOperandsToCommonType(
            lhs, rhs, join_settings, planning_context, shared_runtime_filter_descriptors,
            /* allow_conversion_to_subtype= */ !null_safe_comparison);
        if (!null_safe_comparison)
            preferNullableRightKey(rhs, planning_context, shared_runtime_filter_descriptors);

        /// We applied predicate, do not add it to residual conditions; the keys are added below, once the clause is known.
        bool null_safe_nullable = null_safe_comparison && isNullableOrLowCardinalityNullable(lhs.getType())
            && isNullableOrLowCardinalityNullable(rhs.getType());
        keys.push_back({std::move(lhs), std::move(rhs), null_safe_comparison, null_safe_nullable});
    }

    /// Keep the tuple for `StorageJoin` and key-value storages: `TableJoin` rejects their null-safe keys,
    /// and a split key would probe the prebuilt table with a derived key.
    const bool split_null_safe_keys = !planning_context.is_storage_join && shouldSplitNullSafeKeys(keys);
    for (auto & [lhs, rhs, null_safe_comparison, null_safe_nullable] : keys)
    {
        if (null_safe_nullable && split_null_safe_keys)
        {
            auto [lhs_null, lhs_value] = splitNullSafeKey(lhs);
            auto [rhs_null, rhs_value] = splitNullSafeKey(rhs);
            /// The value key goes first: merge joins skip runs of rows only by the first key, and `isNull` is constant on non-NULL rows.
            table_join_clause.addKey(lhs_value.getColumnName(), rhs_value.getColumnName(), /*null_safe_comparison=*/ false);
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

        table_join_clause.addKey(lhs.getColumnName(), rhs.getColumnName(), null_safe_comparison);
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
/// in the query orientation. Key names refer to the outputs of the pre-join actions; they are
/// used only inside the planner to resolve the key positions for `InequalityJoinStep`.
struct InequalityJoinPlanDescription
{
    Names key_names_left;
    Names key_names_right;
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
            lhs, rhs, join_settings, planning_context, join_operator.shared_runtime_filter_descriptors,
            /* allow_conversion_to_subtype= */ false);

        description.operators[i] = predicate_op;
        description.key_names_left.push_back(lhs.getColumnName());
        description.key_names_right.push_back(rhs.getColumnName());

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
    TableJoin::Clauses & table_join_clauses,
    VectorWithMemoryTracking<JoinActionRef> & used_expressions,
    const JoinSettings & join_settings,
    const JoinPlanningContext & planning_context,
    VectorWithMemoryTracking<SharedRuntimeFilterDescriptor> & shared_runtime_filter_descriptors,
    bool throw_on_error,
    std::string_view error_hint)
{
    if (join_expressions.size() != 1)
        return false;

    auto & join_expression = join_expressions.front();
    if (!join_expression.isFunction(JoinConditionOperator::Or))
        return false;

    size_t initial_clauses_num = table_join_clauses.size();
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

        auto & table_join_clause = table_join_clauses.emplace_back();
        bool has_keys = addJoinPredicatesToTableJoin(
            join_condition, table_join_clause, used_expressions, join_settings, planning_context, shared_runtime_filter_descriptors);
        if (!has_keys)
        {
            table_join_clauses.resize(initial_clauses_num);
            used_expressions.erase(used_expressions.begin() + initial_used_expressions_num, used_expressions.end());
            if (!throw_on_error)
                return false;

            throw Exception(ErrorCodes::INVALID_JOIN_ON_EXPRESSION, "Cannot determine join keys in JOIN ON expression {}{}",
                formatJoinCondition({expr}), error_hint);
        }

        if (auto left_pre_filter_condition = concatConditions(join_condition, JoinTableSide::Left))
        {
            table_join_clause.analyzer_left_filter_condition_column_name = left_pre_filter_condition.getColumnName();
            used_expressions.push_back(left_pre_filter_condition);
        }

        if (auto right_pre_filter_condition = concatConditions(join_condition, JoinTableSide::Right))
        {
            table_join_clause.analyzer_right_filter_condition_column_name = right_pre_filter_condition.getColumnName();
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

/// Which columns of a merge join's output its rows come out sorted by, position by position: for every
/// position of the join-key sort description, the names of the output columns that carry that key. The
/// merge join reads both inputs sorted by their keys and emits the rows in that key order, so the output is
/// sorted by the keys of the side whose rows are all emitted: the left keys for `INNER` and `LEFT` (`ASOF`
/// included - its left input is sorted by all of its keys, the inequality one last), the right keys for
/// `RIGHT`, and, for `INNER`, the right keys as well, because every emitted row carries equal left and right
/// key values (except for the `ASOF` inequality key, which is matched by an inequality). A `FULL` join
/// interleaves the unmatched rows of both sides, with defaults or NULLs in the other side's keys, so no
/// single output column of it is sorted. The positions stop at the first key that is missing from the
/// output header: an order by a later key alone is not implied. Empty if the output is not sorted.
using MergeJoinOutputOrder = VectorWithMemoryTracking<Names>;

static MergeJoinOutputOrder mergeJoinOutputOrder(
    JoinKind kind, JoinStrictness strictness, const Names & left_keys, const Names & right_keys, const Block & output_header)
{
    if (!isInner(kind) && !isLeft(kind) && !isRight(kind))
        return {};

    MergeJoinOutputOrder order;
    for (size_t i = 0; i < left_keys.size() && i < right_keys.size(); ++i)
    {
        const bool is_asof_inequality_key = strictness == JoinStrictness::Asof && i + 1 == left_keys.size();
        Names sorted_columns;
        if ((isInner(kind) || isLeft(kind)) && output_header.has(left_keys[i]))
            sorted_columns.push_back(left_keys[i]);
        if (((isInner(kind) && !is_asof_inequality_key) || isRight(kind)) && output_header.has(right_keys[i]))
            sorted_columns.push_back(right_keys[i]);
        if (sorted_columns.empty())
            break;
        order.push_back(std::move(sorted_columns));
    }
    return order;
}

/// The order of a nested join's output when that join is a merge join (a physical `JoinStep` carrying a
/// `FullSortingMergeJoin`, whichever `join_algorithm` variant selected it) or is predicted to become one (a
/// `JoinStepLogical`, only seen while the runtime-filter pass runs before any join is physical - see
/// `predictMergeJoinOutputOrder`). Empty for a hash join and the other algorithms, whose output order is
/// not exploitable. Empty for `parallel_full_sorting_merge` as well, for the same reason as in
/// `applyOrderToJoin`: it is sharded by the hash of the keys afterwards, and inheriting its order would turn
/// the sort above into a merge of its shards, leaving the join above unsharded.
static MergeJoinOutputOrder nestedJoinOutputOrder(const QueryPlan::Node & join_node)
{
    if (const auto * join_step = typeid_cast<const JoinStep *>(join_node.step.get()))
    {
        const auto * merge_join = typeid_cast<const FullSortingMergeJoin *>(join_step->getJoin().get());
        if (!merge_join || merge_join->isParallel() || !join_step->getOutputHeader())
            return {};
        const auto & table_join = merge_join->getTableJoin();
        const auto & clause = table_join.getOnlyClause();
        return mergeJoinOutputOrder(
            table_join.kind(), table_join.strictness(), clause.key_names_left, clause.key_names_right, *join_step->getOutputHeader());
    }

    if (auto * join_logical = typeid_cast<JoinStepLogical *>(join_node.step.get()))
        return join_logical->predictMergeJoinOutputOrder(join_node);

    return {};
}

/// Walks down from a merge-join input through the single-input steps that keep the order of their rows
/// (the same ones `findReadingStep` of `optimizeReadInOrder.cpp` walks through) to the step whose order the
/// input could inherit: a `ReadFromMergeTree`, or a nested join. `chain` receives the steps passed, from the
/// top down. Returns nullptr when some other step breaks the chain.
static const QueryPlan::Node * findOrderProvidingStep(const QueryPlan::Node & input, VectorWithMemoryTracking<const QueryPlan::Node *> & chain)
{
    const QueryPlan::Node * node = &input;
    while (true)
    {
        const IQueryPlanStep * step = node->step.get();
        if (typeid_cast<const ReadFromMergeTree *>(step) || typeid_cast<const JoinStep *>(step)
            || typeid_cast<const JoinStepLogical *>(step))
            return node;

        if (node->children.size() != 1)
            return nullptr;

        const auto * distinct = typeid_cast<const DistinctStep *>(step);
        if (typeid_cast<const ExpressionStep *>(step) || typeid_cast<const FilterStep *>(step)
            || typeid_cast<const ArrayJoinStep *>(step)
            || (distinct && distinct->isPreliminary())
            || typeid_cast<const CreatingSetsStep *>(step) || typeid_cast<const DelayedCreatingSetsStep *>(step))
        {
            chain.push_back(node);
            node = node->children.front();
            continue;
        }

        return nullptr;
    }
}

struct NestedMergeJoinOrder
{
    /// The prefix of the requested keys by which the input's rows already arrive sorted, as the prefix
    /// sort description of a `FinishSorting`. Empty when nothing is known to be sorted.
    SortDescription sorted_prefix;
    /// The nested join providing that order (a `JoinStep`, or a `JoinStepLogical` while predicting).
    const QueryPlan::Node * join_node = nullptr;
};

/// Whether (and by which prefix of `key_names`, columns of `input`'s output) the rows of a merge-join input
/// already arrive sorted thanks to a nested merge join below it. The join emits its rows sorted by its own
/// keys (`mergeJoinOutputOrder`); the steps in between may only rename them for the order to survive:
/// aliases are followed down to the join's output column, a key computed by a function inherits no order.
/// The requested keys are matched position by position against the join's, so `ON a.k1 = c.k1 AND a.k2 = c.k2`
/// above `ON a.k1 = b.k1 AND a.k2 = b.k2` is fully sorted, `ON a.k1 = c.k1` above it is sorted too (a prefix),
/// while `ON a.k2 = c.k2` above it is not.
static NestedMergeJoinOrder findNestedMergeJoinOrder(const QueryPlan::Node & input, const Names & key_names)
{
    VectorWithMemoryTracking<const QueryPlan::Node *> chain;
    const auto * join_node = findOrderProvidingStep(input, chain);
    if (!join_node || typeid_cast<const ReadFromMergeTree *>(join_node->step.get()))
        return {};

    const auto output_order = nestedJoinOutputOrder(*join_node);
    if (output_order.empty())
        return {};

    const auto & join_header = join_node->step->getOutputHeader();
    if (!join_header)
        return {};

    /// Follow the keys down to the join's output columns through the expressions in between, the same way
    /// `optimizeJoinByShards` traces the join keys down to the reading step.
    ActionsDAG dag(join_header->getColumnsWithTypeAndName());
    const UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> join_output_nodes(dag.getInputs().begin(), dag.getInputs().end());
    for (const auto * chain_node : chain | std::views::reverse)
    {
        const IQueryPlanStep * step = chain_node->step.get();
        if (const auto * expression = typeid_cast<const ExpressionStep *>(step))
            dag.mergeInplace(expression->getExpression().clone());
        else if (const auto * filter = typeid_cast<const FilterStep *>(step))
            dag.mergeInplace(filter->getExpression().clone());
        else if (const auto * array_join = typeid_cast<const ArrayJoinStep *>(step))
        {
            /// `ARRAY JOIN` only repeats the rows, so the other columns keep their order, but it replaces the
            /// array columns with their elements: those lose the order along with the type.
            const auto & array_joined_columns = array_join->getColumns();
            const UnorderedSetWithMemoryTracking<std::string_view> array_joined(array_joined_columns.begin(), array_joined_columns.end());
            std::erase_if(dag.getOutputs(), [&](const ActionsDAG::Node * output) { return array_joined.contains(output->result_name); });
        }
        /// The remaining steps of the chain (a preliminary DISTINCT, set creation) do not change the columns.
    }

    NestedMergeJoinOrder result;
    result.join_node = join_node;
    for (size_t i = 0; i < key_names.size() && i < output_order.size(); ++i)
    {
        /// Besides aliases, look through `toNullable`: under `join_use_nulls` the visible key of the nested
        /// join (e.g. a `USING` key of a `RIGHT` join) can be `toNullable(x)` of its output column. It keeps
        /// every value and introduces no NULLs, so the rows stay sorted by it exactly as by `x`.
        const auto * node = dag.tryFindInOutputs(key_names[i]);
        while (node
            && (node->type == ActionsDAG::ActionType::ALIAS
                || (node->type == ActionsDAG::ActionType::FUNCTION && node->children.size() == 1 && node->function_base
                    && node->function_base->getName() == "toNullable")))
            node = node->children.front();
        if (!node || node->type != ActionsDAG::ActionType::INPUT || !join_output_nodes.contains(node))
            break;
        if (std::find(output_order[i].begin(), output_order[i].end(), node->result_name) == output_order[i].end())
            break;
        result.sorted_prefix.emplace_back(key_names[i]);
    }
    return result;
}

/// Whether one merge-join input can be efficiently read in the order of its join keys, i.e. whether the
/// `Sort ... before JOIN` above it will be a cheap `FinishSorting` (or a bare merge of the pre-sorted streams)
/// instead of a full sort. Gates the `sorted_merge` and `parallel_sorted_merge` algorithms at selection
/// time, which happens during plan physicalization - several passes before `optimizeReadInOrder` runs and
/// before the sorting step even exists. So this is a prediction: it finds the step providing the order the
/// same way `findReadingStep` in `optimizeReadInOrder.cpp` does. For a `ReadFromMergeTree` it probes the
/// actual read-in-order matcher (`getInputOrderIfReadInOrderIsUseful`) with the join-key sort the physicalization is
/// about to build. A false positive (a later pass declines what was predicted here, e.g.
/// `requestReadingInOrder` refusing a `FINAL` read) degrades gracefully - the join runs like
/// `full_sorting_merge` with a full sort; a false negative just makes the selection fall through to the
/// next algorithm in the `join_algorithm` list.
///
/// The other order provider is a nested merge join: it emits its rows sorted by its own join keys, so a
/// join above it on (a prefix of) those keys needs no re-sort at all - physicalization builds the sort as
/// a `FinishSorting` right away (`findNestedMergeJoinOrder`). This is what keeps a multi-way join on a
/// shared key a chain of merge joins: without it only the bottom join could ever be a sorted merge, and
/// every join above it would fall through to the next listed algorithm. The join below is a physical
/// `JoinStep` by the time the join above is inspected (joins are physicalized bottom-up), except in the
/// runtime-filter pass with parallel replicas, where the algorithm the nested join will select is predicted
/// (`predictMergeJoinOutputOrder`) and the memoized answer is recomputed on the final plan anyway.
///
/// Join keys that are not plain input columns (an expression computed by the pre-join actions, e.g. a type
/// cast) disable the gate.
///
/// The gate is also deliberately narrower than `checkSupportedReadingStep` in what it reads from:
/// only a direct `ReadFromMergeTree` qualifies, while `optimizeReadInOrder` can additionally exploit
/// the order of `ReadFromMerge` and `ReadFromObjectStorageStep`. A `Merge` table has no single sorting
/// key to probe `getInputOrderIfReadInOrderIsUseful` with (only a common prefix computed across the selected
/// tables at optimization time), and an in-order object-storage read is a much rarer and less tested
/// combination - so for now these sources conservatively fall through to the next algorithm in the
/// `join_algorithm` list, which is the documented contract of `sorted_merge` selection.
static bool joinInputCanBeReadInJoinKeyOrder(
    const QueryPlan::Node & input,
    const Names & key_names,
    const SortingStep::Settings & sorting_settings)
{
    if (key_names.empty())
        return false;

    const auto & input_header = input.step->getOutputHeader();
    if (!input_header)
        return false;
    for (const auto & key_name : key_names)
        if (!input_header->has(key_name))
            return false;

    VectorWithMemoryTracking<const QueryPlan::Node *> chain;
    const auto * order_provider = findOrderProvidingStep(input, chain);
    if (!order_provider)
        return false;

    const auto * reading = typeid_cast<const ReadFromMergeTree *>(order_provider->step.get());
    if (!reading)
        return !findNestedMergeJoinOrder(input, key_names).sorted_prefix.empty();

    /// Mirror `checkSupportedReadingStep`: a STREAM read returns parts in commit order, an already
    /// in-order read cannot be requested again, and an empty sorting key gives no order to exploit.
    if (reading->getQueryInfo().isStream() || reading->getQueryInfo().input_order_info)
        return false;
    /// Parallel replicas reading cannot serve an in-order request made this late.
    if (reading->isParallelReadingEnabled())
        return false;

    const auto & sorting_key = reading->getStorageMetadata()->getSortingKey();
    if (sorting_key.column_names.empty())
        return false;

    SortDescription sort_description;
    sort_description.reserve(key_names.size());
    for (const auto & key_name : key_names)
        sort_description.emplace_back(key_name);

    /// The probe step is ephemeral - nothing is attached to the real plan.
    SortingStep probe_sorting_step(
        input_header, std::move(sort_description), 0 /*limit*/, sorting_settings, true /*is_sorting_for_merge_join*/);

    return QueryPlanOptimizations::getInputOrderIfReadInOrderIsUseful(probe_sorting_step, sorting_key, input) != nullptr;
}

bool JoinStepLogical::collectMergeJoinKeys(Names & left_keys, Names & right_keys, bool allow_converted_keys) const
{
    /// The shape of the join must be one a merge join can actually execute, otherwise the physical
    /// selection declines the sorted-merge algorithms (`FullSortingMergeJoin::isSupported`) and falls
    /// through to the next entry of `join_algorithm`. The answer here must not be more optimistic than
    /// that: `tryAddJoinRuntimeFilter` uses the same predicate to leave an eligible sorted-merge join
    /// alone, so a `true` for a join that ends up as `hash` would cost it a runtime filter for nothing.
    if (!FullSortingMergeJoin::isMergeAlgorithmStrictnessAndKindSupported(join_operator.kind, join_operator.strictness))
        return false;

    /// Collect the join key pairs in the same order physicalization uses for its merge-join sort
    /// description: equality keys first, followed by the `ASOF` inequality key.
    /// The raw operand names are used - without the type-cast wrapping the physicalization may add. A
    /// conversion can change the input order (for example, `Enum` to `String`), so do not predict an
    /// in-order read if the operands do not already have equal types. This is deliberately conservative:
    /// it can make a monotonic conversion fall through, but it cannot select `sorted_merge` when the
    /// physical sort needs a full re-sort. With `allow_converted_keys` (used to predict the output order of
    /// `full_sorting_merge`, which sorts the converted keys itself) a pair of unequal types is accepted
    /// instead, and the name of a side that the conversion rewrites is left empty: it is sorted, but under a
    /// name that does not exist yet, so only the unconverted side can carry the order to the output.
    /// The null-safe `tuple` wrapping is different:
    /// it applies to every nullable `<=>` key, so those joins are excluded below outright.
    ///
    /// Anything that is not such a two-sided key predicate makes the join unsupported by the merge
    /// algorithm and therefore ineligible: a one-sided `ON` condition (e.g. `ON l.k = r.k AND r.flag = 1`)
    /// becomes a clause filter condition, and a disjunction (a single `or` condition here) gives more than
    /// one clause - `FullSortingMergeJoin::isSupported` rejects both.
    std::optional<std::pair<String, String>> asof_key;
    for (const auto & condition : join_operator.expression)
    {
        auto [predicate_op, lhs, rhs] = condition.asBinaryPredicate();
        const bool is_equality
            = predicate_op == JoinConditionOperator::Equals || predicate_op == JoinConditionOperator::NullSafeEquals;
        /// The single inequality of an `ASOF` join is a key of the same clause, not a filter condition.
        const bool is_asof_inequality
            = join_operator.strictness == JoinStrictness::Asof && operatorToAsofInequality(predicate_op).has_value();
        if (!is_equality && !is_asof_inequality)
            return false;
        /// A null-safe equality over nullable operands is not a plain ordered-key proof: physicalization
        /// wraps both of its keys into `tuple(...)` (see `addJoinPredicatesToTableJoin`), and the merge join
        /// is then sorted by the wrapped names. The read-in-order matcher understands only exact matches and
        /// monotonic wrappers, and `tuple` is neither, so such a join would always pay a full pre-join sort.
        /// Declare it ineligible so that it falls through to the next entry of `join_algorithm` instead.
        /// The common-type conversion that runs before the wrapping can only add nullability, never remove
        /// it, so it is enough to look at one operand here.
        if (predicate_op == JoinConditionOperator::NullSafeEquals
            && (isNullableOrLowCardinalityNullable(lhs.getType()) || isNullableOrLowCardinalityNullable(rhs.getType())))
            return false;
        if (lhs.fromRight() && rhs.fromLeft())
            std::swap(lhs, rhs);
        else if (!lhs.fromLeft() || !rhs.fromRight())
            return false;
        String left_key = lhs.getColumnName();
        String right_key = rhs.getColumnName();
        if (!lhs.getType()->equals(*rhs.getType()))
        {
            if (!allow_converted_keys)
                return false;
            /// Mirror `predicateOperandsToCommonType`: an operand keeps its name only if its type already is
            /// the least supertype. Without a supertype both operands are converted to a common subtype.
            auto common_type = tryGetLeastSupertype(DataTypes{lhs.getType(), rhs.getType()});
            if (!common_type || !lhs.getType()->equals(*common_type))
                left_key.clear();
            if (!common_type || !rhs.getType()->equals(*common_type))
                right_key.clear();
        }
        if (is_asof_inequality)
        {
            /// Physicalization rejects a second inequality (`ASOF join does not support multiple
            /// inequality predicates in JOIN ON expression`), so there is no order to predict.
            if (asof_key)
                return false;
            asof_key.emplace(std::move(left_key), std::move(right_key));
            continue;
        }
        left_keys.push_back(std::move(left_key));
        right_keys.push_back(std::move(right_key));
    }

    /// The `ASOF` inequality key is appended to the clause only after every equality key of it
    /// (`addJoinPredicatesToTableJoin` runs first, the `ASOF` block afterwards), so the merge-join
    /// sort description ends with it no matter where the inequality was written in `ON`.
    if (asof_key)
    {
        left_keys.push_back(asof_key->first);
        right_keys.push_back(asof_key->second);
    }

    return !left_keys.empty();
}

bool JoinStepLogical::inputsCanBeReadInJoinKeyOrder(const QueryPlan::Node & node)
{
    if (inputs_can_be_read_in_join_key_order.has_value())
        return *inputs_can_be_read_in_join_key_order;

    inputs_can_be_read_in_join_key_order = false;

    /// The eligibility only matters for (and is only computed for) the sorted-merge algorithms.
    if (!TableJoin::isEnabledAlgorithm(join_settings.join_algorithms, JoinAlgorithm::SORTED_MERGE)
        && !TableJoin::isEnabledAlgorithm(join_settings.join_algorithms, JoinAlgorithm::PARALLEL_SORTED_MERGE))
        return false;

    if (node.children.size() != 2 || node.step.get() != this)
        return false;

    Names left_keys;
    Names right_keys;
    if (!collectMergeJoinKeys(left_keys, right_keys))
        return false;

    inputs_can_be_read_in_join_key_order
        = joinInputCanBeReadInJoinKeyOrder(*node.children[0], left_keys, sorting_settings)
        && joinInputCanBeReadInJoinKeyOrder(*node.children[1], right_keys, sorting_settings);
    return *inputs_can_be_read_in_join_key_order;
}

VectorWithMemoryTracking<Names> JoinStepLogical::predictMergeJoinOutputOrder(const QueryPlan::Node & node)
{
    if (node.children.size() != 2 || node.step.get() != this || !getOutputHeader())
        return {};

    /// The keys are collected with their conversions allowed: `full_sorting_merge` sorts the converted keys
    /// and still orders its output by the unconverted ones. The sorted-merge algorithms do not need this
    /// relaxation, `inputsCanBeReadInJoinKeyOrder` collects the keys on its own and declines a conversion.
    Names left_keys;
    Names right_keys;
    if (!collectMergeJoinKeys(left_keys, right_keys, /*allow_converted_keys=*/ true))
        return {};

    /// Replay the selection of `chooseJoinAlgorithm`: the first algorithm of the list that applies wins.
    /// The always-available merge variants apply as soon as the shape allows (checked above), the
    /// sorted-merge ones need the inputs' order as well. `direct` applies only to joins with key-value
    /// storages, which a merge join could not execute anyway, so it is skipped over like the selection does
    /// for ordinary tables. `partial_merge` is skipped over when `MergeJoin` declines the join, exactly as
    /// `tryAddJoinRuntimeFilter` does, so that a merge algorithm listed after it is still predicted: stopping
    /// at it would report an ordered input as unordered, and the runtime-filter pass would then erase the
    /// merge algorithms of the join above. `grace_hash` without a spill threshold, or for a join shape that
    /// `GraceHashJoin` does not support (such as `ASOF`), is skipped over for the same reason: `tryCreateJoin`
    /// leaves the join to the next algorithm.
    /// `inequality` claims a join that has equality keys only when `isInequalityJoinPreferred` says so (listed first,
    /// with at least two inequality predicates), and it is skipped over otherwise, like `tryAddJoinRuntimeFilter`
    /// does. Any other algorithm is taken as selected: its output order is not exploitable.
    /// The list includes the planned algorithm, exactly as `buildPhysicalJoin` will select from it: a join the
    /// join order optimizer planned as `full_sorting_merge` emits sorted output even if the user's list starts
    /// with an algorithm whose order is not exploitable.
    for (auto algorithm : getEffectiveJoinAlgorithms())
    {
        switch (algorithm)
        {
            case JoinAlgorithm::PARTIAL_MERGE:
                if (!isPartialMergeJoinSupported())
                    continue;
                return {};
            case JoinAlgorithm::SORTED_MERGE:
            case JoinAlgorithm::PARALLEL_SORTED_MERGE:
                if (inputsCanBeReadInJoinKeyOrder(node))
                    return mergeJoinOutputOrder(join_operator.kind, join_operator.strictness, left_keys, right_keys, *getOutputHeader());
                continue;
            case JoinAlgorithm::FULL_SORTING_MERGE:
                return mergeJoinOutputOrder(join_operator.kind, join_operator.strictness, left_keys, right_keys, *getOutputHeader());
            case JoinAlgorithm::PARALLEL_FULL_SORTING_MERGE:
                /// Selected, but its order is not inherited (see `nestedJoinOutputOrder`).
                return {};
            case JoinAlgorithm::DIRECT:
                continue;
            case JoinAlgorithm::INEQUALITY:
                if (!isInequalityJoinPreferred(join_operator, join_settings))
                    continue;
                return {};
            case JoinAlgorithm::GRACE_HASH:
                if (isGraceHashJoinSkipped() || !isGraceHashJoinSupported())
                    continue;
                return {};
            default:
                return {};
        }
    }
    return {};
}

std::vector<JoinAlgorithm> JoinStepLogical::getEffectiveJoinAlgorithms() const // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `JoinSettings::join_algorithms` is std::vector
{
    auto algorithms = join_settings.join_algorithms;
    if (planned_algorithm)
    {
        std::erase(algorithms, *planned_algorithm);
        algorithms.insert(algorithms.begin(), *planned_algorithm);
    }
    return algorithms;
}

bool JoinStepLogical::isGraceHashJoinSkipped() const
{
    /// Keep this in sync with the `GRACE_HASH` branch of `tryCreateJoin`, which sees the effective list.
    return !join_settings.legacy_join_size_limits_trigger_spilling
        && join_settings.getEffectiveMaxBytesBeforeExternalJoin() == 0
        && getEffectiveJoinAlgorithms().size() > 1;
}

bool JoinStepLogical::isGraceHashJoinSupported() const
{
    /// Keep this in sync with `GraceHashJoin::isSupported`: `tryCreateJoin` leaves a join that
    /// `GraceHashJoin` declines to the next listed algorithm.
    if (join_operator.strictness == JoinStrictness::Asof)
        return false;

    if (!isInner(join_operator.kind) && !isLeft(join_operator.kind) && !isRight(join_operator.kind) && !isFull(join_operator.kind))
        return false;

    /// An `OR` condition is split into several clauses, and `GraceHashJoin` supports one disjunct only.
    for (const auto & condition : join_operator.expression)
    {
        if (std::get<0>(condition.asBinaryPredicate()) == JoinConditionOperator::Or)
            return false;
    }

    return true;
}

bool JoinStepLogical::isPartialMergeJoinSupported() const
{
    if (!MergeJoin::isSupported(join_operator.kind, join_operator.strictness))
        return false;

    /// Keep this in sync with `MergeJoin::isSupported(table_join)`, which declines a join whose
    /// `ON` section is disjunctive or leaves a mixed condition on `TableJoin`: `MergeJoin` matches
    /// rows on the equality keys only and never evaluates such a condition.
    ///
    /// A conjunct that reads from at most one side never becomes the mixed condition. Physicalization
    /// either pushes it down below the join, or attaches it to the clause as
    /// `analyzer_left_filter_condition_column_name` / `analyzer_right_filter_condition_column_name`,
    /// which `MergeJoin` consumes as an auxiliary mask key. This includes a unary predicate such as
    /// `isNotNull(r.flag)`, which an `ANY` join cannot push down, so the shape of the predicate says
    /// nothing about selectability - only the set of sides it reads from does.
    ///
    /// `ASOF` is not a `MergeJoin` strictness, so the inequality predicate is not considered here:
    /// the kind and strictness check above has already declined such a join.
    for (const auto & condition : join_operator.expression)
    {
        auto [predicate_op, lhs, rhs] = condition.asBinaryPredicate();

        /// An `OR` condition is split into several clauses, and `MergeJoin` supports one disjunct only.
        if (predicate_op == JoinConditionOperator::Or)
            return false;

        if (condition.fromLeft() || condition.fromRight() || condition.fromNone())
            continue;

        /// The conjunct reads from both sides. Only an equality of a left-side expression to a
        /// right-side one is claimed as a join key; anything else is stored as the mixed condition.
        const bool is_equality
            = predicate_op == JoinConditionOperator::Equals || predicate_op == JoinConditionOperator::NullSafeEquals;
        if (!is_equality || !lhs || !rhs)
            return false;

        if (!((lhs.fromLeft() && rhs.fromRight()) || (lhs.fromRight() && rhs.fromLeft())))
            return false;
    }

    return true;
}

static void addSortingForMergeJoin(
    const FullSortingMergeJoin * join_ptr,
    QueryPlan::Node *& left_node,
    QueryPlan::Node *& right_node,
    QueryPlan::Nodes & nodes,
    const SortingStep::Settings & sort_settings,
    const JoinSettings & join_settings,
    const TableJoin & table_join,
    size_t max_step_description_length)
{
    auto join_kind = table_join.kind();
    auto join_strictness = table_join.strictness();
    auto add_sorting = [&] (QueryPlan::Node *& node, const Names & key_names, JoinTableSide join_table_side)
    {
        SortDescription sort_description;
        sort_description.reserve(key_names.size());
        for (const auto & key_name : key_names)
            sort_description.emplace_back(key_name);

        auto sorting_step = std::make_unique<SortingStep>(
            node->step->getOutputHeader(), std::move(sort_description), 0 /*limit*/, sort_settings, true /*is_sorting_for_merge_join*/);
        sorting_step->setStepDescription(fmt::format("Sort {} before JOIN", join_table_side), max_step_description_length);

        /// A nested merge join below this input emits its rows sorted by its own join keys; when those cover
        /// (a prefix of) the keys of this join, the input needs no re-sort - only the suffix of the sort
        /// description, if any, has to be finished. This is what keeps a multi-way join on a shared key a
        /// chain of streaming merge joins. `optimizeReadInOrder` cannot make this conversion later: it looks
        /// for a reading step below the sort, and a join is not one.
        if (auto nested_order = findNestedMergeJoinOrder(*node, key_names); !nested_order.sorted_prefix.empty())
        {
            sorting_step->convertToFinishSorting(
                std::move(nested_order.sorted_prefix), /*use_buffering_=*/ false, /*apply_virtual_row_conversions_=*/ false);

            /// The nested join's single sorted stream is consumed as such: spreading it over `max_threads`
            /// streams (as a merge join otherwise does for the steps above it) would only make this sort
            /// merge those streams back into one. Only the layout is kept: a merge join cannot be pinned to
            /// the left block order (`canPreserveLeftBlockOrder` is false), and it does not need to be.
            if (auto * nested_join_step = typeid_cast<JoinStep *>(nested_order.join_node->step.get()))
                nested_join_step->keepLeftPipelineLayout();
        }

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

    const auto & join_clause = join_ptr->getTableJoin().getOnlyClause();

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
    /// For that same reason the step must not be added for `sorted_merge` / `parallel_sorted_merge`:
    /// those algorithms were selected precisely for the in-order read, which this step would defeat.
    bool has_non_const_keys = has_non_const(*left_node->step->getOutputHeader(), join_clause.key_names_left)
        && has_non_const(*right_node->step->getOutputHeader() , join_clause.key_names_right);
    if (join_settings.max_rows_in_set_to_optimize_join > 0 && join_type_allows_filtering && has_non_const_keys
        && !join_ptr->isSortedMerge())
    {
        auto * left_set = add_create_set(left_node, join_clause.key_names_left, JoinTableSide::Left);
        auto * right_set = add_create_set(right_node, join_clause.key_names_right, JoinTableSide::Right);

        if (isInnerOrLeft(join_kind))
            right_set->setFiltering(left_set->getSet());

        if (isInnerOrRight(join_kind))
            left_set->setFiltering(right_set->getSet());
    }

    add_sorting(left_node, join_clause.key_names_left, JoinTableSide::Left);
    add_sorting(right_node, join_clause.key_names_right, JoinTableSide::Right);
}

static void constructPhysicalStep(
    QueryPlanNode & node,
    ActionsDAG left_pre_join_actions,
    ActionsDAG right_after_join_actions,
    ActionsDAG post_join_actions,
    std::pair<String, bool> residual_filter_condition,
    JoinPtr join_ptr,
    const JoinSettings & join_settings,
    QueryPlan::Nodes & nodes,
    bool disjunctions_optimization_applied)
{
    if (!join_ptr->isFilled())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Join is not filled");

    node.children.resize(1);

    auto * join_left_node = node.children[0];
    makeExpressionNodeOnTopOf(*join_left_node, std::move(left_pre_join_actions), nodes, makeDescription("Left Join Actions"));

    auto filled_join_step = std::make_unique<FilledJoinStep>(join_left_node->step->getOutputHeader(), join_ptr, join_settings.max_block_size);
    filled_join_step->setDisjunctionsOptimizationApplied(disjunctions_optimization_applied);
    node.step = std::move(filled_join_step);
    node.step->setStepDescription("Filled JOIN");

    if (!right_after_join_actions.getNodes().empty())
        makeExpressionNodeOnTopOf(node, std::move(right_after_join_actions), nodes, makeDescription("Right Type Conversion Actions"));

    post_join_actions.appendInputsForUnusedColumns(*node.step->getOutputHeader());
    makeFilterNodeOnTopOf(
        node, std::move(post_join_actions),
        residual_filter_condition.first, residual_filter_condition.second,
        nodes, makeDescription("Post Join Actions"));
}

static void constructPhysicalStep(
    QueryPlanNode & node,
    ActionsDAG left_pre_join_actions,
    ActionsDAG right_pre_join_actions,
    ActionsDAG post_join_actions,
    std::pair<String, bool> residual_filter_condition,
    JoinPtr join_ptr,
    const QueryPlanOptimizationSettings & optimization_settings,
    const JoinSettings & join_settings,
    const SortingStep::Settings & sorting_settings,
    QueryPlan::Nodes & nodes,
    LogicalJoinInfo && logical_join_info,
    bool disjunctions_optimization_applied)
{
    if (node.children.size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected 2 children, got {}", node.children.size());

    if (join_ptr->isFilled())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Join is already filled");

    auto * join_left_node = node.children[0];
    auto * join_right_node = node.children[1];

    makeExpressionNodeOnTopOf(*join_left_node, std::move(left_pre_join_actions), nodes, makeDescription("Left Pre Join Actions"));

    makeExpressionNodeOnTopOf(*join_right_node, std::move(right_pre_join_actions), nodes, makeDescription("Right Pre Join Actions"));

    if (const auto * fsmjoin = dynamic_cast<const FullSortingMergeJoin *>(join_ptr.get()))
        addSortingForMergeJoin(fsmjoin, join_left_node, join_right_node, nodes,
            sorting_settings, join_settings, fsmjoin->getTableJoin(), optimization_settings.max_step_description_length);

    auto required_output_from_join = post_join_actions.getRequiredColumnsNames();
    auto join_step = std::make_unique<JoinStep>(
        join_left_node->step->getOutputHeader(),
        join_right_node->step->getOutputHeader(),
        join_ptr,
        join_settings.max_block_size,
        join_settings.min_joined_block_size_rows,
        join_settings.min_joined_block_size_bytes,
        optimization_settings.max_threads,
        NameSet(required_output_from_join.begin(), required_output_from_join.end()),
        true /*use_new_analyzer*/);
    join_step->setLogicalJoinInfo(std::move(logical_join_info));
    join_step->setDisjunctionsOptimizationApplied(disjunctions_optimization_applied);
    join_step->setStepDescription(fmt::format("JOIN {}", join_ptr->pipelineType()), optimization_settings.max_step_description_length);
    join_step->setOptimized();
    node.step = std::move(join_step);

    node.children = {join_left_node, join_right_node};

    post_join_actions.appendInputsForUnusedColumns(*node.step->getOutputHeader());
    makeFilterNodeOnTopOf(
        node, std::move(post_join_actions),
        residual_filter_condition.first, residual_filter_condition.second,
        nodes, makeDescription("Post Join Actions"));
}

static void constructInequalityJoinStep(
    QueryPlanNode & node,
    ActionsDAG left_pre_join_actions,
    ActionsDAG right_pre_join_actions,
    ActionsDAG post_join_actions,
    std::pair<String, bool> residual_filter_condition,
    InequalityJoinPlanDescription description,
    ExpressionActionsPtr residual_condition,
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

    add_sorting(join_left_node, description.key_names_left[0], JoinTableSide::Left);
    add_sorting(join_right_node, description.key_names_right[0], JoinTableSide::Right);

    const auto & left_header = join_left_node->step->getOutputHeader();
    const auto & right_header = join_right_node->step->getOutputHeader();

    InequalityJoinConditions conditions;
    for (size_t i = 0; i < 2; ++i)
    {
        conditions[i].op = description.operators[i];
        conditions[i].left_key_position = left_header->getPositionByName(description.key_names_left[i]);
        conditions[i].right_key_position = right_header->getPositionByName(description.key_names_right[i]);
    }

    /// `max_joined_block_size_rows = 0` means the result block size is bound by `max_block_size` alone.
    size_t max_block_size = join_settings.max_joined_block_size_rows
        ? std::min<size_t>(join_settings.max_block_size, join_settings.max_joined_block_size_rows)
        : join_settings.max_block_size;

    SizeLimits size_limits(join_settings.max_rows_in_join, join_settings.max_bytes_in_join, join_settings.join_overflow_mode);
    node.step = std::make_unique<InequalityJoinStep>(
        left_header, right_header, conditions, std::move(residual_condition), kind, strictness,
        /*inputs_sorted_by_first_key=*/ true, size_limits, max_block_size, join_settings.max_joined_block_size_bytes);

    node.children = {join_left_node, join_right_node};

    post_join_actions.appendInputsForUnusedColumns(*node.step->getOutputHeader());
    makeFilterNodeOnTopOf(
        node, std::move(post_join_actions),
        residual_filter_condition.first, residual_filter_condition.second,
        nodes, makeDescription("Post Join Actions"));
}

static void constructBlockNestedLoopJoinStep(
    QueryPlanNode & node,
    ActionsDAG left_pre_join_actions,
    ActionsDAG right_pre_join_actions,
    ActionsDAG post_join_actions,
    std::pair<String, bool> residual_filter_condition,
    ExpressionActionsPtr predicate,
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

    post_join_actions.appendInputsForUnusedColumns(*node.step->getOutputHeader());
    makeFilterNodeOnTopOf(
        node, std::move(post_join_actions),
        residual_filter_condition.first, residual_filter_condition.second,
        nodes, makeDescription("Post Join Actions"));
}

/// `INTERSECT` compares all columns, so a joined row has the same values on both sides. Outputs the probe side columns
/// under the names of the build side ones, so nothing after the join changes.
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

        const auto * from_probe = &dag->addAlias(*it->second, output->result_name);
        std::ranges::replace(dag->getOutputs(), output, from_probe);
        output = from_probe;
    }
}

static QueryPlanNode buildPhysicalJoinImpl(
    VectorWithMemoryTracking<QueryPlanNode *> children,
    JoinOperator join_operator,
    JoinExpressionActions expression_actions,
    JoinSettings join_settings,
    JoinAlgorithmParams join_algorithm_params,
    SortingStep::Settings sorting_settings,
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

    auto table_join = std::make_shared<TableJoin>(join_settings, logical_lookup && logical_lookup->useNulls(),
        Context::getGlobalContextInstance()->getGlobalTemporaryVolume(),
        Context::getGlobalContextInstance()->getTempDataOnDisk());

    PreparedJoinStorage prepared_join_storage;
    if (logical_lookup)
    {
        prepared_join_storage = std::move(logical_lookup->getPreparedJoinStorage());
        prepared_join_storage.visit([&table_join](const auto & storage_)
        {
            table_join->setStorageJoin(storage_);
        });
    }

    auto & join_expression = join_operator.expression;

    /// `indexHint` is always 1 and only index analysis reads its argument, which a condition still in `ON` never reaches.
    std::erase_if(join_expression, [](const JoinActionRef & condition)
    {
        const auto * node = condition.getNode();
        return node->type == ActionsDAG::ActionType::FUNCTION && FunctionIndexHint::tryGet(node->function_base);
    });

    const bool is_join_without_expression = isCrossOrComma(join_operator.kind) || isPaste(join_operator.kind);

    const bool is_always_true_predicate = !is_join_without_expression && join_expression.empty();
    const bool is_always_false_predicate = join_expression.size() == 1
        && join_expression[0].getType()->onlyNull()
        && std::get<0>(join_expression[0].asBinaryPredicate()) == JoinConditionOperator::Unknown;
    /// When we do JOIN ON NULL or JOIN ON 1 we create dummy columns and in fact joining on 1 = 0 or 1 = 1.
    /// For INNER JOIN we could just do CROSS, but for OUTER result depends on whether any table is empty or not.
    /// ASOF JOIN is excluded: a constant expression cannot contain the required inequality predicate,
    /// and marking the join as a join with constant would leave `table_join_clauses` empty.
    /// Instead, it is rejected below with INVALID_JOIN_ON_EXPRESSION.
    if (join_operator.strictness != JoinStrictness::Asof && (is_always_true_predicate || is_always_false_predicate))
    {
        bool join_expression_value = join_expression.empty();
        join_expression.clear();
        table_join->setJoinExpressionValue(join_expression_value);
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
        && TableJoin::isEnabledAlgorithm(join_settings.join_algorithms, JoinAlgorithm::INEQUALITY)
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
    auto & table_join_clauses = table_join->getClauses();
    if (!is_join_without_expression && !table_join->isJoinWithConstant())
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
            && addJoinPredicatesToTableJoin(
                join_expression, table_join_clauses.emplace_back(), used_expressions, join_settings, planning_context,
                join_operator.shared_runtime_filter_descriptors);

        if (!inequality_join_description && !has_keys && join_operator.strictness != JoinStrictness::Asof)
        {
            /// No equality keys were found: drop the empty clause added above; the disjunctive
            /// path below builds its own clauses, InequalityJoin does not use them at all.
            table_join_clauses.pop_back();

            if (TableJoin::isEnabledAlgorithm(join_settings.join_algorithms, JoinAlgorithm::INEQUALITY))
                inequality_join_description = tryExtractInequalityJoinDescription(
                    join_expression, join_operator, used_expressions, join_settings, planning_context);

            if (!inequality_join_description)
            {
                bool can_convert_to_cross = (isInner(join_operator.kind) || isCrossOrComma(join_operator.kind))
                    && TableJoin::isEnabledAlgorithm(join_settings.join_algorithms, JoinAlgorithm::HASH)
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
                    join_expression, table_join_clauses, used_expressions, join_settings, planning_context,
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
        chassert(table_join_clauses.size() == 1);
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
                lhs, rhs, join_settings, planning_context, join_operator.shared_runtime_filter_descriptors,
                /* allow_conversion_to_subtype= */ false);

            used_expressions.push_back(lhs);
            used_expressions.push_back(rhs);

            table_join->setAsofInequality(*asof_inequality_op);
            table_join_clauses.front().addKey(lhs.getColumnName(), rhs.getColumnName(), /* null_safe_comparison = */ false);
        }
        if (found_asof_predicate_it == join_expression.end())
        {
            /// The equality predicates have already been taken out of `join_expression` by the loop above,
            /// so for the common mistake - `ASOF JOIN ... ON l.a = r.a`, with no inequality at all - what is
            /// left to print is nothing, and the message used to end in ", in .".
            const auto remaining_condition = formatJoinCondition(join_expression);
            /// Equality predicates are optional for an ASOF join, so mention them only when there are some.
            const bool has_equality_keys = table_join_clauses.front().keysCount() != 0;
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
            table_join_clauses.at(table_join_clauses.size() - 1).analyzer_left_filter_condition_column_name = left_pre_filter_condition.getColumnName();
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
                table_join_clauses.at(table_join_clauses.size() - 1).analyzer_right_filter_condition_column_name = right_pre_filter_condition.getColumnName();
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
    /// shadow the non-`Nullable` columns the mixed condition is built on with same-named `Nullable`
    /// ones, and `HashJoin`, which resolves those columns by name, would then evaluate the condition
    /// over mismatched column types.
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

    ExpressionActionsPtr inequality_join_residual_condition;
    ExpressionActionsPtr block_nested_loop_condition;
    if (build_mixed_join_expression)
    {
        auto on_clause_dag = JoinExpressionActions::getSubDAG(std::views::single(on_clause_condition));
        auto on_clause_expression = std::make_shared<ExpressionActions>(std::move(on_clause_dag), optimization_settings.actions_settings);
        /// For InequalityJoin the condition gates candidate pairs inside the operator; TableJoin's
        /// mixed join expression is consumed only by the hash-family algorithms.
        if (inequality_join_description)
        {
            /// InequalityJoin evaluates this condition per batch of candidate pairs and indexes the result by
            /// a pair's position in that batch, so it must preserve the number of rows.
            if (on_clause_expression->hasArrayJoin())
            {
                throw Exception(
                    ErrorCodes::INVALID_JOIN_ON_EXPRESSION,
                    "Condition '{}' from JOIN ON section contains 'arrayJoin', which changes the number of rows. "
                    "If the expansion depends on one side only, use ARRAY JOIN in a subquery before the JOIN",
                    on_clause_condition.getColumnName());
            }
            inequality_join_residual_condition = std::move(on_clause_expression);
        }
        else if (use_block_nested_loop)
            block_nested_loop_condition = std::move(on_clause_expression);
        else
            table_join->getMixedJoinExpression() = std::move(on_clause_expression);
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
                    StackWithMemoryTracking<const ActionsDAG::Node *> stack;
                    stack.push(action);
                    while (!stack.empty())
                    {
                        const auto * node = stack.top();
                        stack.pop();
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

    /// We expect dag inputs to be a subset of child step header columns.
    /// If a child step returns duplicate columns, or both children's headers carry the same name,
    /// we need to find corresponding duplicates in dag inputs, which will be different nodes.
    /// The queue is consumed across children, so it must not be rebuilt per child.
    const auto & dag_inputs = expression_actions.getActionsDAG()->getInputs();
    UnorderedMapWithMemoryTracking<std::string_view, DequeWithMemoryTracking<const ActionsDAG::Node *>> name_to_nodes;
    for (const auto * node : dag_inputs)
        name_to_nodes[node->result_name].push_back(node);

    /// An input that only feeds a used expression, such as the `toNullable(x)` key under `join_use_nulls`
    /// or a key cast to a common type, is not passed to the join as a column of its own: the join would
    /// keep it as payload for nothing. `ActionsDAG::updateHeader` drops such consumed inputs anyway.
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> consumed_inputs;
    {
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> used_nodes;
        for (const auto & expression : used_expressions)
            used_nodes.insert(expression.getNode());

        StackWithMemoryTracking<const ActionsDAG::Node *> stack;
        for (const auto * node : used_nodes)
            for (const auto * child : node->children)
                stack.push(child);
        while (!stack.empty())
        {
            const auto * node = stack.top();
            stack.pop();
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

    for (const auto * child : children)
    {
        for (const auto & column : *child->step->getOutputHeader())
        {
            auto input_it = name_to_nodes.find(column.name);

            if (input_it == name_to_nodes.end() || input_it->second.empty())
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Cannot find input column {} on its position in inputs of expression actions DAG, expected inputs {} in\n{}",
                    column.name,
                    fmt::join(children | std::views::transform([](const auto & c) { return fmt::format("[{}]", c->step->getOutputHeader()->dumpNames()); }), ", "),
                    expression_actions.getActionsDAG()->dumpDAG());

            const auto * input = input_it->second.front();
            input_it->second.pop_front();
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

    ActionsDAG left_dag = JoinExpressionActions::getSubDAG(used_expressions | std::views::filter([](const auto & node) { return node.fromLeft() || node.fromNone(); }));
    ActionsDAG right_dag = JoinExpressionActions::getSubDAG(used_expressions | std::views::filter([](const auto & node) { return node.fromRight(); }));

    if (logical_lookup && prepared_join_storage.storage_key_value && right_nullable_from_prepared_storage)
    {
        right_dag.mergeInplace(
            JoinExpressionActions::getSubDAG(
                actions_after_join
                    | std::views::transform([&](const auto * action) { return JoinActionRef(action, expression_actions); })
                    | std::views::filter([](const auto & action) { return action.fromRight(); })));
    }

    auto common_dag = expression_actions.getActionsDAG();

    bool can_remove_residual_filter = false;
    auto & required_output_nodes = common_dag->getOutputs();
    if (residual_filter_condition && !std::ranges::contains(required_output_nodes, residual_filter_condition.getNode()))
    {
        can_remove_residual_filter = true;
        required_output_nodes.emplace_back(residual_filter_condition.getNode());
    }

    ActionsDAG residual_dag = ActionsDAG::foldActionsByProjection(actions_after_join_fold, required_output_nodes);

    /// Neither the InequalityJoin nor the block nested loop path reaches chooseJoinAlgorithm, so
    /// `table_join` (consumed only there) is left untouched.
    if (use_block_nested_loop)
    {
        QueryPlanNode node;
        node.children = std::move(children);
        String bnl_residual_filter_condition_name = residual_filter_condition ? residual_filter_condition.getColumnName() : "";
        constructBlockNestedLoopJoinStep(
            node, std::move(left_dag), std::move(right_dag), std::move(residual_dag),
            std::make_pair(bnl_residual_filter_condition_name, can_remove_residual_filter),
            std::move(block_nested_loop_condition),
            join_operator.kind, join_operator.strictness,
            join_settings, table_join->getTempDataOnDisk(), nodes);
        return node;
    }

    if (inequality_join_description)
    {
        QueryPlanNode node;
        node.children = std::move(children);
        String ie_residual_filter_condition_name = residual_filter_condition ? residual_filter_condition.getColumnName() : "";
        constructInequalityJoinStep(
            node, std::move(left_dag), std::move(right_dag), std::move(residual_dag),
            std::make_pair(ie_residual_filter_condition_name, can_remove_residual_filter),
            std::move(*inequality_join_description), std::move(inequality_join_residual_condition),
            join_operator.kind, join_operator.strictness,
            join_settings, sorting_settings,
            optimization_settings.max_step_description_length, nodes);
        return node;
    }

    table_join->setInputColumns(
        left_dag.getNamesAndTypesList(),
        right_dag.getNamesAndTypesList());
    {
        auto used_columns = residual_dag.getRequiredColumnsNames();
        if (used_columns.empty())
        {
            /// Ensure the join produces at least one output column so that result blocks
            /// have the correct row count. When all post-join outputs are constants
            /// (e.g. `__join_result_dummy`), residual_dag has no required inputs,
            /// and the join would produce blocks with 0 columns
            if (!left_dag.getOutputs().empty())
                used_columns.push_back(left_dag.getOutputs().front()->result_name);
            else if (!right_dag.getOutputs().empty())
                used_columns.push_back(right_dag.getOutputs().front()->result_name);
        }
        table_join->setUsedColumns(used_columns);
    }
    table_join->setJoinOperator(join_operator);

    if (logical_lookup && prepared_join_storage.storage_join)
    {
        /// Right keys of the Join engine whose output type is corrected after the join (USING
        /// common-type promotion). For a LEFT/FULL join these must be emitted as Nullable so an
        /// unmatched-left row fills NULL; the raw right key of a `JOIN ... ON` is not corrected here
        /// and must keep its storage type. See TableJoin::getRequiredRightKeys.
        NameSet using_promoted_right_keys;
        for (const auto * action : actions_after_join)
        {
            JoinActionRef action_ref(action, expression_actions);
            if (action->type != ActionsDAG::ActionType::INPUT && action_ref.fromRight())
                using_promoted_right_keys.insert(action->result_name);
        }
        table_join->setUsingPromotedRightKeys(std::move(using_promoted_right_keys));
    }

    SharedHeader left_sample_block = blockWithActionsDAGOutput(left_dag);
    SharedHeader right_sample_block = blockWithActionsDAGOutput(right_dag);

    const bool right_has_strings = std::any_of(right_sample_block->begin(), right_sample_block->end(), [](const auto & column)
    {
        return isString(removeNullable(removeLowCardinality(column.type)));
    });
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
            auto local_estimate = QueryPlanOptimizations::estimateReadRowsCount(
                *children[1],
                QueryPlanOptimizations::RelationStatsOptions{.find_single_node_read = &optimization_settings.find_single_node_read});
            if (needs_local_rows)
                join_algorithm_params.local_rhs_rows_estimation = local_estimate.estimated_rows;
            if (right_column_stats.empty())
                right_column_stats = std::move(local_estimate.column_stats);
        }
        QueryPlanOptimizations::remapColumnStats(right_column_stats, right_dag);
        for (const auto & [name, stats] : right_column_stats)
            table_join->setRightColumnAvgBytes(name, stats.avg_bytes);
        for (const auto * output : right_dag.getOutputs())
            if (!holdsInputValues(*output))
                table_join->setRightColumnComputed(output->result_name);
    }

    JoinPtr join_algorithm_ptr = chooseJoinAlgorithm(
        table_join,
        prepared_join_storage,
        left_sample_block,
        right_sample_block,
        join_algorithm_params);

    QueryPlanNode node;
    node.children = std::move(children);
    String residual_filter_condition_name = residual_filter_condition ? residual_filter_condition.getColumnName() : "";
    if (!join_algorithm_ptr->isFilled())
    {
        constructPhysicalStep(
            node, std::move(left_dag), std::move(right_dag), std::move(residual_dag), std::make_pair(residual_filter_condition_name, can_remove_residual_filter),
            std::move(join_algorithm_ptr), optimization_settings, join_settings, sorting_settings, nodes, std::move(logical_join_info),
            disjunctions_optimization_applied);
    }
    else
    {
        ActionsDAG right_type_correction_actions;
        if (logical_lookup && prepared_join_storage.storage_join)
        {
            right_type_correction_actions = JoinExpressionActions::getSubDAG(
                actions_after_join
                    | std::views::transform([&](const auto * action) { return JoinActionRef(action, expression_actions); })
                    | std::views::filter([](const auto & action) { return action.fromRight() && action.getNode()->type != ActionsDAG::ActionType::INPUT; }));
        }

        constructPhysicalStep(
            node,
            std::move(left_dag),
            std::move(right_type_correction_actions),
            std::move(residual_dag),
            std::make_pair(residual_filter_condition_name, can_remove_residual_filter),
            std::move(join_algorithm_ptr),
            join_settings,
            nodes,
            disjunctions_optimization_applied
        );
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
    join_settings.join_algorithms = join_step->getEffectiveJoinAlgorithms();

    UInt64 hash_table_key_hash = optimization_settings.collect_hash_table_stats_during_joins ? join_step->getRightHashTableCacheKey() : 0;
    UInt64 join_output_key_hash = optimization_settings.collect_hash_table_stats_during_joins ? join_step->getJoinOutputCacheKey() : 0;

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

        join_step->join_algorithm_params->sender_estimated_small_right_side = join_step->sender_estimated_small_right_side;
        join_step->join_algorithm_params->runtime_filter_keeps_matching_rows = join_step->runtime_filter_keeps_matching_rows;

        if (join_step->result_rows_estimation)
            join_step->join_algorithm_params->result_rows_estimation = join_step->result_rows_estimation;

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

    /// `sorted_merge` / `parallel_sorted_merge` are supported only when both inputs can be efficiently
    /// read in the order of the join keys. Only here, on the physicalization path, the input subplans are
    /// visible, so the eligibility is decided here and carried into `chooseJoinAlgorithm` via the params.
    /// The same memoized predicate already made `tryAddJoinRuntimeFilter` keep its hands off an eligible
    /// join, so an eligible sorted-merge algorithm listed before a hash algorithm really gets selected.
    join_step->join_algorithm_params->inputs_can_be_read_in_join_key_order
        = optimization_settings.read_in_order && join_step->inputsCanBeReadInJoinKeyOrder(node);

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

static ActionsDAG cloneSubdagWithInputs(const SharedHeader & stream_header, ActionsDAG::NodeRawConstPtrs & keys)
{
    ActionsDAG dag(stream_header->getColumnsWithTypeAndName(), /* duplicate_const_columns */ false);

    ActionsDAG::NodeMapping node_map;
    auto second_dag = ActionsDAG::cloneSubDAG(keys, node_map, false);

    remapNodes(keys, node_map);
    node_map.clear();

    dag.mergeInplace(std::move(second_dag), node_map, true);
    remapNodes(keys, node_map);

    dag.getOutputs() = dag.getInputs();
    dag.getOutputs().append_range(keys | std::views::filter([&](const auto * node) { return node->type != ActionsDAG::ActionType::INPUT; }));

    return dag;
}

std::optional<std::pair<JoinStepLogical::ActionsDAGWithKeys, JoinStepLogical::ActionsDAGWithKeys>>
JoinStepLogical::preCalculateKeys(const SharedHeader & left_header, const SharedHeader & right_header)
{
    auto & join_expression = join_operator.expression;

    ActionsDAG::NodeRawConstPtrs left_keys;
    ActionsDAG::NodeRawConstPtrs right_keys;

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
            common_type = JoinCommon::compareBoolKeysAsUInt8(common_type, lhs_type, rhs_type);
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
                lhs = expression_actions.addInput(left_node->result_name, left_node->result_type, lhs.fromLeft() ? 0 : 1);
            if (right_node->type != ActionsDAG::ActionType::INPUT)
                rhs = expression_actions.addInput(right_node->result_name, right_node->result_type, rhs.fromRight() ? 1 : 0);
            expr = JoinActionRef::transform({lhs, rhs}, JoinActionRef::AddFunction(predicate_op));
        }
    }

    if (left_keys.empty() || right_keys.empty())
        return {};

    auto left_dag = cloneSubdagWithInputs(left_header, left_keys);
    updateInputHeader(std::make_shared<Block>(left_dag.getResultColumns()), 0);

    auto right_dag = cloneSubdagWithInputs(right_header, right_keys);
    updateInputHeader(std::make_shared<Block>(right_dag.getResultColumns()), 1);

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
    join_settings.updatePlanSettings(settings, version, join_operator);
    sorting_settings.updatePlanSettings(settings);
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

/// Bits of the flags byte written by `JoinStepLogical::serialize`. A reader that does not know a bit
/// ignores it, so adding one keeps both directions of the wire compatible.
static constexpr UInt8 JOIN_LOGICAL_FLAG_DISJUNCTIONS_OPTIMIZATION_APPLIED = 1 << 0;

void JoinStepLogical::serialize(Serialization & ctx) const
{
    UInt8 flags = 0;
    if (disjunctions_optimization_applied)
        flags |= JOIN_LOGICAL_FLAG_DISJUNCTIONS_OPTIMIZATION_APPLIED;
    writeIntBinary(flags, ctx.out);

    writeVarUInt(1, ctx.out);
    auto actions_dag = expression_actions.getActionsDAG();
    actions_dag->serialize(ctx.out, ctx.registry);

    join_operator.serialize(ctx.out, actions_dag.get(), ctx.step_version);
    serializeNodeList(ctx.out, actions_dag->getNodeToIdMap(), actions_after_join);

    /// A step that crosses the wire tells the receiver which decisions were already taken on it, so
    /// that the receiver does not take them again. The first two bits stand for a decision that reads a
    /// row estimate, and estimates are deliberately not part of the plan format, so a receiver that
    /// decided for itself would decide from an empty estimate and could decide differently. So does the
    /// packed-key bit, with one exception: a receiver that has a row estimate of its own, from the
    /// optimizer or from its read of the right side, decides from it and ignores the bit. The last bit
    /// marks a join the runtime filter pass skipped for an eligible sorted-merge algorithm, which the
    /// receiver has to reconsider where it skips that pass otherwise. The byte
    /// is left out of a plan cache key because it differs between the single-node and the
    /// parallel-replicas plan build, and those two builds have to hash alike.
    if (ctx.version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_JOIN_DECISIONS && !ctx.for_cache_key)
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
        /// A peer below this version does not know the sorted-merge algorithms (they are removed from the
        /// list towards it), so the bit means nothing there; a reader that ignores it decides on its own.
        if (runtime_filter_suppressed_for_sorted_merge && ctx.version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_SORTED_MERGE_JOIN)
            optimizer_flags |= 32;
        writeIntBinary(optimizer_flags, ctx.out);
    }
}

static ActionsDAG::NodeRawConstPtrs deserializeNodeList(ReadBuffer & in, const ActionsDAG::NodeRawConstPtrs & id_to_node)
{
    size_t num_nodes = 0;
    readVarUInt(num_nodes, in);

    size_t max_node_id = id_to_node.size();

    ActionsDAG::NodeRawConstPtrs nodes(num_nodes);
    for (size_t i = 0; i < num_nodes; ++i)
    {
        size_t node_id = 0;
        readVarUInt(node_id, in);
        if (node_id >= max_node_id)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Node id {} is out of range, must be less than {}", node_id, max_node_id);

        nodes[i] = id_to_node[node_id];
    }
    return nodes;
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

        actions_dag = ActionsDAG::deserialize(ctx.in, ctx.registry, ctx.context, ctx.max_type_complexity);
    }
    auto id_to_node = actions_dag.getIdToNode();

    auto left_header = ctx.input_headers.front();
    auto right_header = ctx.input_headers.back();
    JoinExpressionActions expression_actions(*left_header, *right_header, std::move(actions_dag));

    auto join_operator = JoinOperator::deserialize(ctx.in, expression_actions, ctx.step_version);
    auto actions_after_join = deserializeNodeList(ctx.in, id_to_node);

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
    if (ctx.version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_JOIN_DECISIONS)
    {
        UInt8 optimizer_flags = 0;
        readIntBinary(optimizer_flags, ctx.in);

        step->optimized = bool(optimizer_flags & 1);
        step->runtime_filter_declined_small_probe = bool(optimizer_flags & 2);
        if (optimizer_flags & 4)
            step->planned_algorithm = JoinAlgorithm::FULL_SORTING_MERGE;
        step->sender_estimated_small_right_side = bool(optimizer_flags & 8);
        step->has_runtime_filters = bool(optimizer_flags & 16);
        step->runtime_filter_suppressed_for_sorted_merge = bool(optimizer_flags & 32);
    }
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
    /// Load-bearing for the fragment of plan-based parallel replicas: its local plan is optimized without
    /// the runtime filter pass (the filters are already in it), except for the joins with this flag, which
    /// had none planted. See `isRuntimeFilterSuppressedForSortedMerge`.
    result_step->runtime_filter_suppressed_for_sorted_merge = runtime_filter_suppressed_for_sorted_merge;
    result_step->result_rows_estimation = result_rows_estimation;
    result_step->estimated_cost = estimated_cost;
    result_step->estimated_selectivity = estimated_selectivity;
    result_step->cluster_id = cluster_id;
    result_step->imprecise_estimate = imprecise_estimate;
    result_step->result_column_stats = result_column_stats;
    result_step->right_hash_table_cache_key = right_hash_table_cache_key;
    result_step->join_output_cache_key = join_output_cache_key;
    result_step->left_relation = left_relation;
    result_step->right_relation = right_relation;
    result_step->table_stats_hint = table_stats_hint;
    result_step->disjunctions_optimization_applied = disjunctions_optimization_applied;
    result_step->planned_algorithm = planned_algorithm;
    result_step->planned_merge_order = planned_merge_order;

    return result_step;
}

void JoinStepLogical::addConditions(ActionsDAG actions_dag)
{
    ActionsDAG::NodeRawConstPtrs conditions;
    expression_actions.getActionsDAG()->mergeNodes(std::move(actions_dag), &conditions);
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
    /// Version 1 adds the set operation of the join.
    const QueryPlanStepRegistry::StepVersions versions{{0, 0}, {1, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_SET_OPERATION_AS_JOIN}};
    registry.registerStep("Join", JoinStepLogical::deserialize, versions);
}


}
