#include <memory>
#include <stack>
#include <unordered_map>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/ShuffleStep.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/LazilyReadFromMergeTree.h>
#include <Processors/QueryPlan/LazilyReadFromObjectStorage.h>
#include <Processors/QueryPlan/LazilyReadFromFile.h>
#include <Processors/QueryPlan/ReadFromObjectStorageStep.h>
#include <Processors/QueryPlan/ReadFromMemoryStorageStep.h>
#include <Storages/StorageFile.h>
#include <Processors/QueryPlan/JoinLazyColumnsStep.h>
#include <Processors/Transforms/LazyMaterializingTransform.h>
#include <Common/ListWithMemoryTracking.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/StackWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace DB::QueryPlanOptimizations
{

using StepStack = VectorWithMemoryTracking<IQueryPlanStep *>;

static constexpr auto global_row_index_name = "__global_row_index";

/// Returns two vectors of total size equal to the number of columns in the header.
/// The first vector (size of `inputs.size()`) contains positions of the inputs in the header.
/// The second vector contains other positions (sorted).
static std::pair<VectorWithMemoryTracking<size_t>, VectorWithMemoryTracking<size_t>> mapInputsToHeaderPositions(const ActionsDAG::NodeRawConstPtrs & inputs, const Block & header)
{
    UnorderedMapWithMemoryTracking<std::string, ListWithMemoryTracking<size_t>> name_to_position;
    for (size_t i = 0; i < header.columns(); ++i)
        name_to_position[header.getByPosition(i).name].push_back(i);

    VectorWithMemoryTracking<size_t> positions;
    positions.reserve(inputs.size());
    for (const auto * input : inputs)
    {
        auto & lst = name_to_position[input->result_name];
        if (lst.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown identifier: '{}'", input->result_name);

        positions.push_back(lst.front());
        lst.pop_front();
    }

    VectorWithMemoryTracking<size_t> non_mapped;
    for (size_t i = 0; i < header.columns(); ++i)
        for (auto idx : name_to_position[header.getByPosition(i).name])
            non_mapped.push_back(idx);

    return {std::move(positions), std::move(non_mapped)};
}

/// Step is always Filter or Expression
struct PlanStepWithRequiredDAGPositions
{
    IQueryPlanStep * step = nullptr;
    /// Positions correspond to the outputs of the internal DAG.
    /// For the FilterStep, it is before the removal of filter columns.
    VectorWithMemoryTracking<bool> required_positions;
};

/// Returns a boolean mask which indicate if the header column is required.
/// The required_output_positions is the same mask for the output header.
/// The number of DAG outputs may differ from required_output_positions.size().
static VectorWithMemoryTracking<bool> getRequiredHeaderPositions(const ActionsDAG & dag, const Block & header, VectorWithMemoryTracking<bool> required_output_positions)
{
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> required_nodes;
    StackWithMemoryTracking<const ActionsDAG::Node *> stack;

    size_t num_matched_outputs = std::min(dag.getOutputs().size(), required_output_positions.size());
    for (size_t i = 0; i < num_matched_outputs; ++i)
    {
        if (required_output_positions[i])
            stack.push(dag.getOutputs()[i]);
    }

    VectorWithMemoryTracking<bool> required_input_positions(header.columns(), false);

    while (!stack.empty())
    {
        const auto * current_node = stack.top();
        stack.pop();

        bool inserted = required_nodes.insert(current_node).second;
        if (!inserted)
            continue;

        for (const auto * child : current_node->children)
            stack.push(child);
    }

    const auto & inputs = dag.getInputs();
    const auto [header_positions, non_mapped] = mapInputsToHeaderPositions(inputs, header);
    for (size_t i = 0; i < inputs.size(); ++i)
        if (required_nodes.contains(inputs[i]))
            required_input_positions[header_positions[i]] = true;

    /// Used columns which are not DAG outputs should be forwarded to the input header.
    size_t num_outputs = dag.getOutputs().size();
    for (size_t i = 0; i < non_mapped.size() && num_outputs + i < required_output_positions.size(); ++i)
        if (required_output_positions[num_outputs + i])
            required_input_positions[non_mapped[i]] = true;

    return required_input_positions;
}

/// Add filter column to required_output_positions.
static void updateRequiredColumnsForFilterDAG(VectorWithMemoryTracking<bool> & required_output_positions, const FilterStep & filter_step)
{
    const auto & expression = filter_step.getExpression();
    const auto & name = filter_step.getFilterColumnName();
    const auto & outputs = expression.getOutputs();

    size_t i = 0;
    for (; i < outputs.size(); ++i)
    {
        if (outputs[i]->result_name == name)
            break;
    }

    if (filter_step.removesFilterColumn())
    {
        required_output_positions.push_back(false);
        for (size_t j = required_output_positions.size() - 1; j > i; --j)
            required_output_positions[j] = required_output_positions[j - 1];
    }

    required_output_positions[i] = true;
}

/// A function whose result depends on the block it runs on: a stateful one (`rowNumberInAllBlocks`,
/// `runningDifference`) or one not deterministic within a query (`rowNumberInBlock`, `blockSize`, `rand`).
/// Such a function must not be moved into the lazy half, because there it would run on the rows that
/// survived the `LIMIT` instead of the original blocks, and return different values.
static bool dependsOnItsBlock(const ActionsDAG::Node & node)
{
    return node.type == ActionsDAG::ActionType::FUNCTION
        && (node.function_base->isStateful() || !node.function_base->isDeterministicInScopeOfQuery());
}

/// Mark as required the outputs of the DAG that are computed from a node for which `must_be_main` is true, so that they
/// are calculated in the main half, before the `LIMIT`.
template <typename Predicate>
static void markDependentOutputsAsRequired(const ActionsDAG & dag, VectorWithMemoryTracking<bool> & required_output_positions, Predicate must_be_main)
{
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, bool> depends;
    StackWithMemoryTracking<std::pair<const ActionsDAG::Node *, size_t>> stack;

    auto calculate = [&](const ActionsDAG::Node * root)
    {
        if (depends.contains(root))
            return depends[root];

        stack.push({root, 0});
        while (!stack.empty())
        {
            auto & [node, next_child] = stack.top();
            if (next_child < node->children.size())
            {
                const auto * child = node->children[next_child];
                ++next_child;
                if (!depends.contains(child))
                    stack.push({child, 0});
                continue;
            }

            bool result = must_be_main(*node);
            for (const auto * child : node->children)
                result = result || depends[child];
            depends[node] = result;
            stack.pop();
        }

        return depends[root];
    };

    const auto & outputs = dag.getOutputs();
    size_t num_matched_outputs = std::min(outputs.size(), required_output_positions.size());
    for (size_t i = 0; i < num_matched_outputs; ++i)
        if (!required_output_positions[i] && calculate(outputs[i]))
            required_output_positions[i] = true;
}

/// Mark as required the outputs of the DAG that must be calculated before the `LIMIT`:
/// - the ones computed by a function depending on its block;
/// - for a step below an `ARRAY JOIN`, the ones computed from a column that the `ARRAY JOIN` changes. The lazy half runs
///   after the `LIMIT`, so also after the `ARRAY JOIN`, and a column of `array_joined_columns` has the element there,
///   not the array. A node with such a name is computed in the main half, and passes through the `ARRAY JOIN`.
static void markMainOutputsAsRequired(
    const ActionsDAG & dag, VectorWithMemoryTracking<bool> & required_output_positions, const NameSet & array_joined_columns)
{
    markDependentOutputsAsRequired(dag, required_output_positions, [&](const ActionsDAG::Node & node)
    {
        return dependsOnItsBlock(node) || array_joined_columns.contains(node.result_name);
    });
}

struct SplitExpressionStepResult
{
    ActionsDAG main_expression_step;
    ActionsDAG lazy_expression_step;

    /// Those are available input positions for the next step (main branch).
    VectorWithMemoryTracking<bool> available_input_positions;
};

/// Split if ActionsDAG can produce unused pair of input/output which only changes the order.
/// Remove them from the DAG.
static void removeDanglingNodes(ActionsDAG & dag)
{
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> used_nodes;
    for (const auto & node : dag.getNodes())
        for (const auto * child : node.children)
            used_nodes.insert(child);

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> inputs;
    for (const auto & input : dag.getInputs())
        inputs.insert(input);

    auto & outputs = dag.getOutputs();
    size_t next_pos = 0;
    for (size_t i = 0; i < outputs.size(); ++i)
    {
        bool is_dangling = inputs.contains(outputs[i]) && !used_nodes.contains(outputs[i]);
        if (!is_dangling)
        {
            outputs[next_pos] = outputs[i];
            ++next_pos;
        }
    }
    outputs.resize(next_pos);
    dag.removeUnusedActions();
}

/// This function transitively adds ActionsDAG::Node into the set, if all the arguments are already in set (or constants).
/// It's useful because the main branch of lazy materialization can return more columns than actually required.
/// As an example, for the query `select a from table prewhere b > 0 order by c limit 1`, only column `c` is required for ORDER BY,
/// but the column `a` is returned as well (it's needed for PREWHERE).
static void addRequiredInputDependenciesIntoNodesSet(const ActionsDAG & dag, UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> & nodes)
{
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
    struct Frame
    {
        const ActionsDAG::Node * node = nullptr;
        size_t next_child = 0;
    };
    StackWithMemoryTracking<Frame> stack;

    for (const auto & node : dag.getNodes())
    {
        if (visited.contains(&node))
            continue;

        visited.insert(&node);
        stack.push({&node});
        while (!stack.empty())
        {
            auto & frame = stack.top();

            if (frame.next_child < frame.node->children.size())
            {
                const auto * child = frame.node->children[frame.next_child];
                ++frame.next_child;
                if (visited.contains(child))
                    continue;
                visited.insert(child);
                stack.push({child});
                continue;
            }

            bool all_children_are_allowed = true;
            for (const auto * child : frame.node->children)
            {
                if (nodes.contains(child))
                    continue;

                while (child->type == ActionsDAG::ActionType::ALIAS)
                    child = child->children.front();

                if (child->column)
                    continue;

                all_children_are_allowed = false;
                break;
            }
            if (all_children_are_allowed && frame.node->type != ActionsDAG::ActionType::INPUT && !frame.node->column)
                nodes.insert(frame.node);

            stack.pop();
        }
    }
}

/// required_outputs are outputs of ActionsDAG, however required_inputs are inputs corresponding to the step input header.
static SplitExpressionStepResult splitExpressionStep(const ExpressionStep & expression_step, const VectorWithMemoryTracking<bool> & required_outputs, const VectorWithMemoryTracking<bool> & required_inputs)
{
    const auto & expression = expression_step.getExpression();
    const auto & inputs = expression.getInputs();
    const auto & outputs = expression.getOutputs();

    const auto & header = *expression_step.getInputHeaders().front();
    chassert(header.columns() == required_inputs.size());
    chassert(outputs.size() == required_outputs.size());

    const auto [header_positions, non_mapped] = mapInputsToHeaderPositions(inputs, header);

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> split_nodes;
    for (size_t i = 0; i < inputs.size(); ++i)
    {
        if (required_inputs[header_positions[i]])
            split_nodes.insert(inputs[i]);
    }

    for (size_t i = 0; i < outputs.size(); ++i)
    {
        if (required_outputs[i])
            split_nodes.insert(outputs[i]);
    }
    addRequiredInputDependenciesIntoNodesSet(expression, split_nodes);

    auto split_result = expression.split(split_nodes, true, true);

    VectorWithMemoryTracking<bool> new_required_inputs(expression_step.getOutputHeader()->columns(), false);
    for (size_t ps = 0; ps < outputs.size(); ++ps)
        if (split_nodes.contains(outputs[ps]))
            new_required_inputs[ps] = true;

    /// Used columns which are not DAG outputs should be forwarded to the input header.
    size_t num_outputs = expression.getOutputs().size();
    for (size_t i = 0; i < non_mapped.size(); ++i)
        if (required_inputs[non_mapped[i]])
            new_required_inputs[num_outputs + i] = true;

    return { std::move(split_result.first), std::move(split_result.second), std::move(new_required_inputs) };
}

struct MainFilterStep
{
    FilterDAGInfo filter_dag_info;
    /// See `FilterStep::getOptimizeConstantColumnsAfterFilter`.
    std::optional<bool> optimize_constant_columns_after_filter;
};

struct SplitFilterResult
{
    MainFilterStep main_filter_step;
    ActionsDAG lazy_expression_step;

    /// Those are available input positions for the next step (main branch).
    VectorWithMemoryTracking<bool> available_input_positions;
};

static SplitFilterResult splitFilterStep(const FilterStep & filter_step, const VectorWithMemoryTracking<bool> & required_outputs, const VectorWithMemoryTracking<bool> & required_inputs)
{
    const auto & expression = filter_step.getExpression();
    const auto & name = filter_step.getFilterColumnName();
    const auto & inputs = expression.getInputs();
    const auto & outputs = expression.getOutputs();

    const auto & header = *filter_step.getInputHeaders().front();
    if (header.columns() != required_inputs.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Header columns count does not match required inputs count");
    if (outputs.size() != required_outputs.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Outputs size does not match required outputs size");

    const auto [header_positions, non_mapped] = mapInputsToHeaderPositions(inputs, header);

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> split_nodes;
    for (size_t i = 0; i < inputs.size(); ++i)
        if (required_inputs[header_positions[i]])
            split_nodes.insert(inputs[i]);

    for (size_t i = 0; i < outputs.size(); ++i)
    {
        if (required_outputs[i])
            split_nodes.insert(outputs[i]);
    }
    addRequiredInputDependenciesIntoNodesSet(expression, split_nodes);

    auto split_result = expression.split(split_nodes, true, true);

    VectorWithMemoryTracking<bool> new_required_inputs(filter_step.getOutputHeader()->columns() + (filter_step.removesFilterColumn() ? 1 : 0), false);
    for (size_t ps = 0; ps < outputs.size(); ++ps)
        if (split_nodes.contains(outputs[ps]))
            new_required_inputs[ps] = true;

    /// Used columns which are not DAG outputs should be forwarded to the input header.
    size_t num_outputs = expression.getOutputs().size();
    for (size_t i = 0; i < non_mapped.size(); ++i)
        if (required_inputs[non_mapped[i]])
            new_required_inputs[num_outputs + i] = true;

    if (filter_step.removesFilterColumn())
    {
        const auto & node = expression.findInOutputs(name);
        for (size_t i = 0; i < outputs.size(); ++i)
        {
            if (outputs[i] == &node)
            {
                new_required_inputs.erase(new_required_inputs.begin() + i);
                break;
            }
        }

        /// The filter column is computed and consumed by the main half; in the lazy half it can
        /// only be a dangling input pass-through, and the column does not exist downstream of the
        /// main filter. Remove it here: `removeDanglingNodes` is not applied to the last lazy DAG
        /// (its pass-through outputs form the final header), so a filter at the bottom of the
        /// chain would otherwise keep an input that no block provides.
        auto & lazy_outputs = split_result.second.getOutputs();
        for (size_t i = 0; i < lazy_outputs.size(); ++i)
        {
            if (lazy_outputs[i]->result_name == name)
            {
                lazy_outputs.erase(lazy_outputs.begin() + i);
                split_result.second.removeUnusedActions();
                break;
            }
        }
    }

    FilterDAGInfo filter_dag_info;
    filter_dag_info.actions = std::move(split_result.first);
    filter_dag_info.column_name = name;
    filter_dag_info.do_remove_column = filter_step.removesFilterColumn();

    MainFilterStep main_filter_step{std::move(filter_dag_info), filter_step.getOptimizeConstantColumnsAfterFilter()};
    return { std::move(main_filter_step), std::move(split_result.second), std::move(new_required_inputs) };
}

static ActionsDAG calculateGlobalOffset(ReadFromMergeTree & reading_step)
{
    const auto part_offset_columns = reading_step.addStartingPartOffsetAndPartOffset();
    const bool added_part_starting_offset = part_offset_columns.added_part_starting_offset;
    const bool added_part_offset = part_offset_columns.added_part_offset;
    ActionsDAG dag;
    DataTypePtr uint64_type = make_intrusive<DataTypeUInt64>();
    dag.addInput("_part_starting_offset", uint64_type);
    dag.addInput("_part_offset", uint64_type);

    auto plus = FunctionFactory::instance().get("plus", nullptr);
    const auto * global_offset_node = &dag.addFunction(plus, dag.getInputs(), {});
    global_offset_node = &dag.addAlias(*global_offset_node, global_row_index_name);

    dag.getOutputs().push_back(global_offset_node);

    /// Remove virtual columns if they were not initially needed.
    if (!added_part_starting_offset)
        dag.getOutputs().push_back(dag.getInputs()[0]);
    if (!added_part_offset)
        dag.getOutputs().push_back(dag.getInputs()[1]);

    return dag;
}

/// Whether every column `LIMIT WITH TIES` compares rows by is a key of the sorting below it.
static bool sortKeysContainTiesColumns(const LimitStep & limit_step, const SortingStep & sorting_step)
{
    const auto & sort_description = sorting_step.getSortDescription();
    return std::ranges::all_of(limit_step.getTiesDescription(), [&](const auto & column)
    {
        return std::ranges::contains(sort_description, column.column_name, &SortColumnDescription::column_name);
    });
}

static IQueryPlanStep * findReadingStep(QueryPlan::Node & node, StepStack & backward_path, QueryPlan::Node *& aggregating_node)
{
    IQueryPlanStep * step = node.step.get();
    backward_path.push_back(step);

    if (typeid_cast<ReadFromMergeTree *>(step) || typeid_cast<ReadFromObjectStorageStep *>(step)
        || typeid_cast<ReadFromFile *>(step) || typeid_cast<ReadFromMemoryStorageStep *>(step))
        return step;

    if (node.children.size() != 1)
        return nullptr;

    if (typeid_cast<AggregatingStep *>(step))
    {
        /// The row index goes through one aggregation only.
        if (aggregating_node)
            return nullptr;
        aggregating_node = &node;
        return findReadingStep(*node.children.front(), backward_path, aggregating_node);
    }

    if (typeid_cast<ExpressionStep *>(step) || typeid_cast<FilterStep *>(step) || typeid_cast<ArrayJoinStep *>(step))
        return findReadingStep(*node.children.front(), backward_path, aggregating_node);

    return nullptr;
}

/// `AggregatingStep::clone` does not copy that the aggregation skips the merge of its streams, which hold different groups.
/// The read below keeps them apart, and it is not cloned.
static QueryPlanStepPtr cloneStepOfChain(const IQueryPlanStep & step)
{
    auto copy = step.clone();
    if (const auto * aggregating_step = typeid_cast<const AggregatingStep *>(&step); aggregating_step && aggregating_step->isMergingSkipped())
        typeid_cast<AggregatingStep &>(*copy).skipMerging();
    return copy;
}

/// The lazy half of a step reads the main branch above the whole chain, whose main halves may have consumed its inputs,
/// so the chain is split merged. Returns a merged copy, so the plan is unchanged if not split.
static QueryPlan::Node * mergedChainCopy(QueryPlan::Node & chain_top, QueryPlan::Nodes & copies, const Optimization::ExtraSettings & extra_settings)
{
    bool has_expression_below = false;
    for (const auto * node = &chain_top; !node->children.empty(); node = node->children.front())
        has_expression_below = has_expression_below || typeid_cast<const ExpressionStep *>(node->children.front()->step.get());

    if (!has_expression_below)
        return &chain_top;

    QueryPlan::Node * top = nullptr;
    QueryPlan::Node * parent = nullptr;
    for (const auto * node = &chain_top; !node->children.empty(); node = node->children.front())
    {
        auto & copy = copies.emplace_back(QueryPlan::Node{.step = cloneStepOfChain(*node->step), .children = node->children});
        if (parent)
            parent->children = {&copy};
        else
            top = &copy;
        parent = &copy;
    }

    for (auto * node = top; !node->children.empty(); node = node->children.front())
        while (tryMergeExpressions(node, copies, extra_settings))
        {
        }

    return top;
}

/// `ActionsDAG::split` renames a computed node that reuses an input's name (`CAST(x, ...) AS x`)
/// when the node crosses into the lazy half, and the main half's output then no longer matches the
/// next main-branch step, which binds its inputs by name. Such a node crosses only if it is an
/// output or feeds a node that may land in the lazy half. An ALIAS lands in the same half as a
/// non-constant child, so such a node read only through aliases stays put: e.g. the `id -> __table2.id
/// -> id -> __table1.id` chain that merged projections build over `SELECT * FROM (SELECT * FROM t)`.
static bool hasShadowedInputNameCrossingSplit(const ActionsDAG & dag)
{
    UnorderedSetWithMemoryTracking<std::string_view> input_names;
    for (const auto * input : dag.getInputs())
        input_names.insert(input->result_name);

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> shadowing_nodes;
    for (const auto & node : dag.getNodes())
        if (node.type != ActionsDAG::ActionType::INPUT && input_names.contains(node.result_name))
            shadowing_nodes.insert(&node);

    if (shadowing_nodes.empty())
        return false;

    for (const auto * output : dag.getOutputs())
        if (shadowing_nodes.contains(output))
            return true;

    for (const auto & node : dag.getNodes())
        for (const auto * child : node.children)
            if (shadowing_nodes.contains(child) && (node.type != ActionsDAG::ActionType::ALIAS || child->column))
                return true;

    return false;
}

static bool allExpressionsSuitableForLazyMaterialization(const QueryPlan::Node * node)
{
    while (!node->children.empty())
    {
        if (const auto * expr_step = typeid_cast<ExpressionStep *>(node->step.get()))
        {
            /// `arrayJoin` changes the number of rows produced by an expression. In the lazy half, which is applied after the
            /// `LIMIT`, it would expand the already-truncated rows, producing extra rows that should have been part of the
            /// row pool the `LIMIT` was supposed to cut from. See issue #82279. This is the same condition used by
            /// `tryExecuteFunctionsAfterSorting` in `liftUpFunctions.cpp`.
            if (expr_step->getExpression().hasArrayJoin() || hasShadowedInputNameCrossingSplit(expr_step->getExpression()))
                return false;
        }
        else if (const auto * filter_step = typeid_cast<FilterStep *>(node->step.get()))
        {
            if (filter_step->getExpression().hasArrayJoin() || hasShadowedInputNameCrossingSplit(filter_step->getExpression()))
                return false;
        }
        else if (const auto * array_join_step = typeid_cast<ArrayJoinStep *>(node->step.get()))
        {
            /// The pass finds the columns that the step reads by name.
            if (!array_join_step->canRemoveUnusedColumns())
                return false;
        }
        else if (typeid_cast<AggregatingStep *>(node->step.get()))
        {
            /// Checked by `canHaveLazyAggregates`.
        }
        else
        {
            return false;
        }

        node = node->children.front();
    }

    return true;
}

/// Finds what the main half of every step of the chain has to calculate. `required_columns` are the columns of the output of
/// `node` that are needed before the `LIMIT`; they become the ones of the read. An aggregate of `lazy_aggregates` that is needed
/// before the `LIMIT` is removed from there. Returns the node of the read. The chain has only the steps that
/// `allExpressionsSuitableForLazyMaterialization` accepts.
static QueryPlan::Node * findRequiredColumns(
    QueryPlan::Node * node,
    VectorWithMemoryTracking<bool> & required_columns,
    NameSet & lazy_aggregates,
    VectorWithMemoryTracking<PlanStepWithRequiredDAGPositions> & steps_to_split)
{
    /// The columns that the `ARRAY JOIN` steps above the current step change.
    NameSet array_joined_columns;

    while (!node->children.empty())
    {
        IQueryPlanStep * step = node->step.get();

        PlanStepWithRequiredDAGPositions step_to_split;
        step_to_split.step = step;

        if (const auto * expr_step = typeid_cast<ExpressionStep *>(step))
        {
            const auto & expr = expr_step->getExpression();
            markMainOutputsAsRequired(expr, required_columns, array_joined_columns);
            /// The number of DAG outputs can be less than the number of columns in the header.
            step_to_split.required_positions.insert(step_to_split.required_positions.end(), required_columns.begin(), required_columns.begin() + expr.getOutputs().size());
            required_columns = getRequiredHeaderPositions(expr, *expr_step->getInputHeaders().front() , std::move(required_columns));
        }
        else if (const auto * filter_step = typeid_cast<FilterStep *>(step))
        {
            const auto & expr = filter_step->getExpression();
            updateRequiredColumnsForFilterDAG(required_columns, *filter_step);
            markMainOutputsAsRequired(expr, required_columns, array_joined_columns);
            step_to_split.required_positions.insert(step_to_split.required_positions.end(), required_columns.begin(), required_columns.begin() + expr.getOutputs().size());
            required_columns = getRequiredHeaderPositions(expr, *filter_step->getInputHeaders().front(), std::move(required_columns));
        }
        else if (const auto * array_join_step = typeid_cast<ArrayJoinStep *>(step))
        {
            /// The step repeats the row index but omits sizes-only inputs from its output.
            const auto & input_header = *array_join_step->getInputHeaders().front();
            VectorWithMemoryTracking<bool> required_inputs(input_header.columns(), false);
            for (const auto [input, required] : std::views::zip(array_join_step->getInputPositionsOfOutputs(), required_columns))
                required_inputs[input] = required;
            for (const auto & name : array_join_step->getReadColumns())
                required_inputs[input_header.getPositionByName(name)] = true;
            required_columns = std::move(required_inputs);
            array_joined_columns.insert_range(array_join_step->getColumns());
        }
        else if (const auto * aggregating_step = typeid_cast<AggregatingStep *>(step))
        {
            const auto & output_header = *aggregating_step->getOutputHeader();
            const auto & input_header = *aggregating_step->getInputHeaders().front();
            const auto & params = aggregating_step->getParams();

            VectorWithMemoryTracking<bool> required_inputs(input_header.columns(), false);
            for (const auto & key : params.keys)
                required_inputs[input_header.getPositionByName(key)] = true;
            for (const auto & aggregate : params.aggregates)
            {
                if (required_columns[output_header.getPositionByName(aggregate.column_name)])
                    lazy_aggregates.erase(aggregate.column_name);
                /// Of a lazy aggregate, only the comparison key.
                const size_t num_lazy_arguments = lazy_aggregates.contains(aggregate.column_name) ? 1 : 0;
                for (const auto & name : aggregate.argument_names | std::views::drop(num_lazy_arguments))
                    required_inputs[input_header.getPositionByName(name)] = true;
            }
            required_columns = std::move(required_inputs);
            array_joined_columns.clear();
        }
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected step {} in the chain for lazy materialization", step->getName());

        steps_to_split.push_back(std::move(step_to_split));
        node = node->children.front();
    }

    return node;
}

/// The columns of the read, or of the output of the first aggregation, that the column `name` of the output of `node` is computed from.
/// Nothing if it is also computed from a value that has no source and is not a constant, like `materialize('x')`: the main half
/// of a step calculates such a value.
static std::optional<NameSet> findSourceColumns(const QueryPlan::Node * node, const String & name)
{
    NameSet names{name};
    for (; !node->children.empty(); node = node->children.front())
    {
        const ActionsDAG * dag = nullptr;
        if (const auto * expression_step = typeid_cast<const ExpressionStep *>(node->step.get()))
            dag = &expression_step->getExpression();
        else if (const auto * filter_step = typeid_cast<const FilterStep *>(node->step.get()))
            dag = &filter_step->getExpression();
        else if (typeid_cast<const AggregatingStep *>(node->step.get()))
            break;
        else
            continue;

        NameSet sources;
        UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> visited;
        StackWithMemoryTracking<const ActionsDAG::Node *> stack;
        for (const auto * output : dag->getOutputs())
            if (names.erase(output->result_name))
                stack.push(output);
        while (!stack.empty())
        {
            const auto * current = stack.top();
            stack.pop();
            if (current->column || !visited.insert(current).second)
                continue;
            if (current->type == ActionsDAG::ActionType::INPUT)
                sources.insert(current->result_name);
            else if (std::ranges::all_of(current->children, [](const auto * child) { return child->column != nullptr; }))
                return {};
            for (const auto * child : current->children)
                stack.push(child);
        }
        /// The step passes the other columns through.
        sources.merge(names);
        names = std::move(sources);
    }
    return names;
}

/// Whether the result of the aggregate is its first argument in one row of the group. A value that can be NULL is skipped by
/// the aggregate, and with a comparison key that can be NULL a group can have no such row.
static bool takesValueOfOneRow(const AggregateDescription & aggregate)
{
    const auto & function = *aggregate.function;
    const auto name = function.getName();
    return (name == "argMin" || name == "argMax" || name == "any" || name == "anyLast")
        && aggregate.parameters.empty() && !function.getNestedFunction()
        && std::ranges::none_of(function.getArgumentTypes(), [](const auto & type) { return canContainNull(*type); });
}

/// With `GROUP BY` top-K (`tryOptimizeGroupByTopK`, a later pass), the first read skips most of the rows. Measured with 2 to 32
/// threads: up to this limit, the lazy read is still faster.
static constexpr size_t max_limit_with_group_by_top_k = 100;

/// Whether the aggregation can get the `GROUP BY` top-K: the sort, if there is one, starts with a key.
static bool canUseGroupByTopK(
    const QueryPlan::Node & aggregating_node,
    const QueryPlan::Node * chain_top_node,
    const SortingStep * sorting_step,
    size_t limit,
    const Optimization::ExtraSettings & settings)
{
    if (!settings.enable_group_by_top_k_optimization
        || (settings.max_limit_for_top_k_optimization != 0 && limit > settings.max_limit_for_top_k_optimization))
        return false;

    if (!sorting_step)
        return true;

    const auto sources = findSourceColumns(chain_top_node, sorting_step->getSortDescription().front().column_name);
    const auto & keys = typeid_cast<const AggregatingStep &>(*aggregating_node.step).getParams().keys;
    return !sources || std::ranges::any_of(keys, [&](const auto & key) { return sources->contains(key); });
}

/// Whether `chooseLazyAggregates` can find any, as far as the aggregation and the steps below it tell.
static bool canHaveLazyAggregates(const QueryPlan::Node & aggregating_node, const ReadFromMergeTree & reading_step)
{
    const auto & aggregating_step = typeid_cast<const AggregatingStep &>(*aggregating_node.step);
    const auto & params = aggregating_step.getParams();
    if (std::ranges::none_of(params.aggregates, takesValueOfOneRow))
        return false;

    /// A partial aggregation or one that merges states does not have the rows of the read, and one in order can stop early.
    /// Without keys, the aggregation of no rows still has a result.
    if (!aggregating_step.isFinal() || aggregating_step.inOrder() || aggregating_step.isGroupingSets() || params.only_merge
        || params.overflow_row || params.keys.empty()
        || (params.max_rows_to_group_by && params.group_by_overflow_mode == OverflowMode::BREAK))
        return false;

    /// A selective filter saves the same reads, and its selectivity is not known here.
    if (reading_step.getPrewhereInfo() || reading_step.getRowLevelFilter() || reading_step.isQueryWithFinal())
        return false;
    for (const auto * node = aggregating_node.children.front(); !node->children.empty(); node = node->children.front())
        if (typeid_cast<const FilterStep *>(node->step.get()))
            return false;

    /// A lazy read makes many small requests, which can be slower than one large request.
    return std::ranges::none_of(reading_step.getParts(), [](const auto & part) { return part.data_part->isStoredOnRemoteDisk(); });
}

/// Chooses the aggregates to calculate as the index of the row they take their value from: `argMax(s, k)` as
/// `argMax(row index, k)`, so that `s` is read only for the groups that remain after the `LIMIT`. All of them take the same
/// row, so they have the same function and comparison key.
static NameSet chooseLazyAggregates(
    const QueryPlan::Node & aggregating_node,
    QueryPlan::Node * chain_top_node,
    const VectorWithMemoryTracking<bool> & required_columns,
    const ReadFromMergeTree & reading_step,
    size_t limit)
{
    const auto & aggregating_step = typeid_cast<const AggregatingStep &>(*aggregating_node.step);
    const auto & params = aggregating_step.getParams();
    const auto & input_header = *aggregating_step.getInputHeaders().front();
    MapWithMemoryTracking<std::pair<String, Names>, NameSet> aggregates_of_row;
    UnorderedMapWithMemoryTracking<String, NameSet> sources;
    for (const auto & aggregate : params.aggregates)
    {
        if (!takesValueOfOneRow(aggregate) || canContainNull(*input_header.getByName(aggregate.argument_names.front()).type))
            continue;

        auto source = findSourceColumns(aggregating_node.children.front(), aggregate.argument_names.front());
        if (!source || source->empty())
            continue;

        Names comparison_key(aggregate.argument_names.begin() + 1, aggregate.argument_names.end());
        aggregates_of_row[{aggregate.function->getName(), std::move(comparison_key)}].insert(aggregate.column_name);
        sources[aggregate.column_name] = std::move(*source);
    }

    NameSet best;
    double best_saved_bytes = 0;
    for (auto & [_, lazy_aggregates] : aggregates_of_row)
    {
        while (!lazy_aggregates.empty())
        {
            auto required_columns_of_read = required_columns;
            VectorWithMemoryTracking<PlanStepWithRequiredDAGPositions> steps_to_split;
            findRequiredColumns(chain_top_node, required_columns_of_read, lazy_aggregates, steps_to_split);

            NameSet required_names;
            for (const auto [column, required] : std::views::zip(*reading_step.getOutputHeader(), required_columns_of_read))
                if (required)
                    required_names.insert(column.name);
            const auto lazy_columns = reading_step.getLazilyReadColumns(required_names);
            const NameSet lazy_names(lazy_columns.begin(), lazy_columns.end());

            /// The aggregation drops the columns of the main read, so the value has to be computed from the lazy ones only.
            const size_t erased = std::erase_if(lazy_aggregates, [&](const String & name)
            {
                const auto & source = sources.at(name);
                return !std::ranges::all_of(source, [&](const auto & column) { return lazy_names.contains(column); });
            });
            if (erased)
                continue;

            if (lazy_aggregates.empty())
                break;

            if (const double saved_bytes = estimateBytesSavedByLazyRead(reading_step, lazy_columns, limit); saved_bytes > best_saved_bytes)
            {
                best = lazy_aggregates;
                best_saved_bytes = saved_bytes;
            }
            break;
        }
    }

    return best;
}

/// The aggregation that calculates the row index instead of `lazy_aggregates`.
static QueryPlanStepPtr makeAggregationOfRowIndex(const AggregatingStep & aggregating_step, const NameSet & lazy_aggregates)
{
    const auto & aggregates = aggregating_step.getParams().aggregates;
    auto replacement = *std::ranges::find_if(aggregates, [&](const auto & aggregate) { return lazy_aggregates.contains(aggregate.column_name); });

    auto argument_types = replacement.function->getArgumentTypes();
    argument_types.front() = make_intrusive<DataTypeUInt64>();
    AggregateFunctionProperties properties;
    replacement.function = AggregateFunctionFactory::instance().get(
        replacement.function->getName(), NullsAction::EMPTY, argument_types, replacement.parameters, properties);
    replacement.argument_names.front() = global_row_index_name;
    replacement.column_name = global_row_index_name;

    auto step = cloneStepOfChain(aggregating_step);
    typeid_cast<AggregatingStep &>(*step).replaceAggregatesWithOne(lazy_aggregates, std::move(replacement));
    return step;
}

/// The lazy halves of the steps, each with the step it is split from, from the read upwards.
using LazyHalves = ListWithMemoryTracking<std::pair<ActionsDAG, const IQueryPlanStep *>>;

/// Removes from the halves below the aggregation the expressions that `lazy_aggregates` do not need, which can read columns of
/// the main read.
static void keepOnlyArgumentsOfLazyAggregates(LazyHalves & lazy_halves, const AggregatingStep & aggregating_step, const NameSet & lazy_aggregates)
{
    NameSet needed;
    for (const auto & aggregate : aggregating_step.getParams().aggregates)
        if (lazy_aggregates.contains(aggregate.column_name))
            needed.insert(aggregate.argument_names.front());

    for (auto & [dag, _] : lazy_halves | std::views::reverse)
    {
        auto & outputs = dag.getOutputs();
        std::erase_if(outputs, [&](const auto * output) { return !needed.contains(output->result_name); });
        dag.removeUnusedActions();
        for (const auto * output : outputs)
            needed.erase(output->result_name);
        for (const auto * input : dag.getInputs())
            needed.insert(input->result_name);
    }
}

/// Makes the results of `lazy_aggregates` from the values of their arguments in the rows that the aggregation found.
static ActionsDAG makeResultsOfLazyAggregates(const AggregatingStep & aggregating_step, const NameSet & lazy_aggregates, const Block & header)
{
    ActionsDAG dag(header.getColumnsWithTypeAndName());
    ActionsDAG::NodeRawConstPtrs outputs;
    for (const auto & aggregate : aggregating_step.getParams().aggregates)
    {
        if (!lazy_aggregates.contains(aggregate.column_name))
            continue;

        const auto & argument = dag.findInOutputs(aggregate.argument_names.front());
        const auto & result_type = aggregate.function->getResultType();
        /// An aggregate function gets the values of a `LowCardinality` column, not the column.
        if (argument.result_type->equals(*result_type))
            outputs.push_back(&dag.addAlias(argument, aggregate.column_name));
        else
            outputs.push_back(&dag.addCast(argument, result_type, aggregate.column_name, nullptr));
    }
    dag.getOutputs() = std::move(outputs);
    return dag;
}

bool optimizeLazyMaterialization2(QueryPlan::Node & root, QueryPlan & query_plan, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings, const Optimization::ExtraSettings & extra_settings, size_t max_limit_for_lazy_materialization)
{
    if (root.children.size() != 1)
        return false;

    auto * limit_step = typeid_cast<LimitStep *>(root.step.get());
    if (!limit_step)
        return false;

    auto * sorting_step = typeid_cast<SortingStep *>(root.children.front()->step.get());
    /// `SHUFFLE` works the same way as sorting by its key column.
    auto * shuffle_step = typeid_cast<ShuffleStep *>(root.children.front()->step.get());
    bool reading_in_order = false;

    /// The chain of Expression/Filter steps down to the reading step starts right below
    /// the sorting step, or right below the limit when there is no sorting. The latter is
    /// allowed only for FINAL with a filter (checked below): the filter cannot run before
    /// the FINAL merge, so all columns are read for every scanned row until the limit is
    /// reached, and deferring the unneeded ones pays off the same way as with a sort.
    QueryPlan::Node * chain_top_node = root.children.front();

    if (sorting_step)
    {
        if (sorting_step->getType() != SortingStep::Type::Full && sorting_step->getType() != SortingStep::Type::FinishSorting)
            return false;

        reading_in_order = sorting_step->getType() == SortingStep::Type::FinishSorting;

        chain_top_node = root.children.front()->children.front();
    }
    else if (shuffle_step)
    {
        chain_top_node = root.children.front()->children.front();
    }

    /// `LIMIT WITH TIES` compares rows by the sort keys, which stay below the `LIMIT`. It can let through more rows than
    /// the limit, with no bound, and `LazyMaterializingTransform` keeps all of them before the lazy read. Only a full
    /// sort keeps all its input rows too: `WITH TIES` gives it no limit. Then the lazy read keeps fewer rows, and fewer
    /// columns of them. A sort that reads in order sends rows as it reads them, and the lazy read would keep a tie group
    /// of any size where the read without it keeps one block. This pass runs after `optimizeReadInOrder`, and a source of
    /// this pass reports an order to `applyOrder`, which runs later, only when it reads in order. So the type is final.
    if (limit_step->withTies()
        && !(settings.lazy_materialization_with_ties && sorting_step && sorting_step->getType() == SortingStep::Type::Full && sortKeysContainTiesColumns(*limit_step, *sorting_step)))
        return false;

    const auto limit = limit_step->getLimit();
    if (limit == 0 || (max_limit_for_lazy_materialization != 0 && limit > max_limit_for_lazy_materialization))
        return false;

    StepStack steps_to_update;

    QueryPlan::Node * aggregating_node = nullptr;
    auto * reading_step = findReadingStep(*chain_top_node, steps_to_update, aggregating_node);
    if (!reading_step)
        return false;

    /// The row index is found by its name, so a column of the same name would be taken for it.
    /// a numbered one is of lazy materialization over joins, which split this read already
    for (const auto * step : steps_to_update)
        if (std::ranges::any_of(*step->getOutputHeader(), [](const auto & column) { return column.name.starts_with(global_row_index_name); }))
            return false;

    auto * merge_tree_reading_step = typeid_cast<ReadFromMergeTree *>(reading_step);
    auto * object_storage_reading_step = typeid_cast<ReadFromObjectStorageStep *>(reading_step);
    auto * file_reading_step = typeid_cast<ReadFromFile *>(reading_step);
    auto * memory_reading_step = typeid_cast<ReadFromMemoryStorageStep *>(reading_step);

    /// `WITH TIES` has no bound on the number of rows to read lazily.
    if (aggregating_node && (!settings.lazy_materialization_through_aggregation || !merge_tree_reading_step || limit_step->withTies()))
        return false;

    if (merge_tree_reading_step && !canUseLazyMaterializationForReadingStep(merge_tree_reading_step))
        return false;

    if (object_storage_reading_step
        && !(settings.optimize_lazy_materialization_for_object_storage && object_storage_reading_step->canUseLazyMaterialization()))
        return false;

    if (file_reading_step
        && !(settings.optimize_lazy_materialization_for_file && file_reading_step->canUseLazyMaterialization()))
        return false;

    if (memory_reading_step && !memory_reading_step->canUseLazyMaterialization())
        return false;

    /// Most aggregations have no such aggregate, so this is checked before the chain is copied.
    if (aggregating_node && !canHaveLazyAggregates(*aggregating_node, *merge_tree_reading_step))
        return false;

    QueryPlan::Nodes chain_copies;
    chain_top_node = mergedChainCopy(*chain_top_node, chain_copies, extra_settings);

    if (!allExpressionsSuitableForLazyMaterialization(chain_top_node))
        return false;

    const auto & chain_top_header = *chain_top_node->step->getOutputHeader();
    /// At this moment, required_columns are corresponding to output header columns of every step.
    VectorWithMemoryTracking<bool> required_columns(chain_top_header.columns(), false);

    if (sorting_step)
        for (const auto & descr : sorting_step->getSortDescription())
            required_columns[chain_top_header.getPositionByName(descr.column_name)] = true;

    /// `SHUFFLE` needs no columns (the random choices are made just in time). For `ORDER BY rand()` the key column is kept,
    /// because its values are replaced in place.
    if (shuffle_step && shuffle_step->getKey() && shuffle_step->getKey()->replace)
        required_columns[chain_top_header.getPositionByName(shuffle_step->getKey()->column_name)] = true;

    /// The aggregates of the chain that are calculated as the index of a row.
    NameSet lazy_aggregates;
    if (aggregating_node)
    {
        aggregating_node = chain_top_node;
        while (!typeid_cast<AggregatingStep *>(aggregating_node->step.get()))
            aggregating_node = aggregating_node->children.front();

        if (limit > max_limit_with_group_by_top_k && canUseGroupByTopK(*aggregating_node, chain_top_node, sorting_step, limit, extra_settings))
            return false;

        lazy_aggregates = chooseLazyAggregates(*aggregating_node, chain_top_node, required_columns, *merge_tree_reading_step, limit);
        if (lazy_aggregates.empty())
            return false;
    }

    VectorWithMemoryTracking<PlanStepWithRequiredDAGPositions> steps_to_split;
    auto * node = findRequiredColumns(chain_top_node, required_columns, lazy_aggregates, steps_to_split);
    bool has_filter = std::ranges::any_of(steps_to_split, [](const auto & split) { return typeid_cast<const FilterStep *>(split.step) != nullptr; });

    auto * read_from_merge_tree = typeid_cast<ReadFromMergeTree *>(node->step.get());
    auto * read_from_object_storage = typeid_cast<ReadFromObjectStorageStep *>(node->step.get());
    auto * read_from_file = typeid_cast<ReadFromFile *>(node->step.get());
    auto * read_from_memory = typeid_cast<ReadFromMemoryStorageStep *>(node->step.get());
    if (node->step.get() != reading_step || (!read_from_merge_tree && !read_from_object_storage && !read_from_file && !read_from_memory))
        return false;

    /// (typeid_cast to the intermediate base class SourceStepWithFilter would return nullptr
    /// because it matches the exact type, so dispatch through the concrete types.)
    if (read_from_merge_tree)
    {
        if (read_from_merge_tree->getPrewhereInfo() || read_from_merge_tree->getRowLevelFilter())
            has_filter = true;
    }
    else if (read_from_object_storage)
    {
        if (read_from_object_storage->getPrewhereInfo() || read_from_object_storage->getRowLevelFilter())
            has_filter = true;
    }
    else if (read_from_file)
    {
        if (read_from_file->getPrewhereInfo() || read_from_file->getRowLevelFilter())
            has_filter = true;
    }
    else
    {
        if (read_from_memory->getPrewhereInfo() || read_from_memory->getRowLevelFilter())
            has_filter = true;
    }

    /// Disable the case with read-in-order and no filter.
    /// It's not likely we can optimize it more.
    if (reading_in_order && !has_filter)
        return false;

    /// Without a sorting step, defer columns only for FINAL with a filter: the filter cannot
    /// be moved to PREWHERE (it would run before the FINAL merge and change its result), so
    /// this is the only way to avoid reading all columns for every scanned row. For non-FINAL
    /// reads, PREWHERE already covers this shape. Object storage, file and memory reads have no FINAL,
    /// so the no-sorting case never applies to them.
    if (!sorting_step && !shuffle_step && !aggregating_node && (!read_from_merge_tree || !read_from_merge_tree->isQueryWithFinal() || !has_filter))
        return false;

    std::unique_ptr<LazilyReadFromMergeTree> merge_tree_lazy_reading;
    std::unique_ptr<LazilyReadFromObjectStorage> object_storage_lazy_reading;
    std::unique_ptr<LazilyReadFromFile> file_lazy_reading;
    std::unique_ptr<LazilyReadFromMemoryStorage> memory_lazy_reading;
    {
        auto initial_header = reading_step->getOutputHeader();
        const auto & cols = initial_header->getColumnsWithTypeAndName();
        chassert(cols.size() == required_columns.size());

        NameSet required_names;
        for (size_t i = 0; i < cols.size(); ++i)
            if (required_columns[i])
                required_names.insert(cols[i].name);

        if (read_from_merge_tree)
        {
            /// For FINAL, the merge transform needs sorting key, version, and is_deleted columns.
            /// These must stay in the main read, not be deferred to lazy materialization.
            if (read_from_merge_tree->isQueryWithFinal())
            {
                const auto & merging_params = read_from_merge_tree->getMergeTreeData().merging_params;
                const auto & metadata = read_from_merge_tree->getStorageMetadata();
                for (const auto & column : metadata->getColumnsRequiredForSortingKey())
                    required_names.insert(column);
                if (!merging_params.version_column.empty())
                    required_names.insert(merging_params.version_column);
                if (!merging_params.is_deleted_column.empty())
                    required_names.insert(merging_params.is_deleted_column);
            }

            merge_tree_lazy_reading = read_from_merge_tree->keepOnlyRequiredColumnsAndCreateLazyReadStep(required_names);
            if (!merge_tree_lazy_reading)
                return false;
        }
        else if (read_from_object_storage)
        {
            object_storage_lazy_reading = read_from_object_storage->keepOnlyRequiredColumnsAndCreateLazyReadStep(required_names);
            if (!object_storage_lazy_reading)
                return false;
        }
        else if (read_from_file)
        {
            file_lazy_reading = read_from_file->keepOnlyRequiredColumnsAndCreateLazyReadStep(required_names);
            if (!file_lazy_reading)
                return false;
        }
        else
        {
            memory_lazy_reading = read_from_memory->keepOnlyRequiredColumnsAndCreateLazyReadStep(required_names);
            if (!memory_lazy_reading)
                return false;
        }

        const auto & header = *reading_step->getOutputHeader();
        /// At this moment, required_columns are corresponding to available columns in the input header of every step.
        /// This is needed because the reading step can return more columns than required.
        required_columns.assign(cols.size(), true);
        for (size_t i = 0; i < cols.size(); ++i)
            required_columns[i] = header.has(cols[i].name);

        // std::cerr << ".. Main header " << reading_step->getOutputHeader()->dumpNames() << std::endl;
    }

    ListWithMemoryTracking<std::variant<ActionsDAG, MainFilterStep, QueryPlanStepPtr>> main_steps;
    /// A step that is not split, `ArrayJoinStep` or `AggregatingStep`, has no lazy half.
    ListWithMemoryTracking<std::optional<ActionsDAG>> lazy_steps;
    /// Each element of `main_steps` and `lazy_steps` is split from the step at the same position here, whose description
    /// it takes. The steps stay in the plan until `replaceNodeWithPlan` below.
    auto steps_to_split_reverse = steps_to_split | std::views::reverse;

    for (const auto & step_to_split : steps_to_split_reverse)
    {
        if (const auto * expr_step = typeid_cast<ExpressionStep *>(step_to_split.step))
        {
            // std::cerr << "split_s: " << expr_step->getExpression().dumpDAG() << std::endl;
            auto split_result = splitExpressionStep(*expr_step, step_to_split.required_positions, required_columns);
            // std::cerr << "split_result l: " << split_result.main_expression_step.dumpDAG() << std::endl;
            // std::cerr << "split_result r: " << split_result.lazy_expression_step.dumpDAG() << std::endl;
            main_steps.push_back(std::move(split_result.main_expression_step));
            lazy_steps.push_back(std::move(split_result.lazy_expression_step));
            required_columns = std::move(split_result.available_input_positions);
        }
        else if (const auto * filter_step = typeid_cast<FilterStep *>(step_to_split.step))
        {
            // std::cerr << "fsplit_s: " << filter_step->getExpression().dumpDAG() << std::endl;
            auto split_result = splitFilterStep(*filter_step, step_to_split.required_positions, required_columns);
            // std::cerr << "fsplit_result l: " << split_result.main_filter_step.actions.dumpDAG() << std::endl;
            // std::cerr << "fsplit_result r: " << split_result.lazy_expression_step.dumpDAG() << std::endl;
            main_steps.push_back(std::move(split_result.main_filter_step));
            lazy_steps.push_back(std::move(split_result.lazy_expression_step));
            required_columns = std::move(split_result.available_input_positions);
        }
        else if (const auto * array_join_step = typeid_cast<ArrayJoinStep *>(step_to_split.step))
        {
            size_t output = 0;
            for (size_t input : array_join_step->getInputPositionsOfOutputs())
            {
                required_columns[output] = required_columns[input];
                ++output;
            }
            required_columns.resize(output);
            main_steps.push_back(array_join_step->clone());
            lazy_steps.push_back(std::nullopt);
        }
        else if (const auto * aggregating_step = typeid_cast<AggregatingStep *>(step_to_split.step))
        {
            const auto & output_header = *aggregating_step->getOutputHeader();
            required_columns.assign(output_header.columns(), true);
            for (const auto & name : lazy_aggregates)
                required_columns[output_header.getPositionByName(name)] = false;
            main_steps.push_back(makeAggregationOfRowIndex(*aggregating_step, lazy_aggregates));
            lazy_steps.push_back(std::nullopt);
        }
        else
            return false;
    }

    QueryPlan main_plan;
    QueryPlan lazy_plan;

    main_plan.addStep(std::move(node->step));

    /// For MergeTree, `__global_row_index` is calculated from the `_part_starting_offset` and
    /// `_part_offset` virtual columns; for object storage, file and memory reads the reading step
    /// produces it directly.
    if (read_from_merge_tree)
    {
        auto main_global_offset_dag = calculateGlobalOffset(*read_from_merge_tree);
        auto main_global_offset_step = std::make_unique<ExpressionStep>(main_plan.getCurrentHeader(), std::move(main_global_offset_dag));
        main_global_offset_step->setStepDescription("Calculate global row index");
        main_plan.addStep(std::move(main_global_offset_step));
    }

    /// Every step of `steps_to_split` is split into one element of `main_steps` and one of `lazy_steps`.
    chassert(main_steps.size() == steps_to_split.size() && lazy_steps.size() == steps_to_split.size());

    auto main_split_step = steps_to_split_reverse.begin();
    for (auto & step : main_steps)
    {
        QueryPlanStepPtr new_step;
        if (std::holds_alternative<ActionsDAG>(step))
        {
            auto dag = std::move(std::get<ActionsDAG>(step));
            new_step = std::make_unique<ExpressionStep>(main_plan.getCurrentHeader(), std::move(dag));
        }
        else if (std::holds_alternative<QueryPlanStepPtr>(step))
        {
            new_step = std::move(std::get<QueryPlanStepPtr>(step));
            new_step->updateInputHeader(main_plan.getCurrentHeader());
        }
        else
        {
            auto main_filter_step = std::move(std::get<MainFilterStep>(step));
            auto & filter_dag_info = main_filter_step.filter_dag_info;
            auto new_filter_step = std::make_unique<FilterStep>(
                main_plan.getCurrentHeader(),
                std::move(filter_dag_info.actions), filter_dag_info.column_name, filter_dag_info.do_remove_column);
            new_filter_step->setOptimizeConstantColumnsAfterFilter(main_filter_step.optimize_constant_columns_after_filter);
            new_step = std::move(new_filter_step);
        }
        new_step->setStepDescription(*(main_split_step)->step);
        ++main_split_step;
        main_plan.addStep(std::move(new_step));
    }

    if (sorting_step || shuffle_step)
    {
        auto new_sorting_step = std::move(root.children.front()->step);
        new_sorting_step->updateInputHeader(main_plan.getCurrentHeader());
        main_plan.addStep(std::move(new_sorting_step));
    }

    /// The replacement plan must produce the header `root` produces. Capture it here, before the
    /// next line: `LimitStep::updateOutputHeader` mirrors its input header, so `updateInputHeader`
    /// overwrites it with the main branch header, and `root.step` is moved away right after.
    auto expected_header = root.step->getOutputHeader();

    limit_step->updateInputHeader(main_plan.getCurrentHeader());
    main_plan.addStep(std::move(root.step));

    ILazyMaterializingRowsPtr lazy_materializing_rows;
    if (read_from_merge_tree)
    {
        /// The main read fills the rows when it builds its pipeline, see `ReadFromMergeTree::hasLazilyReadColumns`.
        lazy_materializing_rows = merge_tree_lazy_reading->getLazyMaterializingRows();
        lazy_plan.addStep(std::move(merge_tree_lazy_reading));
    }
    else if (read_from_object_storage)
    {
        auto object_storage_rows = std::make_shared<ObjectStorageLazyMaterializingRows>(read_from_object_storage->getLazyRowIndexRegistry());
        object_storage_lazy_reading->setLazyMaterializingRows(object_storage_rows);
        lazy_materializing_rows = std::move(object_storage_rows);
        lazy_plan.addStep(std::move(object_storage_lazy_reading));
    }
    else if (read_from_file)
    {
        auto file_rows = std::make_shared<FileLazyMaterializingRows>(read_from_file->getLazyRowIndexRegistry());
        file_lazy_reading->setLazyMaterializingRows(file_rows);
        lazy_materializing_rows = std::move(file_rows);
        lazy_plan.addStep(std::move(file_lazy_reading));
    }
    else
    {
        auto memory_rows = std::make_shared<MemoryLazyMaterializingRows>();
        memory_lazy_reading->setLazyMaterializingRows(memory_rows);
        lazy_materializing_rows = std::move(memory_rows);
        lazy_plan.addStep(std::move(memory_lazy_reading));
    }

    LazyHalves lazy_halves;
    auto lazy_split_step = steps_to_split_reverse.begin();
    for (auto & dag : lazy_steps)
    {
        const auto * split_step = lazy_split_step->step;
        ++lazy_split_step;
        if (dag)
            lazy_halves.emplace_back(std::move(*dag), split_step);

        /// The lazy halves below the aggregation read only lazy columns, and the names of the columns can have another
        /// meaning above it. So they are calculated before the columns are added to the ones of the main branch.
        if (const auto * aggregating_step = typeid_cast<const AggregatingStep *>(split_step))
        {
            keepOnlyArgumentsOfLazyAggregates(lazy_halves, *aggregating_step, lazy_aggregates);
            for (auto & [lazy_half, step] : lazy_halves)
            {
                auto lazy_step = std::make_unique<ExpressionStep>(lazy_plan.getCurrentHeader(), std::move(lazy_half));
                lazy_step->setStepDescription(*step);
                lazy_plan.addStep(std::move(lazy_step));
            }
            lazy_halves.clear();

            auto results = makeResultsOfLazyAggregates(*aggregating_step, lazy_aggregates, *lazy_plan.getCurrentHeader());
            auto results_step = std::make_unique<ExpressionStep>(lazy_plan.getCurrentHeader(), std::move(results));
            results_step->setStepDescription("Results of the aggregates read lazily");
            lazy_plan.addStep(std::move(results_step));
        }
    }

    const auto & lhs_plan_header = main_plan.getCurrentHeader();
    const auto & rhs_plan_header = lazy_plan.getCurrentHeader();

    auto join_lazy_columns = std::make_unique<JoinLazyColumnsStep>(lhs_plan_header, rhs_plan_header, lazy_materializing_rows);

    QueryPlan result_plan;

    QueryPlanPtrs plans;
    plans.emplace_back(std::make_unique<QueryPlan>(std::move(main_plan)));
    plans.emplace_back(std::make_unique<QueryPlan>(std::move(lazy_plan)));

    result_plan.unitePlans(std::move(join_lazy_columns), {std::move(plans)});

    convertLogicalJoinToPhysical(*result_plan.getRootNode(), nodes, settings);

    while (!lazy_halves.empty())
    {
        auto [dag, split_step] = std::move(lazy_halves.front());
        lazy_halves.pop_front();
        /// Remove dangling nodes from the DAG. Some of them may not exist anymore (e.g. filter column)
        if (!lazy_halves.empty())
            removeDanglingNodes(dag);
        auto lazy_step = std::make_unique<ExpressionStep>(result_plan.getCurrentHeader(), std::move(dag));
        lazy_step->setStepDescription(*split_step);
        result_plan.addStep(std::move(lazy_step));
    }

    query_plan.replaceNodeWithPlan(&root, std::move(result_plan), std::move(expected_header));

    return true;
}

}
