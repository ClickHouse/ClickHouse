#include <Processors/QueryPlan/FilterStep.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/SetSerialization.h>
#include <boost/functional/hash.hpp>

#include <algorithm>
#include <limits>
#include <optional>
#include <ranges>
#include <stack>
#include <unordered_map>
#include <unordered_set>
#include <Columns/ColumnConst.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/IDataType.h>
#include <Functions/FunctionsLogical.h>
#include <Functions/IFunction.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/logical.h>
#include <Functions/materialize.h>
#include <Interpreters/ActionsDAGTraversal.h>
#include <IO/Operators.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/FilterTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/CurrentThread.h>
#include <Common/JSONBuilder.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>

#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>
#include <fmt/ranges.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/ReadHelpers.h>

#include <tuple>

namespace DB
{

namespace Setting
{
    extern const SettingsShortCircuitFunctionEvaluation short_circuit_function_evaluation;
    extern const SettingsBool short_circuit_function_evaluation_reorder_arguments;
}

namespace ErrorCodes
{
    extern const int ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER;
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

static ITransformingStep::Traits getTraits()
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = false,
            .preserves_number_of_streams = true,
            .preserves_sorting = false,
        },
        {
            .preserves_number_of_rows = false,
        }
    };
}

FilterStep::UnneededColumnsPlan FilterStep::analyzeUnneededColumns(
    const ActionsDAG & dag,
    size_t filter_output,
    bool remove_filter_column,
    const Block & input_header,
    const HeaderColumnsToInputs & header_columns,
    const VectorWithMemoryTracking<size_t> & unneeded_output_positions)
{
    UnneededColumnsPlan plan;
    plan.remove_filter_column = remove_filter_column;

    const auto & old_outputs = dag.getOutputs();
    const size_t old_dag_outputs_size = old_outputs.size();

    /// The pre-erase output header (from ActionsDAG::updateHeader) is:
    /// [DAG output 0, ..., DAG output N-1, pass-through input 0, ...]
    /// When remove_filter_column is true, then the filter column is
    /// erased from the block, shifting subsequent positions by -1.
    /// Map the caller's positions (into the final output header) back to the pre-erase layout.
    const size_t filter_col_pre_erase_pos = filter_output;

    /// Map positions from the final (post-erase) header to the pre-erase header. The mapping depends on
    /// the incoming value of the flag, not on the value the pruning settles on. An erased filter column is not
    /// in the final header, so no position maps to it.
    VectorWithMemoryTracking<size_t> pre_erase_positions;
    pre_erase_positions.reserve(unneeded_output_positions.size());
    for (size_t pos : unneeded_output_positions)
        pre_erase_positions.push_back(remove_filter_column && pos >= filter_col_pre_erase_pos ? pos + 1 : pos);

    /// The positions ascend, so the unneeded DAG outputs are a prefix of them, and the rest are pass-through columns.
    const size_t first_unneeded_passthrough
        = std::ranges::lower_bound(pre_erase_positions, old_dag_outputs_size) - pre_erase_positions.begin();
    VectorWithMemoryTracking<size_t> unneeded_dag_indices(pre_erase_positions.begin(), pre_erase_positions.begin() + first_unneeded_passthrough);

    /// Nobody reads the filter column any more, so it can be removed from the header.
    if (!plan.remove_filter_column && std::ranges::binary_search(unneeded_dag_indices, filter_col_pre_erase_pos))
        plan.remove_filter_column = true;

    /// The filter column is needed to filter, whether or not anyone reads it.
    std::erase(unneeded_dag_indices, filter_col_pre_erase_pos);
    plan.filter_output = filter_col_pre_erase_pos
        - (std::ranges::lower_bound(unneeded_dag_indices, filter_col_pre_erase_pos) - unneeded_dag_indices.begin());
    plan.unneeded_dag_positions = std::move(unneeded_dag_indices);

    plan.changes_output_header = !plan.unneeded_dag_positions.empty() || remove_filter_column != plan.remove_filter_column;

    /// What removeUnusedActions would keep once the outputs are pruned. It folds constants before it
    /// collects the nodes to keep, and folding clears the children of a folded node, so stop at such a
    /// node to see the same set. ARRAY_JOIN is always a root there.
    auto roots = plan.neededDAGOutputs(old_outputs);
    for (const auto & node : dag.getNodes())
        if (node.type == ActionsDAG::ActionType::ARRAY_JOIN)
            roots.push_back(&node);

    const auto is_folded_constant = [](const ActionsDAG::Node * node) { return node->column && !node->children.empty(); };
    const auto surviving_nodes = findReachableNodes(roots, is_folded_constant);

    plan.input_columns.resize(header_columns.size());

    /// The pass-through columns follow the DAG outputs in the pre-erase header, in their order, so one walk over
    /// the input header pairs them up with the unneeded positions.
    size_t passthrough_position = old_dag_outputs_size;
    size_t next_unneeded_passthrough = first_unneeded_passthrough;

    /// A dropped column the child keeps is consumed by a new input, and inputs are paired with header columns by name,
    /// in order. So a pass-through column after a needed one of the same name cannot be consumed, and is kept.
    UnorderedSetWithMemoryTracking<std::string_view> needed_passthrough_names;
    VectorWithMemoryTracking<size_t> kept_unneeded_positions;
    for (size_t position = 0; position < header_columns.size(); ++position)
    {
        if (!header_columns.passesThrough(position))
        {
            /// Every input reads a header position of its own, so the column it reads is needed exactly when
            /// the input survives.
            const auto * input = dag.getInputs()[header_columns.read_by[position]];
            plan.input_columns[position] = surviving_nodes.contains(input) ? InputColumnUsage::ReadNeeded : InputColumnUsage::ReadDropped;
            continue;
        }

        bool is_unneeded = next_unneeded_passthrough < pre_erase_positions.size()
            && pre_erase_positions[next_unneeded_passthrough] == passthrough_position;
        if (is_unneeded)
            ++next_unneeded_passthrough;

        /// The filter column comes before the pass-through columns, so the caller counts them one lower when it is erased.
        const auto & name = input_header.getByPosition(position).name;
        if (is_unneeded && needed_passthrough_names.contains(name))
        {
            is_unneeded = false;
            kept_unneeded_positions.push_back(remove_filter_column ? passthrough_position - 1 : passthrough_position);
        }

        if (!is_unneeded)
            needed_passthrough_names.insert(name);

        plan.input_columns[position] = is_unneeded ? InputColumnUsage::PassesThroughDropped : InputColumnUsage::PassesThroughNeeded;
        ++passthrough_position;
    }

    if (next_unneeded_passthrough != pre_erase_positions.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Unneeded output position {} is out of range for pass-through inputs",
            pre_erase_positions[next_unneeded_passthrough]);

    plan.dropped_output_positions = unneeded_output_positions;
    std::erase_if(plan.dropped_output_positions, [&](size_t position) { return std::ranges::binary_search(kept_unneeded_positions, position); });

    return plan;
}

ActionsDAG::NodeRawConstPtrs FilterStep::UnneededColumnsPlan::neededDAGOutputs(const ActionsDAG::NodeRawConstPtrs & outputs) const
{
    ActionsDAG::NodeRawConstPtrs needed;
    needed.reserve(outputs.size() - unneeded_dag_positions.size());

    size_t next_unneeded = 0;
    for (size_t position = 0; position < outputs.size(); ++position)
    {
        if (next_unneeded < unneeded_dag_positions.size() && unneeded_dag_positions[next_unneeded] == position)
            ++next_unneeded;
        else
            needed.push_back(outputs[position]);
    }

    return needed;
}

VectorWithMemoryTracking<size_t> FilterStep::UnneededColumnsPlan::unneededInputPositions() const
{
    VectorWithMemoryTracking<size_t> positions;
    for (size_t position = 0; position < input_columns.size(); ++position)
        if (input_columns[position] == InputColumnUsage::ReadDropped || input_columns[position] == InputColumnUsage::PassesThroughDropped)
            positions.push_back(position);

    return positions;
}

FilterDAGOutputPruningResult FilterStep::UnneededColumnsPlan::toResult(bool removed_any_action) const
{
    FilterDAGOutputPruningResult result;
    result.unneeded_input_positions = unneededInputPositions();
    result.changed = changes_output_header || removed_any_action || !result.unneeded_input_positions.empty();
    return result;
}

void FilterStep::UnneededColumnsPlan::applyToOutputs(ActionsDAG & dag, size_t & filter_output_, bool & remove_filter_column_) const
{
    dag.getOutputs() = neededDAGOutputs(dag.getOutputs());
    filter_output_ = filter_output;
    remove_filter_column_ = remove_filter_column;
}

/// For a filter that is not a step: the filter column is the first output of its name.
static size_t findFilterOutput(const ActionsDAG & dag, const String & filter_column_name)
{
    const auto & outputs = dag.getOutputs();
    const auto it = std::ranges::find(outputs, filter_column_name, &ActionsDAG::Node::result_name);
    if (it == outputs.end())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Filter column {} not found in DAG outputs: [{}]",
            filter_column_name,
            fmt::join(dag.getNames(), ", "));

    return it - outputs.begin();
}

FilterDAGOutputPruningResult FilterStep::pruneDAGOutputsByPosition(
    ActionsDAG & dag,
    const String & filter_column_name,
    bool & remove_filter_column,
    const Block & input_header,
    const VectorWithMemoryTracking<size_t> & unneeded_output_positions)
{
    size_t filter_output = findFilterOutput(dag, filter_column_name);
    const auto plan = analyzeUnneededColumns(
        dag, filter_output, remove_filter_column, input_header, mapHeaderColumnsToInputs(dag.getInputs(), input_header), unneeded_output_positions);

    plan.applyToOutputs(dag, filter_output, remove_filter_column);
    const bool removed_any_action = dag.removeUnusedActions();
    return plan.toResult(removed_any_action);
}

VectorWithMemoryTracking<size_t> FilterStep::getUnneededInputPositions(
    const ActionsDAG & dag,
    const String & filter_column_name,
    bool remove_filter_column,
    const Block & input_header,
    const VectorWithMemoryTracking<size_t> & unneeded_output_positions)
{
    return analyzeUnneededColumns(
        dag, findFilterOutput(dag, filter_column_name), remove_filter_column, input_header,
        mapHeaderColumnsToInputs(dag.getInputs(), input_header), unneeded_output_positions)
        .unneededInputPositions();
}

VectorWithMemoryTracking<std::optional<size_t>> FilterStep::mapOutputsToInputs(
    const ActionsDAG & dag, size_t filter_output, bool remove_filter_column, const HeaderColumnsToInputs & header_columns)
{
    const auto & inputs = dag.getInputs();

    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> header_position_of_input;
    for (size_t position = 0; position < header_columns.size(); ++position)
        if (!header_columns.passesThrough(position))
            header_position_of_input.emplace(inputs[header_columns.read_by[position]], position);

    /// The output header is the outputs of the DAG, without the filter column if it is removed, then the columns
    /// the filter passes through, in their order.
    VectorWithMemoryTracking<std::optional<size_t>> result;
    const auto & outputs = dag.getOutputs();
    for (size_t index = 0; index < outputs.size(); ++index)
    {
        if (remove_filter_column && index == filter_output)
            continue;

        const auto it = header_position_of_input.find(outputs[index]);
        result.push_back(it == header_position_of_input.end() ? std::nullopt : std::optional<size_t>(it->second));
    }

    for (size_t position = 0; position < header_columns.size(); ++position)
        if (header_columns.passesThrough(position))
            result.push_back(position);

    return result;
}

VectorWithMemoryTracking<std::optional<size_t>> FilterStep::mapOutputsToInputs(
    const ActionsDAG & dag, const String & filter_column_name, bool remove_filter_column, const Block & input_header)
{
    /// The filter column may be no output here: nothing is removed from the outputs then.
    const auto & outputs = dag.getOutputs();
    const size_t filter_output = std::ranges::find(outputs, filter_column_name, &ActionsDAG::Node::result_name) - outputs.begin();
    return mapOutputsToInputs(dag, filter_output, remove_filter_column, mapHeaderColumnsToInputs(dag.getInputs(), input_header));
}

VectorWithMemoryTracking<std::optional<size_t>> FilterStep::mapOutputsToInputs() const
{
    return mapOutputsToInputs(actions.dag, filter_output, remove_filter_column, actions.headerColumns(input_headers.front()->columns()));
}

static bool isTrivialSubtree(const ActionsDAG::Node * node)
{
    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.at(0);

    return node->type != ActionsDAG::ActionType::FUNCTION && node->type != ActionsDAG::ActionType::ARRAY_JOIN;
}

/// Is the node a column of the AND chain itself, not the result of an atom split from the chain before?
static bool isUnsplitInput(const ActionsDAG::Node * node, const UnorderedSetWithMemoryTracking<String> & split_names)
{
    while (node->type == ActionsDAG::ActionType::ALIAS)
        node = node->children.at(0);

    return node->type == ActionsDAG::ActionType::INPUT && !split_names.contains(node->result_name);
}

/// One atom of an `AND` chain as a filter of its own: `split.first` computes the atom, `split.second` is the rest
/// of the chain. `filter` is a node of `split.first`. It becomes the filter column as output 0, which the filter
/// of the atom removes, so the rest reads what `split` made.
struct AndAtom
{
    ActionsDAG::SplitResult split;
    const ActionsDAG::Node * filter = nullptr;

    void addFilterToOutputs()
    {
        auto & outputs = split.first.getOutputs();
        outputs.insert(outputs.begin(), filter);
    }
};

static AndAtom splitSingleAndFilter(const ActionsDAG & dag, const ActionsDAG::Node * filter_node)
{
    /// avoid_duplicate_inputs: the split promotes the atom into an input of the remainder DAG, copying its
    /// name verbatim. Duplicate names are legal inside a DAG but break the `Block` invariant, so a colliding
    /// input has to be renamed (`split` adds an `ALIAS` so the original name stays resolvable).
    auto split_result = dag.split({filter_node}, true, true);
    const auto * split_filter_node = split_result.split_nodes_mapping[filter_node];
    return AndAtom{std::move(split_result), split_filter_node};
}

/// Can the atom be evaluated before the atoms that precede it in the AND chain? It is evaluated on more rows then,
/// so it must be cheap (no functions that are worth to execute lazily) and all its functions must be unable to throw,
/// be stateless, have no observable side effects and be deterministic in the scope of the query. See setting `short_circuit_function_evaluation_reorder_arguments`.
bool canBeMovedToTheFrontOfAndChain(const ActionsDAG::Node * atom)
{
    return allReachableNodes({atom}, [](const ActionsDAG::Node * node)
    {
        if (node->type == ActionsDAG::ActionType::ARRAY_JOIN || node->type == ActionsDAG::ActionType::PLACEHOLDER)
            return false;

        if (node->type == ActionsDAG::ActionType::FUNCTION && !node->column)
        {
            DataTypesWithConstInfo arguments;
            arguments.reserve(node->children.size());
            for (const auto * child : node->children)
                arguments.push_back({child->result_type, child->column != nullptr, child->column.get()});

            const auto & function = *node->function_base;
            if (function.isStateful()
                || function.hasObservableSideEffects()
                || !function.isDeterministicInScopeOfQuery()
                || function.isSuitableForShortCircuitArgumentsExecution(arguments)
                || function.canThrow(arguments))
                return false;
        }

        return true;
    });
}

/// Is the atom heavy, that is, does it contain functions that are worth to execute lazily (like `JSONExtractString`)?
/// Only heavy atoms are worth to evaluate on fewer rows, so a cheap atom is moved only in front of heavy ones.
static bool isHeavyAndChainAtom(const ActionsDAG::Node * atom)
{
    return anyReachableNode({atom}, [](const ActionsDAG::Node * node)
    {
        if (node->type == ActionsDAG::ActionType::FUNCTION && !node->column)
        {
            DataTypesWithConstInfo arguments;
            arguments.reserve(node->children.size());
            for (const auto * child : node->children)
                arguments.push_back({child->result_type, child->column != nullptr});

            if (node->function_base->isSuitableForShortCircuitArgumentsExecution(arguments))
                return true;
        }

        return false;
    });
}

/// Does the atom contain stateful functions, functions with observable side effects (like `sleep`),
/// or functions that are not deterministic in the scope of the query (like `rand` or `rowNumberInBlock`)?
/// Such an atom must not be evaluated on fewer rows than in the original order, so no atom can be moved in front of it.
static bool hasOrderSensitiveFunctions(const ActionsDAG::Node * atom)
{
    return anyReachableNode({atom}, [](const ActionsDAG::Node * node)
    {
        if (node->type == ActionsDAG::ActionType::FUNCTION
            && (node->function_base->isStateful()
                || node->function_base->hasObservableSideEffects()
                || !node->function_base->isDeterministicInScopeOfQuery()))
            return true;

        return false;
    });
}

/// The left most atom of the AND chain that can be moved to the front of the chain, if only heavy atoms precede it.
/// A heavy atom is evaluated only on the rows that passed the atoms split before it. If a cheap atom follows it,
/// split the cheap one first. The atoms that are not moved keep their relative order.
/// A cheap atom is never moved in front of another cheap atom: it does not save anything, while the written order
/// may put the more selective condition first, as in `notEmpty(s) AND s < 'x'`. Columns and constants are passed over.
static const ActionsDAG::Node * findAtomMovedToTheFrontOfAndChain(const ActionsDAG::NodeRawConstPtrs & atoms)
{
    for (const auto * atom : atoms)
    {
        if (isTrivialSubtree(atom))
            continue;
        if (canBeMovedToTheFrontOfAndChain(atom))
            return atom;
        if (!isHeavyAndChainAtom(atom) || hasOrderSensitiveFunctions(atom))
            break;
    }
    return nullptr;
}

/// Try to split the left most AND atom to a separate DAG. The filter column is output `filter_output` of `dag`,
/// and of the rest of the chain.
/// With `reorder`, the left most atom that can be moved to the front of the chain is preferred.
/// A column of the chain that is not split yet (not in `split_names`) is split in its place, like an atom.
static std::optional<AndAtom> trySplitSingleAndFilter(
    const ActionsDAG & dag, size_t filter_output, bool reorder, const UnorderedSetWithMemoryTracking<String> & split_names)
{
    const auto * filter = dag.getOutputs().at(filter_output);
    while (filter->type == ActionsDAG::ActionType::ALIAS)
        filter = filter->children.at(0);

    if (filter->type != ActionsDAG::ActionType::FUNCTION || filter->function_base->getName() != FunctionAnd::name)
        return {};

    /// Non-trivial atoms from left to right.
    auto atoms = ActionsDAG::extractConjunctionAtomsInWrittenOrder(filter);

    /// The left most conjunct that is split when no atom is moved: a non-trivial atom or a column that is not split yet.
    const ActionsDAG::Node * first_conjunct = nullptr;
    /// The left most nullable column that is not split yet and precedes every non-trivial atom.
    const ActionsDAG::Node * nullable_column = nullptr;
    for (const auto * atom : atoms)
    {
        const bool is_function = !isTrivialSubtree(atom);
        const bool is_column = !is_function && isUnsplitInput(atom, split_names);
        if (!first_conjunct && (is_function || is_column))
            first_conjunct = atom;
        if (!nullable_column && is_column && isNullableOrLowCardinalityNullable(atom->result_type))
            nullable_column = atom;
        if (is_function)
            break;
    }

    std::erase_if(atoms, isTrivialSubtree);

    /// Do not split subtree if it's the last non-trivial one.
    /// A nullable column before it is split: `and` evaluates the atom where the column is NULL, which the filter rejects.
    if (atoms.size() < 2)
    {
        if (atoms.size() == 1 && nullable_column && !canBeMovedToTheFrontOfAndChain(atoms.front()))
            return splitSingleAndFilter(dag, nullable_column);
        return {};
    }

    /// This is decided once per pipeline, not per block, so the profile event `ShortCircuitArgumentsReordered` is not incremented here.
    if (reorder)
        if (const auto * atom = findAtomMovedToTheFrontOfAndChain(atoms))
            return splitSingleAndFilter(dag, atom);

    return splitSingleAndFilter(dag, first_conjunct);
}

/// A separate filter discards `NULL`, but `and` must keep evaluating after `NULL` in case a later argument is false.
static bool canGroupAndArguments(const ActionsDAG::NodeRawConstPtrs & arguments)
{
    return std::ranges::all_of(arguments, [](const auto * argument) { return isNativeNumber(argument->result_type); });
}

/// Can the node be evaluated on rows that an earlier filter would discard?
/// For example, `number % 17` is safe on zero, but `intDiv(10, number)` needs a filter that excludes zero.
static bool canEvaluateOnDiscardedRows(const ActionsDAG::Node & node, bool force_lazy)
{
    if (node.type == ActionsDAG::ActionType::ARRAY_JOIN || node.type == ActionsDAG::ActionType::PLACEHOLDER)
        return false;
    if (node.result_type && WhichDataType(node.result_type).isFunction())
        return false;
    if (node.type != ActionsDAG::ActionType::FUNCTION || node.column)
        return true;

    const auto & function = *node.function_base;
    if (function.isStateful() || function.hasObservableSideEffects() || !function.isDeterministicInScopeOfQuery())
        return false;

    if (function.getName() == FunctionAnd::name)
        return canGroupAndArguments(node.children);

    DataTypesWithConstInfo arguments;
    arguments.reserve(node.children.size());
    for (const auto * child : node.children)
        arguments.push_back({child->result_type, child->column != nullptr, child->column.get()});
    if (function.canThrow(arguments))
        return false;

    if (force_lazy || function.isSuitableForShortCircuitArgumentsExecution(arguments))
        return true;

    /// Eager functions run even on rows an earlier condition rejects. A map lookup or a comparison of strings
    /// or arrays can scan the entire value, so only allow scalar numeric work on these rows.
    auto is_numeric = [](const ActionsDAG::Node * n) { return removeNullable(*n->result_type).isValueRepresentedByNumber(); };
    return !function.isExpensive() && is_numeric(&node) && std::ranges::all_of(node.children, is_numeric);
}

/// Combine the remaining `AND` conditions into the final filter only if every node of the DAG can safely run
/// on rows an earlier condition would discard. The final DAG also computes the other outputs of the step,
/// so all its nodes are checked, not only the conditions.
static bool canCombineRemainingAndFilters(const ActionsDAG & dag, bool force_lazy)
{
    for (const auto & node : dag.getNodes())
        if (!canEvaluateOnDiscardedRows(node, force_lazy))
            return false;
    return true;
}

static bool canEvaluateAndAtomsTogether(const ActionsDAG::NodeRawConstPtrs & atoms, bool force_lazy)
{
    return canGroupAndArguments(atoms)
        && allReachableNodes(atoms, [force_lazy](const ActionsDAG::Node * node) { return canEvaluateOnDiscardedRows(*node, force_lazy); });
}

/// Split on the conjunction so its arguments can stay lazy unless another output needs them.
static AndAtom splitAndFilterGroup(
    ActionsDAG & dag, const ActionsDAG::Node & output, ActionsDAG::NodeRawConstPtrs arguments, const ActionsDAG::NodeRawConstPtrs & atoms)
{
    const auto resolver = createInternalFunctionAndOverloadResolver();
    const auto & group = dag.addFunction(resolver, atoms, {});

    /// Replace only the selected occurrences, keeping inputs from earlier splits and constants in order.
    size_t next = 0;
    for (auto & argument : arguments)
    {
        if (next == atoms.size())
            break;
        if (argument == atoms[next])
        {
            argument = next == 0 ? &group : nullptr;
            ++next;
        }
    }
    chassert(next == atoms.size());
    std::erase(arguments, nullptr);

    const auto & filter = dag.addFunction(resolver, std::move(arguments), output.result_name);
    /// Regrouping `Bool` with a nullable argument can change the declared result type.
    const bool same_type = filter.result_type->getName() == output.result_type->getName();
    if (same_type)
        std::ranges::replace(dag.getOutputs(), &output, &filter);

    /// `split` visits even unreachable nodes. Drop the obsolete conjunction before splitting.
    dag.removeUnusedActions(/*allow_remove_inputs=*/false, /*allow_constant_folding=*/false);
    return splitSingleAndFilter(dag, same_type ? &group : atoms.front());
}

/// Nodes that the outputs of the step other than the filter need. Each filter computes such a node for every row
/// it receives, even if a condition of the same filter rejects the row, so they decide which conditions can be grouped.
static std::unordered_set<const ActionsDAG::Node *> findNodesUsedByOtherOutputs(const ActionsDAG & dag, const ActionsDAG::Node & filter_output) /// STYLE_CHECK_ALLOW_STD_CONTAINERS: `findReachableNodes` returns it
{
    ActionsDAG::NodeRawConstPtrs other_outputs;
    for (const auto * output : dag.getOutputs())
        if (output != &filter_output)
            other_outputs.push_back(output);
    return findReachableNodes(other_outputs);
}

/// Is the node computed by an expression, rather than being an input or a constant?
static bool isComputedNode(const ActionsDAG::Node * node)
{
    return (node->type == ActionsDAG::ActionType::FUNCTION || node->type == ActionsDAG::ActionType::ARRAY_JOIN) && !node->column;
}

/// For every computed node, the index of the last atom that needs it, or `SIZE_MAX` if another output of the step needs it.
/// A group of atoms evaluates such a node for every row it receives if it is needed outside the group: the node becomes
/// an output of the group's expression and is evaluated eagerly, even if a condition of the group rejects the row.
static std::unordered_map<const ActionsDAG::Node *, size_t> findLastUsersOfComputedNodes( /// STYLE_CHECK_ALLOW_STD_CONTAINERS
    const ActionsDAG::NodeRawConstPtrs & atoms,
    const std::unordered_set<const ActionsDAG::Node *> & used_by_other_outputs) /// STYLE_CHECK_ALLOW_STD_CONTAINERS
{
    std::unordered_map<const ActionsDAG::Node *, size_t> last_user; /// STYLE_CHECK_ALLOW_STD_CONTAINERS
    for (const auto * node : used_by_other_outputs)
        if (isComputedNode(node))
            last_user[node] = std::numeric_limits<size_t>::max();

    for (size_t i = 0; i < atoms.size(); ++i)
    {
        visitReachableNodes({atoms[i]}, [&](const ActionsDAG::Node * node)
        {
            if (isComputedNode(node))
            {
                auto & last = last_user[node];
                last = std::max(last, i);
            }
            return VisitResult::Continue;
        });
    }
    return last_user;
}

/// The largest `size` not greater than `candidate` such that the atoms after the first one in the group `atoms[0, size)`
/// compute nothing that is needed outside the group. The first atom is evaluated on every row the filter receives anyway.
static size_t limitGroupToLazyAtoms(
    const ActionsDAG::NodeRawConstPtrs & atoms,
    size_t candidate,
    const std::unordered_map<const ActionsDAG::Node *, size_t> & last_user) /// STYLE_CHECK_ALLOW_STD_CONTAINERS
{
    /// For each atom, the index of the last atom that shares a computed node with it.
    VectorWithMemoryTracking<size_t> last_sharing(candidate, 0);
    for (size_t i = 1; i < candidate; ++i)
    {
        visitReachableNodes({atoms[i]}, [&](const ActionsDAG::Node * node)
        {
            if (isComputedNode(node))
                last_sharing[i] = std::max(last_sharing[i], last_user.at(node));
            return VisitResult::Continue;
        });
    }

    for (size_t size = candidate; size > 1; --size)
    {
        bool valid = true;
        for (size_t i = 1; i < size && valid; ++i)
            valid = last_sharing[i] < size;
        if (valid)
            return size;
    }
    return std::min<size_t>(candidate, 1);
}

/// With `reorder`, `trySplitSingleAndFilter` may split an atom before the heavy atoms in front of it.
/// Returns how many leading atoms, at most `limit`, it would split one by one in the written order,
/// so that grouping them does not change the order of evaluation.
static size_t countAtomsSplitInWrittenOrder(const ActionsDAG::NodeRawConstPtrs & atoms, size_t limit)
{
    /// The scan in `trySplitSingleAndFilter` passes over such atoms looking for an atom to move in front of them.
    auto is_passed_over = [](const ActionsDAG::Node * atom)
    {
        return !canBeMovedToTheFrontOfAndChain(atom) && isHeavyAndChainAtom(atom) && !hasOrderSensitiveFunctions(atom);
    };

    size_t i = 0;
    while (i < limit && i < atoms.size())
    {
        if (!is_passed_over(atoms[i]))
        {
            ++i;
            continue;
        }

        size_t next = i + 1;
        while (next < atoms.size() && is_passed_over(atoms[next]))
            ++next;

        /// The atom after the heavy ones would be split before them.
        if (next < atoms.size() && canBeMovedToTheFrontOfAndChain(atoms[next]))
            return i;

        i = next;
    }

    return std::min(i, limit);
}

/// How `splitAndChainIntoMultipleFilters` splits the `AND` chain, derived from the short-circuit evaluation settings.
struct AndChainSplitMode
{
    /// Whether the atoms are reordered like the arguments of `and`.
    bool reorder = false;
    ShortCircuitFunctionEvaluation short_circuit = ShortCircuitFunctionEvaluation::DISABLE;
};

static AndChainSplitMode getAndChainSplitMode(ShortCircuitFunctionEvaluation short_circuit_function_evaluation, bool reorder_arguments)
{
    const bool lazy = short_circuit_function_evaluation != ShortCircuitFunctionEvaluation::DISABLE;
    return {.reorder = lazy && reorder_arguments, .short_circuit = short_circuit_function_evaluation};
}

ActionsDAG::NodeRawConstPtrs getAndChainEvaluationOrder(
    ActionsDAG::NodeRawConstPtrs atoms, ShortCircuitFunctionEvaluation short_circuit_function_evaluation, bool reorder_arguments)
{
    if (!getAndChainSplitMode(short_circuit_function_evaluation, reorder_arguments).reorder)
        return atoms;

    ActionsDAG::NodeRawConstPtrs order;
    order.reserve(atoms.size());
    while (!atoms.empty())
    {
        const auto * moved = findAtomMovedToTheFrontOfAndChain(atoms);
        auto it = moved ? std::ranges::find(atoms, moved) : atoms.begin();
        order.push_back(*it);
        atoms.erase(it);
    }
    return order;
}

/// What `trySplitNextAndFilter` split from the `AND` chain before.
struct AndChainSplitState
{
    size_t filters = 0;
    /// The names of the filters that are split, which the rest of the chain reads as inputs.
    UnorderedSetWithMemoryTracking<String> split_names;
};

/// Splits the next filter from the `AND` chain of `dag`: one atom or a group of atoms. The filter column is output
/// `filter_output` of `dag`, and of the rest of the chain. A group adds nodes to `dag`; the inputs of `dag` and the
/// places of its outputs do not change.
static std::optional<AndAtom> trySplitNextAndFilter(ActionsDAG & dag, size_t filter_output, AndChainSplitMode mode, AndChainSplitState & state)
{
    /// Each split copies the remaining DAG, so splitting every condition takes quadratic time.
    /// The first conditions get a filter each to discard rows early. Then the conditions that can run
    /// on rows an earlier condition would discard are split in groups: a group is evaluated in one expression,
    /// so its size bounds the number of intermediate columns that are alive at once.
    /// Without short-circuit evaluation, every condition gets its own filter, so that each one discards rows
    /// before the next condition is evaluated.
    const bool reorder = mode.reorder;
    const bool force_lazy = mode.short_circuit == ShortCircuitFunctionEvaluation::FORCE_ENABLE;
    constexpr size_t max_single_atom_filters = 8;
    constexpr size_t max_atoms_per_filter = 16;

    std::optional<AndAtom> atom;
    if (mode.short_circuit != ShortCircuitFunctionEvaluation::DISABLE && state.filters >= max_single_atom_filters)
    {
        const auto & output = *dag.getOutputs().at(filter_output);
        const auto * filter = &output;
        while (filter->type == ActionsDAG::ActionType::ALIAS)
            filter = filter->children.at(0);

        if (filter->type != ActionsDAG::ActionType::FUNCTION || filter->function_base->getName() != FunctionAnd::name)
            return {};

        auto arguments = ActionsDAG::extractConjunctionAtomsInWrittenOrder(filter);
        auto atoms = arguments;
        std::erase_if(atoms, isTrivialSubtree);

        const auto used_by_other_outputs = findNodesUsedByOtherOutputs(dag, output);

        size_t limit = max_atoms_per_filter;
        if (atoms.size() <= max_atoms_per_filter)
        {
            /// The final filter computes the other outputs for every row it receives. Before combining, make sure
            /// they compute nothing, so that no expression runs on rows a later condition would have discarded.
            if (canCombineRemainingAndFilters(dag, force_lazy) && std::ranges::none_of(used_by_other_outputs, isComputedNode))
                return {};
            /// Keep the last condition for the final filter.
            limit = atoms.empty() ? 0 : atoms.size() - 1;
        }

        size_t group_size = reorder ? countAtomsSplitInWrittenOrder(atoms, limit) : std::min(limit, atoms.size());

        /// A condition after the first one in a group may run on rows the first one rejects. Its arguments
        /// are evaluated lazily, unless another output or a condition outside the group needs them: then end the group before it.
        if (group_size > 1)
            group_size = limitGroupToLazyAtoms(atoms, group_size, findLastUsersOfComputedNodes(atoms, used_by_other_outputs));
        atoms.resize(group_size);

        if (atoms.size() > 1 && canEvaluateAndAtomsTogether(atoms, force_lazy))
            atom = splitAndFilterGroup(dag, output, std::move(arguments), atoms);
    }

    if (!atom)
        atom = trySplitSingleAndFilter(dag, filter_output, reorder, state.split_names);
    if (!atom)
        return {};

    ++state.filters;
    state.split_names.insert(atom->filter->result_name);
    return atom;
}

/// The filters of the `AND` chain of `dag` as expressions of their own, for a description. `dag` becomes the rest of the chain.
static VectorWithMemoryTracking<ActionsDAG> splitAndChainIntoMultipleFilters(ActionsDAG & dag, size_t filter_output, AndChainSplitMode mode)
{
    VectorWithMemoryTracking<ActionsDAG> res;
    AndChainSplitState state;

    while (auto atom = trySplitNextAndFilter(dag, filter_output, mode, state))
    {
        atom->addFilterToOutputs();
        res.push_back(std::move(atom->split.first));
        dag = std::move(atom->split.second);
    }

    return res;
}

FilterStep::BoundPredicate FilterStep::bindByNames(
    ActionsDAG dag, const String & filter_column_name, bool remove_filter_column, const Block & input_header)
{
    const auto & outputs = dag.getOutputs();
    const auto it = std::ranges::find(outputs, filter_column_name, &ActionsDAG::Node::result_name);
    if (it == outputs.end())
    {
        /// Throws when no column has the name, or when the column of the name cannot be a filter.
        FilterTransform::transformHeader(input_header, &dag, filter_column_name, remove_filter_column);
        /// The column passes through the expression. This throws: the filter column must be an output.
        std::ignore = dag.findInOutputs(filter_column_name);
    }

    const size_t filter_output = it - outputs.begin();
    return {BoundActions::bindByNames(std::move(dag), input_header), filter_output};
}

Block FilterStep::transformHeader(const Block & input_header, const BoundActions & actions, size_t filter_output, bool remove_filter_column)
{
    if (filter_output >= actions.dag.getOutputs().size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The filter column is output {} of an expression with {} outputs", filter_output, actions.dag.getOutputs().size());

    Block result = actions.updateHeader(input_header);

    const auto & filter_column = result.getByPosition(filter_output);
    if (!FilterTransform::canUseType(filter_column.type))
        throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_COLUMN_FOR_FILTER,
            "Illegal type {} of column {} for filter. Must be native integer or float type",
            filter_column.type->getName(), filter_column.name);

    if (remove_filter_column)
        result.erase(filter_output);

    return result;
}

FilterStep::FilterStep(
    const SharedHeader & input_header_,
    ActionsDAG actions_dag_,
    String filter_column_name_,
    bool remove_filter_column_)
    : FilterStep(input_header_, bindByNames(std::move(actions_dag_), filter_column_name_, remove_filter_column_, *input_header_), remove_filter_column_)
{
}

FilterStep::FilterStep(
    const SharedHeader & input_header_,
    BoundActions actions_,
    size_t filter_output_,
    bool remove_filter_column_)
    : FilterStep(input_header_, BoundPredicate{std::move(actions_), filter_output_}, remove_filter_column_)
{
}

FilterStep::FilterStep(const SharedHeader & input_header_, BoundPredicate predicate, bool remove_filter_column_)
    : ITransformingStep(
        input_header_,
        std::make_shared<const Block>(transformHeader(*input_header_, predicate.actions, predicate.filter_output, remove_filter_column_)),
        getTraits())
    , actions(std::move(predicate.actions))
    , filter_output(predicate.filter_output)
    , remove_filter_column(remove_filter_column_)
{
    /// Fold a `materialize`-wrapped constant predicate away (#78166), such as the one `tryMergeExpressions` drags
    /// in from the branches of a `UNION`. Only the value of the predicate decides which rows pass, so the filter
    /// reads a constant; a kept filter column stays an output as it was, and removing unused columns drops it once
    /// nobody reads it. Doing it here covers every way a filter step comes to be, in particular the fresh steps
    /// `tryPushDownFilter` creates. The output header does not change: a kept column stays, and the constant is
    /// removed.
    actions.dag.foldFilterPredicateThroughMaterialize(filter_output, remove_filter_column, *input_header_);

    actions.dag.removeAliasesForFilter(getFilterNode());
    /// Removing aliases may result in unneeded ALIAS node in DAG.
    /// This should not be an issue by itself,
    /// but it might trigger an issue with duplicated names in Block after plan optimizations.
    actions.dag.removeUnusedActions(false, false);

    filter_column_name = getFilterNode().result_name;
    checkReadByNames();
}

void FilterStep::checkReadByNames() const
{
    actions.checkReadByNames(*input_headers.front());

    const auto & outputs = actions.dag.getOutputs();
    const size_t first_output_of_name = std::ranges::find(outputs, filter_column_name, &ActionsDAG::Node::result_name) - outputs.begin();
    if (first_output_of_name != filter_output)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The filter column {} is output {} of the expression, but the name finds output {} of [{}]",
            filter_column_name, filter_output, first_output_of_name, fmt::join(actions.dag.getNames(), ", "));
}

void FilterStep::setPrefilteredConditions(UInt64 token, UnorderedSetWithMemoryTracking<UInt64> condition_hashes)
{
    prefiltered_conditions = PrefilteredConditions{.token = token, .condition_hashes = std::move(condition_hashes)};
}

void FilterStep::addPrefilteredConditions(const UnorderedSetWithMemoryTracking<UInt64> & condition_hashes)
{
    if (prefiltered_conditions)
        prefiltered_conditions->condition_hashes.insert(condition_hashes.begin(), condition_hashes.end());
}

/// The atoms of the AND chain of `node` from left to right, the order of short-circuit evaluation.
static void collectConjunctionAtoms(const ActionsDAG::Node * node, ActionsDAG::NodeRawConstPtrs & atoms)
{
    if (node->type == ActionsDAG::ActionType::FUNCTION && node->function_base->getName() == "and")
    {
        for (const auto * child : node->children)
            collectConjunctionAtoms(child, atoms);
        return;
    }
    atoms.push_back(node);
}

/// Conjunction of `atoms` in `dag` as a new node: `and` also converts a single atom to the truth value of a conjunction.
static const ActionsDAG::Node & addConjunction(ActionsDAG & dag, ActionsDAG::NodeRawConstPtrs atoms)
{
    auto true_type = make_intrusive<DataTypeUInt8>();
    const auto & true_node = dag.addColumn(true_type->createColumnConst(1, Field(UInt64(1))), true_type, "__prefiltered_true");
    if (atoms.empty())
        return true_node;
    if (atoms.size() == 1)
        atoms.push_back(&true_node);
    FunctionOverloadResolverPtr func_builder_and = std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionAnd>());
    return dag.addFunction(func_builder_and, std::move(atoms), {});
}

/// Whether `block` has the names and the types of the columns of `header`, and its constants. A full column of `header`
/// may be a constant, as after `FilterTransform::applyConstantColumnsAfterFilter`.
static bool hasNamesTypesAndConstantsOf(const Block & block, const Block & header)
{
    if (block.columns() != header.columns())
        return false;
    auto is_const = [](const ColumnWithTypeAndName & column) { return column.column && isColumnConst(*column.column); };
    for (size_t i = 0; i < block.columns(); ++i)
    {
        const auto & column = block.getByPosition(i);
        const auto & header_column = header.getByPosition(i);
        if (column.name != header_column.name || !column.type->equals(*header_column.type)
            || (is_const(header_column) && !is_const(column)))
            return false;
    }
    return true;
}

/// The hashes of the atoms of the AND chain of the filter that the filters of the chain do not evaluate for the chunks whose
/// rows passed the atoms with `condition_hashes`. Only if the values of the atoms are used only by the AND chain: otherwise
/// they are computed anyway, and the next filters of the chain, which read an atom split before them, read it only as an
/// atom of the chain. Not for stateful functions: their results depend on the rows they see.
static UnorderedSetWithMemoryTracking<UInt64> findSkippedPrefilteredConditions(
    const ActionsDAG & dag, size_t filter_output, bool remove_filter_column, const UnorderedSetWithMemoryTracking<UInt64> & condition_hashes)
{
    UnorderedSetWithMemoryTracking<UInt64> skipped;
    if (dag.hasStatefulFunctions())
        return skipped;

    const auto * filter_node = dag.getOutputs().at(filter_output);
    ActionsDAG::NodeRawConstPtrs atoms;
    collectConjunctionAtoms(filter_node, atoms);

    /// The hashes are of the atoms of this AND chain that the read applied, of any type: an atom may be a column itself,
    /// like `flag` in `WHERE flag AND f(x)`, and the other atoms still read the column unchanged.
    /// Atoms with the same hash are matched together, so a hash is skipped only if all its atoms can be skipped.
    UnorderedSetWithMemoryTracking<UInt64> kept;
    for (const auto * atom : atoms)
    {
        const UInt64 hash = atom->getHash();
        if (!condition_hashes.contains(hash))
            continue;
        if (isComputedOnlyForConjunction(dag, atom, filter_node, atom != filter_node || remove_filter_column))
            skipped.insert(hash);
        else
            kept.insert(hash);
    }
    for (const auto hash : kept)
        skipped.erase(hash);
    return skipped;
}

/// The actions of one filter of the AND chain for the chunks whose rows already passed the atoms with `skipped_hashes` (see
/// `findSkippedPrefilteredConditions`): these atoms of its AND chain are not evaluated, and the filter column is the conjunction
/// of the other atoms, which is 1 in the same rows of such a chunk. They have the inputs and the outputs of `dag`, so the
/// AND chain is split into the same filters for all chunks, and the other chunks evaluate them as without the prefiltered
/// conditions. The filter column may also be an output for the next filters of the chain, which read it as an atom of
/// their chain, or a result, if it is an `and`: only its value in the rows that pass matters, which is 1.
/// The inputs with `passed_inputs` read the filter column of a filter of the chain before this one, which is true in all rows
/// that reach this one, so they are left out too.
static std::optional<ActionsDAG> removePrefilteredConditions(
    const ActionsDAG & dag,
    size_t filter_output,
    bool remove_filter_column,
    const UnorderedSetWithMemoryTracking<UInt64> & skipped_hashes,
    const VectorWithMemoryTracking<bool> & passed_inputs)
{
    /// A filter that is a column itself (`WHERE flag`) has nothing to skip, and the column may be a result.
    const auto & outputs = dag.getOutputs();
    const auto * filter_node = outputs.at(filter_output);
    const bool is_conjunction = filter_node->type == ActionsDAG::ActionType::FUNCTION && filter_node->function_base->getName() == "and";
    if (filter_node->type == ActionsDAG::ActionType::INPUT || (!remove_filter_column && !is_conjunction))
        return std::nullopt;

    ActionsDAG::NodeRawConstPtrs atoms;
    collectConjunctionAtoms(filter_node, atoms);

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> passed;
    for (size_t i = 0; i < passed_inputs.size(); ++i)
        if (passed_inputs[i])
            passed.insert(dag.getInputs().at(i));

    ActionsDAG::NodeMapping copy_map;
    ActionsDAG prefiltered = dag.clone(copy_map);
    ActionsDAG::NodeRawConstPtrs other_atoms;
    bool has_skipped_atom = false;
    for (const auto * atom : atoms)
    {
        if (skipped_hashes.contains(atom->getHash()))
            has_skipped_atom = true;
        else if (!passed.contains(atom))
            other_atoms.push_back(copy_map.at(atom));
    }
    if (!has_skipped_atom)
        return std::nullopt;

    /// The outputs keep their names and positions: `FilterTransform` finds the filter column by position.
    /// A removed filter column may be a constant or the only other atom, unless another output of the same name
    /// has to keep the type.
    auto & prefiltered_outputs = prefiltered.getOutputs();
    if (remove_filter_column && std::ranges::count(outputs, filter_node) == 1)
    {
        const auto * filter = other_atoms.size() == 1 ? other_atoms.front() : &addConjunction(prefiltered, std::move(other_atoms));
        prefiltered_outputs[filter_output] = &prefiltered.addAlias(*filter, filter_node->result_name);
    }
    else
    {
        /// The filter column is read after the filter: it keeps its type. A result keeps its constness too, while the next
        /// filters of the chain may read a constant (like after `applyConstantColumnsAfterFilter`).
        const auto * filter = &addConjunction(prefiltered, std::move(other_atoms));
        if (!remove_filter_column && filter->column && !filter_node->column)
            filter = &prefiltered.addFunction(
                std::make_unique<FunctionToOverloadResolverAdaptor>(std::make_shared<FunctionMaterialize<false>>()), {filter}, {});
        if (!filter->result_type->equals(*filter_node->result_type))
            filter = &prefiltered.addCast(*filter, filter_node->result_type, {}, nullptr);
        std::ranges::replace(prefiltered_outputs, copy_map.at(filter_node), &prefiltered.addAlias(*filter, filter_node->result_name));
    }

    /// The inputs stay, in their order, so the actions read the columns at the positions that `dag` reads.
    prefiltered.removeUnusedActions(/*allow_remove_inputs=*/ false, /*allow_constant_folding=*/ false);
    return prefiltered;
}

void FilterStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    /// The inputs read the columns of the pipeline at the positions of the input header of the step.
    checkHeaderLayout(pipeline.getHeader(), *input_headers.front(), "the pipeline before FilterStep");

    /// A key from a serialized plan could name another query's condition, so without a per-query sink, which the
    /// initiator requested and merges itself, the filter records nothing rather than write it to the shared cache.
    const std::optional<std::pair<UInt64, String>> no_condition;
    const auto & cache_condition = condition_from_plan && !settings.query_condition_cache_sink ? no_condition : condition;

    /// `EXPLAIN ANALYZE` describes the step after the pipeline is built, so the step keeps its expression.
    auto remaining_actions = actions.clone();

    /// The chunks of the rows that already passed some of the conditions do not evaluate them (see `setPrefilteredConditions`).
    UnorderedSetWithMemoryTracking<UInt64> skipped_prefiltered_conditions;
    if (prefiltered_conditions)
        skipped_prefiltered_conditions = findSkippedPrefilteredConditions(
            actions.dag, filter_output, remove_filter_column, prefiltered_conditions->condition_hashes);

    /// The expressions of the filters, in the order of their execution.
    VectorWithMemoryTracking<ExpressionActionsPtr> filter_expressions;

    /// The filter column of `filter_actions` is its output `filter_position`.
    /// `passed_inputs` are the inputs of `filter_actions` that read the filter column of a filter before it, if they are known.
    const auto add_filter = [&](BoundActions filter_actions, size_t filter_position, bool remove_filter, const VectorWithMemoryTracking<bool> & passed_inputs)
    {
        std::optional<ActionsDAG> prefiltered_dag;
        if (!skipped_prefiltered_conditions.empty())
            prefiltered_dag = removePrefilteredConditions(
                filter_actions.dag, filter_position, remove_filter, skipped_prefiltered_conditions, passed_inputs);

        auto expression = std::make_shared<ExpressionActions>(std::move(filter_actions.dag), settings.getActionsSettings());
        filter_expressions.push_back(expression);

        /// All streams of the pipe have the same header, so compute the transformed header once
        /// instead of in every FilterTransform instance: the computation is linear in the size
        /// of the DAG, and there is one transform per stream.
        auto transformed_header = std::make_shared<const Block>(
            expression->getActionsDAG().updateHeader(pipeline.getHeader(), filter_actions.input_positions));

        /// It must give the columns of the expression, except for the type of a removed filter column.
        ExpressionActionsPtr prefiltered_expression;
        if (prefiltered_dag)
        {
            prefiltered_expression = std::make_shared<ExpressionActions>(std::move(*prefiltered_dag), settings.getActionsSettings());
            Block header = *transformed_header;
            Block prefiltered_header = prefiltered_expression->getActionsDAG().updateHeader(pipeline.getHeader(), filter_actions.input_positions);
            if (remove_filter && prefiltered_header.columns() == header.columns())
            {
                header.erase(filter_position);
                prefiltered_header.erase(filter_position);
            }
            if (!hasNamesTypesAndConstantsOf(prefiltered_header, header))
                prefiltered_expression.reset();
        }
        pipeline.addSimpleTransform([&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type)
        {
            bool on_totals = stream_type == QueryPipelineBuilder::StreamType::Totals;

            /// Each split atom gets the same query condition cache key.
            auto transform = std::make_shared<FilterTransform>(
                header, transformed_header, expression, filter_actions.input_positions, filter_position, remove_filter, on_totals,
                nullptr, cache_condition, /*update_row_numbers_info_=*/ false, optimize_constant_columns_after_filter);
            if (settings.query_condition_cache_sink)
                transform->setQueryConditionCacheSink(settings.query_condition_cache_sink);
            if (prefiltered_expression)
                transform->setPrefilteredExpression(prefiltered_expression, filter_actions.input_positions, prefiltered_conditions->token);
            return transform;
        });
    };

    /// The inputs of the rest of the chain that read the filter column of a filter split before, for the prefiltered chunks.
    VectorWithMemoryTracking<bool> passed_inputs;

    /// Splitting AND filter condition to steps under the setting, which is enabled with merge_filters optimization.
    /// This is needed to support short-circuit properly.
    /// The atoms are reordered only with short-circuit evaluation, like the arguments of `and`.
    if (settings.enable_multiple_filters_transforms_for_and_chain && !actions.dag.hasStatefulFunctions())
    {
        const auto & actions_settings = settings.getActionsSettings();
        const auto mode = getAndChainSplitMode(
            actions_settings.short_circuit_function_evaluation, actions_settings.short_circuit_function_evaluation_reorder_arguments);

        if (!skipped_prefiltered_conditions.empty())
            passed_inputs.assign(remaining_actions.dag.getInputs().size(), false);

        /// The filter of an atom and the rest of the chain exist only here, so they need no binding that names find.
        AndChainSplitState state;
        while (auto atom = trySplitNextAndFilter(remaining_actions.dag, filter_output, mode, state))
        {
            const auto * atom_filter = atom->filter;

            /// An input of the rest reads the filter column, or a column that the filter passes through.
            VectorWithMemoryTracking<bool> filter_passed_inputs;
            VectorWithMemoryTracking<bool> rest_passed_inputs;
            if (!passed_inputs.empty())
            {
                const auto & split = atom->split;
                for (size_t origin : split.first_input_origins)
                    filter_passed_inputs.push_back(passed_inputs.at(origin));
                for (const auto & origin : split.second_input_origins)
                {
                    if (!origin.is_first_output)
                    {
                        rest_passed_inputs.push_back(passed_inputs.at(origin.index));
                        continue;
                    }
                    const auto * output = split.first.getOutputs().at(origin.index);
                    const auto & inputs = split.first.getInputs();
                    const auto input = std::ranges::find(inputs, output);
                    rest_passed_inputs.push_back(
                        output == atom_filter || (input != inputs.end() && filter_passed_inputs.at(input - inputs.begin())));
                }
            }

            auto bound = bindSplit(remaining_actions, pipeline.getHeader().columns(), std::move(atom->split));
            auto & atom_outputs = bound.first.dag.getOutputs();
            atom_outputs.insert(atom_outputs.begin(), atom_filter);

            add_filter(std::move(bound.first), 0, true, filter_passed_inputs);
            remaining_actions = std::move(bound.second);
            passed_inputs = std::move(rest_passed_inputs);
        }
    }

    add_filter(std::move(remaining_actions), filter_output, remove_filter_column, passed_inputs);

    /// So a conversion below changes only the representation of a column, and it can match the columns by position.
    checkHeaderLayout(pipeline.getHeader(), *output_header, "the pipeline after FilterStep");

    if (!blocksHaveEqualStructure(pipeline.getHeader(), *output_header))
    {
        /// A column computed by an atom of the AND chain is an input of the next filters.
        NameSet columns_contain_compiled_function;
        for (const auto & filter_expression : filter_expressions)
            columns_contain_compiled_function.merge(
                getColumnsContainCompiledFunction(filter_expression->getActionsDAG(), &columns_contain_compiled_function));

        auto convert_actions_dag = ActionsDAG::makeConvertingActions(
                pipeline.getHeader().getColumnsWithTypeAndName(),
                output_header->getColumnsWithTypeAndName(),
                ActionsDAG::MatchColumnsMode::Position,
                nullptr, false, false, nullptr,
                &columns_contain_compiled_function);
        auto convert_actions = std::make_shared<ExpressionActions>(std::move(convert_actions_dag), settings.getActionsSettings());

        auto converted_header = std::make_shared<const Block>(ExpressionTransform::transformHeader(pipeline.getHeader(), convert_actions->getActionsDAG()));
        pipeline.addSimpleTransform([&](const SharedHeader & header)
                                    { return std::make_shared<ExpressionTransform>(header, converted_header, convert_actions, dataflow_cache_updater); });
    }
    else
    {
        if (dataflow_cache_updater)
        {
            pipeline.addSimpleTransform([&](const SharedHeader & header)
                                        { return std::make_shared<RuntimeDataflowStatisticsCollector>(header, dataflow_cache_updater); });
        }
    }
}

/// How the AND chain is split (depends on the short-circuit evaluation settings), to show the AND chain split as it is executed.
/// The pipeline is not built for `EXPLAIN`, so the settings are taken from the query context. Without a query context
/// (the plan is described outside of a query), the default values of the settings are used.
static AndChainSplitMode andChainSplitModeForDescription()
{
    auto mode = [](const Settings & query_settings)
    {
        return getAndChainSplitMode(
            query_settings[Setting::short_circuit_function_evaluation],
            query_settings[Setting::short_circuit_function_evaluation_reorder_arguments]);
    };
    if (auto query_context = CurrentThread::tryGetQueryContext())
        return mode(query_context->getSettingsRef());
    return mode(Settings());
}

void FilterStep::describeActions(FormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;

    auto cloned_dag = actions.dag.clone();

    VectorWithMemoryTracking<ActionsDAG> and_atoms;
    if (!settings.pretty && !actions.dag.hasStatefulFunctions())
        and_atoms = splitAndChainIntoMultipleFilters(cloned_dag, filter_output, andChainSplitModeForDescription());

    for (auto & and_atom : and_atoms)
    {
        settings.out << prefix << "AND column: " << and_atom.getOutputs().front()->result_name << '\n';
        if (!settings.compact)
        {
            auto expression = std::make_shared<ExpressionActions>(std::move(and_atom));
            expression->describeActions(settings.out, prefix);
        }
    }

    /// A condition made only of join runtime filters renders as an empty pretty expression plus an
    /// annotation, the same `Runtime filters:` line a read step shows. Print the annotation on its own
    /// rather than an empty `Filter column:`.
    const auto annotation = settings.pretty ? QueryPlanFormat::getColumnAnnotation(filter_column_name, settings) : std::string_view{};
    const String pretty_column
        = settings.pretty ? QueryPlanFormat::formatColumnPretty(filter_column_name, settings.pretty_names) : filter_column_name;

    if (!pretty_column.empty() || annotation.empty())
    {
        settings.out << prefix << "Filter column: " << pretty_column;

        if (!settings.pretty && remove_filter_column)
            settings.out << " (removed)";
        settings.out << '\n';
    }

    if (!annotation.empty())
        settings.out << prefix << annotation << '\n';

    auto expression = std::make_shared<ExpressionActions>(std::move(cloned_dag));
    if (!settings.compact)
        expression->describeActions(settings.out, prefix);
}

void FilterStep::describeActions(JSONBuilder::JSONMap & map) const
{
    auto cloned_dag = actions.dag.clone();

    VectorWithMemoryTracking<ActionsDAG> and_atoms;
    if (!actions.dag.hasStatefulFunctions())
        and_atoms = splitAndChainIntoMultipleFilters(cloned_dag, filter_output, andChainSplitModeForDescription());

    for (auto & and_atom : and_atoms)
    {
        map.add("AND column", and_atom.getOutputs().front()->result_name);
        auto expression = std::make_shared<ExpressionActions>(std::move(and_atom));
        map.add("Expression", expression->toTree());
    }

    map.add("Filter Column", filter_column_name);
    map.add("Removes Filter", remove_filter_column);

    auto expression = std::make_shared<ExpressionActions>(actions.dag.clone());
    map.add("Expression", expression->toTree());
}

void FilterStep::updateOutputHeader()
{
    checkReadByNames();
    output_header = std::make_shared<const Block>(transformHeader(*input_headers.front(), actions, filter_output, remove_filter_column));

    if (!getDataStreamTraits().preserves_sorting)
        return;
}

void FilterStep::setConditionForQueryConditionCache(UInt64 condition_hash_, const String & condition_)
{
    condition = {condition_hash_, condition_};
    condition_from_plan = false;
}

void FilterStep::saltConditionForQueryConditionCache(UInt64 salt)
{
    if (!condition)
        return;

    /// `size_t` (not `UInt64`) so `boost::hash_combine` binds on every platform, same as in `updateQueryConditionCache`.
    size_t condition_hash = condition->first;
    boost::hash_combine(condition_hash, salt);
    condition->first = condition_hash;
}

bool FilterStep::canUseType(const DataTypePtr & filter_type)
{
    return FilterTransform::canUseType(filter_type);
}


void FilterStep::serialize(Serialization & ctx) const
{
    /// The format has no positions and no output index: the reader finds the columns by names.
    checkReadByNames();

    UInt8 flags = 0;
    if (remove_filter_column)
        flags |= 1;
    /// The value of `optimize_constant_columns_after_filter` from the context the filter was planned in:
    /// bit 2 is set if the value is known, bit 3 holds the value.
    if (optimize_constant_columns_after_filter)
    {
        flags |= 2;
        if (*optimize_constant_columns_after_filter)
            flags |= 4;
    }
    /// Version 1: bit 4 is set if the query condition cache key follows the actions, so a stateless worker records
    /// the marks without matches under the coordinator's key. Not part of a cache key: `updateQueryConditionCache`
    /// sets it on one of the two plans whose hashes automatic parallel replicas compare.
    const bool serialize_condition = condition.has_value() && ctx.step_version >= 1 && !ctx.for_cache_key;
    if (serialize_condition)
        flags |= 8;
    writeIntBinary(flags, ctx.out);

    /// A cache key must not depend on the name this plan build composed for the filter column
    /// (`greater(__table1.x, 5_UInt8)` here, `greater(__table2.x, 5_UInt8)` in the plan enclosing a
    /// shipped fragment). What the predicate computes says the same thing build-independently, and
    /// unlike an output index it does not move when the two builds order their outputs differently.
    if (ctx.for_cache_key)
        writeIntBinary(
            actions.dag.getOutputIdentity(
                filter_column_name, ctx.input_header, ctx.registry.for_autopr_plan_matching, ctx.registry.folded_constants),
            ctx.out);
    else
        writeStringBinary(filter_column_name, ctx.out);

    actions.dag.serialize(ctx.out, ctx.actions_dag_version, ctx.registry, ctx.input_header);

    if (serialize_condition)
    {
        writeVarUInt(condition->first, ctx.out);
        writeStringBinary(condition->second, ctx.out);
    }
}

QueryPlanStepPtr FilterStep::deserialize(Deserialization & ctx)
{
    if (ctx.input_headers.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "FilterStep must have one input stream");

    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);

    bool remove_filter_column = bool(flags & 1);

    String filter_column_name;
    readStringBinary(filter_column_name, ctx.in);

    ActionsDAG actions_dag = ActionsDAG::deserialize(ctx.in, ctx.actions_dag_version, ctx.registry, ctx.context, ctx.max_type_complexity);

    auto step = std::make_unique<FilterStep>(ctx.input_headers.front(), std::move(actions_dag), std::move(filter_column_name), remove_filter_column);
    if (flags & 2)
        step->setOptimizeConstantColumnsAfterFilter(bool(flags & 4));
    if (flags & 8)
    {
        UInt64 condition_hash = 0;
        readVarUInt(condition_hash, ctx.in);
        String condition;
        readStringBinary(condition, ctx.in);
        step->setConditionForQueryConditionCache(condition_hash, condition);
        step->condition_from_plan = true;
    }
    return step;
}

bool FilterStep::canRemoveUnusedColumns() const
{
    return true;
}

FilterStep::UnneededColumnsPlan FilterStep::analyzeUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const
{
    if (output_header == nullptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Output header is not set in FilterStep");

    chassert(
        actions.dag.getInputs().size() <= getInputHeaders().at(0)->columns()
        && "There cannot be more DAG inputs than columns in the input header");

    const auto & input_header = *input_headers.front();
    return analyzeUnneededColumns(
        actions.dag, filter_output, remove_filter_column, input_header, actions.headerColumns(input_header.columns()), unneeded_output_positions);
}

FilterStep::UnneededInputPositions FilterStep::getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const
{
    return {analyzeUnneededColumns(unneeded_output_positions).unneededInputPositions()};
}

/// the dag header still has the filter column, so positions after it are off by one when the step removes it

/// needed in dag header positions, minus the filter column since the filter reads it whole
static IQueryPlanStep::ColumnsToSubcolumns
getSubcolumnsNeededOfExpression(const IQueryPlanStep::ColumnsToSubcolumns & needed, size_t filter_column, bool remove_filter_column)
{
    IQueryPlanStep::ColumnsToSubcolumns result;
    for (const auto & [position, subcolumns] : needed)
        if (const size_t position_in_expression = position + (remove_filter_column && position >= filter_column); position_in_expression != filter_column)
            result.emplace(position_in_expression, subcolumns);

    return result;
}

VectorWithMemoryTracking<IQueryPlanStep::ColumnsToSubcolumns> FilterStep::getNeededSubcolumns(const ColumnsToSubcolumns & needed) const
{
    return {getSubcolumnsNeededOfInputs(
        actions, *input_headers.front(), getSubcolumnsNeededOfExpression(needed, filter_output, remove_filter_column))};
}

IQueryPlanStep::ReplacedColumns FilterStep::replaceColumnsWithSubcolumns(
    const ColumnsToSubcolumns & needed, const VectorWithMemoryTracking<ReplacedColumns> & replaced, const SharedHeaders & new_input_headers)
{
    if (replaced.front().empty())
        return {};

    const size_t old_filter_output = filter_output;
    auto replaced_in_expression = readSubcolumnsOfInputs(
        actions, *input_headers.front(), *new_input_headers.front(),
        getSubcolumnsNeededOfExpression(needed, old_filter_output, remove_filter_column), replaced.front(), &filter_output);
    updateInputHeader(new_input_headers.front());

    ReplacedColumns result;
    for (auto & [position, columns] : replaced_in_expression)
        result.emplace(position - (remove_filter_column && position > old_filter_output), std::move(columns));

    return result;
}

FilterStep::RemoveUnusedColumnsResult
FilterStep::removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs)
{
    const auto plan = analyzeUnneededColumns(unneeded_output_positions);
    const auto & pruned = inputs.at(0);
    const auto input_header = input_headers.front();

    plan.applyToOutputs(actions.dag, filter_output, remove_filter_column);

    RemoveUnusedColumnsResult result;
    result.dropped_output_positions = plan.dropped_output_positions;

    const bool dag_changed = alignInputsWithPrunedChild(actions, plan.input_columns, *input_header, pruned);
    result.step_changed = plan.changes_output_header || dag_changed
        || !blocksHaveEqualStructure(*input_header, *pruned.header);

    if (result.step_changed)
        updateInputHeader(pruned.header, 0);

    return result;
}


std::optional<bool> FilterStep::combineOptimizeConstantColumnsAfterFilter(std::optional<bool> lhs, std::optional<bool> rhs)
{
    if (!lhs)
        return rhs;
    if (!rhs)
        return lhs;
    return *lhs && *rhs;
}

BoundActions FilterStep::takeExpressionWithoutFilter()
{
    if (remove_filter_column)
    {
        auto & outputs = actions.dag.getOutputs();
        outputs.erase(outputs.begin() + filter_output);
    }

    return std::move(actions);
}

void FilterStep::replaceExpression(SharedHeader input_header_, BoundActions actions_, size_t filter_output_)
{
    chassert(filter_output_ < actions_.dag.getOutputs().size());
    actions = std::move(actions_);
    filter_output = filter_output_;
    filter_column_name = getFilterNode().result_name;
    updateInputHeader(std::move(input_header_));
}

void FilterStep::replaceExpressionKeepingInputs(ActionsDAG actions_dag_, size_t filter_output_)
{
    const auto & old_inputs = actions.dag.getInputs();
    const auto & new_inputs = actions_dag_.getInputs();
    const bool same_inputs = std::ranges::equal(old_inputs, new_inputs, [](const auto * lhs, const auto * rhs)
    {
        return lhs->result_name == rhs->result_name && lhs->result_type->equals(*rhs->result_type);
    });
    if (!same_inputs)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The replacement of a filter expression has other inputs: [{}] instead of [{}]",
            fmt::join(new_inputs | std::views::transform(&ActionsDAG::Node::result_name), ", "),
            fmt::join(old_inputs | std::views::transform(&ActionsDAG::Node::result_name), ", "));

    chassert(filter_output_ < actions_dag_.getOutputs().size());
    actions.dag = std::move(actions_dag_);
    filter_output = filter_output_;
    filter_column_name = getFilterNode().result_name;
    updateOutputHeader();
}

bool FilterStep::constifyFilterColumn(const ColumnPtr & original_const_column)
{
    auto * filter_node = const_cast<ActionsDAG::Node *>(&getFilterNode());
    if (filter_node->type == ActionsDAG::ActionType::INPUT)
        return false;

    ActionsDAG::Node const_node;
    const_node.type = ActionsDAG::ActionType::COLUMN;
    const_node.result_name = filter_node->result_name;
    const_node.result_type = filter_node->result_type;
    const_node.column = filter_node->result_type->createColumnConst(0, (*original_const_column)[0]);

    *filter_node = std::move(const_node);
    return true;
}

void FilterStep::materializeFilterColumn()
{
    /// Each output that returns the filter column returns the full column.
    const auto * filter_node = &getFilterNode();
    const auto * full_node = &actions.dag.materializeNode(*filter_node, false);
    for (auto & output : actions.dag.getOutputs())
        if (output == filter_node)
            output = full_node;
}

void FilterStep::decorrelate(SharedHeader decorrelated_input_header)
{
    readDecorrelatedChild(actions, *decorrelated_input_header);
    updateInputHeader(std::move(decorrelated_input_header));
}

void FilterStep::appendOutputAfterPassThroughColumns(const ActionsDAG::Node & node, const String & name)
{
    DB::appendOutputAfterPassThroughColumns(actions, *input_headers.front(), node, name);
    updateOutputHeader();
}

QueryPlanStepPtr FilterStep::clone() const
{
    return std::make_unique<FilterStep>(*this);
}

void registerFilterStep(QueryPlanStepRegistry & registry);
void registerFilterStep(QueryPlanStepRegistry & registry)
{
    /// Version 1 may carry the query condition cache key.
    registry.registerStep(
        "Filter",
        FilterStep::deserialize,
        QueryPlanStepRegistry::StepVersions{{0, 0}, {1, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_FILTER_QUERY_CONDITION_CACHE}});
}

}
