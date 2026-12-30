#include <Processors/QueryPlan/BoundActions.h>

#include <Common/Exception.h>
#include <Core/Block.h>

#include <fmt/ranges.h>

#include <ranges>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

BoundActions BoundActions::bindByNames(ActionsDAG dag, const Block & header)
{
    auto input_positions = dag.bindInputsByNames(header);
    return {std::move(dag), std::move(input_positions)};
}

BoundActions BoundActions::clone() const
{
    return {dag.clone(), input_positions};
}

Block BoundActions::updateHeader(const Block & header) const
{
    return dag.updateHeader(header, input_positions);
}

void BoundActions::check(const Block & header) const
{
    const auto & inputs = dag.getInputs();
    bool valid = input_positions.size() == inputs.size();

    VectorWithMemoryTracking<bool> is_read(header.columns(), false);
    for (size_t index = 0; valid && index < inputs.size(); ++index)
    {
        if (!input_positions[index])
            continue;

        const size_t position = *input_positions[index];
        valid = position < header.columns() && !is_read[position] && header.getByPosition(position).name == inputs[index]->result_name;
        if (valid)
            is_read[position] = true;
    }

    if (valid)
        return;

    const auto position_to_string = [](const auto & position) { return position ? std::to_string(*position) : String("none"); };
    throw Exception(ErrorCodes::LOGICAL_ERROR,
        "The inputs [{}] of an expression cannot read the positions [{}] of the header [{}]",
        fmt::join(inputs | std::views::transform(&ActionsDAG::Node::result_name), ", "),
        fmt::join(input_positions | std::views::transform(position_to_string), ", "),
        header.dumpNames());
}

bool BoundActions::followsNames(const Block & header) const
{
    return ActionsDAG::bindInputsByNames(dag.getInputs(), header) == input_positions;
}

void BoundActions::checkReadByNames(const Block & header) const
{
    check(header);
    if (followsNames(header))
        return;

    const auto position_to_string = [](const auto & position) { return position ? std::to_string(*position) : String("none"); };
    throw Exception(ErrorCodes::LOGICAL_ERROR,
        "The inputs [{}] of an expression read the positions [{}] of the header [{}], and the names give other positions",
        fmt::join(dag.getInputs() | std::views::transform(&ActionsDAG::Node::result_name), ", "),
        fmt::join(input_positions | std::views::transform(position_to_string), ", "),
        header.dumpNames());
}

namespace
{

/// How `mergeBoundActions` connects the inputs of `second`.
struct MergePlan
{
    /// An input of `second` to the output of `first` that it takes.
    ActionsDAG::NodeMapping substitutions;
    VectorWithMemoryTracking<bool> is_first_output_read;
    /// The inputs of the result: the inputs of `first`, then the inputs of `second` that read a column of the header.
    ActionsDAG::NodeRawConstPtrs inputs;
    InputPositions input_positions;
    /// Whether each input of `second` reads a column of its name in what a step of `first` returns.
    bool second_reads_first = true;
};

/// `first_outputs` are the outputs of `first` that its step returns.
MergePlan planMerge(
    const BoundActions & first, const ActionsDAG::NodeRawConstPtrs & first_outputs, const Block & header, const BoundActions & second)
{
    const auto first_columns = first.headerColumns(header.columns());
    const size_t first_output_count = first_outputs.size();

    /// The output header of `first` is its outputs, then these columns.
    VectorWithMemoryTracking<size_t> passing_positions;
    for (size_t position = 0; position < header.columns(); ++position)
        if (first_columns.passesThrough(position))
            passing_positions.push_back(position);

    MergePlan plan;
    plan.is_first_output_read.resize(first_output_count, false);
    plan.inputs = first.dag.getInputs();
    plan.input_positions = first.input_positions;

    const auto & second_inputs = second.dag.getInputs();
    for (size_t index = 0; index < second_inputs.size(); ++index)
    {
        const auto & name = second_inputs[index]->result_name;
        const auto & position = second.input_positions.at(index);
        if (position && *position < first_output_count)
        {
            plan.second_reads_first &= first_outputs[*position]->result_name == name;
            plan.substitutions.emplace(second_inputs[index], first_outputs[*position]);
            plan.is_first_output_read[*position] = true;
            continue;
        }

        plan.inputs.push_back(second_inputs[index]);
        if (!position)
        {
            plan.input_positions.push_back(std::nullopt);
            continue;
        }

        const size_t passing_column = *position - first_output_count;
        if (passing_column < passing_positions.size() && header.getByPosition(passing_positions[passing_column]).name == name)
        {
            plan.input_positions.push_back(passing_positions[passing_column]);
        }
        else
        {
            plan.second_reads_first = false;
            plan.input_positions.push_back(std::nullopt);
        }
    }

    return plan;
}

}

bool canMergeBoundActions(
    const BoundActions & first, const Block & header, const BoundActions & second, std::optional<size_t> removed_first_output)
{
    auto first_outputs = first.dag.getOutputs();
    if (removed_first_output)
        first_outputs.erase(first_outputs.begin() + *removed_first_output);

    const auto plan = planMerge(first, first_outputs, header, second);
    return plan.second_reads_first && ActionsDAG::bindInputsByNames(plan.inputs, header) == plan.input_positions;
}

BoundActions mergeBoundActions(BoundActions first, const Block & header, BoundActions second)
{
    const auto & first_outputs = first.dag.getOutputs();
    auto plan = planMerge(first, first_outputs, header, second);
    if (!plan.second_reads_first)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Cannot merge expressions: the inputs [{}] of the second one do not read the result of the first one over the header [{}]",
            fmt::join(second.dag.getInputs() | std::views::transform(&ActionsDAG::Node::result_name), ", "),
            header.dumpNames());

    auto outputs = second.dag.getOutputs();
    for (size_t position = 0; position < first_outputs.size(); ++position)
        if (!plan.is_first_output_read[position])
            outputs.push_back(first_outputs[position]);

    /// `splice` appends the inputs of `second` without a substitution in their order, as the plan did.
    first.dag.splice(std::move(second.dag), plan.substitutions, std::move(outputs));
    return {std::move(first.dag), std::move(plan.input_positions)};
}

BoundSplit bindSplit(
    const BoundActions & actions, size_t header_columns, ActionsDAG::SplitResult split, std::optional<size_t> removed_first_output)
{
    InputPositions first_positions;
    VectorWithMemoryTracking<bool> is_read_by_first(header_columns, false);
    for (size_t origin : split.first_input_origins)
    {
        const auto & position = actions.input_positions.at(origin);
        first_positions.push_back(position);
        if (position)
            is_read_by_first.at(*position) = true;
    }

    /// The header between the parts: the outputs of the first part, then the columns that pass through it.
    const size_t first_output_count = split.first.getOutputs().size() - (removed_first_output ? 1 : 0);
    VectorWithMemoryTracking<size_t> position_after_first(header_columns, 0);
    size_t passing_columns = 0;
    for (size_t position = 0; position < header_columns; ++position)
    {
        if (!is_read_by_first[position])
        {
            position_after_first[position] = first_output_count + passing_columns;
            ++passing_columns;
        }
    }

    InputPositions second_positions;
    for (const auto & origin : split.second_input_origins)
    {
        if (origin.is_first_output)
        {
            if (removed_first_output && origin.index == *removed_first_output)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "An input of a split expression reads output {}, which the first part removes", origin.index);

            second_positions.push_back(origin.index - (removed_first_output && origin.index > *removed_first_output ? 1 : 0));
        }
        else if (const auto & position = actions.input_positions.at(origin.index))
            second_positions.push_back(position_after_first.at(*position));
        else
            second_positions.push_back(std::nullopt);
    }

    return {
        .first = {std::move(split.first), std::move(first_positions)},
        .second = {std::move(split.second), std::move(second_positions)}};
}

std::optional<BoundSplit> tryBindSplit(
    const BoundActions & actions, const Block & header, ActionsDAG::SplitResult split, std::optional<size_t> removed_first_output)
{
    auto result = bindSplit(actions, header.columns(), std::move(split), removed_first_output);

    if (!result.first.followsNames(header))
        return {};

    auto header_after_first = result.first.updateHeader(header);
    if (removed_first_output)
        header_after_first.erase(*removed_first_output);

    if (!result.second.followsNames(header_after_first))
        return {};

    return result;
}

void checkHeaderLayout(const Block & actual, const Block & expected, std::string_view description)
{
    bool equal = actual.columns() == expected.columns();
    for (size_t position = 0; equal && position < expected.columns(); ++position)
    {
        const auto & actual_column = actual.getByPosition(position);
        const auto & expected_column = expected.getByPosition(position);
        equal = actual_column.name == expected_column.name && actual_column.type->equals(*expected_column.type);
    }

    if (!equal)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The header [{}] of {} does not have the layout [{}]", actual.dumpStructure(), description, expected.dumpStructure());
}

ColumnNumbers bindColumnNames(const Names & names, const Block & header)
{
    ColumnNumbers positions;
    positions.reserve(names.size());
    for (const auto & name : names)
        positions.push_back(header.getPositionByName(name));
    return positions;
}

Names getNamesByPositions(const ColumnNumbers & positions, const Block & header)
{
    Names names;
    names.reserve(positions.size());
    for (const auto position : positions)
        names.push_back(header.getByPosition(position).name);
    return names;
}

ColumnNumbers rebindColumnPositions(const ColumnNumbers & positions, const Block & old_header, const Block & new_header)
{
    return bindColumnNames(getNamesByPositions(positions, old_header), new_header);
}

HeaderColumnsToInputs BoundActions::headerColumns(size_t header_columns) const
{
    HeaderColumnsToInputs result;
    result.read_by.resize(header_columns, HeaderColumnsToInputs::passes_through);
    for (size_t index = 0; index < input_positions.size(); ++index)
        if (input_positions[index])
            result.read_by.at(*input_positions[index]) = index;

    return result;
}

void appendOutputAfterPassThroughColumns(BoundActions & actions, const Block & input_header, const ActionsDAG::Node & node, const String & name)
{
    const auto header_columns = actions.headerColumns(input_header.columns());
    auto & outputs = actions.dag.getOutputs();
    for (size_t position = 0; position < header_columns.size(); ++position)
    {
        if (!header_columns.passesThrough(position))
            continue;

        outputs.push_back(&actions.dag.addInput(input_header.getByPosition(position)));
        actions.input_positions.push_back(position);
    }
    outputs.push_back(&actions.dag.addAlias(node, name));
}

}
