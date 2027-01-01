#include <Common/CurrentThread.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Formats/FormatSettings.h>
#include <Common/UTF8Helpers.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/ThreadStatus.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Columns/ColumnConst.h>
#include <DataTypes/NestedUtils.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/BoundActions.h>
#include <Processors/IProcessor.h>
#include <Processors/Port.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Processors/QueryPlan/Profiling/Analysis/StepStatsAnalyzer.h>
#include <Analyzer/TableQualifiers.h>
#include <Processors/QueryPlan/Serialization.h>
#include <IO/WriteHelpers.h>
#include <Processors/QueryPlan/Optimizations/actionsDAGUtils.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <fmt/format.h>
#include <algorithm>
#include <ranges>
#include <unordered_map>
#include <unordered_set>
#include <Common/UnorderedSetWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

IQueryPlanStep::IQueryPlanStep() = default;

PlanStepIndex::PlanStepIndex()
: value(CurrentThread::getGroup() ? CurrentThread::get().getNextPlanStepIndex() : NONE)
{}

void IQueryPlanStep::updateInputHeaders(SharedHeaders input_headers_)
{
    input_headers = std::move(input_headers_);
    updateOutputHeader();
}

void IQueryPlanStep::updateInputHeader(SharedHeader input_header, size_t idx)
{
    if (idx >= input_headers.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Cannot update input header {} for step {} because it has only {} headers",
            idx, getName(), input_headers.size());

    input_headers[idx] = std::move(input_header);
    updateOutputHeader();
}

void IQueryPlanStep::setRuntimeDataflowStatisticsCacheUpdater(RuntimeDataflowStatisticsCacheUpdaterPtr updater)
{
    if (!supportsDataflowStatisticsCollection())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Step {} doesn't support dataflow statistics collection", getName());
    dataflow_cache_updater = std::move(updater);
}

IQueryPlanStep::PrunedInput IQueryPlanStep::PrunedInput::unchanged(const SharedHeader & header)
{
    return {.dropped_positions = {}, .header = header};
}

bool IQueryPlanStep::alignInputsWithPrunedChild(
    BoundActions & actions, const VectorWithMemoryTracking<InputColumnUsage> & usages, const Block & old_header, const PrunedInput & pruned)
{
    auto & dag = actions.dag;

    VectorWithMemoryTracking<bool> kept(old_header.columns(), true);
    for (size_t position : pruned.dropped_positions)
        kept.at(position) = false;

    const auto header_columns = actions.headerColumns(old_header.columns());

    /// While a reader finds the inputs by names, a new input consumes the first column of its name that no input
    /// reads. A column that passes through before it would be consumed in its place.
    UnorderedSetWithMemoryTracking<std::string_view> passthrough_names;
    VectorWithMemoryTracking<std::pair<size_t, ColumnWithTypeAndName>> to_consume;
    const auto consume = [&](size_t new_position, const ColumnWithTypeAndName & column)
    {
        if (passthrough_names.contains(column.name))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Cannot consume column {}: a column of the same name passes through before it", column.name);
        to_consume.emplace_back(new_position, column);
    };

    /// The kept columns keep their order, so the position of each one in the new header is the count of kept columns before it.
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> new_position_of_input;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> kept_inputs;
    size_t new_position = 0;
    for (size_t position = 0; position < old_header.columns(); ++position)
    {
        const auto usage = usages.at(position);
        if (!kept[position])
        {
            if (usage == InputColumnUsage::ReadNeeded || usage == InputColumnUsage::PassesThroughNeeded)
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "The child dropped column {}, which the step needs", old_header.getByPosition(position).name);
            continue;
        }

        if (!header_columns.passesThrough(position))
        {
            const auto * input = dag.getInputs()[header_columns.read_by[position]];
            kept_inputs.insert(input);
            new_position_of_input.emplace(input, new_position);
        }
        else if (usage == InputColumnUsage::PassesThroughDropped)
            consume(new_position, old_header.getByPosition(position));
        else
            passthrough_names.insert(old_header.getByPosition(position).name);

        ++new_position;
    }

    for (size_t position = new_position; position < pruned.header->columns(); ++position)
        consume(position, pruned.header->getByPosition(position));

    /// `removeUnusedActions` folds constants too, but reports only the removed nodes.
    bool changed = dag.hasNodesToFold();
    changed |= dag.removeUnusedActions(kept_inputs);

    InputPositions input_positions;
    input_positions.reserve(dag.getInputs().size() + to_consume.size());
    for (const auto * input : dag.getInputs())
    {
        const auto it = new_position_of_input.find(input);
        input_positions.push_back(it == new_position_of_input.end() ? std::nullopt : std::optional<size_t>(it->second));
    }

    for (const auto & [position, column] : to_consume)
    {
        dag.addInput(column.name, column.type);
        input_positions.push_back(position);
    }

    actions.input_positions = std::move(input_positions);
    return changed || !to_consume.empty();
}

void IQueryPlanStep::readDecorrelatedChild(BoundActions & actions, const Block & decorrelated_header)
{
    actions.dag.decorrelate();
    actions.input_positions = actions.dag.appendInputsForUnusedColumns(decorrelated_header);
    for (const auto & column : decorrelated_header)
        actions.dag.tryRestoreColumn(column.name);
}

namespace
{

/// the input and the name of its subcolumn, if the node is getSubcolumn(input, 'name')
std::optional<std::pair<const ActionsDAG::Node *, String>> tryGetSubcolumnOfInput(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base || node.function_base->getName() != "getSubcolumn")
        return {};

    const auto * input = node.children.at(0)->getWithoutAlias();
    const auto & name = node.children.at(1)->column;
    if (input->type != ActionsDAG::ActionType::INPUT || !name)
        return {};

    return std::pair{input, String(name->getDataAt(0))};
}

}

IQueryPlanStep::ColumnsToSubcolumns
IQueryPlanStep::getSubcolumnsNeededOfInputs(const BoundActions & actions, const Block & input_header, const ColumnsToSubcolumns & needed)
{
    const auto & dag = actions.dag;
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, NameOrderedSet> subcolumns;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> needed_whole;

    /// a subcolumn of an output is named <output>.<subcolumn>, the output stays whole if that name is taken
    NameSet names;
    const auto has_free_names = [&](const String & output, const NameOrderedSet & output_subcolumns)
    {
        if (names.empty())
            names = actions.updateHeader(input_header).getNames() | std::ranges::to<NameSet>();

        return std::ranges::all_of(output_subcolumns, [&](const auto & subcolumn)
        {
            return names.insert(Nested::concatenateName(output, subcolumn)).second;
        });
    };

    const auto & outputs = dag.getOutputs();
    for (size_t i = 0; i < outputs.size(); ++i)
    {
        if (const auto it = needed.find(i); it != needed.end() && has_free_names(outputs[i]->result_name, it->second))
            subcolumns[outputs[i]->getWithoutAlias()].insert_range(it->second);
        else
            needed_whole.insert(outputs[i]->getWithoutAlias());
    }

    for (const auto & node : dag.getNodes())
    {
        if (node.type == ActionsDAG::ActionType::ALIAS)
            continue;

        if (const auto subcolumn = tryGetSubcolumnOfInput(node))
            subcolumns[subcolumn->first].insert(subcolumn->second);
        else
            needed_whole.insert_range(node.children | std::views::transform(&ActionsDAG::Node::getWithoutAlias));
    }

    /// the output header is the dag outputs, then the columns that pass by
    ColumnsToSubcolumns result;
    const auto header_columns = actions.headerColumns(input_header.columns());
    size_t output_position = outputs.size();
    for (size_t position = 0; position < input_header.columns(); ++position)
    {
        if (header_columns.passesThrough(position))
        {
            const auto it = needed.find(output_position);
            ++output_position;
            if (it != needed.end() && has_free_names(input_header.getByPosition(position).name, it->second))
                result.emplace(position, it->second);
            continue;
        }

        const auto * input = dag.getInputs()[header_columns.read_by[position]];
        if (const auto it = subcolumns.find(input); it != subcolumns.end() && !needed_whole.contains(input))
            result.emplace(position, it->second);
    }

    return result;
}

IQueryPlanStep::ReplacedColumns IQueryPlanStep::readSubcolumnsOfInputs(
    BoundActions & actions,
    const Block & input_header,
    const Block & new_input_header,
    const ColumnsToSubcolumns & needed,
    const ReplacedColumns & replaced,
    size_t * tracked_output)
{
    auto & dag = actions.dag;

    /// The child keeps the order of the columns of one name. So the columns of a name that stay are the new
    /// columns of that name, in order. The column of a replacement has a name of its own in the new header,
    /// or it is the one column of that name that stays, which the child returns already.
    UnorderedMapWithMemoryTracking<std::string_view, VectorWithMemoryTracking<size_t>> new_positions_by_name;
    for (size_t position = 0; position < new_input_header.columns(); ++position)
        new_positions_by_name[new_input_header.getByPosition(position).name].push_back(position);

    UnorderedSetWithMemoryTracking<std::string_view> replacement_names;
    for (const auto & columns : replaced | std::views::values)
        for (const auto & name : columns | std::views::values)
            replacement_names.insert(name);

    const auto throw_unexpected_header = [&]
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "The child returns the header [{}] in place of [{}] after it replaced columns with subcolumns, and the step cannot find its columns there",
            new_input_header.dumpNames(), input_header.dumpNames());
    };

    VectorWithMemoryTracking<size_t> new_position(input_header.columns());
    UnorderedMapWithMemoryTracking<std::string_view, size_t> columns_that_stay;
    for (size_t position = 0; position < input_header.columns(); ++position)
    {
        if (replaced.contains(position))
            continue;

        const auto & name = input_header.getByPosition(position).name;
        const auto it = new_positions_by_name.find(name);
        size_t & occurrence = columns_that_stay[name];
        if (it == new_positions_by_name.end() || occurrence >= it->second.size())
            throw_unexpected_header();
        new_position[position] = it->second[occurrence];
        ++occurrence;
    }

    for (const auto & [name, positions] : new_positions_by_name)
    {
        const auto it = columns_that_stay.find(name);
        const size_t stay = it == columns_that_stay.end() ? 0 : it->second;
        if (replacement_names.contains(name) ? (positions.size() != 1) : (positions.size() != stay))
            throw_unexpected_header();
    }

    /// outputs with their positions in the output header
    VectorWithMemoryTracking<std::pair<const ActionsDAG::Node *, size_t>> outputs;
    for (const auto * output : dag.getOutputs())
        outputs.emplace_back(output, outputs.size());

    const auto header_columns = actions.headerColumns(input_header.columns());

    /// The inputs that stay, and the column of the new header that each input of the result reads.
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> inputs;
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, size_t> new_position_of_input;
    UnorderedMapWithMemoryTracking<size_t, const ActionsDAG::Node *> input_of_new_position;
    VectorWithMemoryTracking<bool> passes_by_in_new_header(new_input_header.columns(), false);
    for (size_t position = 0; position < input_header.columns(); ++position)
    {
        if (replaced.contains(position))
            continue;

        if (header_columns.passesThrough(position))
        {
            passes_by_in_new_header[new_position[position]] = true;
            continue;
        }

        const auto * input = dag.getInputs()[header_columns.read_by[position]];
        inputs.insert(input);
        new_position_of_input.emplace(input, new_position[position]);
        input_of_new_position.emplace(new_position[position], input);
    }

    /// whether the dag has to read a column that passes by
    bool reads_passing_column = false;
    MapWithMemoryTracking<std::pair<const ActionsDAG::Node *, String>, const ActionsDAG::Node *> subcolumn_inputs;

    size_t output_position = outputs.size();
    for (size_t position = 0; position < input_header.columns(); ++position)
    {
        const auto & column = input_header.getByPosition(position);
        const bool passes_by = header_columns.passesThrough(position);
        const auto * input = passes_by ? nullptr : dag.getInputs()[header_columns.read_by[position]];
        const auto it = replaced.find(position);
        if (it == replaced.end())
        {
            output_position += passes_by;
            continue;
        }

        /// treat a replaced passing column as an input that is also an output
        if (passes_by)
        {
            input = &dag.addInput(column.name, column.type);
            outputs.emplace_back(input, output_position);
            ++output_position;
        }

        for (const auto & [subcolumn, name] : it->second)
        {
            const auto positions = new_positions_by_name.find(name);
            if (positions == new_positions_by_name.end())
                throw_unexpected_header();
            const size_t subcolumn_position = positions->second.front();

            /// the expression may read the subcolumn already, one input reads each column
            const auto existing = input_of_new_position.find(subcolumn_position);
            const bool is_read = existing != input_of_new_position.end();
            const auto * subcolumn_input = is_read ? existing->second : &dag.addInput(name, column.type->getSubcolumnType(subcolumn));
            if (!is_read)
            {
                new_position_of_input.emplace(subcolumn_input, subcolumn_position);
                input_of_new_position.emplace(subcolumn_position, subcolumn_input);
                reads_passing_column |= passes_by_in_new_header[subcolumn_position];
            }

            subcolumn_inputs.emplace(std::pair{input, subcolumn}, subcolumn_input);
            inputs.insert(subcolumn_input);
        }
    }

    for (const auto & node : dag.getNodes())
        if (const auto subcolumn = tryGetSubcolumnOfInput(node))
            if (const auto it = subcolumn_inputs.find(*subcolumn); it != subcolumn_inputs.end())
                dag.replaceWithAlias(&node, *it->second);

    ReplacedColumns result;
    ActionsDAG::NodeRawConstPtrs new_outputs;
    std::optional<size_t> new_tracked_output;
    for (const auto & [output, position] : outputs)
    {
        const auto * source = output->getWithoutAlias();
        if (source->type != ActionsDAG::ActionType::INPUT || inputs.contains(source))
        {
            if (tracked_output && *tracked_output == position)
                new_tracked_output = new_outputs.size();
            new_outputs.push_back(output);
            continue;
        }

        /// we asked for this input ourselves, so the output is in needed and the new names are free
        for (const auto & subcolumn : needed.at(position))
        {
            const auto & input = *subcolumn_inputs.at({source, subcolumn});
            auto name = Nested::concatenateName(output->result_name, subcolumn);
            new_outputs.push_back(name == input.result_name ? &input : &dag.addAlias(input, name));
            result[position].emplace(subcolumn, std::move(name));
        }
    }

    if (tracked_output)
    {
        if (!new_tracked_output)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Output {} of an expression was replaced with subcolumns, but it must stay whole", *tracked_output);
        *tracked_output = *new_tracked_output;
    }

    /// A column that used to pass by must stay in the header, at its place among the columns that pass by:
    /// the step above keeps its positions when this step replaces no output. So the expression reads and
    /// returns each of these columns, in their order.
    if (reads_passing_column)
    {
        for (size_t position = 0; position < input_header.columns(); ++position)
        {
            if (replaced.contains(position) || !header_columns.passesThrough(position))
                continue;

            const size_t position_in_new_header = new_position[position];
            const auto it = input_of_new_position.find(position_in_new_header);
            const auto * input = it == input_of_new_position.end() ? nullptr : it->second;
            if (!input)
            {
                const auto & column = new_input_header.getByPosition(position_in_new_header);
                input = &dag.addInput(column.name, column.type);
                new_position_of_input.emplace(input, position_in_new_header);
                inputs.insert(input);
            }
            new_outputs.push_back(input);
        }
    }

    dag.getOutputs() = std::move(new_outputs);
    dag.removeUnusedActions(inputs);

    InputPositions input_positions;
    input_positions.reserve(dag.getInputs().size());
    for (const auto * input : dag.getInputs())
    {
        const auto it = new_position_of_input.find(input);
        input_positions.push_back(it == new_position_of_input.end() ? std::nullopt : std::optional<size_t>(it->second));
    }
    actions.input_positions = std::move(input_positions);

    return result;
}

IQueryPlanStep::ReplacedColumns IQueryPlanStep::replaceColumnsWithSubcolumns(
    const ColumnsToSubcolumns & /*needed*/, const VectorWithMemoryTracking<ReplacedColumns> & replaced, const SharedHeaders & /*new_input_headers*/)
{
    return replaced.empty() ? ReplacedColumns{} : replaced.front();
}

IQueryPlanStep::RemoveUnusedColumnsResult
IQueryPlanStep::removeUnusedColumns(const VectorWithMemoryTracking<size_t> & /*unneeded_output_positions*/, const VectorWithMemoryTracking<PrunedInput> & /*inputs*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "removeUnusedColumns is not implemented for step {}", getName());
}

IQueryPlanStep::UnneededInputPositions
IQueryPlanStep::getUnneededColumns(const VectorWithMemoryTracking<size_t> & /*unneeded_output_positions*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "getUnneededColumns is not implemented for step {}", getName());
}


bool IQueryPlanStep::hasCorrelatedExpressions() const
{
    return false;
}

const SharedHeader & IQueryPlanStep::getOutputHeader() const
{
    if (!hasOutputHeader())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "QueryPlanStep {} does not have output stream.", getName());

    return output_header;
}

std::string_view IQueryPlanStep::getStepDescription() const
{
    if (std::holds_alternative<std::string_view>(step_description))
        return std::get<std::string_view>(step_description);
    if (std::holds_alternative<std::string>(step_description))
        return std::get<std::string>(step_description);

    return {};
}

void IQueryPlanStep::setStepDescription(std::string description, size_t limit)
{
    /// Masked before it is cut, as `EXPLAIN` masks its output: a cut URL is not recognized.
    if (description.size() > limit)
        maskExplainText(description);
    if (description.size() > limit)
    {
        description.resize(limit);
        description.shrink_to_fit();
    }

    step_description = std::move(description);
}

void IQueryPlanStep::setStepDescription(const IQueryPlanStep & step)
{
    step_description = step.step_description;
}

QueryPlanStepPtr IQueryPlanStep::clone() const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot clone {} plan step", getName());
}

const SortDescription & IQueryPlanStep::getSortDescription() const
{
    static SortDescription empty;
    return empty;
}

static void doDescribeHeader(const Block & header, size_t count, IQueryPlanStep::FormatSettings & settings)
{
    String prefix(settings.offset, settings.indent_char);
    prefix += "Header";

    if (count > 1)
        prefix += " × " + std::to_string(count) + " ";

    prefix += ": ";

    settings.out << prefix;

    if (header.empty())
    {
        settings.out << " empty\n";
        return;
    }

    prefix.assign(prefix.size(), settings.indent_char);
    bool first = true;

    for (const auto & elem : header)
    {
        if (!first)
            settings.out << prefix;

        first = false;
        elem.dumpNameAndType(settings.out);
        settings.out << ": ";
        elem.dumpStructure(settings.out);
        settings.out << '\n';
    }
}

static String getProcessorDescriptionLine(const IProcessor & processor, size_t count, size_t offset, char indent_char)
{
    String line(offset, indent_char);
    line += processor.getName();

    if (count > 1)
    {
        line += " × ";
        line += std::to_string(count);
    }

    size_t num_inputs = processor.getInputs().size();
    size_t num_outputs = processor.getOutputs().size();
    if (num_inputs != 1 || num_outputs != 1)
    {
        line += " ";
        line += std::to_string(num_inputs);
        line += " → ";
        line += std::to_string(num_outputs);
    }

    return line;
}

static void doDescribeProcessorDetails(const IProcessor & processor, IQueryPlanStep::FormatSettings & settings)
{
    if (settings.write_header)
    {
        const Block * last_header = nullptr;
        size_t num_equal_headers = 0;

        for (const auto & port : processor.getOutputs())
        {
            if (last_header && !blocksHaveEqualStructure(*last_header, port.getHeader()))
            {
                doDescribeHeader(*last_header, num_equal_headers, settings);
                num_equal_headers = 0;
            }

            ++num_equal_headers;
            last_header = &port.getHeader();
        }

        if (last_header)
            doDescribeHeader(*last_header, num_equal_headers, settings);
    }

    if (!processor.getDescription().empty())
        settings.out << String(settings.offset, settings.indent_char) << "Description: " << processor.getDescription() << '\n';
}

static void doDescribeProcessor(const IProcessor & processor, size_t count, IQueryPlanStep::FormatSettings & settings)
{
    settings.out << getProcessorDescriptionLine(processor, count, settings.offset, settings.indent_char) << '\n';

    doDescribeProcessorDetails(processor, settings);

    settings.offset += settings.base_indent;
}

static size_t getLineWidth(const String & line)
{
    return UTF8::computeWidth(reinterpret_cast<const UInt8 *>(line.data()), line.size());
}

static bool haveProcessorsEqualOutputHeadersForExplain(const IProcessor & lhs, const IProcessor & rhs)
{
    const auto & lhs_outputs = lhs.getOutputs();
    const auto & rhs_outputs = rhs.getOutputs();

    if (lhs_outputs.size() != rhs_outputs.size())
        return false;

    auto rhs_output = rhs_outputs.begin();
    for (const auto & lhs_output : lhs_outputs)
    {
        if (!blocksHaveEqualStructure(lhs_output.getHeader(), rhs_output->getHeader()))
            return false;

        ++rhs_output;
    }

    return true;
}

static bool areProcessorsSimilarForExplain(const IProcessor & lhs, const IProcessor & rhs, bool compare_headers)
{
    return lhs.getName() == rhs.getName()
        && lhs.getInputs().size() == rhs.getInputs().size()
        && lhs.getOutputs().size() == rhs.getOutputs().size()
        && lhs.getDescription() == rhs.getDescription()
        && (!compare_headers || haveProcessorsEqualOutputHeadersForExplain(lhs, rhs));
}

static bool areProcessorChainsSimilar(
    const VectorWithMemoryTracking<const IProcessor *> & processors,
    size_t first_chain_begin,
    size_t second_chain_begin,
    size_t chain_size,
    bool compare_headers)
{
    for (size_t processor_offset = 0; processor_offset < chain_size; ++processor_offset)
        if (!areProcessorsSimilarForExplain(
                *processors[first_chain_begin + processor_offset],
                *processors[second_chain_begin + processor_offset],
                compare_headers))
            return false;

    return true;
}

static bool hasConnectionTo(const IProcessor & from, const IProcessor & to)
{
    for (const auto & output : from.getOutputs())
        if (output.isConnected() && &output.getInputPort().getProcessor() == &to)
            return true;

    return false;
}

static bool isProcessorChain(const VectorWithMemoryTracking<const IProcessor *> & processors, size_t chain_begin, size_t chain_size)
{
    for (size_t processor_offset = 0; processor_offset + 1 < chain_size; ++processor_offset)
    {
        const auto & consumer = *processors[chain_begin + processor_offset];
        const auto & producer = *processors[chain_begin + processor_offset + 1];
        if (!hasConnectionTo(producer, consumer))
            return false;
    }

    return true;
}

using ProcessorChainIndexes = UnorderedMapWithMemoryTracking<const IProcessor *, size_t>;

static ProcessorChainIndexes collectProcessorChainIndexes(
    const VectorWithMemoryTracking<const IProcessor *> & processors,
    size_t repeated_chains_begin,
    size_t chain_size,
    size_t chain_count)
{
    ProcessorChainIndexes processor_chain_indexes;
    processor_chain_indexes.reserve(chain_size * chain_count);

    for (size_t chain_index = 0; chain_index < chain_count; ++chain_index)
    {
        const size_t chain_begin = repeated_chains_begin + chain_index * chain_size;
        for (size_t processor_offset = 0; processor_offset < chain_size; ++processor_offset)
            processor_chain_indexes.emplace(processors[chain_begin + processor_offset], chain_index);
    }

    return processor_chain_indexes;
}

static bool hasConnectionToDifferentProcessorChain(
    const IProcessor & processor,
    size_t source_chain_index,
    const ProcessorChainIndexes & processor_chain_indexes)
{
    for (const auto & output : processor.getOutputs())
    {
        if (!output.isConnected())
            continue;

        const auto * const target_processor = &output.getInputPort().getProcessor();
        auto target_chain = processor_chain_indexes.find(target_processor);
        if (target_chain != processor_chain_indexes.end() && target_chain->second != source_chain_index)
            return true;
    }

    return false;
}

static bool hasConnectionBetweenRepeatedProcessorChains(
    const VectorWithMemoryTracking<const IProcessor *> & processors,
    size_t repeated_chains_begin,
    size_t chain_size,
    size_t chain_count)
{
    const ProcessorChainIndexes processor_chain_indexes = collectProcessorChainIndexes(processors, repeated_chains_begin, chain_size, chain_count);

    for (size_t chain_index = 0; chain_index < chain_count; ++chain_index)
    {
        const size_t chain_begin = repeated_chains_begin + chain_index * chain_size;
        for (size_t processor_offset = 0; processor_offset < chain_size; ++processor_offset)
        {
            if (hasConnectionToDifferentProcessorChain(*processors[chain_begin + processor_offset], chain_index, processor_chain_indexes))
                return true;
        }
    }

    return false;
}

static bool isRepeatedProcessorChainIndependent(
    const VectorWithMemoryTracking<const IProcessor *> & processors,
    size_t repeated_chains_begin,
    size_t chain_size,
    size_t chain_count)
{
    for (size_t chain_index = 0; chain_index < chain_count; ++chain_index)
    {
        const size_t chain_begin = repeated_chains_begin + chain_index * chain_size;
        if (!isProcessorChain(processors, chain_begin, chain_size))
            return false;
    }

    return !hasConnectionBetweenRepeatedProcessorChains(processors, repeated_chains_begin, chain_size, chain_count);
}

static std::pair<size_t, size_t> findRepeatedProcessorChainRange(
    const VectorWithMemoryTracking<const IProcessor *> & processors,
    size_t begin,
    bool compare_headers)
{
    static constexpr size_t min_period = 2;
    static constexpr size_t max_period = 8;

    const size_t remaining = processors.size() - begin;
    const size_t max_candidate_period = std::min(max_period, remaining / 2);

    for (size_t period = min_period; period <= max_candidate_period; ++period)
    {
        size_t count = 1;
        while (begin + (count + 1) * period <= processors.size()
            && areProcessorChainsSimilar(processors, begin, begin + count * period, period, compare_headers))
        {
            ++count;
        }

        if (count > 1 && isRepeatedProcessorChainIndependent(processors, begin, period, count))
            return {period, count};
    }

    return {0, 0};
}

static void doDescribeRepeatedProcessorChains(
    const VectorWithMemoryTracking<const IProcessor *> & processors,
    size_t begin,
    size_t length,
    size_t count,
    IQueryPlanStep::FormatSettings & settings)
{
    static constexpr size_t marker_padding = 4;

    VectorWithMemoryTracking<String> processor_lines;
    processor_lines.reserve(length);
    size_t max_line_width = 0;

    for (size_t i = 0; i < length; ++i)
    {
        processor_lines.emplace_back(
            getProcessorDescriptionLine(*processors[begin + i], 1, settings.offset + i * settings.base_indent, settings.indent_char));
        max_line_width = std::max(max_line_width, getLineWidth(processor_lines.back()));
    }

    for (size_t i = 0; i < length; ++i)
    {
        settings.offset += settings.base_indent * i;

        settings.out << processor_lines[i];
        settings.out << String(max_line_width - getLineWidth(processor_lines[i]) + marker_padding, ' ') << "│";
        if (i + 1 == length)
            settings.out << " × " << count;
        settings.out << '\n';

        doDescribeProcessorDetails(*processors[begin + i], settings);

        settings.offset -= settings.base_indent * i;
    }

    settings.offset += settings.base_indent * length;
}

static void doDescribePipeline(const Processors & processors, IQueryPlanStep::FormatSettings & settings)
{
    const IProcessor * prev = nullptr;
    size_t count = 0;

    for (auto it = processors.rbegin(); it != processors.rend(); ++it)
    {
        if (prev && prev->getName() != (*it)->getName())
        {
            doDescribeProcessor(*prev, count, settings);
            count = 0;
        }

        ++count;
        prev = it->get();
    }

    if (prev)
        doDescribeProcessor(*prev, count, settings);
}

static void doDescribePipelineWithRepeatedProcessorChainCompaction(
    const Processors & processors,
    IQueryPlanStep::FormatSettings & settings)
{
    /// Scan processors in display order.
    VectorWithMemoryTracking<const IProcessor *> ordered_processors;
    ordered_processors.reserve(processors.size());
    for (auto it = processors.rbegin(); it != processors.rend(); ++it)
        ordered_processors.emplace_back(it->get());

    size_t position = 0;
    while (position < ordered_processors.size())
    {
        /// Compact adjacent similar processors first.
        size_t equal_processors_count = 1;
        while (position + equal_processors_count < ordered_processors.size()
            && areProcessorsSimilarForExplain(*ordered_processors[position], *ordered_processors[position + equal_processors_count], settings.write_header))
        {
            ++equal_processors_count;
        }

        if (equal_processors_count > 1)
        {
            doDescribeProcessor(*ordered_processors[position], equal_processors_count, settings);
            position += equal_processors_count;
            continue;
        }

        /// Compact repeated processor chains when adjacent processors are not similar.
        const auto [repeated_period, repeated_count] = findRepeatedProcessorChainRange(ordered_processors, position, settings.write_header);
        if (repeated_count > 1)
        {
            doDescribeRepeatedProcessorChains(ordered_processors, position, repeated_period, repeated_count, settings);
            position += repeated_period * repeated_count;
            continue;
        }

        /// Describe a single processor when no compaction applies.
        doDescribeProcessor(*ordered_processors[position], 1, settings);
        ++position;
    }
}

void IQueryPlanStep::describePipeline(const Processors & processors, FormatSettings & settings)
{
    if (settings.compact_repeated_processor_chains)
        doDescribePipelineWithRepeatedProcessorChainCompaction(processors, settings);
    else
        doDescribePipeline(processors, settings);
}

void IQueryPlanStep::appendExtraProcessors(const Processors & extra_processors)
{
    processors.insert(processors.end(), extra_processors.begin(), extra_processors.end());
}

StepAnalyzer IQueryPlanStep::makeAnalyzer() const
{
    StepAnalyzer analyzer;

    analyzer.groups.clear();
    for (size_t group : getStepGroups())
        analyzer.groups.push_back({group, getStepGroupName(group)});

    /// No reporter: a step reports no metrics of its own unless it overrides this.
    analyzer.finish = [](const StepStatsContext & context, StepAnalysisReport report)
    {
        return analyzeDefaultStep(context, std::move(report));
    };

    return analyzer;
}

String IQueryPlanStep::getUniqID() const
{
    return fmt::format("{}_{}", getName(), step_index.get());
}

void IQueryPlanStep::serialize(Serialization & /*ctx*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method serialize is not implemented for {}", getName());
}

void IQueryPlanStep::updateOutputHeader() { throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not implemented"); }

void IQueryPlanStep::Serialization::writeColumnName(const String & name) const
{
    if (for_cache_key)
        writeCacheKeyColumnName(name, input_header, out);
    else
        writeStringBinary(name, out);
}

}
