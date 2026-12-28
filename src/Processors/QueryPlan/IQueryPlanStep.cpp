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
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NestedUtils.h>
#include <Functions/FunctionFactory.h>
#include <Functions/array/has.h>
#include <Interpreters/ActionsDAG.h>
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
    ActionsDAG & dag, const VectorWithMemoryTracking<InputColumnUsage> & usages, const Block & old_header, const PrunedInput & pruned)
{
    VectorWithMemoryTracking<bool> kept(old_header.columns(), true);
    for (size_t position : pruned.dropped_positions)
        kept.at(position) = false;

    const auto header_columns = mapHeaderColumnsToInputs(dag.getInputs(), old_header);

    /// Inputs are paired with header columns by name, in order, so a new input consumes the first column of its name that
    /// no input reads. A column that passes through before it would be consumed in its place.
    UnorderedSetWithMemoryTracking<std::string_view> passthrough_names;
    const auto consume = [&](ColumnsWithTypeAndName & to_consume, const ColumnWithTypeAndName & column)
    {
        if (passthrough_names.contains(column.name))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Cannot consume column {}: a column of the same name passes through before it", column.name);
        to_consume.push_back(column);
    };

    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> kept_inputs;
    ColumnsWithTypeAndName to_consume;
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
            kept_inputs.insert(dag.getInputs()[header_columns.read_by[position]]);
        else if (usage == InputColumnUsage::PassesThroughDropped)
            consume(to_consume, old_header.getByPosition(position));
        else
            passthrough_names.insert(old_header.getByPosition(position).name);
    }

    const size_t kept_count = old_header.columns() - pruned.dropped_positions.size();
    for (size_t position = kept_count; position < pruned.header->columns(); ++position)
        consume(to_consume, pruned.header->getByPosition(position));

    /// `removeUnusedActions` folds constants too, but reports only the removed nodes.
    bool changed = dag.hasNodesToFold();
    changed |= dag.removeUnusedActions(kept_inputs);
    for (const auto & column : to_consume)
        dag.addInput(column.name, column.type);

    return changed || !to_consume.empty();
}

namespace
{

enum class SubcolumnRewriteKind : uint8_t
{
    Direct,        /// `getSubcolumn`, `arrayElement`, `mapKeys`, `mapValues`, `length`
    EqualsZero,    /// `empty(map)` -> `equals(map.size0, 0::UInt64)`
    NotEqualsZero, /// `notEmpty(map)` -> `notEquals(map.size0, 0::UInt64)`
    Has,           /// `mapContainsKey`, `mapContainsValue`, `has` -> `has(subcolumn, needle)`
    NotHas,        /// `notHas` -> `notHas(subcolumn, needle)`
};

struct SubcolumnOfInput
{
    const ActionsDAG::Node * input;
    String subcolumn;
    SubcolumnRewriteKind kind = SubcolumnRewriteKind::Direct;
};

/// If `node` reads only one subcolumn of its first input (`getSubcolumn(input, 'name')` or a `Map`
/// function such as `arrayElement(m, const_key)`, `mapKeys`, `mapValues`, `length`, `empty`,
/// `notEmpty`, `mapContainsKey`, `mapContainsValue`, `has`, `notHas`), returns that input, the
/// subcolumn name, and how to rebuild `node` from the subcolumn input.
std::optional<SubcolumnOfInput> tryGetSubcolumnOfInput(const ActionsDAG::Node & node)
{
    if (node.type != ActionsDAG::ActionType::FUNCTION || !node.function_base || node.children.empty())
        return {};

    const auto & func_name = node.function_base->getName();
    const auto * input = node.children.at(0)->getWithoutAlias();
    if (input->type != ActionsDAG::ActionType::INPUT)
        return {};

    if (func_name == "getSubcolumn")
    {
        if (node.children.size() != 2)
            return {};
        const auto * key_node = node.children.at(1)->getWithoutAlias();
        if (!key_node->column)
            return {};
        return SubcolumnOfInput{input, String(key_node->column->getDataAt(0)), SubcolumnRewriteKind::Direct};
    }

    const auto * map_type = typeid_cast<const DataTypeMap *>(input->result_type.get());
    if (!map_type)
        return {};

    if (node.children.size() == 1)
    {
        if (func_name == "mapKeys")
            return SubcolumnOfInput{input, "keys", SubcolumnRewriteKind::Direct};
        if (func_name == "mapValues")
            return SubcolumnOfInput{input, "values", SubcolumnRewriteKind::Direct};
        if (func_name == "length")
            return SubcolumnOfInput{input, "size0", SubcolumnRewriteKind::Direct};
        if (func_name == "empty")
            return SubcolumnOfInput{input, "size0", SubcolumnRewriteKind::EqualsZero};
        if (func_name == "notEmpty")
            return SubcolumnOfInput{input, "size0", SubcolumnRewriteKind::NotEqualsZero};
        return {};
    }

    if (node.children.size() == 2)
    {
        if (func_name == "arrayElement")
        {
            const auto * key_node = node.children.at(1)->getWithoutAlias();
            const auto * const_key = key_node->column ? typeid_cast<const ColumnConst *>(key_node->column.get()) : nullptr;
            if (!const_key)
                return {};
            if (auto subcolumn = map_type->tryGetKeySubcolumnName(const_key->getField(), key_node->result_type.get()))
                return SubcolumnOfInput{input, std::move(*subcolumn), SubcolumnRewriteKind::Direct};
            return {};
        }
        if (func_name == "mapContainsKey")
            return SubcolumnOfInput{input, "keys", SubcolumnRewriteKind::Has};
        if (func_name == "mapContainsValue")
            return SubcolumnOfInput{input, "values", SubcolumnRewriteKind::Has};
        /// `has`/`notHas` on `Map` strip `LowCardinality` before comparing keys, whereas the `Array` path
        /// uses dictionary lookup (`FunctionToSubcolumnsPass::optimizeFunctionHasForMap`).
        if ((func_name == "has" || func_name == "notHas") && !WhichDataType(map_type->getKeyType()).isLowCardinality())
            return SubcolumnOfInput{input, "keys", func_name == "has" ? SubcolumnRewriteKind::Has : SubcolumnRewriteKind::NotHas};
    }

    return {};
}

const ActionsDAG::Node & buildSubcolumnReplacement(
    ActionsDAG & dag,
    const ActionsDAG::Node & node,
    const ActionsDAG::Node & source,
    SubcolumnRewriteKind kind,
    const ActionsDAG::Node *& zero_node)
{
    const ActionsDAG::Node * replacement = &source;
    switch (kind)
    {
        case SubcolumnRewriteKind::Direct:
            break;
        case SubcolumnRewriteKind::EqualsZero:
        case SubcolumnRewriteKind::NotEqualsZero:
        {
            if (!zero_node)
            {
                auto zero_type = make_intrusive<DataTypeUInt64>();
                auto zero_column = zero_type->createColumnConst(0, UInt64(0));
                zero_node = &dag.addColumn(std::move(zero_column), std::move(zero_type), "0_UInt64");
            }
            const auto * func_name = kind == SubcolumnRewriteKind::EqualsZero ? "equals" : "notEquals";
            replacement = &dag.addFunction(FunctionFactory::instance().get(func_name, nullptr), {&source, zero_node}, {});
            break;
        }
        case SubcolumnRewriteKind::Has:
            replacement = &dag.addFunction(createInternalFunctionHasOverloadResolver(), {&source, node.children.at(1)}, {});
            break;
        case SubcolumnRewriteKind::NotHas:
            replacement = &dag.addFunction(FunctionFactory::instance().get("notHas", nullptr), {&source, node.children.at(1)}, {});
            break;
    }

    if (!replacement->result_type->equals(*node.result_type))
        replacement = &dag.addCast(*replacement, node.result_type, {}, nullptr);
    return *replacement;
}

}

IQueryPlanStep::ColumnsToSubcolumns
IQueryPlanStep::getSubcolumnsNeededOfInputs(const ActionsDAG & dag, const Block & input_header, const ColumnsToSubcolumns & needed)
{
    UnorderedMapWithMemoryTracking<const ActionsDAG::Node *, NameOrderedSet> subcolumns;
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> needed_whole;

    /// a subcolumn of an output is named <output>.<subcolumn>, the output stays whole if that name is taken
    NameSet names;
    const auto has_free_names = [&](const String & output, const NameOrderedSet & output_subcolumns)
    {
        if (names.empty())
            names = dag.updateHeader(input_header).getNames() | std::ranges::to<NameSet>();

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
        {
            subcolumns[subcolumn->input].insert(subcolumn->subcolumn);
            for (size_t i = 1; i < node.children.size(); ++i)
                needed_whole.insert(node.children[i]->getWithoutAlias());
        }
        else
            needed_whole.insert_range(node.children | std::views::transform(&ActionsDAG::Node::getWithoutAlias));
    }

    /// the output header is the dag outputs, then the columns that pass by
    ColumnsToSubcolumns result;
    const auto header_columns = mapHeaderColumnsToInputs(dag.getInputs(), input_header);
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
    ActionsDAG & dag, const Block & input_header, const ColumnsToSubcolumns & needed, const ReplacedColumns & replaced)
{
    if (replaced.empty())
        return {};

    /// outputs with their positions in the output header
    VectorWithMemoryTracking<std::pair<const ActionsDAG::Node *, size_t>> outputs;
    for (const auto * output : dag.getOutputs())
        outputs.emplace_back(output, outputs.size());

    /// inputs that stay, and passing columns the dag has to read now
    UnorderedSetWithMemoryTracking<const ActionsDAG::Node *> inputs;
    ActionsDAG::NodeRawConstPtrs read_now;
    MapWithMemoryTracking<std::pair<const ActionsDAG::Node *, String>, const ActionsDAG::Node *> subcolumn_inputs;

    const auto header_columns = mapHeaderColumnsToInputs(dag.getInputs(), input_header);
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
            if (input)
                inputs.insert(input);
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
            /// the expression may read the subcolumn already
            const auto existing = std::ranges::find(dag.getInputs(), name, &ActionsDAG::Node::result_name);
            const bool is_read = existing != dag.getInputs().end();
            const auto * subcolumn_input = is_read ? *existing : &dag.addInput(name, column.type->getSubcolumnType(subcolumn));
            if (!is_read && input_header.has(name))
                read_now.push_back(subcolumn_input);

            subcolumn_inputs.emplace(std::pair{input, subcolumn}, subcolumn_input);
            inputs.insert(subcolumn_input);
        }
    }

    struct PendingReplacement
    {
        const ActionsDAG::Node * node;
        const ActionsDAG::Node * source;
        SubcolumnRewriteKind kind;
    };
    VectorWithMemoryTracking<PendingReplacement> replacements;
    for (const auto & node : dag.getNodes())
        if (const auto subcolumn = tryGetSubcolumnOfInput(node))
            if (const auto it = subcolumn_inputs.find({subcolumn->input, subcolumn->subcolumn}); it != subcolumn_inputs.end())
                replacements.push_back({&node, it->second, subcolumn->kind});

    const ActionsDAG::Node * zero_node = nullptr;
    for (const auto & [node, source, kind] : replacements)
        dag.replaceWithAlias(node, buildSubcolumnReplacement(dag, *node, *source, kind, zero_node));

    ReplacedColumns result;
    ActionsDAG::NodeRawConstPtrs new_outputs;
    for (const auto & [output, position] : outputs)
    {
        const auto * source = output->getWithoutAlias();
        if (source->type != ActionsDAG::ActionType::INPUT || inputs.contains(source))
        {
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

    /// a column that used to pass by must stay in the header
    new_outputs.append_range(read_now);
    dag.getOutputs() = std::move(new_outputs);
    dag.removeUnusedActions(inputs);
    return result;
}

IQueryPlanStep::ReplacedColumns IQueryPlanStep::replaceColumnsWithSubcolumns(
    const ColumnsToSubcolumns & /*needed*/, const VectorWithMemoryTracking<ReplacedColumns> & replaced)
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
