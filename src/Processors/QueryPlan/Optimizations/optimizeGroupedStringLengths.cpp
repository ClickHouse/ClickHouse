#include <Processors/QueryPlan/Optimizations/optimizeGroupedStringLengths.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/Optimizations/projectionsCommon.h>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnAggregateFunction.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/NamesAndTypes.h>
#include <Core/Settings.h>
#include <DataTypes/Serializations/SerializationString.h>
#include <DataTypes/Serializations/SerializationStringGranule.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/ISource.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/ReadFromMergeTree.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeReaderStream.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/extractStringRangeFilters.h>
#include <Storages/getEffectiveRowPolicyFilter.h>

#include <algorithm>
#include <atomic>
#include <optional>

namespace DB
{
namespace Setting
{
    extern const SettingsBool serialize_query_plan;
}
namespace MergeTreeSetting
{
    extern const MergeTreeSettingsUInt64 max_concurrent_queries;
    extern const MergeTreeSettingsUInt64 min_marks_to_honor_max_concurrent_queries;
}
}

namespace DB::QueryPlanOptimizations
{
namespace
{

struct LengthQuery
{
    NameAndTypePair key;
    String column;
    bool nonempty_only;
};

std::optional<LengthQuery> matchLengthQuery(QueryPlan::Node & input, const AggregatingStep & aggregation, const ReadFromMergeTree & read)
{
    const auto & params = aggregation.getParams();
    const auto & metadata = *read.getStorageMetadata();
    const auto & pk = metadata.getPrimaryKey();
    if (params.keys.size() != 1 || pk.column_names.empty() || !WhichDataType(pk.data_types.front()).isNativeInteger())
        return {};

    if (std::ranges::none_of(*read.getOutputHeader(), [](const auto & column) { return column.name.ends_with(".size"); }))
        return {};

    const auto & header = *aggregation.getInputHeaders().front();
    const auto & key = header.getByName(params.keys.front());
    if (!key.type->equals(*pk.data_types.front()))
        return {};

    String argument;
    for (const auto & aggregate : params.aggregates)
    {
        const auto & name = aggregate.function->getName();
        if (!aggregate.parameters.empty())
            return {};
        if (name == "count" && aggregate.argument_names.empty())
            continue;
        if ((name != "sum" && name != "avg" && name != "sumCount") || aggregate.argument_names.size() != 1)
            return {};
        if (!argument.empty() && argument != aggregate.argument_names.front())
            return {};
        argument = aggregate.argument_names.front();
    }
    if (argument.empty() || !isUInt64(header.getByName(argument).type))
        return {};

    const auto & key_name = pk.column_names.front();
    const auto * key_expression = pk.expression->getActionsDAG().findInOutputs(key_name).getWithoutAlias();
    if (key_expression->type != ActionsDAG::ActionType::INPUT || key_expression->result_name != key_name)
        return {};

    QueryDAG query;
    if (!query.build(input))
        return {};

    if (query.dag)
    {
        const auto * key_output = query.dag->tryFindInOutputs(key.name);
        const auto * size_output = query.dag->tryFindInOutputs(argument);
        if (!key_output || !size_output)
            return {};

        const auto * key_input = key_output->getWithoutAlias();
        const auto * size_input = size_output->getWithoutAlias();
        if (key_input->type != ActionsDAG::ActionType::INPUT || key_input->result_name != key_name
            || size_input->type != ActionsDAG::ActionType::INPUT)
            return {};

        argument = size_input->result_name;
        if (query.filter_node)
        {
            const auto predicate = extractStringSizePredicate(*query.filter_node->getWithoutAlias(), *size_input);
            if (!predicate || !predicate->testsEmptiness() || predicate->classify(0))
                return {};
        }
    }
    else if (key.name != key_name)
        return {};

    const auto size_column = metadata.getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, argument);
    if (!size_column || !isString(size_column->getTypeInStorage()) || size_column->getSubcolumnName() != "size")
        return {};

    return LengthQuery{{key_name, key.type}, size_column->getNameInStorage(), query.filter_node != nullptr};
}

bool canReadGranuleTotals(const ReadFromMergeTree & read)
{
    const auto & context = read.getContext();
    if (read.readsProjectionParts() || read.isParallelReadingEnabled() || read.isParallelReadingFromReplicas()
        || context->getCurrentTransaction() || context->getSettingsRef()[Setting::serialize_query_plan])
        return false;

    if (read.getRowLevelFilter() || !read.getStorageID().hasDatabase() || getEffectiveRowPolicyFilter(read.getMergeTreeData(), context)
        || read.getMergeTreeData().hasEnabledMaskingPolicies(context))
        return false;

    /// Query admission uses the number of selected marks before the split.
    const auto table_settings = read.getMergeTreeData().getSettings();
    if ((*table_settings)[MergeTreeSetting::max_concurrent_queries]
        && (*table_settings)[MergeTreeSetting::min_marks_to_honor_max_concurrent_queries])
        return false;

    return !read.getMutationsSnapshot()->hasMetadataMutations();
}

struct LengthPart
{
    LengthPart(DataPartPtr data_part_, ColumnPtr keys_, String layout_, const MergeTreeReaderSettings & settings)
        : data_part(std::move(data_part_))
        , keys(std::move(keys_))
        , layout(std::move(layout_))
        , layout_size(data_part->getFileSizeOrZero(layout + IMergeTreeDataPart::DATA_FILE_EXTENSION))
    {
        const auto & info = data_part->index_granularity_info;
        marks = std::make_shared<MergeTreeMarksLoader>(
            std::make_shared<LoadedMergeTreeDataPartInfoForReader>(data_part, nullptr),
            data_part->storage.getContext()->getMarkCache().get(),
            info.getMarksFilePath(layout), data_part->getMarksCount(), info, settings.save_marks_in_cache,
            settings.read_settings, nullptr, 1, settings.use_streaming_marks_compression);
    }

    [[nodiscard]] MergeTreeReaderStreamSingleColumn openLayout(const MarkRanges & ranges, const MergeTreeReaderSettings & settings) const
    {
        return MergeTreeReaderStreamSingleColumn(
            data_part->getDataPartStoragePtr(), layout, IMergeTreeDataPart::DATA_FILE_EXTENSION,
            data_part->getMarksCount(), ranges, settings, nullptr, layout_size, marks,
            ReadBufferFromFileBase::ProfileCallback{}, CLOCK_MONOTONIC_COARSE);
    }

    DataPartPtr data_part;
    ColumnPtr keys;

private:
    String layout;
    size_t layout_size;
    MergeTreeMarksLoaderPtr marks;
};

struct LengthTask
{
    size_t part_index;
    MarkRanges ranges;
};

using LengthTasks = VectorWithMemoryTracking<LengthTask>;

struct LengthRead
{
    LengthRead(const ReadFromMergeTree & reading, bool nonempty_only_)
        : storage(reading.getMergeTreeData().shared_from_this())
        , settings(reading.getReaderSettings())
        , nonempty_only(nonempty_only_)
    {
    }

    /// The parts refer to their storage, so it must outlive them.
    const ConstStoragePtr storage;
    const MergeTreeReaderSettings settings;
    const bool nonempty_only;
    VectorWithMemoryTracking<LengthPart> parts;
    LengthTasks tasks;
    std::atomic<size_t> next_task{0};
};

class StringLengthSource final : public ISource
{
public:
    StringLengthSource(SharedHeader header, std::shared_ptr<LengthRead> read_)
        : ISource(std::move(header), /*enable_auto_progress=*/ false), read(std::move(read_)) {}

    String getName() const override { return "StringLengthSource"; }

private:
    std::shared_ptr<LengthRead> read;

    Chunk generate() override
    {
        while (!isCancelled())
        {
            const size_t task_index = read->next_task.fetch_add(1, std::memory_order_relaxed);
            if (task_index >= read->tasks.size())
                break;

            const auto & task = read->tasks[task_index];
            const auto & part = read->parts[task.part_index];
            const auto & granularity = *part.data_part->index_granularity;
            auto stream = part.openLayout(task.ranges, read->settings);
            stream.adjustRightMark(task.ranges.back().end);
            auto columns = output.getHeader().cloneEmptyColumns();
            size_t rows = 0;
            for (const auto & range : task.ranges)
            {
                UInt64 bytes = 0;
                UInt64 count = 0;
                for (size_t mark = range.begin; mark < range.end; ++mark)
                {
                    stream.seekToMark(mark);
                    const auto mark_rows = granularity.getMarkRows(mark);
                    const auto totals = StringGranules::readLengthTotals(*stream.getDataBuffer(), mark_rows);
                    bytes += totals.bytes;
                    count += read->nonempty_only ? totals.nonempty : mark_rows;
                    rows += mark_rows;
                }

                if (!count)
                    continue;
                columns.front()->insertFrom(*part.keys, range.begin);
                for (size_t i = 1; i < columns.size(); ++i)
                {
                    auto & states = assert_cast<ColumnAggregateFunction &>(*columns[i]);
                    states.insertDefault();
                    states.getAggregateFunction()->setSumAndCount(states.getData().back(), Field(bytes), count);
                }
            }

            progress(rows, stream.getDataBuffer()->count());
            const size_t groups = columns.front()->size();
            if (groups)
                return Chunk(std::move(columns), groups);
        }
        return {};
    }
};

/// If two adjacent marks start with the same leading primary key, every row between them
/// has that key. Leave the end of each range with the ordinary reader.
std::optional<MarkRanges> splitRanges(const MarkRanges & ranges, const IColumn & keys, size_t part_index, LengthTasks & tasks)
{
    constexpr size_t marks_per_task = 128;
    const size_t initial_task_count = tasks.size();
    size_t task_marks = 0;
    MarkRanges remaining;
    for (const auto & range : ranges)
    {
        size_t scan_begin = range.begin;
        for (size_t mark = range.begin; mark + 1 < range.end; ++mark)
        {
            if (keys.compareAt(mark, mark + 1, keys, 1) != 0)
                continue;
            if (scan_begin < mark)
                remaining.emplace_back(scan_begin, mark);

            if (!task_marks)
                tasks.push_back({part_index, {}});
            auto & groups = tasks.back().ranges;
            if (!groups.empty() && groups.back().end == mark)
                ++groups.back().end;
            else
                groups.emplace_back(mark, mark + 1);

            if (++task_marks == marks_per_task)
                task_marks = 0;
            scan_begin = mark + 1;
        }
        remaining.emplace_back(scan_begin, range.end);
    }
    if (tasks.size() == initial_task_count)
        return {};
    return remaining;
}

ReadFromMergeTree::ProjectionStat prepareLengthRead(
    ReadFromMergeTree::AnalysisResult & analysis, LengthRead & read, const LengthQuery & query)
{
    ReadFromMergeTree::ProjectionStat stat;
    for (auto & part_ranges : analysis.parts_with_ranges)
    {
        const auto & part = part_ranges.data_part;
        if (!isWidePart(part) || part->hasLightweightDelete() || part->isProjectionPart())
            continue;

        const auto serialization = part->tryGetSerialization(query.column);
        const auto * string_serialization = typeid_cast<const SerializationString *>(serialization.get());
        if (!string_serialization || !string_serialization->usesAdaptiveSerialization())
            continue;

        if (part->tryGetColumn(query.key.name) != query.key)
            continue;
        auto layout = IMergeTreeDataPart::getStreamNameForColumn(
            query.column, {{ISerialization::Substream::StringLayout}}, IMergeTreeDataPart::DATA_FILE_EXTENSION,
            part->checksums, part->storage.getSettings());
        if (!layout)
            continue;

        const auto index = part->getIndex();
        chassert(index && !index->empty() && index->front());
        auto remaining = splitRanges(part_ranges.ranges, *index->front(), read.parts.size(), read.tasks);
        if (!remaining)
            continue;

        read.parts.emplace_back(part, index->front(), std::move(*layout), read.settings);
        stat.selected_marks += part_ranges.getMarksCount() - remaining->getNumberOfMarks();
        stat.selected_rows += part_ranges.getRowsCount() - part->index_granularity->getRowsCountInRanges(*remaining);
        analysis.selected_ranges -= part_ranges.ranges.size();
        analysis.selected_ranges += remaining->size();
        part_ranges.ranges = std::move(*remaining);
    }
    analysis.selected_marks -= stat.selected_marks;
    analysis.selected_rows -= stat.selected_rows;
    stat.selected_parts = read.parts.size();
    for (const auto & task : read.tasks)
        stat.selected_ranges += task.ranges.size();
    return stat;
}

}

QueryPlanStepPtr tryReadGroupedStringLengths(
    QueryPlan::Node & input,
    const AggregatingStep & aggregation,
    ReadFromMergeTree & reading,
    const QueryPlanOptimizationSettings & settings)
{
    if (settings.make_distributed_plan || settings.enable_parallel_replicas || settings.find_single_node_read)
        return {};
    const auto query = matchLengthQuery(input, aggregation, reading);
    if (!query || !canReadGranuleTotals(reading))
        return {};

    const auto original = reading.getOrCreateAnalyzedResult();
    if (!original->isUsable() || original->read_type != ReadFromMergeTree::ReadType::Default || !original->split_parts.streams.empty()
        || original->has_exact_ranges || original->sampling.use_sampling)
        return {};

    auto analysis = std::make_shared<ReadFromMergeTree::AnalysisResult>(*original);
    auto read = std::make_shared<LengthRead>(reading, query->nonempty_only);
    auto stat = prepareLengthRead(*analysis, *read, *query);
    if (!stat.selected_marks)
        return {};

    auto header = std::make_shared<const Block>(aggregation.getParams().getHeader(*aggregation.getInputHeaders().front(), false));
    Pipes pipes;
    const size_t streams = std::min(reading.getNumStreams(), read->tasks.size());
    pipes.reserve(streams);
    for (size_t i = 0; i < streams; ++i)
    {
        auto source = std::make_shared<StringLengthSource>(header, read);
        source->setStorageLimits(reading.getQueryInfo().storage_limits);
        if (!i)
            source->addTotalRowsApprox(stat.selected_rows);
        pipes.emplace_back(std::move(source));
    }

    stat.name = STRING_LENGTH_PROJECTION_NAME;
    stat.description = fmt::format("String length totals from {} granules", stat.selected_marks);
    analysis->projection_stats.push_back(std::move(stat));
    auto source = std::make_unique<ReadFromPreparedSource>(Pipe::unitePipes(std::move(pipes)));
    reading.setAnalyzedResult(std::move(analysis));
    return source;
}

}
