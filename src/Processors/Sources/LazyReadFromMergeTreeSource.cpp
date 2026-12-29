#include <Processors/Sources/LazyReadFromMergeTreeSource.h>
#include <Processors/QueryPlan/LazilyReadFromMergeTree.h>
#include <Processors/QueryPlan/UncompressedCacheUtils.h>
#include <IO/UncompressedCache.h>
#include <Storages/MergeTree/MergeTreeReadPoolInOrder.h>
#include <Processors/Transforms/LazyMaterializingTransform.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/MergeTree/MergeTreeSelectAlgorithms.h>
#include <Storages/MergeTree/MergeTreeSelectProcessor.h>
#include <Storages/MergeTree/MergeTreeSource.h>
#include <Storages/MergeTree/MergeTreeReadTask.h>
#include <Storages/StorageSnapshot.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 preferred_block_size_bytes;
    extern const SettingsUInt64 preferred_max_column_in_block_size_bytes;
    extern const SettingsUInt64 max_streams_for_merge_tree_reading;
    extern const SettingsBool merge_tree_use_const_size_tasks_for_remote_reading;
    extern const SettingsBool use_columns_cache;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


LazyReadFromMergeTreeSource::LazyReadFromMergeTreeSource(
    SharedHeader header,
    size_t max_block_size_,
    size_t max_threads_,
    size_t min_marks_for_concurrent_read_,
    ExpressionActionsSettings actions_settings_,
    MergeTreeReaderSettings reader_settings_,
    MergeTreeData::MutationsSnapshotPtr mutations_snapshot_,
    StorageSnapshotPtr storage_snapshot_,
    ContextPtr context_,
    const std::string & log_name_,
    LazyMaterializingRowsPtr lazy_materializing_rows_,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater_)
    : IProcessor({}, {std::move(header)})
    , max_block_size(max_block_size_)
    , max_threads(max_threads_)
    , min_marks_for_concurrent_read(min_marks_for_concurrent_read_)
    , actions_settings(actions_settings_)
    , reader_settings(std::move(reader_settings_))
    , mutations_snapshot(std::move(mutations_snapshot_))
    , storage_snapshot(std::move(storage_snapshot_))
    , context(std::move(context_))
    , log_name(log_name_)
    , lazy_materializing_rows(std::move(lazy_materializing_rows_))
    , updater(std::move(updater_))
{
}

LazyReadFromMergeTreeSource::~LazyReadFromMergeTreeSource() = default;

RangesInDataParts LazyReadFromMergeTreeSource::splitRanges(RangesInDataParts parts_with_ranges, size_t total_marks) const
{
    /// Split ranges to read more concurrently.
    /// We need to keep an order of parts and ranges, but we can read the same part from multiple readers.
    /// Asynchronous readers wait in the IO thread pool, not in a thread, so read with as many streams as a `ReadFromMergeTree` would.
    size_t num_streams = max_threads;
    if (reader_settings.use_asynchronous_read_from_pool && num_streams > 1)
        num_streams = std::max<size_t>(num_streams, context->getSettingsRef()[Setting::max_streams_for_merge_tree_reading]);
    const size_t marks_per_stream = total_marks / std::max<size_t>(num_streams, 1) + 1;

    RangesInDataParts split_parts_and_ranges;

    for (auto & part : parts_with_ranges)
    {
        size_t marks = part.getMarksCount();
        while (!part.ranges.empty())
        {
            if (marks <= marks_per_stream)
            {
                split_parts_and_ranges.emplace_back(
                    part.data_part,
                    part.parent_part,
                    part.part_index_in_query,
                    part.part_starting_offset_in_query,
                    std::move(part.ranges),
                    part.read_hints);

                break;
            }

            MarkRanges ranges;
            size_t added_marks = 0;
            while (added_marks < marks_per_stream && !part.ranges.empty())
            {
                size_t range_marks = part.ranges.front().getNumberOfMarks();

                /// It's not clear if we should respect min_marks_for_concurrent_read here.

                bool split_range =
                    range_marks + added_marks > marks_per_stream  /// range overflows limit
                    && range_marks >= 2 * min_marks_for_concurrent_read /// range is big enough for 2 concurrent reads
                    && (range_marks + added_marks - marks_per_stream) > min_marks_for_concurrent_read; /// what's rest is big enough for concurrent read

                if (split_range)
                {
                    size_t num_marks_to_split = marks_per_stream - added_marks;
                    num_marks_to_split = std::max(num_marks_to_split, min_marks_for_concurrent_read);
                    num_marks_to_split = std::min(num_marks_to_split, range_marks - min_marks_for_concurrent_read);

                    size_t split = part.ranges.front().begin + num_marks_to_split;
                    ranges.emplace_back(part.ranges.front().begin, split);
                    part.ranges.front().begin = split;
                }
                else
                {
                    ranges.emplace_back(std::move(part.ranges.front()));
                    part.ranges.pop_front();
                }

                auto added = ranges.back().getNumberOfMarks();
                added_marks += added;
                marks -= added;
            }

            split_parts_and_ranges.emplace_back(
                part.data_part,
                part.parent_part,
                part.part_index_in_query,
                part.part_starting_offset_in_query,
                std::move(ranges),
                part.read_hints);
        }
    }

    return split_parts_and_ranges;
}

IProcessor::Status LazyReadFromMergeTreeSource::prepare(const UpdatedInputPorts & updated_input_ports, const UpdatedOutputPorts & /*updated_output_ports*/)
{
    auto & output = outputs.front();
    if (output.isFinished())
    {
        for (auto & input : inputs)
            input.close();
        return Status::Finished;
    }

    /// Here we reading inputs as long as they are ready, to parallelize reading.
    /// But the chunks should be processed in the order of parts and ranges.
    /// So we keep the chunks in the list to keep the order.
    /// It is done before checking the output: an updated port is reported only once, and a reader whose chunk
    /// is left in its port does not read further until its turn in the loop below.
    if (!lazy_materializing_rows && next_input_to_process != inputs.end())
    {
        for (const auto * input_port : updated_input_ports)
        {
            const auto input_num = input_port_to_index.at(input_port);
            auto & input = *const_cast<InputPort *>(input_port);
            if (!input.isFinished() && input.hasData())
            {
                auto chunk = input.pull();
                chunks[input_num].emplace_back(std::move(chunk));
            }
        }
    }

    if (!output.canPush())
        return Status::PortFull;

    if (lazy_materializing_rows)
        return Status::UpdatePipeline;

    while (next_input_to_process != inputs.end())
    {
        auto & input = *next_input_to_process;
        auto & lst = chunks[next_chunk_to_process];

        if (!lst.empty())
        {
            output.push(std::move(lst.front()));
            lst.pop_front();
            return Status::PortFull;
        }

        if (input.isFinished())
        {
            next_input_to_process++;
            next_chunk_to_process++;
            continue;
        }

        if (!input.hasData())
            return Status::NeedData;

        auto chunk = input.pull();
        lst.emplace_back(std::move(chunk));
        output.push(std::move(lst.front()));
        lst.pop_front();
        return Status::PortFull;
    }

    output.finish();
    return Status::Finished;
}

void LazyReadFromMergeTreeSource::updatePipeline(PipelineUpdate & update)
{
    if (!lazy_materializing_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "LazyReadFromMergeTreeSource: No lazy materializing rows");
    auto & processors = update.to_add;
    processors = buildReaders();
    lazy_materializing_rows.reset();
    for (auto & processor : processors)
    {
        auto & output = processor->getOutputs().front();
        inputs.emplace_back(output.getHeader(), this);
        connect(output, inputs.back());
        inputs.back().setNeeded();
        input_port_to_index[&inputs.back()] = input_port_to_index.size();
    }

    next_input_to_process = inputs.begin();
    chunks.resize(processors.size());
}

Processors LazyReadFromMergeTreeSource::buildReaders()
{
    const auto & ctx_settings = context->getSettingsRef();
    const auto & parts = lazy_materializing_rows->ranges_in_data_parts;
    size_t sum_marks = parts.getMarksCountAllParts();

    /// Resolve the automatic uncompressed-cache decision against the actual second-phase read set.
    /// Deciding it earlier (in `keepOnlyRequiredColumnsAndCreateLazyReadStep`) would use the pre-limit
    /// scan, which can exceed the cache thresholds even when the lazy phase reads only a small local
    /// payload set. An explicit `use_uncompressed_cache` override is still honored inside the resolver.
    /// The remote-parts bit, in contrast, must cover the whole query: `filterRangesAndFillRows` drops
    /// parts with no surviving rows, so a mixed local + remote first phase can leave only local parts
    /// here. Such a read stays opt-in, hence `any_source_parts_on_remote_disk` from the first phase.
    bool use_uncompressed_cache = false;
    if (!parts.empty())
    {
        const auto uncompressed_cache = context->getUncompressedCache();
        const bool has_uncompressed_cache = uncompressed_cache && uncompressed_cache->maxSizeInBytes() > 0;
        use_uncompressed_cache = resolveUseUncompressedCacheForMergeTreeRead(
            parts,
            sum_marks,
            ctx_settings,
            *parts.front().data_part->storage.getSettings(),
            has_uncompressed_cache,
            lazy_materializing_rows->any_source_parts_on_remote_disk);
    }

    MergeTreeReadTask::BlockSizeParams block_size{
        .max_block_size_rows = max_block_size,
        .preferred_block_size_bytes = ctx_settings[Setting::preferred_block_size_bytes],
        .preferred_max_column_in_block_size_bytes = ctx_settings[Setting::preferred_max_column_in_block_size_bytes]};

    auto ranges_in_data_parts = splitRanges(std::move(lazy_materializing_rows->ranges_in_data_parts), sum_marks);
    /// Why this is needed?
    VirtualFields shared_virtual_fields;
    shared_virtual_fields.emplace("_sample_factor", 1.0);

    /// The parts of a projection, which the main read was served some of its parts from, are read with the snapshot of that
    /// read, which has the metadata of the projection, so each such snapshot has a pool of its own, and the table has one. The
    /// readers still follow the order of the parts, which is the order of the rows.
    struct Group
    {
        StorageSnapshotPtr snapshot;
        RangesInDataParts parts;
        std::shared_ptr<MergeTreeReadPoolInOrder> pool;
    };
    VectorWithMemoryTracking<Group> groups;
    UnorderedMapWithMemoryTracking<const StorageSnapshot *, size_t> group_of_snapshot;
    VectorWithMemoryTracking<std::pair<size_t, size_t>> group_and_index_of_part;
    for (auto & part : ranges_in_data_parts)
    {
        StorageSnapshotPtr part_snapshot = storage_snapshot;
        if (part.data_part->isProjectionPart())
        {
            const auto it = lazy_materializing_rows->snapshots_of_projection_parts.find(part.part_index_in_query);
            if (it == lazy_materializing_rows->snapshots_of_projection_parts.end())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The projection part {} of the part {} is read lazily without its snapshot",
                    part.data_part->name, part.parent_part ? part.parent_part->name : "");
            part_snapshot = it->second;
        }

        const auto [it, inserted] = group_of_snapshot.try_emplace(part_snapshot.get(), groups.size());
        if (inserted)
            groups.push_back({.snapshot = part_snapshot, .parts = {}, .pool = {}});

        auto & group = groups[it->second];
        group_and_index_of_part.emplace_back(it->second, group.parts.size());
        group.parts.push_back(std::move(part));
    }

    for (auto & group : groups)
    {
        /// As the projection was read in the main branch, without the mutations of the table.
        auto group_mutations_snapshot = group.snapshot == storage_snapshot ? mutations_snapshot : mutations_snapshot->cloneEmpty();

        const size_t group_marks = group.parts.getMarksCountAllParts();
        MergeTreeReadPoolBase::PoolSettings pool_settings{
            .threads = max_threads,
            .sum_marks = group_marks,
            .min_marks_for_concurrent_read = min_marks_for_concurrent_read,
            .preferred_block_size_bytes = ctx_settings[Setting::preferred_block_size_bytes],
            .use_uncompressed_cache = use_uncompressed_cache,
            .use_columns_cache = ctx_settings[Setting::use_columns_cache],
            .use_const_size_tasks_for_remote_reading = ctx_settings[Setting::merge_tree_use_const_size_tasks_for_remote_reading],
            .total_query_nodes = 1,
        };

        /// Lazy materialization reads a precomputed set of rows — no filter is applied here,
        /// so the number of rows is a hard upper bound. Treat it as a hard limit.
        const bool has_hard_limit_below_one_block = group.parts.getRowsCountAllParts() < block_size.max_block_size_rows;

        group.pool = std::make_shared<MergeTreeReadPoolInOrder>(
            has_hard_limit_below_one_block,
            /* has_soft_limit_below_one_block */ false,
            MergeTreeReadType::InOrder,
            group.parts,
            group_mutations_snapshot,
            shared_virtual_fields,
            /*index_read_tasks*/ IndexReadTasks{},
            group.snapshot,
            /* row_level_filter */ nullptr,
            /* prewhere_info */ nullptr,
            actions_settings,
            reader_settings,
            outputs.front().getHeader().getNames(),
            pool_settings,
            block_size,
            context,
            updater);
    }

    Processors processors;
    for (const auto & [group_index, index_in_group] : group_and_index_of_part)
    {
        const auto & group = groups[group_index];
        UInt64 total_rows = group.parts[index_in_group].getRowsCount();

        MergeTreeSelectAlgorithmPtr algorithm = std::make_unique<MergeTreeInOrderSelectAlgorithm>(index_in_group);

        auto processor = std::make_unique<MergeTreeSelectProcessor>(
            group.pool,
            std::move(algorithm),
            nullptr,
            nullptr,
            /*index_read_tasks*/ IndexReadTasks{},
            actions_settings,
            reader_settings,
            /*index_build_context*/ nullptr,
            lazy_materializing_rows);

        const bool reads_counted_rows = processor->readsCountedRows();
        auto source = std::make_shared<MergeTreeSource>(std::move(processor), log_name);
        source->keepReadingOnPartialResult();
        if (!reads_counted_rows)
            source->addTotalRowsApprox(total_rows);

        processors.emplace_back(std::move(source));
    }
    return processors;
}

}
