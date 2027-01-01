/// The write of a producer's table to disk, and how the merge takes the states of the table's groups. A group
/// becomes a record of its key and its serialized states (see `SpilledGroupRecord`) in the spill stream of its
/// partition, next to the staged records. The producer releases a completed table or empties its active
/// table. The adaptive merge reads the groups back partition by partition, as it reads the staged records.
/// It can deserialize a batch of large states on the pool.

#include <algorithm>
#include <array>
#include <bit>
#include <optional>
#include <utility>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Common/Arena.h>
#include <Common/CacheLine.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/PODArray.h>
#include <Common/ProfileEvents.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/VarInt.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AdaptiveAggregation/ForEachOnPool.h>
#include <Interpreters/AdaptiveAggregation/GroupStatesWriteBuffer.h>
#include <Interpreters/AdaptiveAggregation/SpilledGroupRecord.h>
#include <Interpreters/AdaptiveAggregation/TableCells.h>
#include <Interpreters/Aggregator.h>

namespace ProfileEvents
{
    extern const Event AdaptiveAggregationFrozenTableSpills;
    extern const Event AdaptiveAggregationTableSpills;
    extern const Event AdaptiveAggregationSpilledGroups;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_AGGREGATED_DATA_VARIANT;
}

namespace
{

/// The arena of the states that `Aggregator::mergeSpilledStates` merges away is replaced once it holds this
/// much, so it stays in the cache.
constexpr size_t spilled_states_arena_bytes = 64 << 10;

struct GroupBlock
{
    PaddedPODArray<char> records;
    size_t groups = 0;
    size_t large_state_bytes = 0;

    /// `PaddedPODArray` rounds the allocation up to a power of two after adding the padding.
    /// Reserving that padding within the budget keeps the last record from doubling the allocation.
    static size_t payloadCapacity(size_t budget)
    {
        constexpr size_t padding = decltype(records)::pad_left + decltype(records)::pad_right;
        chassert(std::has_single_bit(budget) && budget > padding);
        return budget - padding;
    }

    char * append(size_t bytes, const SpilledGroupStates & states)
    {
        const size_t offset = records.size();
        records.resize(offset + bytes);
        ++groups;
        large_state_bytes += states.largeStateBytes();
        return records.data() + offset;
    }

    void clear()
    {
        records.clear();
        groups = 0;
        large_state_bytes = 0;
    }
};

}

/// Writes an indexed table one partition at a time. A two-level table has no partition index, so
/// the writer distributes the cells of one bucket among its partitions. `Method` is the two-level method.
template <typename Method>
class Aggregator::TableGroupsWriter
{
public:
    TableGroupsWriter(const Aggregator & aggregator_, AggregatedDataVariants & table_, const AdaptiveAggregationProducer & producer)
        : aggregator(aggregator_)
        , table(table_)
        , layout(producer.session->layout)
        , first_bucket(producer.index * ADAPTIVE_AGGREGATION_NUM_BUCKETS / producer.session->producers)
        , format(aggregator.spilledGroupRecordFormat<Method>())
        , streams(producer.session->spill_streams, table.memoryUsage(), aggregator.params.settings.min_free_disk_space)
        , large_threshold(std::max(table.memoryUsage() / ADAPTIVE_AGGREGATION_NUM_BUCKETS, adaptive_large_states_min_bytes))
        , states_out([this]() -> WriteBuffer & { return startStreamedGroup(*current_group); })
        , blocks(table.hasCellIndex() ? 1 : layout.partitionsPerBucket())
        , block_limit(GroupBlock::payloadCapacity(adaptive_group_buffer_bytes / blocks.size()))
    {
    }

    WrittenGroups write()
    {
        if constexpr (keeps_null_key_slot<Method>)
            writeNullGroup();

        const auto add_group = [&](const auto & key, auto && mapped, size_t hash) { addGroup(key, mapped, hash); };
        if (table.hasCellIndex())
        {
            const auto & index = table.cellIndex();
            const size_t start = layout.firstPartition(first_bucket);
            for (size_t i = 0; i < index.numPartitions(); ++i)
            {
                first_partition = (start + i) % index.numPartitions();
                index.forEachCell<AdaptiveBucketTable<Method>>(first_partition, first_partition + 1, add_group);
                finishRange();
            }
        }
        else
        {
            auto & data = getDataVariant<Method>(table).data;
            for (size_t i = 0; i < ADAPTIVE_AGGREGATION_NUM_BUCKETS; ++i)
            {
                const size_t bucket = (first_bucket + i) % ADAPTIVE_AGGREGATION_NUM_BUCKETS;
                first_partition = layout.firstPartition(bucket);
                forEachBucketCell(data.impls[bucket], add_group);
                finishRange();
            }
        }
        return written;
    }

private:
    using BlockKind = AdaptiveSpillStreams::BlockKind;

    struct Group
    {
        typename AdaptiveBucketTable<Method>::key_type key{};
        AggregateDataPtr mapped = nullptr;
        size_t hash = 0;

        /// What `serializeStates` found out about the states: where they end in `states_out`, and the fields of
        /// `SpilledGroupStates`.
        size_t states_end = 0;
        UInt64 rank = 0;
        bool streamed = false;
        BlockKind kind = BlockKind::Groups;

        /// A standalone block can hold the separate `NULL` group, which has no hash.
        [[nodiscard]] size_t partition(const AdaptivePartitionLayout & partition_layout) const
        {
            return kind == BlockKind::NullGroup ? 0 : partition_layout.partitionOf(hash);
        }
    };

    /// Takes a group of the table into the batch. The states of the groups and the bytes of their string keys lie in
    /// the arenas in the order in which the groups were created, which is unrelated to the order of the cells, so
    /// reading them misses the cache for almost every group. This prefetches both while the walk over the cells
    /// collects the batch.
    template <typename Key, typename Mapped>
    void ALWAYS_INLINE addGroup(const Key & key, [[maybe_unused]] const Mapped & mapped, size_t hash)
    {
        chassert(layout.partitionOf(hash) >= first_partition && layout.partitionOf(hash) < first_partition + blocks.size());
        Group & group = batch[batch_size];
        group.key = key;
        group.hash = hash;
        prefetch(format.keyString(group.key));
        if constexpr (MapAggregationMethod<Method>)
        {
            group.mapped = mapped;
            if (!aggregator.is_simple_count)
                prefetch({mapped, aggregator.total_size_of_aggregate_states});
        }
        ++batch_size;
        if (batch_size == batch.size())
            writeBatch();
    }

    static void ALWAYS_INLINE prefetch(std::string_view bytes)
    {
        for (size_t line = 0; line < std::min(bytes.size(), adaptive_group_write_prefetch_bytes); line += CH_CACHE_LINE_SIZE)
            __builtin_prefetch(bytes.data() + line);
    }

    /// Makes the records of the batch. The states are serialized in a loop of their own: a state can point to more
    /// memory that only its function knows, such as the string of a `min`, and the processor overlaps the misses of
    /// neighboring states only when little work separates them.
    void writeBatch()
    {
        /// Serialized states take memory next to the states themselves, so a batch whose states are big goes in
        /// parts.
        for (size_t first = 0, next = 0; first < batch_size; first = next)
        {
            states_out.clear();
            do
            {
                serializeStates(batch[next]);
                ++next;
            } while (next < batch_size && states_out.size() < adaptive_group_write_batch_bytes);

            size_t states_begin = 0;
            for (size_t i = first; i < next; ++i)
            {
                const Group & group = batch[i];
                const SpilledGroupStates states = statesView(group, states_begin);
                states_begin = group.states_end;

                if (!group.streamed)
                    appendGroup(group, states);
            }
        }
        batch_size = 0;
    }

    void appendGroup(const Group & group, const SpilledGroupStates & states)
    {
        const size_t partition = layout.partitionOf(group.hash);
        auto & block = blocks[partition - first_partition];
        const size_t bytes = format.bytesFor(group.key, states);
        if (block.records.size() + bytes > block_limit) [[unlikely]]
        {
            flushBlock(partition, block);
            if (bytes > block_limit)
            {
                writeSingleGroup(group, states);
                return;
            }
        }

        writeKeyedRecord(block.append(bytes, states), group, states);
    }

    void writeKeyedRecord(char * record, const Group & group, const SpilledGroupStates & states) const
    {
        format.write(record, group.key, group.hash, states);
        const size_t bucket = Method::Data::getBucketFromHash(group.hash);
        chassert(
            !table.isTwoLevel()
            || stagedRecordHash(format, getDataVariant<Method>(table).data.impls[bucket], record, bucket) == group.hash);
    }

    void serializeStates(Group & group)
    {
        if constexpr (MapAggregationMethod<Method>)
        {
            if (format.states_field.with_rank)
                group.rank = getCountState(
                    group.mapped + aggregator.offsets_of_aggregate_states[aggregator.params.bucket_top_k.getAggregateIndex()]);

            current_group = &group;
            states_out.startGroup();
            try
            {
                if (aggregator.is_simple_count)
                    writeVarUInt(getInlineCountState(group.mapped), states_out);
                else
                    aggregator.serializeGroupStates(group.mapped, states_out);
                group.streamed = states_out.finishGroup();
                if (group.streamed)
                {
                    written.bytes += streams.finishStreamedGroup();
                    ++written.groups;
                }
            }
            catch (...)
            {
                streams.failStreamedGroup();
                throw;
            }
        }
        group.states_end = states_out.size();
    }

    /// The `NULL` group, an oversized group and a streamed group's header each occupy a separate
    /// block. Allocating their exact sizes keeps the reusable blocks within budget.
    [[nodiscard]] PaddedPODArray<char> singleGroupRecord(const Group & group, const SpilledGroupStates & states) const
    {
        if (group.kind == BlockKind::NullGroup)
        {
            PaddedPODArray<char> record(format.states_field.bytesFor(states));
            format.states_field.write(record.data(), states);
            return record;
        }

        PaddedPODArray<char> record(format.bytesFor(group.key, states));
        writeKeyedRecord(record.data(), group, states);
        return record;
    }

    /// Only the key and rank fit in the record. The states follow it in the same partition.
    WriteBuffer & startStreamedGroup(const Group & group)
    {
        const auto header = singleGroupRecord(group, {.rank = group.rank, .bytes = {}});
        return streams.startStreamedGroup(group.partition(layout), group.kind, {header.data(), header.size()});
    }

    void writeSingleGroup(const Group & group, const SpilledGroupStates & states)
    {
        const auto record = singleGroupRecord(group, states);
        written.bytes += streams.appendGroups(
            group.partition(layout), group.kind, {record.data(), record.size()}, 1, states.largeStateBytes());
        ++written.groups;
    }

    SpilledGroupStates statesView(const Group & group, size_t begin) const
    {
        const size_t bytes = group.states_end - begin;
        return {.rank = group.rank, .large = bytes > large_threshold, .bytes = {states_out.data() + begin, bytes}};
    }

    void finishRange()
    {
        writeBatch();
        for (size_t i = 0; i < blocks.size(); ++i)
            flushBlock(first_partition + i, blocks[i]);
    }

    void flushBlock(size_t partition, GroupBlock & block)
    {
        if (!block.groups)
            return;
        written.groups += block.groups;
        written.bytes += streams.appendGroups(
            partition, BlockKind::Groups, {block.records.data(), block.records.size()}, block.groups, block.large_state_bytes);
        block.clear();
    }

    /// Writes the NULL key that the table keeps in a slot of its own to partition 0, whose merge unit also takes the
    /// NULL keys of the tables in memory.
    void writeNullGroup()
    {
        const auto key = findAdaptiveNullKey(table);
        if (!key)
            return;

        Group group;
        group.kind = BlockKind::NullGroup;
        if constexpr (MapAggregationMethod<Method>)
            group.mapped = key->state;
        states_out.clear();
        serializeStates(group);
        if (!group.streamed)
            writeSingleGroup(group, statesView(group, /*begin=*/0));
    }

    const Aggregator & aggregator;
    AggregatedDataVariants & table;
    const AdaptivePartitionLayout layout;

    /// The producers often write their tables at the same time. Each starts at a bucket of its own so they
    /// do not queue on the lock of the same stream.
    const size_t first_bucket;
    const decltype(aggregator.spilledGroupRecordFormat<Method>()) format;

    AdaptiveSpillStreams::Writer streams;
    const size_t large_threshold;
    Group * current_group = nullptr;
    GroupStatesWriteBuffer states_out;

    std::array<Group, adaptive_table_group_batch> batch{};
    size_t batch_size = 0;

    /// The blocks cover consecutive partitions, starting at `first_partition`. An indexed walk
    /// needs one block. A bucket walk needs one per partition of the bucket.
    size_t first_partition = 0;
    VectorWithMemoryTracking<GroupBlock> blocks;
    const size_t block_limit;

    WrittenGroups written;
};

Aggregator::WrittenGroups Aggregator::writeTableGroups(AggregatedDataVariants & table, AdaptiveAggregationProducer & adaptive) const
{
    /// The merge uses each table's ranks to prune groups without reading them back.
    adaptive.ensureTopKBins();
    accountAdaptiveTable(table, adaptive, /*ranks_groups=*/params.bucket_top_k.prunes(), /*max_rank_per_bucket=*/nullptr);

    /// The index gives the writer each partition without converting the table to two levels. The
    /// scope guard releases it under the same memory tracker even if the write fails.
    const AdaptivePartitionLayout & layout = adaptive.session->layout;
    if (!table.isTwoLevel())
        table.indexCells(layout.numPartitions(), [&](UInt64 hash) { return layout.partitionOf(hash); });
    SCOPE_EXIT(table.dropCellIndex());

    WrittenGroups written;
    switch (table.type)
    {
#define M(NAME) \
        case AggregatedDataVariants::Type::NAME: \
        case AggregatedDataVariants::Type::NAME##_two_level: \
            written = TableGroupsWriter<decltype(AggregatedDataVariants::NAME##_two_level)::element_type>(*this, table, adaptive).write(); \
            break;
        APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
#undef M
        default:
            throw Exception(
                ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT,
                "The adaptive aggregation cannot spill a table of variant {}", table.getMethodName());
    }

    chassert(written.groups == table.sizeWithoutOverflowRow());
    adaptive.spilled_groups += written.groups;
    adaptive.spilled_group_bytes += written.bytes;
    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationTableSpills);
    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSpilledGroups, written.groups);
    return written;
}

size_t Aggregator::spillCompletedTables(AdaptiveAggregationProducer & adaptive) const
{
    /// These tables no longer take rows. Writing them leaves the active table and its phase alone.
    while (!adaptive.completed_tables.empty())
    {
        auto & table = *adaptive.completed_tables.back();

        /// As for the active table (see `spillAdaptiveTable`), the records need the keys by values. The re-keyed
        /// table is charged to its own tracker.
        if (table.isSingleLowCardinalityDictionary())
        {
            std::optional<MemoryTrackerSwitcher> table_scope;
            switchToOwnTracker(table, table_scope);
            normalizeSingleLowCardinalityDictionary(table);
        }

        writeTableGroups(table, adaptive);
        adaptive.completed_tables.pop_back();
    }
    return std::exchange(adaptive.completed_table_bytes, 0);
}

void Aggregator::spillAdaptiveTable(
    AggregatedDataVariants & table, AdaptiveAggregationProducer & adaptive, MemoryTracker * aggregator_tracker) const
{
    chassert(table.hasData());
    chassert(!aggregator_tracker || CurrentThread::getMemoryTracker()->getParent() == table.memory_tracker.get());

    /// The keys of a table aggregated by dictionary indexes are meaningful only with the dictionary of their part,
    /// while the records partition and merge groups by the hashes of their values. So the table is re-keyed by
    /// values first, and the producer goes on with the value keys.
    if (table.isSingleLowCardinalityDictionary())
        normalizeSingleLowCardinalityDictionary(table);

    const bool was_frozen = adaptive.isFrozen();
    WrittenGroups written;
    {
        /// The table's tracker measures what emptying the table frees. Charge the producer's
        /// bins and samples, the temporary cell index and the spill buffers to the aggregator.
        std::optional<MemoryTrackerSwitcher> aggregator_scope;
        if (aggregator_tracker)
            aggregator_scope.emplace(aggregator_tracker);

        written = writeTableGroups(table, adaptive);

        /// The learned keys went with the table. A thawed producer stays on the baseline path.
        if (!adaptive.isBaseline())
            adaptive.learnAgain();
    }

    /// The producer goes on with an empty table of the same type.
    if (adaptiveStatesHaveDestructors())
        destroyAllAggregateStates(table);
    table.replaceWithEmpty();

    /// The growth of the next table counts from here, so the thread first reports its allocations to the
    /// table's tracker.
    CurrentThread::flushUntrackedMemory();
    adaptive.emptied_table_bytes = table.memoryUsage();

    if (was_frozen)
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationFrozenTableSpills);
    LOG_TRACE(
        log,
        "Adaptive aggregation: spilled the {} local table, {} groups ({} bytes), and kept {} bytes",
        adaptive.isBaseline() ? "thawed" : (was_frozen ? "frozen" : "learning"),
        written.groups,
        written.bytes,
        adaptive.emptied_table_bytes);
}

void Aggregator::serializeGroupStates(ConstAggregateDataPtr states, WriteBuffer & out) const
{
    for (size_t i = 0; i < params.aggregates_size; ++i)
        aggregate_functions[i]->serialize(states + offsets_of_aggregate_states[i], out, group_record_state_versions[i]);
}

void Aggregator::deserializeGroupStates(AggregateDataPtr states, ReadBuffer & in, Arena * arena) const
{
    for (size_t i = 0; i < params.aggregates_size; ++i)
        aggregate_functions[i]->deserialize(states + offsets_of_aggregate_states[i], in, group_record_state_versions[i], arena);
}

void Aggregator::takeSpilledStates(
    AggregateDataPtr & place,
    bool inserted,
    const SpilledGroupStates & spilled,
    SpilledGroupStream * streamed,
    Arena * arena,
    AdaptiveMergeTask & task) const
{
    if (is_simple_count)
    {
        UInt64 count = 0;
        readVarUInt(count, spilled.bytes.data(), spilled.bytes.size());
        if (inserted)
            getInlineCountState(place) = count;
        else
            getInlineCountState(place) += count;
        return;
    }

    if (inserted)
    {
        /// The table owns the states once they are created, so a failure later destroys them with the table.
        place = nullptr;
        AggregateDataPtr states = arena->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
        createAggregateStates(states);
        place = states;
    }
    else if (adaptive_aggregates_take_any_row)
    {
        /// Every aggregate needs only one row of its group, whichever it is, and the group has one already.
        return;
    }

    /// Without aggregates the group is only its key.
    if (!params.aggregates_size)
        return;

    if (task.large_state_batch_bytes && (streamed || spilled.large))
    {
        if (streamed)
        {
            /// A group that exceeds the budget is the only entry in its batch. Its states
            /// deserialize from the stream and can still use the parallel merge.
            if (streamed->size > task.large_state_batch_bytes)
                task.large_states.push_back({place, {}, &streamed->in});
            else
            {
                PODArray<char> bytes(streamed->size);
                streamed->in.readStrict(bytes.data(), bytes.size());
                task.large_states.push_back({place, std::move(bytes)});
            }
            task.large_state_bytes += streamed->size;
        }
        else
        {
            const auto bytes = spilled.bytes;
            task.large_states.push_back({place, PODArray<char>(bytes.data(), bytes.data() + bytes.size())});
            task.large_state_bytes += bytes.size();
        }
        return;
    }
    if (streamed)
    {
        mergeSpilledStates(place, streamed->in, arena, task);
        chassert(streamed->in.eof());
        return;
    }
    ReadBufferFromMemory in(spilled.bytes);
    mergeSpilledStates(place, in, arena, task);
    chassert(in.eof());
}

void Aggregator::mergeSpilledStates(AggregateDataPtr place, ReadBuffer & in, Arena * arena, AdaptiveMergeTask & task) const
{
    /// The states of a new group are merged into empty ones as well, instead of being read into the table,
    /// because a function may restore only what a merge from its state needs. For example, a state of
    /// `sumDistinct` restores its set of values, and the merge adds the values to the sum.
    if (!task.spilled_states.data())
        task.spilled_states.reset(total_size_of_aggregate_states, align_aggregate_states);
    if (!task.spilled_states_arena || task.spilled_states_arena->allocatedBytes() > spilled_states_arena_bytes)
        task.spilled_states_arena = std::make_shared<Arena>();

    AggregateDataPtr states = task.spilled_states.data();
    createAggregateStates(states);
    SCOPE_EXIT(destroyAggregateStates(states));
    deserializeGroupStates(states, in, task.spilled_states_arena.get());
    for (size_t i = 0; i < params.aggregates_size; ++i)
        aggregate_functions[i]->merge(place + offsets_of_aggregate_states[i], states + offsets_of_aggregate_states[i], arena);
}

void Aggregator::mergeLargeSpilledStatesOnPool(
    AdaptiveMergeTask & task,
    const ParallelMergeThreshold & parallel_merge,
    Arena * arena,
    std::atomic<bool> & is_cancelled) const
{
    const auto waiting = std::exchange(task.large_states, {});
    const size_t bytes = std::exchange(task.large_state_bytes, 0);

    /// The states read back, each with an arena of its own, because an arena serves one thread at a time. The merge
    /// destroys them, so only a failure or a cancellation leaves any.
    VectorWithMemoryTracking<ArenaPtr> arenas(waiting.size());
    PaddedPODArray<AggregateDataPtr> sources(waiting.size(), nullptr);
    SCOPE_EXIT({
        for (AggregateDataPtr states : sources)
            if (states)
                destroyAggregateStates(states);
    });

    const size_t jobs = std::min({params.settings.max_threads, waiting.size(), bytes / adaptive_large_states_job_bytes});
    forEachOnPool(*thread_pool, waiting.size(), jobs, [&](size_t i)
    {
        if (is_cancelled.load(std::memory_order_seq_cst))
            return;
        arenas[i] = std::make_shared<Arena>();
        AggregateDataPtr states = arenas[i]->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
        createAggregateStates(states);
        sources[i] = states;
        const auto & source = waiting[i];
        chassert(!source.stream || waiting.size() == 1);
        ReadBufferFromMemory buffered(source.bytes.data(), source.bytes.size());
        ReadBuffer & in = source.stream ? *source.stream : buffered;
        deserializeGroupStates(states, in, arenas[i].get());
        chassert(in.eof());
    });
    if (is_cancelled.load(std::memory_order_seq_cst))
        return;

    /// The arrays of the same name in `task` hold the states of the source tables, which merge last.
    PaddedPODArray<AggregateDataPtr> places(waiting.size());
    PaddedPODArray<AggregateDataPtr *> source_slots(waiting.size());
    for (size_t i = 0; i < waiting.size(); ++i)
    {
        places[i] = waiting[i].place;
        source_slots[i] = &sources[i];
    }
    mergeSourceStates(places, source_slots, parallel_merge, task.merge_order, task.merge_group, arena, is_cancelled);
}

}
