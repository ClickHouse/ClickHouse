/// The write of a producer's table to disk, and how the merge takes the states of the table's groups. A group
/// becomes a record of its key and its serialized states (see `SpilledGroupRecord`) in the spill stream of its
/// partition, next to the staged records. So no table is on disk: the producer frees its table and starts an
/// empty one, and the adaptive merge reads the groups back partition by partition, as it reads the staged
/// records. The merge can deserialize a batch of large states on the pool.

#include <algorithm>
#include <array>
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

}

/// Writes a table to the partition streams, buffering at most one bucket of groups at a time.
/// `Method` is the two-level method of the table, which is two-level, or single-level with an index of its cells by
/// the partitions of the layout.
template <typename Method>
class Aggregator::TableGroupsWriter
{
public:
    TableGroupsWriter(const Aggregator & aggregator_, AggregatedDataVariants & table_, const AdaptiveAggregationProducer & producer)
        : aggregator(aggregator_)
        , table(table_)
        , layout(producer.session->layout)
        , first_bucket(producer.index * ADAPTIVE_AGGREGATION_NUM_BUCKETS / producer.session->producers)
        , format(aggregator.adaptive_packed_key_bytes, aggregator.has_nullable_keys, aggregator.ranksByCountState())
        , streams(producer.session->spill_streams, table.memoryUsage(), aggregator.params.min_free_disk_space)
        , large_threshold(std::max(table.memoryUsage() / ADAPTIVE_AGGREGATION_NUM_BUCKETS, adaptive_large_states_min_bytes))
        , states_out([this]() -> WriteBuffer & { return startStreamedGroup(*current_group); })
        , records(/*num_partitions_=*/layout.partitionsPerBucket(), /*partitions_per_group_=*/layout.partitionsPerBucket())
        , large_state_bytes(layout.partitionsPerBucket(), 0)
    {
    }

    WrittenGroups write()
    {
        if constexpr (keeps_null_key_slot<Method>)
            writeNullGroup();

        for (size_t i = 0; i < ADAPTIVE_AGGREGATION_NUM_BUCKETS; ++i)
        {
            const size_t bucket = (first_bucket + i) % ADAPTIVE_AGGREGATION_NUM_BUCKETS;
            forEachCellOfBucket<Method>(
                table, layout, bucket, [&](const auto & key, auto && mapped, size_t hash) { addGroup(key, mapped, hash); });
            writeBatch();
            appendRecords(bucket, BlockKind::Groups);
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
        bool is_null = false;
    };

    /// Takes a group of the table into the batch. The states of the groups and the bytes of their string keys lie in
    /// the arenas in the order in which the groups were created, which is unrelated to the order of the cells, so
    /// reading them misses the cache for almost every group. This prefetches both while the walk over the cells
    /// collects the batch.
    template <typename Key, typename Mapped>
    void ALWAYS_INLINE addGroup(const Key & key, [[maybe_unused]] const Mapped & mapped, size_t hash)
    {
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
        if (++batch_size == batch.size())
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

                if (group.streamed)
                    continue;

                const size_t partition = layout.partitionOf(group.hash);
                const size_t sub = layout.subOf(partition);
                [[maybe_unused]] const char * record = format.append(records, sub, group.key, group.hash, states);
                if (states.large)
                    large_state_bytes[sub] += states.bytes.size();

                chassert(
                    !table.isTwoLevel()
                    || format.hash(getDataVariant<Method>(table).data.impls[Method::Data::getBucketFromHash(group.hash)], record)
                        == group.hash);

                if (records.allocatedChunkBytes() >= adaptive_group_buffer_bytes)
                    appendRecords(layout.bucketOf(partition), BlockKind::Groups);
            }
        }
        batch_size = 0;
    }

    void serializeStates(Group & group)
    {
        if constexpr (MapAggregationMethod<Method>)
        {
            if (format.states_field.with_rank)
                group.rank = getCountState(
                    group.mapped + aggregator.offsets_of_aggregate_states[aggregator.params.bucket_top_k_rank_index]);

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

    /// Only the key and rank fit in the record. The states follow it in the same partition.
    WriteBuffer & startStreamedGroup(const Group & group)
    {
        const SpilledGroupStates states{.rank = group.rank, .bytes = {}};
        const size_t partition = group.is_null ? 0 : layout.partitionOf(group.hash);
        PartitionedRecordBuffer header(1, 1);
        const char * record;
        if (group.is_null)
        {
            char * dest = header.append(0, format.states_field.bytesFor(states));
            format.states_field.write(dest, states);
            record = dest;
        }
        else
            record = format.append(header, 0, group.key, group.hash, states);
        const size_t bytes = group.is_null ? format.states_field.bytesFor(states) : format.bytes(record);
        return streams.startStreamedGroup(partition, group.is_null ? BlockKind::NullGroup : BlockKind::Groups, {record, bytes});
    }

    SpilledGroupStates statesView(const Group & group, size_t begin) const
    {
        const size_t bytes = group.states_end - begin;
        return {.rank = group.rank, .large = bytes > large_threshold, .bytes = {states_out.data() + begin, bytes}};
    }

    /// Appends one block per nonempty partition of `bucket`. The NULL group gets a block of its own.
    void appendRecords(size_t bucket, BlockKind kind)
    {
        records.finishAppending();
        for (size_t sub = 0; sub < layout.partitionsPerBucket(); ++sub)
        {
            const size_t groups = records.recordsOf(sub);
            if (!groups)
                continue;
            const size_t large_bytes = std::exchange(large_state_bytes[sub], 0);
            written.groups += groups;
            written.bytes += streams.append(layout.firstPartition(bucket) + sub, kind, records, sub, large_bytes);
        }
        records.clear();
    }

    /// Writes the NULL key that the table keeps in a slot of its own to partition 0, whose merge unit also takes the
    /// NULL keys of the tables in memory.
    void writeNullGroup()
    {
        const auto key = findAdaptiveNullKey(table);
        if (!key)
            return;

        Group group;
        group.is_null = true;
        if constexpr (MapAggregationMethod<Method>)
            group.mapped = key->state;
        states_out.clear();
        serializeStates(group);
        if (group.streamed)
            return;
        const SpilledGroupStates states = statesView(group, /*begin=*/0);
        format.states_field.write(records.append(/*partition=*/0, format.states_field.bytesFor(states)), states);
        if (states.large)
            large_state_bytes[0] = states.bytes.size();
        appendRecords(/*bucket=*/0, BlockKind::NullGroup);
    }

    const Aggregator & aggregator;
    AggregatedDataVariants & table;
    const AdaptivePartitionLayout layout;

    /// The producers often write their tables at the same time. Each starts at a bucket of its own so they
    /// do not queue on the lock of the same stream.
    const size_t first_bucket;
    const SpilledGroupRecord<Method> format;

    AdaptiveSpillStreams::Writer streams;
    const size_t large_threshold;
    Group * current_group = nullptr;
    GroupStatesWriteBuffer states_out;

    std::array<Group, adaptive_table_group_batch> batch{};
    size_t batch_size = 0;

    /// The records of the current bucket and the bytes of large states in each partition.
    PartitionedRecordBuffer records;
    PODArray<size_t> large_state_bytes;

    WrittenGroups written;
};

Aggregator::WrittenGroups Aggregator::writeTableGroups(AggregatedDataVariants & table, const AdaptiveAggregationProducer & adaptive) const
{
    /// A single-level table is read bucket by bucket through an index of its cells, which spares its conversion.
    const AdaptivePartitionLayout & layout = adaptive.session->layout;
    if (!table.isTwoLevel())
        table.indexCells(layout.numPartitions(), [&](UInt64 hash) { return layout.partitionOf(hash); });

    WrittenGroups written;
#define M(NAME) \
    else if (table.type == AggregatedDataVariants::Type::NAME || table.type == AggregatedDataVariants::Type::NAME##_two_level) \
        written = TableGroupsWriter<decltype(AggregatedDataVariants::NAME##_two_level)::element_type>(*this, table, adaptive).write();

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
#undef M
    else
        throw Exception(
            ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT,
            "The adaptive aggregation cannot spill a table of variant {}", table.getMethodName());

    table.dropCellIndex();
    return written;
}

void Aggregator::spillAdaptiveTable(
    AggregatedDataVariants & table, AdaptiveAggregationProducer & adaptive, MemoryTracker * aggregator_tracker) const
{
    chassert(table.hasData());
    chassert(!aggregator_tracker || CurrentThread::getMemoryTracker()->getParent() == table.memory_tracker.get());

    /// Record the ranks before spilling so the merge can prune groups without reading them back.
    if (params.adaptiveTopKPrunes() && !adaptive.count_bins.isAllocated())
        adaptive.count_bins.allocate(/*extremum=*/bucket_top_k_rank == BucketTopKRank::Extremum);
    accountAdaptiveTable(table, adaptive, /*ranks_groups=*/params.adaptiveTopKPrunes(), /*max_count_per_bucket=*/nullptr);

    WrittenGroups written;
    {
        /// The table's tracker measures what the write frees, so the memory of the write goes to the
        /// aggregator's: the index of the cells, the buffers of the records and those of the streams, which
        /// outlive the write.
        std::optional<MemoryTrackerSwitcher> aggregator_scope;
        if (aggregator_tracker)
            aggregator_scope.emplace(aggregator_tracker);
        written = writeTableGroups(table, adaptive);
    }
    chassert(written.groups == table.sizeWithoutOverflowRow());

    /// The producer goes on with an empty table of the same type.
    if (adaptiveStatesHaveDestructors())
        destroyAllAggregateStates(table);
    table.replaceWithEmpty();

    /// The growth of the next table counts from here, so the thread first reports its allocations to the
    /// table's tracker.
    CurrentThread::flushUntrackedMemory();
    adaptive.emptied_table_bytes = table.memoryUsage();

    adaptive.spilled_groups += written.groups;
    adaptive.spilled_group_bytes += written.bytes;

    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationTableSpills);
    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationSpilledGroups, written.groups);
    if (adaptive.isFrozen())
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationFrozenTableSpills);
    LOG_TRACE(
        log,
        "Adaptive aggregation: spilled the {} local table, {} groups ({} bytes), and kept {} bytes",
        adaptive.isBaseline() ? "thawed" : (adaptive.isFrozen() ? "frozen" : "learning"),
        written.groups,
        written.bytes,
        adaptive.emptied_table_bytes);

    /// The keys that a learning or frozen producer had learned went with the table. The baseline path needs none
    /// and is final (see `AdaptiveAggregationProducer::BaselineState`).
    if (!adaptive.isBaseline())
        adaptive.learnAgain();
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

    const size_t jobs = std::min({params.max_threads, waiting.size(), bytes / adaptive_large_states_job_bytes});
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
