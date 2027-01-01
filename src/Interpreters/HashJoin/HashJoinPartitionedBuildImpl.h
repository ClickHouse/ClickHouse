#pragma once

#include <Interpreters/HashJoin/HashJoinPartitionedBuild.h>
#include <Interpreters/HashJoin/PartitionInsertRing.h>
#include <Interpreters/RowRefs.h>
#include <Interpreters/joinDispatch.h>
#include <base/scope_guard.h>
#include <Common/HashTable/BucketPartitionedTable.h>
#include <Common/ProfileEvents.h>

#include <algorithm>
#include <atomic>
#include <type_traits>
#include <utility>

namespace ProfileEvents
{
extern const Event JoinPackedStringKeysInline;
extern const Event JoinPackedStringKeysHashed;
}

namespace DB::ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace DB::JoinPartitionedBuild
{
namespace detail
{

/// The writers of different buckets can mark the same block concurrently.
ALWAYS_INLINE inline void markBlockReferenced(UInt8 * flags, UInt32 index)
{
    std::atomic_ref<UInt8> flag(flags[index]);
    if (!flag.load(std::memory_order_relaxed))
        flag.store(1, std::memory_order_relaxed);
}

struct InsertCounts
{
    bool all_values_unique = true;
    /// The keys added to a direct-addressed map, which has no size per bucket.
    size_t inserted_keys = 0;
    /// The records of packed string keys, and how many of their keys are hashed.
    size_t emplaced_keys = 0;
    size_t hashed_keys = 0;

    ALWAYS_INLINE void countPackedKey(const UInt128 & key)
    {
        ++emplaced_keys;
        hashed_keys += (key.items[1] & PackedStringJoinKey::hashed_flag) != 0;
    }
};

/// Stores the row reference of a record in the cell of its key.
template <typename Maps, Locator locator, typename TableGrowth>
struct RowStorage
{
    HashJoinTable::WorkerMemory & memory;
    const InsertSettings & settings;
    InsertCounts & counts;
    TableGrowth & table_growth;
    UInt8 * referenced_blocks;
    UInt32 first_block_no;

    /// False when the round has no room for a row list node.
    template <typename Record>
    ALWAYS_INLINE bool store(auto & cell, bool inserted, const Record & record) const
    {
        using Mapped = typename Maps::MappedType;
        if constexpr (std::is_same_v<Maps, HashJoin::MapsAsof>)
        {
            Mapped * time_series_map = &cell.getMapped();
            if (inserted)
            {
                /// The cell has its key, so it needs a value that can be destroyed even if `createAsofRowRef` throws.
                new (time_series_map) Mapped();
                *time_series_map = createAsofRowRef(*settings.asof_type, settings.asof_inequality);
            }
            (*time_series_map)->insert(*record.asof_column, record.block_no, record.row_no);
        }
        else if constexpr (std::is_same_v<Maps, HashJoin::MapsOne>)
        {
            if (inserted || settings.any_take_last_row)
            {
                new (&cell.getMapped()) Mapped(record.block_no, record.row_no);
                markBlockReferenced(referenced_blocks, record.block_no - first_block_no);
            }
        }
        else if constexpr (std::is_same_v<Maps, HashJoin::MapsAll>)
        {
            if (inserted)
                new (&cell.getMapped()) Mapped(record.block_no, record.row_no);
            else
            {
                auto allocate = [&]() -> RowRefList::Batch *
                {
                    using Batch = RowRefList::Batch;
                    if (memory.checked)
                    {
                        const size_t growth = memory.pool.allocationGrowth(sizeof(Batch), alignof(Batch));
                        if (unlikely(growth) && !memory.reserveChunk(growth, table_growth()))
                            return nullptr;
                    }
                    return memory.pool.alloc<Batch>();
                };
                if (!cell.getMapped().tryInsert(RowRef(record.block_no, record.row_no).encode(), allocate))
                    return false;
                counts.all_values_unique = false;
            }
        }
        else
        {
            static_assert(SetJoinMaps<Maps>);
            if constexpr (locator == Locator::Block)
                if (inserted)
                    markBlockReferenced(referenced_blocks, record.block_no - first_block_no);
        }
        return true;
    }
};

/// Inserts the `rows` records at `data` into `map`, a bucket whose only writer is the caller. False when the round
/// refuses the growth of the bucket or of the arena. The records inserted before that stay in the bucket.
template <HashJoin::Type type, typename Maps, Locator locator, typename Map, typename TableGrowth>
bool insertRows(
    Map & map,
    const JoinGrowthStop & stop,
    const RowStorage<Maps, locator, TableGrowth> & storage,
    const char * data,
    size_t rows,
    bool use_prefetch,
    bool use_ring)
{
    using Key = typename Map::key_type;
    constexpr bool asof = std::is_same_v<Maps, HashJoin::MapsAsof>;
    constexpr bool string_key = join_map_copies_key<Map>;
    using Record = KeyAndRowRef<Key, asof, locator>;
    const auto record_at = [data](size_t i) ALWAYS_INLINE { return Record::read(data + i * Record::bytes); };
    const auto key_at = [record_at](size_t i) ALWAYS_INLINE { return record_at(i).key; };

    bool complete = true;
    const auto store = [&storage, &complete, record_at](size_t i, typename Map::LookupResult cell, bool inserted) ALWAYS_INLINE
    {
        const Record record = record_at(i);
        if constexpr (is_partitioned_fixed_table<Map>)
            storage.counts.inserted_keys += inserted;
        if constexpr (type == HashJoin::Type::two_level_key_packed_string)
            storage.counts.countPackedKey(record.key);
        if (!storage.store(*cell, inserted, record)) [[unlikely]]
            complete = false;
    };

    auto prefetcher = makeJoinPrefetcher(
        use_prefetch,
        rows,
        [&](size_t i) ALWAYS_INLINE
        {
            if constexpr (string_key)
                map.prefetchByHash(record_at(i).hash);
            else if constexpr (!is_partitioned_fixed_table<Map>)
                map.prefetchByHash(map.hash(key_at(i)));
        });
    auto & memory = storage.memory;
    const auto emplace_row = [&](size_t i) ALWAYS_INLINE
    {
        prefetcher.prefetchAt(i);
        typename Map::LookupResult cell;
        bool inserted = false;
        if constexpr (string_key)
        {
            const Record record = record_at(i);
            if (memory.checked)
            {
                /// Only a new key copies bytes into the arena.
                /// The zero cell stores an empty string without calling `keyHolderPersistKey`.
                const size_t growth = record.key.empty() ? 0 : memory.pool.allocationGrowth(record.key.size());
                if (unlikely(growth) && !map.find(record.key, record.hash) && !memory.reserveChunk(growth, storage.table_growth()))
                    return false;
            }
            ArenaKeyHolder holder(record.key, memory.pool);
            map.emplace(holder, cell, inserted, record.hash);
        }
        else
        {
            const Key key = key_at(i);
            map.emplace(key, cell, inserted, map.hash(key));
        }
        store(i, cell, inserted);
        return complete && !(inserted && unlikely(stop.growth_refused));
    };

    size_t position = 0;
    if constexpr (!asof && !string_key && !is_partitioned_fixed_table<Map>)
        if (use_ring && (!insertWithRing(map, position, rows, key_at, store, emplace_row, complete) || !complete))
            return false;
    for (; position < rows; ++position)
        if (!emplace_row(position))
            return false;
    return true;
}

/// The scatter and the partition insert of a worker, for one key type and one kind of maps.
template <HashJoin::Type type, typename Maps, Locator locator>
struct TypedOperations final : BuildWorker::Operations
{
    using Table = JoinMapOf<type, Maps>;
    using Key = typename Table::key_type;
    using KeyGetter = typename KeyGetterForType<type, Table>::Type;
    static constexpr bool asof = std::is_same_v<Maps, HashJoin::MapsAsof>;
    static constexpr bool string_key = join_map_copies_key<Table>;
    using Record = KeyAndRowRef<Key, asof, locator>;

    /// The table of one clause.
    struct ClauseTable
    {
        Table & map;
        BuildSlots & slots;
        std::atomic<size_t> & num_keys;
        const Sizes & key_sizes;
    };

    BuildTask & task;
    VectorWithMemoryTracking<ClauseTable> tables;
    const size_t prefetch_threshold;
    /// The scatter reads the key holders for their keys and never persists them.
    Arena scratch_pool;
    InsertCounts counts{};

    TypedOperations(BuildTask & task_, VectorWithMemoryTracking<ClauseTable> tables_, size_t prefetch_threshold_)
        : task(task_), tables(std::move(tables_)), prefetch_threshold(prefetch_threshold_)
    {
    }

    void scatter(BuildWorker & worker, const InputBlock & block) override
    {
        task.checkBeforeInsert();
        for (size_t clause = 0; clause < block.clauses.size(); ++clause)
        {
            const auto & keys = block.clauses[clause];
            const size_t rows = keys.join_mask_column.getSize();
            if (!rows)
                continue;

            const auto & key_sizes = tables[clause].key_sizes;
            /// The second pass reads the rows from the first one again, and a getter that packs the keys in chunks would
            /// then pack the whole block at once.
            if constexpr (!std::is_same_v<ColumnsHashing::SparseState<KeyGetter>, KeyGetter>)
                scatterClause(
                    worker,
                    block,
                    clause,
                    createJoinKeyGetter<ColumnsHashing::SparseState<KeyGetter>, asof>(
                        keys.key_columns, key_sizes, {}, {.skips_rows = true}));
            else
                scatterClause(
                    worker,
                    block,
                    clause,
                    createJoinKeyGetter<KeyGetter, asof>(
                        keys.key_columns,
                        key_sizes,
                        {},
                        joinKeyRows<KeyGetter>(keys.null_map, keys.join_mask_column, ScatteredBlock::Selector(rows), false)));
        }
        /// These records hold their keys.
        if constexpr (!string_key && !asof)
            task.releaseKeyColumns(block);
    }

    /// The first pass finds the partition of each row and counts the rows of each partition. The second pass copies the
    /// records into the buffers, in the order of the rows.
    template <typename Getter>
    void scatterClause(BuildWorker & worker, const InputBlock & block, size_t clause, Getter getter)
    {
        if constexpr (requires { Getter::has_pre_computed_hashes; })
            static_assert(!Getter::has_pre_computed_hashes, "Bucket routing assumes the map computes the hash it places by");
        static_assert(Table::NUM_BUCKETS <= 256);

        const auto & keys = block.clauses[clause];
        const Table & map = tables[clause].map;
        const size_t rows = keys.join_mask_column.getSize();

        IColumn::Filter mask;
        const UInt8 * skip = keys.buildRowSkipData(mask);
        if constexpr (PreparedKeyGetter<Getter>)
        {
            skip = getter.skipOrAllSelected(skip);
            getter.buildAllKeys(skip);
        }

        PODArray<UInt8> partitions(rows);
        PODArray<size_t> hashes;
        if constexpr (string_key)
            hashes.resize_exact(rows);

        auto * rows_per_partition = worker.rows_per_partition.data();
        std::fill_n(rows_per_partition, Table::NUM_BUCKETS, 0);
        for (size_t i = 0; i < rows; ++i)
        {
            if (skip && skip[i])
                continue;
            auto key_holder = getter.getKeyHolder(i, scratch_pool);
            const auto & key = keyHolderGetKey(key_holder);
            const size_t hash = map.hash(key);
            if constexpr (string_key)
                hashes[i] = hash;
            const auto partition = static_cast<UInt8>(getBucketOfKey<Table>(key, hash));
            partitions[i] = partition;
            ++rows_per_partition[partition];
        }

        worker.allocateDestinations();

        auto * cursors = worker.cursors.data();
        [[maybe_unused]] const IColumn * asof_column = keys.key_columns.back();
        for (size_t i = 0; i < rows; ++i)
        {
            if (skip && skip[i])
                continue;
            auto key_holder = getter.getKeyHolder(i, scratch_pool);
            Record record{.key = keyHolderGetKey(key_holder), .block_no = block.block_no, .row_no = static_cast<UInt32>(i)};
            if constexpr (string_key)
                record.hash = hashes[i];
            if constexpr (asof)
                record.asof_column = asof_column;
            auto & cursor = cursors[partitions[i]];
            record.write(cursor);
            cursor += Record::bytes;
        }

        worker.publishDestinations(clause);
    }

    bool insert(const PartitionToInsert & partition) override
    {
        task.checkBeforeInsert();
        auto & table = tables[partition.index / Table::NUM_BUCKETS];
        const size_t bucket = partition.index % Table::NUM_BUCKETS;
        auto & memory = task.memory;

        if (const size_t growth = table.slots.prepareSlot(table.map, bucket))
            memory.reportAllocation(growth);
        const auto & stop = table.slots.growthStop(bucket);
        /// An earlier insert may have filled this bucket. A lookup still needs a free cell.
        if (stop.growth_refused)
            return false;

        auto & map = [&]() -> auto &
        {
            if constexpr (is_partitioned_fixed_table<Table>)
                return table.map;
            else
                return table.map.impls[bucket];
        }();

        size_t reported = stop.grown_cells;
        auto table_growth = [&]
        {
            const size_t cells = stop.grown_cells;
            return (cells - std::exchange(reported, cells)) * sizeof(typename Table::cell_type);
        };
        size_t keys_before = 0;
        if constexpr (!is_partitioned_fixed_table<Table>)
            keys_before = map.size();
        /// Count keys inserted before an exception too.
        SCOPE_EXIT({
            if constexpr (!is_partitioned_fixed_table<Table>)
                counts.inserted_keys += map.size() - keys_before;
            table.num_keys.fetch_add(std::exchange(counts.inserted_keys, 0), std::memory_order_relaxed);
            memory.reportAllocation();
        });

        const RowStorage<Maps, locator, decltype(table_growth)> storage{
            memory, task.settings, counts, table_growth, task.build.referenced_blocks.data(), task.build.first_block_no};
        bool prefetch = false;
        if constexpr (!is_partitioned_fixed_table<Table>)
            prefetch = task.settings.enable_software_prefetch && map.getBufferSizeInBytes() > prefetch_threshold;
        const bool use_ring = prefetch && partition.rows >= insert_ring_min_rows;
        for (Buffer * buffer = partition.first; buffer; buffer = buffer->next)
        {
            if (!insertRows<type, Maps, locator>(map, stop, storage, buffer->data(), buffer->row_count, prefetch, use_ring))
                return false;
            if (task.build.stopped())
                return true;
        }
        if (const size_t bytes = table_growth())
            memory.reportAllocation(bytes);
        return true;
    }
};

}

template <typename Maps>
Result BuildTask::runWithMaps()
{
    return table(0).dispatchType(
        [&]<HashJoin::Type type>() -> Result
        {
            const bool keeps_set_blocks = !build.referenced_blocks.empty();
            return withLocator<Maps>(keeps_set_blocks, [&]<Locator locator>() { return runTyped<type, Maps, locator>(); });
        });
}

template <HashJoin::Type type, typename Maps, Locator locator>
Result BuildTask::runTyped()
{
    if constexpr (JoinMapOf<type, Maps>::NUM_BUCKETS == 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A hash join map with one bucket has no partitioned build");
    else
    {
        using Operations = detail::TypedOperations<type, Maps, locator>;
        chassert(Operations::Record::bytes == build.layout.record_bytes);

        const size_t clauses = build.queues.size() / build.layout.partition_count;
        VectorWithMemoryTracking<typename Operations::ClauseTable> tables;
        tables.reserve(clauses);
        for (size_t clause = 0; clause < clauses; ++clause)
        {
            auto & clause_table = table(clause);
            tables.push_back(
                {HashJoinTable::typedMap<type, Maps>(clause_table), clause_table.slots, clause_table.num_keys, clause_table.key_sizes});
        }

        /// Estimate a worker's cache footprint from this bucket's size and its share of the buckets.
        const size_t partitions_per_worker = (build.layout.partition_count + build.worker_count - 1) / build.worker_count;
        const size_t prefetch_threshold = getMinBytesForPrefetchInJoin() * 4 / 5 / partitions_per_worker;
        Operations operations(*this, std::move(tables), prefetch_threshold);

        const Result result = BuildWorker(build, worker_index).run(*this, operations);
        const auto & counts = operations.counts;
        if constexpr (type == HashJoin::Type::two_level_key_packed_string)
        {
            ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysInline, counts.emplaced_keys - counts.hashed_keys);
            ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysHashed, counts.hashed_keys);
        }
        all_values_unique = counts.all_values_unique;
        return result;
    }
}

}
