#pragma once

#include <Columns/ColumnLowCardinality.h>
#include <DataTypes/NullableUtils.h>
#include <Interpreters/HashJoin/HashJoinPartitionedBuild.h>
#include <Interpreters/HashJoin/PartitionInsertRing.h>
#include <base/scope_guard.h>
#include <Common/HashTable/BucketPartitionedTable.h>
#include <Common/ProfileEvents.h>

#include <algorithm>
#include <cmath>
#include <limits>
#include <ranges>
#include <type_traits>

namespace ProfileEvents
{
extern const Event JoinPackedStringKeysInline;
extern const Event JoinPackedStringKeysHashed;
}

namespace DB::JoinPartitionedBuild
{
namespace detail
{

/// The caller zeroes this slice of the batch buffer. `packFixedBatchRange` would resize the whole buffer.
template <typename Key>
void packRange(const ColumnRawPtrs & columns, const Sizes & sizes, size_t begin, size_t end, Key * destination)
{
    size_t offset = 0;
    const auto pack = [&]<typename Value>()
    {
        for (size_t i = 0; i < sizes.size(); ++i)
        {
            if (sizes[i] != sizeof(Value))
                continue;
            const char * source = static_cast<const ColumnFixedSizeHelper *>(columns[i])->getRawDataBegin<sizeof(Value)>();
            auto * out = reinterpret_cast<Value *>(reinterpret_cast<char *>(destination) + offset);
            fillFixedBatch<Value, sizeof(Key) / sizeof(Value)>(end - begin, reinterpret_cast<const Value *>(source) + begin, out);
            offset += sizeof(Value);
        }
    };
    pack.template operator()<UInt128>();
    pack.template operator()<UInt64>();
    pack.template operator()<UInt32>();
    pack.template operator()<UInt16>();
    pack.template operator()<UInt8>();
}

struct BuildKeyColumns
{
    ColumnRawPtrs columns;
    std::optional<NullMapView> null_map;
    ColumnPtr null_map_holder;
    const JoinCommon::JoinMask & mask;

    BuildKeyColumns(const BuildTask & task, const InputBlock & block) : mask(block.join_masks[task.clause])
    {
        columns.reserve(task.key_names.size());
        for (const auto & name : task.key_names)
            columns.push_back(block.key_columns.at(name).get());
        null_map_holder = extractNestedColumnsAndNullMap(columns, null_map);
    }

    const UInt8 * skipRows(PreparedKeyGetter auto & getter) const
    {
        return getter.skipOrAllSelected(buildRowSkipData(null_map, mask, getter.skip_buffer));
    }
};

constexpr UInt16 skip_partition = std::numeric_limits<UInt16>::max();

template <bool asof, typename Table, typename KeyGetter, typename Key>
void prepareAndCount(
    const BuildTask & task, const Table & map, InputBlock & block, BlockKeys<KeyGetter, Key> & source, UInt32 * counts)
{
    const auto & selector = block.selector;
    const size_t rows = selector.size();
    if (!rows)
        return;

    const BuildKeyColumns input(task, block);
    const auto & columns = input.columns;
    const auto & null_map = input.null_map;
    const auto & mask = input.mask;
    if constexpr (asof)
        source.asof_column = columns.back();
    const auto & sizes = task.table.keySizes();
    Arena & arena = task.table.arena(task.worker);
    source.all_rows = selector.isContinuousRange() && !null_map && mask.getKind() == JoinCommon::JoinMask::Kind::AllTrue;

    const auto count = [&](size_t position, size_t row) ALWAYS_INLINE
    {
        const Key key = source.keyAt(row, arena);
        const size_t hash = map.hash(key);
        if constexpr (std::is_same_v<Key, std::string_view>)
            source.hashes[position] = hash;
        const auto partition = static_cast<UInt16>(getBucketOfKey<Table>(key, hash));
        source.partitions[position] = partition;
        ++counts[partition];
    };

    const auto count_range = [&](size_t first, size_t last)
    {
        if (source.all_rows)
        {
            const size_t begin = selector.getRange().first;
            for (size_t i = first; i < last; ++i)
                count(i, begin + i);
            return;
        }
        for (size_t i = first; i < last; ++i)
        {
            const size_t row = selector[i];
            const bool null_key = null_map && (*null_map)[row];
            if (null_key || mask.isRowFiltered(row))
            {
                block.skipped_null_key |= null_key;
                source.partitions[i] = skip_partition;
            }
            else
                count(i, row);
        }
    };

    if constexpr (BlockKeys<KeyGetter, Key>::prepared)
    {
        constexpr size_t chunk_rows = ColumnsHashing::Hash128InOrder::chunk_rows;
        Key * keys = source.keys;

        /// Limit the chunk by source rows. Selected rows can be far apart.
        const auto count_chunks = [&](auto && prepare)
        {
            for (size_t first = 0, last = 0; first < rows; first = last)
            {
                const size_t begin = selector[first];
                last = std::min(first + chunk_rows, rows);
                if (!selector.isContinuousRange() && selector[last - 1] >= begin + chunk_rows)
                {
                    last = first + 1;
                    while (last < rows && selector[last] < begin + chunk_rows)
                        ++last;
                }
                prepare(begin, selector[last - 1] + 1);
                count_range(first, last);
            }
        };

        if constexpr (PreparedKeyGetter<KeyGetter>)
        {
            auto getter = createJoinKeyGetter<KeyGetter, asof>(columns, sizes);
            const auto * skip = input.skipRows(getter);
            if (!selector.isContinuousRange())
                skip = getter.skipUnlisted(selector.getIndexes().getData(), 0, mask.getSize(), skip);
            count_chunks([&](size_t begin, size_t end) { getter.buildKeys(begin, end, keys + begin, skip); });
        }
        else
        {
            std::conditional_t<asof, Sizes, const Sizes &> packed_sizes = sizes;
            if constexpr (asof)
                packed_sizes.pop_back();
            if (KeyGetter::usePreparedKeys(packed_sizes))
            {
                count_chunks(
                    [&](size_t begin, size_t end)
                    {
                        std::fill(keys + begin, keys + end, Key{});
                        packRange(columns, packed_sizes, begin, end, keys + begin);
                    });
            }
            else
            {
                auto getter = createJoinKeyGetter<KeyGetter, asof>(columns, sizes);
                count_chunks(
                    [&](size_t begin, size_t end)
                    {
                        for (size_t row = begin; row < end; ++row)
                            keys[row] = getter.getKeyHolder(row, arena);
                    });
            }
        }
    }
    else
    {
        source.getter.emplace(createJoinKeyGetter<KeyGetter, asof>(columns, sizes));
        count_range(0, rows);
    }
}

/// Different partitions can mark the same block concurrently.
ALWAYS_INLINE inline void markBlockReferenced(UInt8 * flags, UInt32 index)
{
    std::atomic_ref<UInt8> flag(flags[index]);
    if (!flag.load(std::memory_order_relaxed))
        flag.store(1, std::memory_order_relaxed);
}

struct InsertCounts
{
    bool all_values_unique = true;
    size_t inserted_keys = 0;
    size_t emplaced_keys = 0;
    size_t hashed_keys = 0;

    ALWAYS_INLINE void countPackedKey(const UInt128 & key)
    {
        ++emplaced_keys;
        hashed_keys += (key.items[1] & PackedStringJoinKey::hashed_flag) != 0;
    }
};

/// Both layouts must store a match before the next emplace can move its cell.
struct RowStorage
{
    Arena & arena;
    const InsertSettings & settings;
    InsertCounts & counts;

    /// Returns whether the insert added a key or stored a reference to this block.
    template <typename Maps>
    ALWAYS_INLINE bool store(auto & cell, bool inserted, UInt32 block_no, size_t row_no, const IColumn * asof_column) const
    {
        using Mapped = typename Maps::MappedType;
        if constexpr (std::is_same_v<Maps, HashJoin::MapsAsof>)
        {
            Mapped * time_series = &cell.getMapped();
            if (inserted)
            {
                time_series = new (time_series) Mapped();
                *time_series = createAsofRowRef(*settings.asof_type, settings.asof_inequality);
            }
            (*time_series)->insert(*asof_column, block_no, row_no);
        }
        else if constexpr (std::is_same_v<Maps, HashJoin::MapsOne>)
        {
            if (!inserted && !settings.any_take_last_row)
                return false;
            new (&cell.getMapped()) Mapped(block_no, row_no);
        }
        else if constexpr (std::is_same_v<Maps, HashJoin::MapsAll>)
        {
            if (inserted)
                new (&cell.getMapped()) Mapped(block_no, row_no);
            else
            {
                cell.getMapped().insert(RowRef(block_no, row_no).encode(), arena);
                counts.all_values_unique = false;
            }
        }
        else
        {
            static_assert(std::is_same_v<Maps, HashJoin::MapsSet>);
            return inserted;
        }
        return true;
    }
};

inline double averageKeyBytes(const ColumnRawPtrs & columns)
{
    double bytes = 0;
    for (const auto * column : columns)
    {
        const IColumn * values = column;
        if (const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(column))
            values = low_cardinality->getDictionary().getNestedNotNullableColumn().get();
        if (const size_t rows = values->size())
            bytes += static_cast<double>(values->byteSize()) / static_cast<double>(rows);
    }
    return bytes;
}

template <HashJoin::Type type, typename Maps, Locator locator, typename Map>
bool insertRows(
    Map & map,
    const JoinGrowthStop & stop,
    const BuildTask & task,
    Arena & arena,
    const char * data,
    size_t rows,
    bool use_prefetch,
    bool use_ring,
    InsertCounts & counts)
{
    using Table = JoinMapOf<type, Maps>;
    using Key = typename Table::key_type;
    constexpr bool asof = std::is_same_v<Maps, HashJoin::MapsAsof>;
    constexpr bool string_key = std::is_same_v<Key, std::string_view>;
    using Record = KeyAndRowRef<Key, asof, locator>;
    const auto record_at = [data](size_t i) ALWAYS_INLINE { return Record::read(data + i * Record::bytes); };
    const auto key_at = [record_at](size_t i) ALWAYS_INLINE { return record_at(i).key; };
    const RowStorage storage{arena, task.settings, counts};
    [[maybe_unused]] const UInt32 first_block_no = task.build.first_block_no;
    [[maybe_unused]] UInt8 * const referenced_blocks = task.build.referenced_blocks.data();
    const auto store = [=](size_t i, typename Map::LookupResult cell, bool inserted) ALWAYS_INLINE
    {
        /// Fixed maps have no size counter. Walking their cells would race with other writers.
        if constexpr (is_partitioned_fixed_table<Map>)
            storage.counts.inserted_keys += inserted;
        if constexpr (type == HashJoin::Type::two_level_key_packed_string)
            storage.counts.countPackedKey(key_at(i));

        if constexpr (locator != Locator::None)
        {
            const auto record = record_at(i);
            const bool referenced = storage.store<Maps>(*cell, inserted, record.row.blockNo(), record.row.rowNo(), record.asof_column);
            if constexpr (std::is_same_v<Maps, HashJoin::MapsOne> || locator == Locator::Block)
                if (referenced)
                    markBlockReferenced(referenced_blocks, record.row.blockNo() - first_block_no);
        }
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
    const bool refuses = stop.growth_disabled;
    const auto emplace_row = [&](size_t i) ALWAYS_INLINE
    {
        prefetcher.prefetchAt(i);
        typename Map::LookupResult cell;
        bool inserted = false;
        if constexpr (string_key)
        {
            const Record record = record_at(i);
            ArenaKeyHolder holder(record.key, arena);
            map.emplace(holder, cell, inserted, record.hash);
        }
        else
        {
            const Key key = key_at(i);
            map.emplace(key, cell, inserted, map.hash(key));
        }
        store(i, cell, inserted);
        return !(inserted && refuses && stop.growth_refused);
    };

    size_t position = 0;
    if constexpr (!asof && !string_key && !is_partitioned_fixed_table<Map> && Table::NUM_BUCKETS > 1)
        if (use_ring && !insertWithRing(map, position, rows, key_at, store, emplace_row))
            return false;
    for (; position < rows; ++position)
        if (!emplace_row(position))
            return false;
    return true;
}

template <HashJoin::Type type, typename Maps, Locator locator>
struct BatchOperations final : BuildWorker::Operations
{
    using Table = JoinMapOf<type, Maps>;
    using Key = typename Table::key_type;
    using KeyGetter = typename KeyGetterForType<type, Table>::Type;
    static constexpr bool asof = std::is_same_v<Maps, HashJoin::MapsAsof>;
    using Record = KeyAndRowRef<Key, asof, locator>;

    BuildTask & task;
    Table & table;
    const size_t prefetch_threshold;
    Arena & arena = task.table.arena(task.worker);
    size_t arena_before = arena.allocatedBytes();
    InsertCounts counts{};

    BatchOperations(BuildTask & task_, Table & table_, size_t prefetch_threshold_)
        : task(task_), table(table_), prefetch_threshold(prefetch_threshold_)
    {
    }

    void scatter(BuildWorker & worker, InputBatch & batch) override
    {
        using Source = BlockKeys<KeyGetter, Key>;
        VectorWithMemoryTracking<Source> sources(batch.blocks.size());
        PODArray<UInt16> partition_ids(batch.rows);
        PODArray<size_t> saved_hashes;
        PaddedPODArray<Key> prepared_keys;
        if constexpr (Record::string_key)
            saved_hashes.resize_exact(batch.rows);
        if constexpr (Source::prepared)
            prepared_keys.resize_exact(batch.source_rows);

        auto * partition_counts = worker.rows_per_partition.data();
        std::fill_n(partition_counts, Table::NUM_BUCKETS, 0);

        /// When `ASOF` skips null timestamps, keys use source rows and partition IDs use selector positions.
        size_t selected = 0;
        [[maybe_unused]] size_t source_rows = 0;
        auto blocks_and_keys = std::views::zip(batch.blocks, sources);
        for (auto && [block, source] : blocks_and_keys)
        {
            task.checkBeforeInsert();
            source.partitions = partition_ids.data() + selected;
            if constexpr (Record::string_key)
                source.hashes = saved_hashes.data() + selected;
            if constexpr (Source::prepared)
                source.keys = prepared_keys.data() + source_rows;
            prepareAndCount<asof>(task, table, block, source, partition_counts);
            selected += block.selector.size();
            source_rows += block.join_masks.front().getSize();
        }

        worker.allocateDestinations(batch);

        auto * cursors = worker.cursors.data();
        for (auto && [block, source] : blocks_and_keys)
        {
            const auto & selector = block.selector;
            const size_t rows = selector.size();
            const auto & partitions = source.partitions;
            [[maybe_unused]] const auto * hashes = source.hashes;

            const UInt32 block_no = block.block_no;
            const auto write_row = [&](size_t position, size_t row) ALWAYS_INLINE
            {
                auto & cursor = cursors[partitions[position]];
                Record record{.key = source.keyAt(row, arena), .row = RowRef(block_no, row)};
                if constexpr (Record::string_key)
                    record.hash = hashes[position];
                if constexpr (asof)
                    record.asof_column = source.asof_column;
                record.write(cursor);
                cursor += Record::bytes;
            };
            if (source.all_rows)
            {
                const size_t first = selector.getRange().first;
                for (size_t i = 0; i < rows; ++i)
                    write_row(i, first + i);
            }
            else
            {
                for (size_t i = 0; i < rows; ++i)
                    if (partitions[i] != skip_partition)
                        write_row(i, selector[i]);
            }
        }

        worker.publishDestinations();
    }

    /// Refuse the round only if the worker cannot reserve arena space for a single row.
    size_t reserveRows(const char * data, size_t rows) const
    {
        constexpr bool stores_lists = std::is_same_v<Maps, HashJoin::MapsAll>;
        if constexpr (!Record::string_key && !stores_lists)
            return rows;
        if (!task.settings.check_spill_budget)
            return rows;

        constexpr size_t node_bytes = stores_lists ? sizeof(RowRefList::Batch) + alignof(RowRefList::Batch) : 0;
        constexpr size_t allocations_per_row = stores_lists && Record::string_key ? 2 : 1;
        while (rows)
        {
            size_t bytes = rows * node_bytes;
            if constexpr (Record::string_key)
                for (size_t i = 0; i < rows; ++i)
                    bytes = JoinSpillBudget::add(bytes, Record::read(data + i * Record::bytes).key.size());
            const size_t growth = arena.estimateGrowthMemory(rows * allocations_per_row, bytes);
            if ((growth <= task.arena_slice_limit || rows == 1)
                && task.reserveArena(JoinSpillBudget::add(arena.allocatedBytes() - arena_before, growth)))
                return rows;
            rows /= 2;
        }
        return 0;
    }

    bool withBucket(size_t index, const auto & insert_rows)
    {
        auto & map = [&]() -> auto &
        {
            if constexpr (is_partitioned_fixed_table<Table>)
                return table;
            else
                return table.impls[index];
        }();
        /// Charge the initial resize and later growth, even on a refusal or exception.
        const size_t old_bytes = map.getBufferSizeInBytes();
        size_t keys_before = 0;
        if constexpr (!is_partitioned_fixed_table<Table>)
            keys_before = map.size();
        SCOPE_EXIT({
            if constexpr (!is_partitioned_fixed_table<Table>)
                counts.inserted_keys += map.size() - keys_before;
            task.addBucketBytes(map.getBufferSizeInBytes() - old_bytes);
        });

        const JoinGrowthStop & stop = task.table.prepareBucket(map, index);
        return !stop.growth_refused && insert_rows(map, stop);
    }

    /// A single bucket can reuse prepared keys for prefetch and insertion without scattering the block.
    template <bool row_list>
    NO_INLINE bool insertKeys(
        KeyGetter & getter,
        InputBlock & block,
        const BuildKeyColumns & input,
        const UInt8 * skip,
        const JoinGrowthStop * growth_stop,
        size_t begin,
        size_t size)
    {
        static_assert(Table::NUM_BUCKETS == 1);
        /// Copy cheap getters so the loop need not reload them after `RowRefList::insert`.
        std::conditional_t<std::is_trivially_copyable_v<KeyGetter>, KeyGetter, KeyGetter &> key_getter = getter;
        const auto & selector = block.selector;
        const auto & mask = input.mask;
        const auto null_map = input.null_map;
        const IColumn * asof_column = asof ? input.columns.back() : nullptr;
        const RowStorage storage{arena, task.settings, counts};
        const UInt32 block_no = block.block_no;
        const UInt64 * list = nullptr;
        size_t first = 0;
        if constexpr (row_list)
            list = selector.getIndexes().getData().data() + begin;
        else
            first = selector.getRange().first + begin;
        const auto row_of = [=](size_t i) ALWAYS_INLINE -> size_t
        {
            if constexpr (row_list)
                return list[i];
            else
                return first + i;
        };

        constexpr bool prepared = PreparedKeyGetter<KeyGetter>;
        if constexpr (prepared)
        {
            if constexpr (row_list)
                key_getter.prepareAscendingRows({list, size}, skip);
            else
                key_getter.prepareRange({first, first + size}, skip);
        }

        /// Until the first keys are ready, `StorageJoin` can still drop this block on an exception.
        if (!begin)
            task.build.publishBlocks(1);

        constexpr bool can_prefetch = join_prefetch_supported<KeyGetter, Table>;
        auto prefetcher = makeJoinPrefetcher(
            can_prefetch && shouldUseJoinPrefetch(task.settings.enable_software_prefetch, &table),
            size,
            [&](size_t i) ALWAYS_INLINE
            {
                if constexpr (can_prefetch)
                {
                    const size_t row = row_of(i);
                    if (!prepared || !skip[row])
                        table.prefetch(key_getter.getKeyHolder(row, arena));
                }
            });

        bool referenced = false;
        bool skipped_null_key = false;
        for (size_t i = 0; i < size; ++i)
        {
            if constexpr (can_prefetch)
                prefetcher.prefetchAt(i);

            const size_t row = row_of(i);
            if constexpr (prepared)
            {
                if (skip[row])
                {
                    skipped_null_key |= null_map && (*null_map)[row];
                    continue;
                }
            }
            else
            {
                if (null_map && (*null_map)[row])
                {
                    skipped_null_key = true;
                    continue;
                }
                if (mask.isRowFiltered(row))
                    continue;
            }

            auto result = key_getter.emplaceKey(table, row, arena);
            const bool inserted = result.isInserted();
            if constexpr (is_partitioned_fixed_table<Table>)
                counts.inserted_keys += inserted;
            if constexpr (type == HashJoin::Type::key_packed_string)
                counts.countPackedKey(result.getKey());
            referenced |= storage.store<Maps>(result, inserted, block_no, row, asof_column);
            if (inserted && growth_stop && unlikely(growth_stop->growth_refused))
                return false;
        }
        block.skipped_null_key |= skipped_null_key;
        if constexpr (std::is_same_v<Maps, HashJoin::MapsOne> || locator == Locator::Block)
            if (referenced)
                task.build.referenced_blocks[block_no - task.build.first_block_no] = 1;
        return true;
    }

    [[nodiscard]] size_t reserveBlockRows(size_t rows, double key_bytes_per_row) const
    {
        constexpr size_t node_bytes
            = std::is_same_v<Maps, HashJoin::MapsAll> ? sizeof(RowRefList::Batch) + alignof(RowRefList::Batch) - 1 : 0;
        if (!task.settings.check_spill_budget || (node_bytes == 0 && key_bytes_per_row == 0))
            return rows;

        const auto arena_bytes = [&](size_t count)
        {
            return count * node_bytes + static_cast<size_t>(std::ceil(static_cast<double>(count) * key_bytes_per_row));
        };
        const size_t grown = arena.allocatedBytes() - arena_before;
        while (!task.reserveArena(grown + task.table.arenaGrowthBound(arena, arena_bytes(rows))))
        {
            if (rows == 1)
                return 0;
            const size_t fit = arena.remainingSpaceInCurrentMemoryChunk() / arena_bytes(1);
            rows = std::max<size_t>(1, std::min(rows / 2, fit));
        }
        return rows;
    }

    bool insertBlock(InputBlock & block)
    {
        task.checkBeforeInsert();
        const auto & selector = block.selector;
        if (!selector.size())
        {
            task.build.publishBlocks(1);
            return true;
        }

        const BuildKeyColumns input(task, block);
        auto getter = createJoinKeyGetter<KeyGetter, asof>(input.columns, task.table.keySizes(), task.table.keyRange());
        const UInt8 * skip = nullptr;
        if constexpr (PreparedKeyGetter<KeyGetter>)
            skip = input.skipRows(getter);

        double key_bytes_per_row = 0;
        if constexpr (copiesKeysToArena(type))
            if (task.settings.check_spill_budget)
                key_bytes_per_row = averageKeyBytes(input.columns);

        return withBucket(0, [&]([[maybe_unused]] auto & map, [[maybe_unused]] const JoinGrowthStop & stop)
        {
            const JoinGrowthStop * growth_stop = nullptr;
            if constexpr (!is_partitioned_fixed_table<Table>)
                if (stop.growth_disabled && map.getGrower().overflow(map.size() + selector.size()))
                    growth_stop = &stop;

            for (size_t begin = 0; begin < selector.size() && !task.build.stopped();)
            {
                const size_t size = reserveBlockRows(selector.size() - begin, key_bytes_per_row);
                if (!size)
                    return false;
                const bool inserted = selector.isContinuousRange()
                    ? insertKeys<false>(getter, block, input, skip, growth_stop, begin, size)
                    : insertKeys<true>(getter, block, input, skip, growth_stop, begin, size);
                if (!inserted)
                    return false;
                begin += size;
            }
            return true;
        });
    }

    bool insert(const PartitionToInsert & partition) override
    {
        task.checkBeforeInsert();
        return withBucket(partition.index, [&](auto & map, const JoinGrowthStop & stop)
        {
            const bool prefetch = task.settings.enable_software_prefetch && map.getBufferSizeInBytes() > prefetch_threshold;
            const bool use_ring = prefetch && partition.rows >= insert_ring_min_rows;
            for (Buffer * buffer = partition.first; buffer; buffer = buffer->next)
            {
                size_t limit = max_insert_rows;
                for (size_t begin = 0; begin < buffer->row_count;)
                {
                    const char * data = buffer->data() + begin * Record::bytes;
                    const size_t rows = reserveRows(data, std::min<size_t>(buffer->row_count - begin, limit));
                    if (!rows || !insertRows<type, Maps, locator>(map, stop, task, arena, data, rows, prefetch, use_ring, counts))
                        return false;
                    if (task.build.stopped())
                        return true;

                    begin += rows;
                    /// Bound rescans of string lengths when only a short prefix fits.
                    limit = std::min(max_insert_rows, 2 * rows);
                }
            }
            return true;
        });
    }
};

}

template <typename Maps>
BuildResult BuildTask::run()
{
    return table.dispatchType(
        [&]<HashJoin::Type type>() -> BuildResult
        {
            return withLocator<Maps>(
                settings.must_keep_right_blocks,
                [&]<Locator locator>() { return runTyped<type, Maps, locator>(); });
        });
}

template <HashJoin::Type type, typename Maps, Locator locator>
BuildResult BuildTask::runTyped()
{
    using Operations = detail::BatchOperations<type, Maps, locator>;
    chassert(Operations::Record::bytes == build.layout.record_bytes);
    auto & map = HashJoinTable::typedMap<type, Maps>(table);

    /// Estimate a worker's cache footprint from this bucket's size and its share of the buckets.
    const size_t partitions_per_worker = (build.layout.partition_count + build.worker_count - 1) / build.worker_count;
    const size_t prefetch_threshold = getMinBytesForPrefetchInJoin() * 4 / 5 / partitions_per_worker;
    Operations operations(*this, map, prefetch_threshold);

    SCOPE_EXIT({
        if (operations.counts.inserted_keys)
            table.num_keys.fetch_add(operations.counts.inserted_keys, std::memory_order_relaxed);
        settleArenaBytes(operations.arena.allocatedBytes() - operations.arena_before);
    });

    BuildResult result;
    if constexpr (Operations::Table::NUM_BUCKETS == 1)
    {
        for (size_t i = build.first_block; i < build.endBlock() && !build.stopped(); ++i)
        {
            const bool inserted = operations.insertBlock(build.blocks[i]);
            /// The estimate uses average string lengths. Charge actual growth before checking the next block.
            if (settings.check_spill_budget)
            {
                const size_t bytes = operations.arena.allocatedBytes();
                settleArenaBytes(bytes - operations.arena_before);
                operations.arena_before = bytes;
            }
            if (!inserted || (settings.check_spill_budget && exhausted()))
            {
                result.capacity_limit_reached = true;
                break;
            }
        }
    }
    else
        result = BuildWorker(build, worker).run(*this, operations);
    const auto & counts = operations.counts;
    if constexpr (type == HashJoin::Type::two_level_key_packed_string || type == HashJoin::Type::key_packed_string)
    {
        ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysInline, counts.emplaced_keys - counts.hashed_keys);
        ProfileEvents::increment(ProfileEvents::JoinPackedStringKeysHashed, counts.hashed_keys);
    }
    result.all_values_unique = counts.all_values_unique;
    return result;
}

}
