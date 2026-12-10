/// The merge kernels of the adaptive aggregation: the partition-wise merge of the staged records with the source
/// tables, and the conversion of each bucket. They are member templates of `Aggregator` (defined here rather than in
/// `Aggregator.cpp`, following `ClientBaseOptimizedParts.cpp`), dispatched over the aggregation-method variants.

#include <algorithm>
#include <bit>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Arena.h>
#include <Common/CacheLine.h>
#include <Common/FailPoint.h>
#include <Common/assert_cast.h>
#include <Common/ProfileEvents.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/ThreadPool.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/ReadBufferFromMemory.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Interpreters/AdaptiveAggregation/TopK/GrowingCountTopK.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/RowDataStore.h>
#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>

namespace ProfileEvents
{
    extern const Event AdaptiveAggregationDrainedRecords;
    extern const Event AdaptiveAggregationMergeUnits;
    extern const Event AdaptiveAggregationPrunedUnits;
    extern const Event AdaptiveAggregationPrunedRecords;
    extern const Event AdaptiveAggregationCountFirstUnits;
    extern const Event AdaptiveAggregationBucketsRetired;
    extern const Event AdaptiveAggregationAdmittedKeys;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_AGGREGATED_DATA_VARIANT;
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char adaptive_aggregation_drain_create_states_throw[];
}

namespace
{
    /// Applies `f` to the two-level method the variant currently holds. The destination of the adaptive merge is
    /// two-level, so any other type is a logical error.
    template <typename F>
    void visitTwoLevelVariant(DB::AggregatedDataVariants & variants, F && f)
    {
#define M(NAME) \
    else if (variants.type == DB::AggregatedDataVariants::Type::NAME) \
        f(*variants.NAME);

        if (false) {} /// NOLINT
        APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M
        else
            throw DB::Exception(
                DB::ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant in the adaptive merge.");
    }

    /// The key holder (see `keyHolderGetKey`) of a staged key that its record format read back (see
    /// `readStagedKey` and `StagedKeysAndPackedStringKey::readKey`). A string-like key points into its
    /// record, which the merge frees only after converting the unit. With `copy_keys`, the record is in a
    /// block read back from a spill, which the next block overwrites, so the holder copies the key into
    /// `arena` when a table keeps it.
    template <bool copy_keys, typename Key>
    auto ALWAYS_INLINE stagedKeyHolder(const Key & key, [[maybe_unused]] DB::Arena * arena)
    {
        if constexpr (copy_keys && std::is_same_v<Key, std::string_view>)
            return DB::ArenaKeyHolder{key, *arena};
        else if constexpr (copy_keys && std::is_same_v<Key, PackedStringRef>)
            return DB::ArenaPackedStringHolder{key, *arena};
        else if constexpr (copy_keys && is_keys_and_packed_string<Key>)
            return DB::ArenaKeysAndPackedStringHolder<decltype(Key::keys)>{key, *arena};
        else
            return key;
    }

    /// Emplaces a staged key, as its record format reads it back, into `table` with its routing hash, copying it into
    /// `arena` if `copy_keys` (see `stagedKeyHolder`).
    template <bool copy_keys, typename Table, typename Key>
    void ALWAYS_INLINE emplaceStagedKey(
        Table & table, DB::Arena * arena, const Key & key, size_t routing_hash, typename Table::LookupResult & it, bool & inserted)
    {
        table.emplace(stagedKeyHolder<copy_keys>(key, arena), it, inserted, routing_hash);
    }

    /// Prefetches the table slot of a staged record of `format` ahead of its emplace: hash-organized
    /// tables by the routing hash, string tables from the key bytes and the hash, and a table of
    /// fixed-width values and a string by the hash and by whether the string is empty, which the
    /// record tells.
    template <typename Key, typename Table, typename Format>
    void ALWAYS_INLINE prefetchStagedKey(Table & table, const Format & format, const char * record, size_t routing_hash)
    {
        if constexpr (requires { table.prefetchByHash(routing_hash); })
            table.prefetchByHash(routing_hash);
        else if constexpr (std::is_same_v<Key, std::string_view>)
        {
            const auto [key_pos, key_size] = format.key(record);
            table.prefetch(std::string_view(key_pos, key_size), routing_hash);
        }
        else if constexpr (is_keys_and_packed_string<Key>)
            table.prefetchByHash(routing_hash, /*empty_string=*/ !format.hasString(record));
    }

    /// Whether a walk over staged records prefetches the table slots of the records ahead: into a table that has outgrown
    /// the cache, or for string keys, whose emplace compares key bytes behind the slot. Prefetching a cache-resident slot
    /// is pure overhead.
    template <typename Key, typename Table>
    bool prefetchesStagedKeys(const Table & table)
    {
        return DB::adaptive_key_stages_bytes<Key> || table.getBufferSizeInBytes() > DB::adaptive_drain_prefetch_min_table_bytes;
    }

    /// The filters of a walk over staged records (see `walkStagedRecords`), which take a record by the routing hash of its
    /// key: every record, or the records of the count bins that the top-K pruning keeps alive.
    struct AllStagedRecords
    {
        static constexpr bool takes(UInt64) { return true; }
    };

    struct AliveBinRecords
    {
        const bool * alive_bins;

        [[nodiscard]] bool ALWAYS_INLINE takes(UInt64 hash) const { return alive_bins[DB::bucketCountBin(hash)]; }
    };

    /// The filter of the best groups of a count-first unit: their hashes, sorted, and a bitset on 12 bits of them. A
    /// walk tests every record, so the bitset answers for nearly all of them with one predictable branch, before the
    /// search that would mispredict on random hashes. A group that shares the hash of a best one passes as well, and the
    /// conversion ranks it by its count with the others.
    class BestHashFilter
    {
    public:
        /// Sorts `hashes_`, which must outlive the filter.
        explicit BestHashFilter(DB::PaddedPODArray<UInt64> & hashes_)
            : hashes(hashes_)
        {
            std::sort(hashes_.begin(), hashes_.end());
            for (const UInt64 hash : hashes)
                bits[(hash >> 6) & 63] |= UInt64{1} << (hash & 63);
        }

        [[nodiscard]] bool ALWAYS_INLINE contains(UInt64 hash) const
        {
            return ((bits[(hash >> 6) & 63] >> (hash & 63)) & 1) && std::binary_search(hashes.begin(), hashes.end(), hash);
        }

        [[nodiscard]] bool ALWAYS_INLINE takes(UInt64 hash) const { return contains(hash); }

    private:
        const DB::PaddedPODArray<UInt64> & hashes;
        std::array<UInt64, 64> bits{};
    };

    /// How many records a walk took and how many it skipped.
    struct StagedRecordWalk
    {
        size_t taken = 0;
        size_t skipped = 0;
    };

    /// Walks the records of `ranges`, written in `format`, in order and calls `apply(record, hash)` for
    /// every record whose routing hash `filter` takes. With `prefetch`, which the caller decides once for
    /// the walk, it prefetches the table slot of the taken record `adaptive_drain_prefetch_look_ahead`
    /// positions ahead. Either way, it requests every range into L2 one range ahead. The format, the filter
    /// and `apply` run once per record, so all of them are inlined into the loop.
    template <typename Key, typename Format, typename Table, typename Filter, typename Apply>
    StagedRecordWalk ALWAYS_INLINE walkStagedRecords(
        Format format, Table & table, const DB::AdaptiveRecordRanges & ranges, const Filter & filter, bool prefetch, Apply && apply)
    {
        StagedRecordWalk walk;
        const auto walk_ranges = [&]<bool with_prefetch>() ALWAYS_INLINE
        {
            /// A range is cold until its records are read, and the hardware prefetchers start a new stream
            /// only after its first misses. So whichever reader enters a range first, the prefetch cursor or
            /// else the walk, requests the following range into L2, up to a page.
            const auto request_range = [&](size_t range_index) ALWAYS_INLINE
            {
                if (range_index >= ranges.size())
                    return;
                const char * line = ranges[range_index].data();
                const char * const end = line + std::min<size_t>(ranges[range_index].size(), DB::adaptive_drain_range_prefetch_bytes);
                for (; line < end; line += CH_CACHE_LINE_SIZE)
                    __builtin_prefetch(line, /*rw=*/0, /*locality=*/2);
            };

            /// The prefetch cursor runs the look-ahead distance in front of the walk and crosses from one range to the
            /// next as the walk does: a partition's ranges are as small as a first chunk of a few kilobytes, so
            /// restarting the distance in every range would leave a good share of the records unprefetched.
            [[maybe_unused]] size_t ahead_range = 0;
            [[maybe_unused]] const char * ahead = nullptr;
            [[maybe_unused]] const char * ahead_end = nullptr;
            [[maybe_unused]] const auto prefetch_next = [&]() ALWAYS_INLINE
            {
                while (ahead == ahead_end)
                {
                    if (ahead_range == ranges.size())
                        return;
                    ahead = ranges[ahead_range].data();
                    ahead_end = ahead + ranges[ahead_range].size();
                    ++ahead_range;
                    request_range(ahead_range);
                }
                const UInt64 hash = format.hash(table, ahead);
                if (filter.takes(hash))
                    prefetchStagedKey<Key>(table, format, ahead, hash);
                ahead += format.bytes(ahead);
            };
            if constexpr (with_prefetch)
                for (size_t i = 0; i < DB::adaptive_drain_prefetch_look_ahead; ++i)
                    prefetch_next();

            for (size_t range_index = 0; range_index < ranges.size(); ++range_index)
            {
                if constexpr (!with_prefetch)
                    request_range(range_index + 1);
                const char * record = ranges[range_index].data();
                const char * const end = record + ranges[range_index].size();
                while (record < end)
                {
                    if constexpr (with_prefetch)
                        prefetch_next();
                    const UInt64 hash = format.hash(table, record);
                    if (filter.takes(hash))
                    {
                        apply(record, hash);
                        ++walk.taken;
                    }
                    else
                    {
                        ++walk.skipped;
                    }
                    record += format.bytes(record);
                }
            }
        };
        if (prefetch)
            walk_ranges.template operator()<true>();
        else
            walk_ranges.template operator()<false>();
        return walk;
    }

    /// Visits every cell of a map table with its key as the table stores it, its mapped value and its
    /// hash: from the iterator, which reads a saved hash instead of rehashing, where the table has one,
    /// and through `forEachValueWithHash` for the tables whose sub-maps share no iterator. These are the
    /// string table, which hands out the short keys as views that only `emplaceIteratedKey` may read,
    /// and the table of fixed-width keys and a string.
    template <typename Table, typename Callback>
    void forEachMappedCellWithHash(Table & table, Callback && callback)
    {
        if constexpr (requires { table.begin(); })
        {
            for (auto it = table.begin(), end = table.end(); it != end; ++it)
                callback(Table::cell_type::getKey(it->getValue()), it->getMapped(), it.getHash());
        }
        else
        {
            table.forEachValueWithHash(callback);
        }
    }

    /// Visits every cell of a map table like `forEachMappedCellWithHash`, but hands out a callable that returns the
    /// cell's hash, valid during the call, for a caller that needs the hashes of a few cells: an iterator over a table
    /// without saved hashes rehashes the key.
    template <typename Table, typename Callback>
    void forEachMappedCellWithHashOnDemand(Table & table, Callback && callback)
    {
        if constexpr (requires { table.begin(); })
        {
            for (auto it = table.begin(), end = table.end(); it != end; ++it)
                callback(it->getMapped(), [&it] { return it.getHash(); });
        }
        else
        {
            table.forEachValueWithHash([&](const auto &, auto & mapped, size_t hash) { callback(mapped, [hash] { return hash; }); });
        }
    }

    /// The staged records of the buckets that a merge task merges as one, partition by partition: the
    /// producers' chunks of a partition and its spill stream (see
    /// `AdaptiveAggregationSession::SpilledPartition`). A partition is named by its offset `sub` from the
    /// first partition of the buckets, which runs past the partitions of one bucket when the task merges
    /// several. A merge unit takes the partitions [first_sub, end_sub): `forEachInMemoryPartition` hands out
    /// their records in memory, valid until `release`, and `forEachSpilledBlock` reads their spilled records
    /// back a block at a time, once per pass of the caller, each block valid only during its call. `release`
    /// frees both.
    class AdaptiveBucketRecords
    {
    public:
        AdaptiveBucketRecords(DB::AdaptiveAggregationSession & session_, size_t bucket, size_t buckets)
            : session(session_)
            , first_partition(session_.layout.firstPartition(bucket))
            , partitions(session_.layout.partitionsPerBucket() * buckets)
        {
        }

        /// The record counts of the buckets' partitions, in the producers' chunks and in their spill streams. A
        /// producer keeps the counts of consecutive partitions together, so the producers are read one after another.
        [[nodiscard]] std::vector<size_t> recordsOfPartitions() const
        {
            std::vector<size_t> records(partitions);
            for (size_t sub = 0; sub < partitions; ++sub)
                records[sub] = spilledOf(sub).recordCount();
            for (const auto & producer : session.producer_buffers)
                for (size_t sub = 0; sub < partitions; ++sub)
                    records[sub] += producer->recordsOf(first_partition + sub);
            return records;
        }

        /// Calls `f(ranges)` with the records in memory of each partition in [first_sub, end_sub), its chunks of every
        /// producer.
        template <typename F>
        void forEachInMemoryPartition(size_t first_sub, size_t end_sub, DB::AdaptiveRecordRanges & ranges, F && f) const
        {
            for (size_t sub = first_sub; sub < end_sub; ++sub)
            {
                ranges.clear();
                for (const auto & producer : session.producer_buffers)
                    producer->forEachChunk(first_partition + sub, [&](std::string_view records) { ranges.push_back(records); });
                f(ranges);
            }
        }

        /// Calls `f(ranges)` with the records of each block of the spill streams of the partitions in [first_sub,
        /// end_sub), read back a block at a time (see `SpilledPartition::readBack`), until a call returns false. Out of
        /// line, so the code of the units that did not spill stays as it is.
        template <typename F>
        void NO_INLINE forEachSpilledBlock(size_t first_sub, size_t end_sub, DB::AdaptiveRecordRanges & ranges, F && f)
        {
            bool keep_reading = true;
            for (size_t sub = first_sub; sub < end_sub && keep_reading; ++sub)
            {
                spilledOf(sub).readBack([&](PaddedSpan<const char> block)
                {
                    ranges.clear();
                    ranges.emplace_back(block.data(), block.size());
                    keep_reading = f(ranges);
                    return keep_reading;
                });
            }
        }

        /// Frees the records of the partitions [first_sub, end_sub) of the buckets: the producers' chunks and the spill
        /// streams, which a unit that the top-K pruning skips leaves unread. Every producer releases its partitions
        /// in one batch, and the next producer's are prefetched meanwhile.
        void release(size_t first_sub, size_t end_sub)
        {
            const auto & producers = session.producer_buffers;
            for (size_t i = 0; i < producers.size(); ++i)
            {
                if (i + 1 < producers.size())
                    producers[i + 1]->prefetchRelease(first_partition + first_sub, end_sub - first_sub);
                producers[i]->releasePartitions(first_partition + first_sub, end_sub - first_sub);
            }
            for (size_t sub = first_sub; sub < end_sub; ++sub)
                spilledOf(sub).release();
        }

    private:
        [[nodiscard]] DB::AdaptiveAggregationSession::SpilledPartition & spilledOf(size_t sub) const
        {
            return session.spilled_partitions[first_partition + sub];
        }

        DB::AdaptiveAggregationSession & session;
        const size_t first_partition;
        const size_t partitions;
    };

    /// Visits every cell of a set table, whose cells hold only keys, with its key as the table stores it and its hash,
    /// as `forEachMappedCellWithHash` does for a map table. The set of fixed-width keys and a string has no iterator
    /// over its sub-tables, and visits its keys through `forEachValueWithHash`.
    template <typename Table, typename Callback>
    void forEachKeyCellWithHash(Table & table, Callback && callback)
    {
        if constexpr (requires { table.begin(); })
        {
            for (auto it = table.begin(), end = table.end(); it != end; ++it)
                callback(Table::cell_type::getKey(it->getValue()), it.getHash());
        }
        else
        {
            table.forEachValueWithHash(callback);
        }
    }

    /// A source of the adaptive bucket merge is two-level, or single-level with an index of its cells (see
    /// `DB::AggregatedDataVariants::indexCells`), whose partitions are those of the session's layout, which
    /// maps a bucket to its partitions. These count and visit the cells of a source's buckets either way.
    template <typename Method>
    size_t sourceCellCount(DB::AggregatedDataVariants & source, const DB::AdaptivePartitionLayout & layout, size_t bucket, size_t buckets)
    {
        if (source.isTwoLevel())
        {
            size_t cells = 0;
            for (size_t b = bucket; b < bucket + buckets; ++b)
                cells += DB::getDataVariant<Method>(source).data.impls[b].size();
            return cells;
        }
        return source.cellIndex().cellCount(layout.firstPartition(bucket), layout.firstPartition(bucket + buckets));
    }

    /// Calls `f(table)` with the table of `source`, a source of the adaptive merge of `Method`, a method that
    /// keeps the NULL key in a slot of its own outside the cells (see `DB::keeps_null_key_slot`): the table
    /// of `Method`, which keeps the slot in the table of bucket 0 (see `AggregationDataWithNullKeyTwoLevel`),
    /// or that of its single-level twin.
    template <typename Method, typename F>
    void visitSourceTableWithNullKey(DB::AggregatedDataVariants & source, F && f)
    {
        static_assert(DB::keeps_null_key_slot<Method>);
        if (source.isTwoLevel())
        {
            f(DB::getDataVariant<Method>(source).data);
            return;
        }
#define M(NAME) \
        else if (source.type == DB::AggregatedDataVariants::Type::NAME) \
        { \
            if constexpr (std::is_same_v<std::decay_t<decltype(*source.NAME##_two_level)>, Method>) \
                f(source.NAME->data); \
            else \
                throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "A source of the adaptive merge has another method."); \
        }

        if (false) {} /// NOLINT
        APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
#undef M
        else
            throw DB::Exception(
                DB::ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant in the adaptive merge.");
    }

    /// Visits the cells of `bucket` of a source of a map method like `forEachMappedCellWithHash`.
    template <typename Method, typename Callback>
    void forEachCellOfSourceBucket(
        DB::AggregatedDataVariants & source, const DB::AdaptivePartitionLayout & layout, size_t bucket, Callback && callback)
    {
        if (source.isTwoLevel())
            forEachMappedCellWithHash(DB::getDataVariant<Method>(source).data.impls[bucket], callback);
        else
            source.cellIndex().forEachCell<DB::AdaptiveBucketTable<Method>>(
                layout.firstPartition(bucket), layout.firstPartition(bucket + 1), callback);
    }

    /// Takes the state of a source group into `place`, the group's slot in the table of a merge unit: the
    /// state of a group new in the table (`inserted`) is adopted, and an aggregation by a lone `count` adds
    /// the count. Otherwise the state is to merge into the table's: `place` and the source's slot go to
    /// `task.places` and `task.source_slots` for `DB::Aggregator::mergeSourceStates`. A state that is taken
    /// at once leaves the source's slot null.
    ALWAYS_INLINE void adoptOrCollectSourceState(
        bool is_simple_count, bool inserted, DB::AggregateDataPtr & place, DB::AggregateDataPtr & source_place, DB::AdaptiveMergeTask & task)
    {
        if (is_simple_count)
        {
            if (inserted)
                DB::getInlineCountState(place) = DB::getInlineCountState(source_place);
            else
                DB::getInlineCountState(place) += DB::getInlineCountState(source_place);
            source_place = nullptr;
        }
        else if (inserted)
        {
            place = source_place;
            source_place = nullptr;
        }
        else
        {
            task.places.push_back(place);
            task.source_slots.push_back(&source_place);
        }
    }

    /// The source cells of the merge units of the buckets merged as one (see
    /// `DB::Aggregator::mergeAndConvertAdaptiveBucketImpl`), a unit being a run of the partitions of the
    /// buckets. The partitions of the cell index of a source are those of the layout, so an indexed source has
    /// the cells of a unit in one run of positions per key class of its index, read in place. A two-level
    /// source keeps the cells of a bucket in one table, which the constructor routes to the units by the
    /// same hash bits that partitioned the staged records.
    template <typename Method>
    class AdaptiveUnitSourceCells
    {
    public:
        AdaptiveUnitSourceCells(
            DB::ManyAggregatedDataVariants & data_,
            const DB::AdaptivePartitionLayout & layout,
            size_t bucket,
            size_t buckets,
            size_t units)
            : data(data_)
            , partitions_per_unit(layout.partitionsPerBucket() * buckets / units)
            , first_partition(layout.firstPartition(bucket))
            , routed(units)
        {
            const size_t unit_shift = std::countr_zero(partitions_per_unit);
            const auto unit_of = [&](size_t hash)
            {
                const size_t partition = layout.partitionOf(hash);
                chassert(layout.bucketOf(partition) >= bucket && layout.bucketOf(partition) < bucket + buckets);
                return (partition - first_partition) >> unit_shift;
            };
            for (size_t i = 1; i < data.size(); ++i)
            {
                if (!data[i]->isTwoLevel())
                {
                    chassert(data[i]->cellIndex().numPartitions() == layout.numPartitions());
                    continue;
                }
                for (size_t b = bucket; b < bucket + buckets; ++b)
                {
                    auto & table = DB::getDataVariant<Method>(*data[i]).data.impls[b];
                    if constexpr (DB::MapAggregationMethod<Method>)
                        forEachMappedCellWithHash(
                            table,
                            [&](const auto & key, DB::AggregateDataPtr & mapped, size_t hash)
                            { routed[unit_of(hash)].push_back({key, &mapped, hash}); });
                    else
                        forEachKeyCellWithHash(
                            table, [&](const auto & key, size_t hash) { routed[unit_of(hash)].push_back({key, nullptr, hash}); });
                }
            }

            if constexpr (DB::keeps_null_key_slot<Method>)
            {
                if (bucket == 0)
                {
                    for (size_t i = 1; i < data.size(); ++i)
                        visitSourceTableWithNullKey<Method>(*data[i], [&](auto & source)
                        {
                            if (source.hasNullKeyData())
                                null_key_sources.push_back(i);
                        });
                }
            }
        }

        /// Calls `callback(key, mapped, hash)` for each source cell of `unit`, those of the indexed sources first: `mapped`
        /// is the slot of the cell's states, or null for a set method.
        template <typename Callback>
        void forEach(size_t unit, Callback && callback) const
        {
            const size_t unit_first_partition = first_partition + unit * partitions_per_unit;
            const size_t unit_end_partition = unit_first_partition + partitions_per_unit;
            for (size_t i = 1; i < data.size(); ++i)
            {
                if (data[i]->isTwoLevel())
                    continue;
                data[i]->cellIndex().forEachCell<BucketTable>(
                    unit_first_partition,
                    unit_end_partition,
                    [&](const auto & key, [[maybe_unused]] auto && mapped, size_t hash)
                    {
                        if constexpr (DB::MapAggregationMethod<Method>)
                            callback(key, &mapped, hash);
                        else
                            callback(key, nullptr, hash);
                    });
            }
            for (const auto & cell : routed[unit])
                callback(cell.key, cell.mapped, cell.hash);
        }

        /// Calls `f(table)` with the table of each source whose slot of the NULL key (see
        /// `DB::keeps_null_key_slot`) holds the key, for `unit`. The slot is outside the cells, and a
        /// two-level table keeps it in bucket 0, so unit 0 of bucket 0 takes them all.
        template <typename F>
        void forEachSourceTableWithNullKey(size_t unit, F && f) const
        {
            if constexpr (DB::keeps_null_key_slot<Method>)
            {
                if (unit != 0)
                    return;
                for (size_t i : null_key_sources)
                    visitSourceTableWithNullKey<Method>(*data[i], f);
            }
        }

        /// Whether some source holds the NULL key in its slot for `unit` (see
        /// `forEachSourceTableWithNullKey`).
        [[nodiscard]] bool hasNullKeys(size_t unit) const { return unit == 0 && !null_key_sources.empty(); }

        /// How many source cells `unit` has, counting the NULL key of every source that holds it as one.
        [[nodiscard]] size_t count(size_t unit) const
        {
            const size_t unit_first_partition = first_partition + unit * partitions_per_unit;
            size_t cells = routed[unit].size() + (unit == 0 ? null_key_sources.size() : 0);
            for (size_t i = 1; i < data.size(); ++i)
                if (!data[i]->isTwoLevel())
                    cells += data[i]->cellIndex().cellCount(unit_first_partition, unit_first_partition + partitions_per_unit);
            return cells;
        }

    private:
        /// The bucket tables of the two-level variant of the method, whose cells the index of a single-level table holds.
        using BucketTable = DB::AdaptiveBucketTable<Method>;

        struct RoutedCell
        {
            typename BucketTable::key_type key;
            DB::AggregateDataPtr * mapped;
            size_t hash;
        };

        /// The first variants are the destination of the merge, the others its sources.
        DB::ManyAggregatedDataVariants & data;
        const size_t partitions_per_unit;
        const size_t first_partition;
        std::vector<std::vector<RoutedCell>> routed;
        /// The sources whose slot of the NULL key holds the key, for bucket 0 (see
        /// `forEachSourceTableWithNullKey`).
        std::vector<size_t> null_key_sources;
    };

    /// Decodes the variable-size arguments of argument records of `format` into one column per variable field of
    /// `layout`, in the order of the records. The values of a record follow its key: a `String` as `writeStagedString`
    /// staged it, appended without a read buffer or a virtual call, and another value in its column's own serialization.
    template <typename Format>
    MutableColumns decodeStagedVariableArguments(
        const Format & format, const AdaptiveArgumentLayout & layout, const RowPointers & records)
    {
        MutableColumns columns;
        std::vector<ColumnString *> string_columns;
        columns.reserve(layout.variable_fields.size());
        string_columns.reserve(layout.variable_fields.size());
        for (const auto & field : layout.variable_fields)
        {
            auto column = field.type->createColumn();
            column->reserve(records.size());
            string_columns.push_back(isStagedString(field) ? &assert_cast<ColumnString &>(*column) : nullptr);
            columns.push_back(std::move(column));
        }

        const IColumn::SerializationSettings serialization_settings;
        for (const char * record : records)
        {
            const auto [key_pos, key_size] = format.key(record);
            const char * value = key_pos + key_size;
            for (size_t j = 0; j < columns.size(); ++j)
            {
                if (auto * string = string_columns[j])
                {
                    const std::string_view staged = readStagedString(value);
                    string->insertData(staged.data(), staged.size());
                }
                else
                {
                    ReadBufferFromMemory in(value, record + format.bytes(record) - value);
                    columns[j]->deserializeAndInsertFromArena(in, &serialization_settings);
                    value = in.position();
                }
            }
        }
        return columns;
    }

}

template <typename Method, bool copy_keys, typename Table, typename Filter>
size_t NO_INLINE Aggregator::drainAdaptivePartition(
    Table & table,
    Arena * arena,
    const AdaptiveRecordRanges & ranges,
    const Filter & filter,
    PaddedPODArray<AggregateDataPtr> & places,
    RowPointers & records) const
{
    using Key = AdaptiveRecordKey<Method>;
    const bool prefetch = prefetchesStagedKeys<Key>(table);

    /// `fiu_do_on` calls `fiu_fail` only after the first failpoint has been enabled in the process, and from
    /// then on at every check, even after that failpoint is disabled. `fiu_fail` takes process-wide locks of
    /// libfiu: about a microsecond per call with a dozen merging threads, more than creating the states of a
    /// key. So a drain asks once, at its first created key, and a `ONCE` failpoint is still consumed only by
    /// a created key.
    bool states_failure_checked = false;
    const auto inject_states_failure = [&]() ALWAYS_INLINE
    {
        if (states_failure_checked)
            return;
        states_failure_checked = true;
        /// Stands for the creation of the states failing, as on a memory limit: the key stays in the
        /// table with a null state.
        fiu_do_on(FailPoints::adaptive_aggregation_drain_create_states_throw,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injected fault while creating the states of a merged key");
        });
    };

    StagedRecordWalk walk;
    visitStagedRecordFormat<Method, /*multiplicity_from_layout=*/true>(
        adaptive_argument_layout.get(), is_simple_count, adaptive_packed_key_bytes, [&]<typename Record>(const Record & format) ALWAYS_INLINE
    {
        if constexpr (Record::with_count)
        {
            walk = walkStagedRecords<Key>(
                format,
                table,
                ranges,
                filter,
                prefetch,
                [&](const char * record, UInt64 hash) ALWAYS_INLINE
                {
                    typename Table::LookupResult it;
                    bool inserted = false;
                    emplaceStagedKey<copy_keys>(table, arena, format.readKey(record, hash), hash, it, inserted);
                    if constexpr (MapAggregationMethod<Method>)
                    {
                        if (inserted)
                            getInlineCountState(it->getMapped()) = format.count(record);
                        else
                            getInlineCountState(it->getMapped()) += format.count(record);
                    }
                });
        }
        else if constexpr (!Record::with_arguments)
        {
            /// A map method without aggregate functions still gives a new key a place, of no size.
            walk = walkStagedRecords<Key>(
                format,
                table,
                ranges,
                filter,
                prefetch,
                [&](const char * record, UInt64 hash) ALWAYS_INLINE
                {
                    typename Table::LookupResult it;
                    bool inserted = false;
                    emplaceStagedKey<copy_keys>(table, arena, format.readKey(record, hash), hash, it, inserted);
                    if constexpr (MapAggregationMethod<Method>)
                    {
                        if (inserted)
                        {
                            it->getMapped() = nullptr;
                            inject_states_failure();
                            AggregateDataPtr place = arena->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
                            createAggregateStates(place);
                            it->getMapped() = place;
                        }
                    }
                });
        }
        else if constexpr (MapAggregationMethod<Method>)
        {
            bool use_compiled_functions = false;
#if USE_EMBEDDED_COMPILER
            use_compiled_functions = compiled_aggregate_functions_holder != nullptr;
#endif

            places.clear();
            records.clear();

            walk = walkStagedRecords<Key>(
                format,
                table,
                ranges,
                filter,
                prefetch,
                [&](const char * record, UInt64 hash) ALWAYS_INLINE
                {
                    typename Table::LookupResult it;
                    bool inserted = false;
                    emplaceStagedKey<copy_keys>(table, arena, format.readKey(record, hash), hash, it, inserted);
                    if (inserted)
                    {
                        it->getMapped() = nullptr;
                        inject_states_failure();
                        AggregateDataPtr place = arena->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
                        createAggregateStates(place, use_compiled_functions);
                        it->getMapped() = place;
                    }
                    places.push_back(it->getMapped());
                    records.push_back(record);

                    /// A record that combined several misses of its key stands for their rows (see
                    /// `AdaptiveMissCombiner`): each `count` takes one of them with the record's arguments
                    /// (see `executeStagedArgumentRecords`), and the others here, from the record's
                    /// multiplicity. The walk has just read the record's key, which follows the multiplicity,
                    /// so the multiplicity costs no wait on memory here, while a pass over the records
                    /// afterwards would wait on each of them once more.
                    if constexpr (Record::with_multiplicity)
                    {
                        const UInt32 further_rows = format.multiplicity(record) - 1;
                        if (further_rows)
                        {
                            for (const size_t aggregate : adaptive_row_selection->count_aggregates)
                                getCountState(it->getMapped() + offsets_of_aggregate_states[aggregate]) += further_rows;
                        }
                    }
                });

            if (!places.empty())
                executeStagedArgumentRecords(format, arena, places, records, use_compiled_functions);
        }
    });

    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationDrainedRecords, walk.taken);
    return walk.skipped;
}

namespace
{

struct HashedStagedRecord
{
    UInt64 hash;
    const char * record;
};

struct HotKeyCandidate
{
    size_t records;
    UInt64 hash;
    const char * record;
};

/// Not templates: every instantiation of the admission shares one copy of each sort.
void NO_INLINE sortByHash(VectorWithMemoryTracking<HashedStagedRecord> & records)
{
    std::sort(records.begin(), records.end(), [](const auto & a, const auto & b) { return a.hash < b.hash; });
}

void NO_INLINE sortMostRecordsFirst(VectorWithMemoryTracking<HotKeyCandidate> & candidates)
{
    std::sort(candidates.begin(), candidates.end(), [](const auto & a, const auto & b)
    {
        return a.records != b.records ? a.records > b.records : a.hash < b.hash;
    });
}

/// The keys with at least two of `records` (sorted by hash), most records first. Equal hashes may hold distinct keys.
template <typename Format>
VectorWithMemoryTracking<HotKeyCandidate>
repeatedStagedKeys(const Format & format, const VectorWithMemoryTracking<HashedStagedRecord> & records)
{
    using Key = std::decay_t<decltype(format.readKey(records[0].record, records[0].hash))>;
    struct Group
    {
        Key key;
        size_t records;
        const char * first;
    };
    VectorWithMemoryTracking<Group> groups;
    VectorWithMemoryTracking<HotKeyCandidate> candidates;
    for (size_t run = 0; run < records.size();)
    {
        size_t run_end = run + 1;
        while (run_end < records.size() && records[run_end].hash == records[run].hash)
            ++run_end;
        if (run_end - run >= 2)
        {
            groups.clear();
            for (size_t i = run; i < run_end; ++i)
            {
                const Key key = format.readKey(records[i].record, records[i].hash);
                auto group = std::find_if(groups.begin(), groups.end(), [&](const Group & g) { return g.key == key; });
                if (group == groups.end())
                    groups.push_back({key, 1, records[i].record});
                else
                    ++group->records;
            }
            for (const auto & group : groups)
                if (group.records >= 2)
                    candidates.push_back({group.records, records[run].hash, group.first});
        }
        run = run_end;
    }
    sortMostRecordsFirst(candidates);
    return candidates;
}

}

template <typename LocalMethod, typename SharedMethod>
size_t NO_INLINE Aggregator::admitAdaptiveHotKeysImpl(
    LocalMethod & local_method,
    std::type_identity<SharedMethod>,
    Arena * pool,
    const AdaptiveAggregationProducer & adaptive,
    std::span<const size_t> hot_partitions,
    MemoryTracker * local_memory_tracker) const
{
    auto & table = local_method.data;
    using Table = std::decay_t<decltype(table)>;
    size_t admitted = 0;
    visitStagedRecordFormat<SharedMethod, /*multiplicity_from_layout=*/true>(
        adaptive_argument_layout.get(), is_simple_count, adaptive_packed_key_bytes, [&]<typename Record>(const Record & format)
    {
        VectorWithMemoryTracking<HashedStagedRecord> records;
        for (const size_t partition : hot_partitions)
        {
            const std::string_view chunk = adaptive.partitions->lastChunkRecords(partition);
            for (const char * record = chunk.data(); record < chunk.data() + chunk.size(); record += format.bytes(record))
                records.push_back({format.hash(table, record), record});
        }
        sortByHash(records);
        const auto candidates = repeatedStagedKeys(format, records);

        /// The spill decisions read the table's tracker, which must not see the scan.
        std::optional<MemoryTrackerSwitcher> local_scope;
        if (local_memory_tracker)
            local_scope.emplace(local_memory_tracker);
        for (const auto & candidate : candidates)
        {
            if (table.size() >= adaptive.admission_cap_keys
                || (adaptive.admission_cap_bytes && table.getBufferSizeInBytes() >= adaptive.admission_cap_bytes))
                break;
            typename Table::LookupResult it;
            bool inserted = false;
            emplaceStagedKey</*copy_keys=*/true>(
                table, pool, format.readKey(candidate.record, candidate.hash), candidate.hash, it, inserted);
            if (!inserted)
                continue;
            ++admitted;
            if constexpr (MapAggregationMethod<LocalMethod>)
            {
                if constexpr (Record::with_count)
                    getInlineCountState(it->getMapped()) = 0;
                else if (params.aggregates_size == 0)
                    it->getMapped() = reinterpret_cast<AggregateDataPtr>(0x1);
                else
                {
                    it->getMapped() = nullptr;
                    AggregateDataPtr place = pool->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
                    createAggregateStates(place);
                    it->getMapped() = place;
                }
            }
        }
    });
    return admitted;
}

void Aggregator::admitAdaptiveHotKeys(
    AggregatedDataVariants & result, AdaptiveAggregationProducer & adaptive, MemoryTracker * local_memory_tracker) const
{
    const size_t num_partitions = adaptive.session->layout.numPartitions();
    chassert(adaptive.records_at_check.size() == num_partitions);
    if (adaptive.total_staged_records - adaptive.staged_at_check < adaptive_admission_check_records_per_partition * num_partitions)
        return;

    auto & growth = adaptive.admission_growth;
    auto & hot_partitions = adaptive.admission_hot_partitions;
    chassert(growth.size() == num_partitions);
    hot_partitions.clear();
    UInt64 total_growth = 0;
    for (size_t partition = 0; partition < num_partitions; ++partition)
    {
        const UInt64 records = adaptive.partitions->recordsOf(partition);
        UInt64 & at_check = adaptive.records_at_check[partition];
        growth[partition] = records >= at_check ? records - at_check : records;
        total_growth += growth[partition];
        at_check = records;
    }
    adaptive.staged_at_check = adaptive.total_staged_records;

    for (size_t partition = 0; partition < num_partitions; ++partition)
        if (growth[partition] >= adaptive_admission_min_partition_records
            && growth[partition] * num_partitions >= adaptive_admission_hot_partition_factor * total_growth)
            hot_partitions.push_back(partition);
    if (hot_partitions.empty() || result.sizeWithoutOverflowRow() >= adaptive.admission_cap_keys
        || (adaptive.admission_cap_bytes && result.hashTableBufferBytes() >= adaptive.admission_cap_bytes))
        return;

    size_t admitted = 0;
#define M(NAME) \
    else if (result.type == AggregatedDataVariants::Type::NAME) \
        admitted = admitAdaptiveHotKeysImpl( \
            *result.NAME, \
            std::type_identity<std::decay_t<decltype(*result.NAME##_two_level)>>{}, \
            result.aggregates_pool, \
            adaptive, \
            hot_partitions, \
            local_memory_tracker);

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
#undef M
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant in the adaptive aggregation.");

    if (!admitted)
        return;
    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationAdmittedKeys, admitted);
    auto & frozen = std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase);
    frozen.sampled_hits = 0;
    frozen.sampled_rows = 0;
    frozen.bypass_local_probe = false;
}

template <typename Method, bool copy_keys, typename Table, typename Filter, typename UpdateCandidates>
requires MapAggregationMethod<Method>
size_t NO_INLINE Aggregator::countPartitionGroups(
    Table & counting_table,
    Arena * arena,
    const AdaptiveRecordRanges & ranges,
    const Filter & filter,
    const UpdateCandidates & update_candidates) const
{
    /// A count-first unit ranks by a count among other aggregates, so its records carry arguments.
    chassert(adaptive_argument_layout && !is_simple_count);
    using Key = AdaptiveRecordKey<Method>;
    const bool prefetch = prefetchesStagedKeys<Key>(counting_table);
    size_t skipped = 0;
    visitStagedRecordFormat<Method, /*multiplicity_from_layout=*/true>(
        adaptive_argument_layout.get(), is_simple_count, adaptive_packed_key_bytes, [&]<typename Record>(const Record & format) ALWAYS_INLINE
    {
        if constexpr (Record::with_arguments)
        {
            skipped = walkStagedRecords<Key>(
                format,
                counting_table,
                ranges,
                filter,
                prefetch,
                [&](const char * record, UInt64 hash) ALWAYS_INLINE
                {
                    typename Table::LookupResult it;
                    bool inserted = false;
                    const Key key = format.readKey(record, hash);
                    emplaceStagedKey<copy_keys>(counting_table, arena, key, hash, it, inserted);
                    UInt64 & group_count = getInlineCountState(it->getMapped());
                    UInt64 rows = 1;
                    if constexpr (Record::with_multiplicity)
                        rows = format.multiplicity(record);
                    if (inserted)
                        group_count = rows;
                    else
                        group_count += rows;
                    update_candidates(group_count, key, hash, std::bool_constant<copy_keys>{});
                }).skipped;
        }
    });
    return skipped;
}

ALWAYS_INLINE void Aggregator::discardAdaptiveSourceState(AggregateDataPtr & place) const
{
    if (adaptiveSourceStatesHaveDestructors())
        for (size_t i = 0; i < params.aggregates_size; ++i)
            aggregate_functions[i]->destroy(place + offsets_of_aggregate_states[i]);
    place = nullptr;
}

template <typename Method, typename Table, typename ForEachCell, typename Filter>
void Aggregator::adoptSourceCells(Table & table, const ForEachCell & for_each_cell, const Filter & filter, AdaptiveMergeTask & task) const
{
    task.places.clear();
    task.source_slots.clear();
    for_each_cell([&](const auto & key, [[maybe_unused]] AggregateDataPtr * mapped, size_t hash)
    {
        if (!filter.takes(hash))
        {
            if constexpr (MapAggregationMethod<Method>)
                discardAdaptiveSourceState(*mapped);
            return;
        }

        typename Table::LookupResult it;
        bool inserted = false;
        table.emplaceIteratedKey(key, it, inserted, hash);
        if constexpr (MapAggregationMethod<Method>)
            adoptOrCollectSourceState(is_simple_count, inserted, it->getMapped(), *mapped, task);
    });
}

template <typename Method, typename Table, typename ForEachSourceTable>
void Aggregator::adoptSourceNullKeys(Table & table, const ForEachSourceTable & for_each_source_table, AdaptiveMergeTask & task) const
{
    /// A collected state keeps its pointer in the source's slot until `mergeSourceStates` merges it, and the
    /// destruction of a table goes by that pointer, so the source's flag can go at once.
    for_each_source_table([&](auto & source)
    {
        const bool inserted = !table.hasNullKeyData();
        table.hasNullKeyData() = true;
        source.hasNullKeyData() = false;
        if constexpr (MapAggregationMethod<Method>)
            adoptOrCollectSourceState(is_simple_count, inserted, table.getNullKeyData(), source.getNullKeyData(), task);
    });
}

template <typename Method, typename ForEachSourceTable>
void Aggregator::discardSourceNullKeys(const ForEachSourceTable & for_each_source_table) const
{
    for_each_source_table([&](auto & source)
    {
        if constexpr (MapAggregationMethod<Method>)
            discardAdaptiveSourceState(source.getNullKeyData());
        source.hasNullKeyData() = false;
    });
}

template <
    typename Method,
    typename Table,
    typename ForEachCell,
    typename TopK,
    typename ForEachInMemoryPartition,
    typename ForEachSpilledBlock>
Aggregator::CountFirstSelection Aggregator::selectCountFirstBestGroups(
    Table & counting_table,
    const ForEachCell & for_each_cell,
    const bool * alive_bins,
    TopK * top_k,
    const AdaptiveTopKThreshold & threshold,
    const ForEachInMemoryPartition & for_each_in_memory_partition,
    const ForEachSpilledBlock & for_each_spilled_block,
    std::optional<UInt64> null_key_count,
    Arena * arena,
    AdaptiveMergeTask & task,
    size_t & pruned_records) const
{
    using Key = AdaptiveRecordKey<Method>;
    const size_t rank_offset = offsets_of_aggregate_states[params.bucket_top_k_rank_index];
    CountFirstSelection selection;

    /// The groups are counted in the table, each count kept in the mapped value as a lone `count()` keeps it:
    /// a source cell adds its count state, a record the rows it stands for. With a descending order, the top
    /// takes every grown count and keeps its indices in the high bits of the counts.
    if (top_k)
        top_k->clear();
    for_each_cell([&](const auto & key, AggregateDataPtr * mapped, size_t hash)
    {
        if (alive_bins && !alive_bins[bucketCountBin(hash)])
            return;
        typename Table::LookupResult it;
        bool inserted = false;
        counting_table.emplaceIteratedKey(key, it, inserted, hash);
        const UInt64 count = getCountState(*mapped + rank_offset);
        UInt64 & group_count = getInlineCountState(it->getMapped());
        if (inserted)
            group_count = count;
        else
            group_count += count;
        /// A key that a frozen table admitted may have no row in its cell yet (see `admitAdaptiveHotKeys`).
        if (top_k && count)
            top_k->template update</*copy_key=*/false>(group_count, key, hash);
    });
    const auto update_candidates
        = [&]<bool copy_key>(UInt64 & group_count, const auto & key, UInt64 hash, std::bool_constant<copy_key>) ALWAYS_INLINE
    {
        if (top_k)
            top_k->template update<copy_key>(group_count, key, hash);
    };
    /// The records in memory, then those of the spill streams, whose blocks go after their calls: the counting table
    /// copies the keys it keeps into `arena`, and the top keeps copies of its own (see `GrowingCountTopK`).
    const auto count_records = [&](const auto & filter)
    {
        for_each_in_memory_partition([&](const AdaptiveRecordRanges & ranges)
        {
            pruned_records += countPartitionGroups<Method, /*copy_keys=*/false>(counting_table, arena, ranges, filter, update_candidates);
        });
        for_each_spilled_block([&](const AdaptiveRecordRanges & ranges)
        {
            pruned_records += countPartitionGroups<Method, adaptive_key_stages_bytes<Key>>(
                counting_table, arena, ranges, filter, update_candidates);
        });
    };
    if (alive_bins != nullptr)
        count_records(AliveBinRecords{alive_bins});
    else
        count_records(AllStagedRecords{});

    /// The best groups by their counts, which are exact: the unit holds every record and source cell of its keys.
    auto & best_hashes = task.best_hashes;
    best_hashes.clear();
    if (top_k)
    {
        /// A group counted below the threshold, a floor, cannot reach the top.
        const UInt64 min_count = threshold.current();
        const auto & groups = top_k->getGroups();
        for (const auto & group : groups)
            if (group.count >= min_count)
                best_hashes.push_back(group.hash);
        /// The NULL key, which the counting table does not hold, joins the best groups by its count. A full
        /// top gives up its group of the smallest count when the NULL key's count beats it.
        if (null_key_count && *null_key_count >= min_count)
        {
            if (best_hashes.size() < params.bucket_top_k)
            {
                selection.keeps_null_key = true;
            }
            else
            {
                const auto worst = std::ranges::min_element(groups, {}, [](const auto & group) { return group.count; });
                if (*null_key_count > worst->count)
                {
                    selection.keeps_null_key = true;
                    best_hashes.erase(std::ranges::find(best_hashes, worst->hash));
                }
            }
        }
    }
    else
    {
        /// The smallest counts, selected by a pass over the counted groups. Only the cells that enter the heap are
        /// hashed; its front holds the largest count kept. A group counted above the threshold, a ceiling,
        /// cannot reach the top.
        const UInt64 max_count = threshold.current();
        auto & best = task.best_counts_and_hashes;
        best.clear();
        const auto by_count = [](const auto & lhs, const auto & rhs) { return lhs.first < rhs.first; };
        forEachMappedCellWithHashOnDemand(
            counting_table,
            [&](AggregateDataPtr & mapped, const auto & hash_of)
            {
                const UInt64 count = getInlineCountState(mapped);
                if (count > max_count)
                    return;
                if (best.size() < params.bucket_top_k)
                {
                    best.emplace_back(count, hash_of());
                    std::push_heap(best.begin(), best.end(), by_count);
                }
                else if (count < best.front().first)
                {
                    std::pop_heap(best.begin(), best.end(), by_count);
                    best.back() = {count, hash_of()};
                    std::push_heap(best.begin(), best.end(), by_count);
                }
            });
        /// The NULL key joins the smallest counts as a group would.
        if (null_key_count && *null_key_count <= max_count)
        {
            if (best.size() < params.bucket_top_k)
            {
                selection.keeps_null_key = true;
            }
            else if (*null_key_count < best.front().first)
            {
                selection.keeps_null_key = true;
                std::pop_heap(best.begin(), best.end(), by_count);
                best.pop_back();
            }
        }
        for (const auto & [count, hash] : best)
            best_hashes.push_back(hash);
    }
    selection.groups = counting_table.size() + null_key_count.has_value();
    return selection;
}

template <typename Record>
void Aggregator::executeStagedArgumentRecords(
    const Record & format,
    Arena * arena,
    PaddedPODArray<AggregateDataPtr> & places,
    const RowPointers & records,
    bool use_compiled_functions) const
{
    const auto & argument_layout = *adaptive_argument_layout;
    const size_t rows = places.size();

    /// The arguments are rebuilt into dense columns while the records are hot, so the
    /// ordinary batch executor, and the compiled functions, apply to them as to a block.
    Columns arguments(argument_layout.num_positions);
    /// Only a single numeric key, a fixed-width one, is an argument too (see `AdaptiveArgumentLayout::key_field`). Its
    /// records store all of its bytes, from which the argument is read.
    if constexpr (Record::fixed_width_key)
    {
        if (const auto & field = argument_layout.key_field)
        {
            auto column = field->type->createColumn();
            const size_t size = column->sizeOfValueIfFixed();
            chassert(size == format.fixed_key.bytes);
            column->gatherFromRows(records, format.key_offset, size, 0, rows);
            arguments[field->position] = std::move(column);
        }
    }
    else
        chassert(!argument_layout.key_field);
    for (const auto & field : argument_layout.fixed_fields)
    {
        auto column = field.type->createColumn();
        column->gatherFromRows(records, field.offset, field.size, 0, rows);
        arguments[field.position] = std::move(column);
    }

    /// Only the records with a variable size carry variable-size arguments, after the key.
    if (!argument_layout.variable_fields.empty())
    {
        auto variable_columns = decodeStagedVariableArguments(format, argument_layout, records);
        for (size_t j = 0; j < variable_columns.size(); ++j)
            arguments[argument_layout.variable_fields[j].position] = std::move(variable_columns[j]);
    }

    executeStagedArguments(arena, places, arguments, use_compiled_functions);
}

void Aggregator::executeStagedArguments(
    Arena * arena, PaddedPODArray<AggregateDataPtr> & places, const Columns & arguments, bool use_compiled_functions) const
{
    const size_t rows = places.size();
    AggregateColumns aggregate_columns(params.aggregates_size);
    AggregateFunctionInstructions instructions(params.aggregates_size + 1);
    NestedColumnsHolder nested_columns_holder;
    for (size_t i = 0; i < params.aggregates_size; ++i)
    {
        aggregate_columns[i].resize(aggregates_positions[i].size());
        for (size_t j = 0; j < aggregate_columns[i].size(); ++j)
            aggregate_columns[i][j] = arguments[aggregates_positions[i][j]].get();
        buildAggregateFunctionInstruction(
            i, /*has_sparse_arguments=*/false, aggregate_columns, instructions, nested_columns_holder);
    }
    instructions[params.aggregates_size].that = nullptr;

    executeAggregateInstructions(
        arena,
        0,
        rows,
        instructions.data(),
        places.data(),
        /*key_start=*/0,
        /*has_only_one_value_since_last_reset=*/false,
        /*all_keys_are_const=*/false,
        /*all_places_are_non_null=*/true,
        use_compiled_functions);
}

size_t Aggregator::collectAdaptiveTableStatistics(
    AggregatedDataVariants & variants,
    AdaptiveTopKCountBins * bins,
    std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> * max_count_per_bucket,
    AdaptiveTopKThreshold * table_threshold) const
{
    size_t work = 0;
#define M(NAME) \
    else if (variants.type == AggregatedDataVariants::Type::NAME) \
        work = collectAdaptiveTableStatistics(*variants.NAME, variants.aggregates_pool, bins, max_count_per_bucket, table_threshold);

    if (variants.empty()) {} // NOLINT
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
    APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M
    else
        throw Exception(
            ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT,
            "The adaptive aggregation cannot collect table statistics for variant {}", variants.getMethodName());
    return work;
}

template <typename Method>
size_t Aggregator::collectAdaptiveTableStatistics(
    Method & method,
    Arena * arena,
    AdaptiveTopKCountBins * bins,
    std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> * max_count_per_bucket,
    AdaptiveTopKThreshold * table_threshold) const
{
    size_t work = 0;
    if constexpr (MapAggregationMethod<Method>)
    {
        /// A `uniqExact` or `uniqExactIf` rank adds the distinct count of the cell: the distinct count of a merged group
        /// is at most the sum of those of the cells and records merged into it, so the bins bound it as they bound a row
        /// count.
        ColumnUInt64::MutablePtr scratch;
        if ((bins || max_count_per_bucket || table_threshold) && bucket_top_k_rank == BucketTopKRank::FinalizedResult)
            scratch = ColumnUInt64::create();

        /// The threshold takes its lock for every offer, so the ranks reach it a batch at a time.
        std::array<UInt64, 1024> rank_batch{};
        size_t batched_ranks = 0;
        const auto offer_ranks = [&]
        {
            table_threshold->offer({rank_batch.data(), batched_ranks});
            batched_ranks = 0;
        };

        const auto add = [&](auto & table)
        {
            forEachMappedCellWithHashOnDemand(
                table,
                [&](AggregateDataPtr & mapped, const auto & hash_of)
                {
                    if (bins || max_count_per_bucket || table_threshold)
                    {
                        const UInt64 count = bucketTopKRank(mapped, scratch.get(), arena);
                        if (bins)
                            bins->add(hash_of(), count);
                        if (max_count_per_bucket)
                        {
                            UInt64 & maximum = (*max_count_per_bucket)[adaptiveCountBin(hash_of()) / adaptive_count_bins_per_bucket];
                            maximum = std::max(maximum, count);
                        }
                        if (table_threshold)
                        {
                            rank_batch[batched_ranks++] = count;
                            if (batched_ranks == rank_batch.size())
                                offer_ranks();
                        }
                    }
                    for (size_t i : adaptive_parallel_merge_indices)
                        work += aggregate_functions[i]->getEstimatedMergeWork(mapped + offsets_of_aggregate_states[i]);
                });
        };
        if constexpr (requires { method.data.impls; })
        {
            for (auto & impl : method.data.impls)
                add(impl);
        }
        else
        {
            add(method.data);
        }
        if (batched_ranks)
            offer_ranks();

        /// The states of the NULL key merge like those of a cell (see `adoptSourceNullKeys`).
        if constexpr (keeps_null_key_slot<Method>)
        {
            if (method.data.hasNullKeyData())
                for (size_t i : adaptive_parallel_merge_indices)
                    work += aggregate_functions[i]->getEstimatedMergeWork(method.data.getNullKeyData() + offsets_of_aggregate_states[i]);
        }
    }
    return work;
}

std::optional<UInt64> Aggregator::adaptiveNullKeyRank(AggregatedDataVariants & variants) const
{
    std::optional<UInt64> rank;
    const auto read = [&](auto & method)
    {
        using Method = std::decay_t<decltype(method)>;
        if constexpr (keeps_null_key_slot<Method> && MapAggregationMethod<Method>)
        {
            if (!method.data.hasNullKeyData())
                return;
            ColumnUInt64::MutablePtr scratch;
            if (bucket_top_k_rank == BucketTopKRank::FinalizedResult)
                scratch = ColumnUInt64::create();
            rank = bucketTopKRank(method.data.getNullKeyData(), scratch.get(), variants.aggregates_pool);
        }
    };
#define M(NAME) \
    else if (variants.type == AggregatedDataVariants::Type::NAME) \
        read(*variants.NAME);

    if (variants.empty()) {} // NOLINT
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
    APPLY_FOR_VARIANTS_TWO_LEVEL(M)
#undef M
    else
        throw Exception(
            ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT,
            "The adaptive aggregation cannot read the NULL key of variant {}",
            variants.getMethodName());
    return rank;
}

template <typename Method>
void NO_INLINE Aggregator::addMergeCountedTablesToBounds(
    ManyAggregatedDataVariants & data,
    const AdaptivePartitionLayout & layout,
    Int32 bucket,
    const AdaptiveTopKPruning & pruning,
    std::span<UInt64> bounds,
    Arena * arena) const
{
    if constexpr (MapAggregationMethod<Method>)
    {
        ColumnUInt64::MutablePtr scratch;
        for (size_t i = 1; i < data.size(); ++i)
        {
            if (!pruning.isMergeCounted(*data[i]))
                continue;
            if (!scratch && bucket_top_k_rank == BucketTopKRank::FinalizedResult)
                scratch = ColumnUInt64::create();
            forEachCellOfSourceBucket<Method>(
                *data[i],
                layout,
                bucket,
                [&](const auto &, AggregateDataPtr & mapped, size_t hash)
                { AdaptiveTopKPruning::addToBounds(bounds, hash, bucketTopKRank(mapped, scratch.get(), arena)); });
        }
    }
}

Aggregator::AggregatedChunks Aggregator::mergeAndConvertAdaptiveBucket(
    ManyAggregatedDataVariants & data,
    AdaptiveAggregationSession & session,
    AdaptiveMergeTask & task,
    bool final,
    Int32 bucket,
    size_t buckets,
    const ParallelMergeThreshold & parallel_merge,
    std::atomic<bool> & is_cancelled,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater,
    size_t * merged_group_count) const
{
    auto & dest = *data[0];
    AggregatedChunks chunks;
    visitTwoLevelVariant(
        dest,
        [&](auto & method)
        {
            chunks = mergeAndConvertAdaptiveBucketImpl(
                dest, method, data, session, task, final, bucket, buckets, parallel_merge, is_cancelled, updater, merged_group_count);
        });
    return chunks;
}

size_t Aggregator::adaptiveMergeBucketsPerClaim(
    const AdaptiveAggregationSession & session, bool final, size_t max_merge_threads, bool collects_statistics) const
{
    if (!final || collects_statistics || session.top_k_threshold)
        return 1;
    /// A claim converts to one chunk, so it takes at most `max_block_size` records.
    size_t claim_records = std::min<size_t>(
        params.max_block_size,
        max_merge_threads > adaptive_merge_few_threads ? adaptive_merge_unit_records : adaptive_merge_unit_records / 2);
    claim_records = std::min(claim_records, std::max<size_t>(1, adaptive_merge_claim_bytes / adaptiveMergeBytesPerGroup(session)));
    const size_t work = std::max<size_t>(1, session.staged_records + session.table_cells);
    return std::bit_floor(
        std::clamp<size_t>(ADAPTIVE_AGGREGATION_NUM_BUCKETS * claim_records / work, 1, ADAPTIVE_AGGREGATION_NUM_BUCKETS));
}

size_t Aggregator::adaptiveMergeBytesPerGroup(const AdaptiveAggregationSession & session) const
{
    const size_t groups = std::max<size_t>(1, session.staged_records + session.table_cells);
    const size_t bytes
        = session.staged_record_bytes + session.staged_records * total_size_of_aggregate_states + session.table_arena_bytes;
    return std::max<size_t>(1, bytes / groups);
}

size_t Aggregator::adaptiveMergeRowsPerChunk(const AdaptiveAggregationSession & session) const
{
    return std::clamp<size_t>(adaptive_merge_block_bytes / adaptiveMergeBytesPerGroup(session), 1, params.max_block_size);
}

template <typename Method>
Aggregator::AggregatedChunks Aggregator::mergeAndConvertAdaptiveBucketImpl(
    AggregatedDataVariants & dest,
    Method & dest_method,
    ManyAggregatedDataVariants & data,
    AdaptiveAggregationSession & session,
    AdaptiveMergeTask & task,
    bool final,
    Int32 bucket,
    size_t buckets,
    const ParallelMergeThreshold & parallel_merge,
    std::atomic<bool> & is_cancelled,
    RuntimeDataflowStatisticsCacheUpdaterPtr updater,
    size_t * merged_group_count) const
{
    /// The task's table, emptied by the conversion of its previous bucket's last unit, moves into this bucket's slot:
    /// the slots are exclusively owned by the tasks that merge their buckets, and a retired bucket's slot is never
    /// read again. Insertion grows the table by its distinct keys, and conversion retains that capacity
    /// for the next unit or bucket. Reserving by the record count would oversize tables with repeated keys,
    /// increasing the cost of probing, scanning and clearing them.
    if (task.previous_bucket >= 0)
        std::swap(dest_method.data.impls[bucket], dest_method.data.impls[task.previous_bucket]);
    task.previous_bucket = bucket;

    using Table = AdaptiveBucketTable<Method>;
    static_assert(std::decay_t<decltype(dest_method.data)>::NUM_BUCKETS == ADAPTIVE_AGGREGATION_NUM_BUCKETS);
    auto & table = dest_method.data.impls[bucket];
    /// The unit being merged creates its states in the arena of the bucket's slot, which takes a fresh arena for every
    /// unit (see below).
    auto & arena_slot = dest.adaptive_merge_bucket_arenas[bucket];
    Arena * arena = arena_slot.get();

    const AdaptivePartitionLayout layout = session.layout;
    const size_t partitions = layout.partitionsPerBucket() * buckets;
    const size_t rows_per_chunk = adaptiveMergeRowsPerChunk(session);

    AdaptiveBucketRecords staged(session, bucket, buckets);
    const std::vector<size_t> partition_records = staged.recordsOfPartitions();
    size_t bucket_records = 0;
    for (size_t sub = 0; sub < partitions; ++sub)
        bucket_records += partition_records[sub];

    /// The threshold of the top-K that the aggregation feeds, which every conversion of the merge reads and
    /// tightens (see `AdaptiveTopKThreshold`). Only the external merge of a top-K goes without it, and that
    /// merge outputs partial states.
    AdaptiveTopKThreshold * const threshold = session.top_k_threshold.get();
    chassert(threshold || !final || !params.bucket_top_k);
    AdaptiveTopKPruning * const pruning = session.top_k_pruning.get();
    chassert(!pruning || threshold);
    chassert(std::has_single_bit(buckets) && static_cast<size_t>(bucket) + buckets <= ADAPTIVE_AGGREGATION_NUM_BUCKETS);
    chassert(buckets == 1 || (final && !threshold && !updater));

    /// A bucket bounded below the threshold holds no group of the top (see `AdaptiveTopKPruning::bucketBound`), so the
    /// merge skips it whole. That spares the bucket the bounds of its bins, which sum 1,024 bins of every producer.
    /// The merge takes the buckets with the largest bounds first, so once the threshold has passed the bound of a
    /// bucket, it is above the bounds of the buckets that follow.
    const bool skips_bucket = pruning && pruning->bucketBound(bucket) < threshold->current();

    /// A unit is a run of partitions; the bucket splits into as many as give each unit about
    /// `adaptive_merge_unit_records` records and source cells, at most one per partition. A bucket that is skipped
    /// is one unit.
    size_t units = 1;
    if (!skips_bucket)
    {
        size_t source_cells = 0;
        for (size_t i = 1; i < data.size(); ++i)
            source_cells += sourceCellCount<Method>(*data[i], layout, bucket, buckets);
        units = std::min(
            partitions, std::bit_ceil(std::max<size_t>(1, (bucket_records + source_cells) / adaptive_merge_unit_records)));
    }
    const size_t partitions_per_unit = partitions / units;
    const AdaptiveUnitSourceCells<Method> unit_source_cells(data, layout, bucket, buckets, units);

    /// With the top-K pruning, the bounds of the bucket's count bins (see `AdaptiveTopKPruning`), completed with the
    /// groups of the tables of the producers that never froze.
    AdaptiveTopKPruning::BucketBounds bin_bounds{};
    if (pruning && !skips_bucket)
    {
        bin_bounds = pruning->boundsForBucket(bucket);
        addMergeCountedTablesToBounds<Method>(data, layout, bucket, *pruning, bin_bounds, arena);
    }
    AdaptiveTopKPruning::AliveBins alive{};
    size_t pruned_records = 0;

    /// A top-K by a count among other aggregates keeps only each unit's best groups by the count in the final
    /// conversion, so the other aggregate states of the rest of the groups would be built for nothing: a count-first
    /// unit counts its groups first and builds the states of its best groups only (see below). A merge that collects
    /// the statistics needs every group converted.
    const bool count_first = MapAggregationMethod<Method> && final && params.bucket_top_k
        && bucket_top_k_rank == BucketTopKRank::CountState && !updater;
    /// With a descending order, a count-first unit keeps its best groups up to date while it counts them. An ascending
    /// order cannot be kept this way, so a pass over the counted groups selects them.
    std::optional<GrowingCountTopK<typename Table::key_type, Params::max_bucket_top_k>> top_k;
    if (count_first && !params.bucket_top_k_ascending)
        top_k.emplace(params.bucket_top_k);
    /// A count-first unit keeps integer counts outside `AggregatedDataVariants`, whose cleanup treats mapped values
    /// as aggregate-state pointers. Its counting table takes the buffer retained from the previous bucket, while the
    /// bucket's own table holds the states of the best groups and remains valid during exception unwinding.
    Table counting_table;
    if (count_first)
        std::swap(table, counting_table);

    AggregatedChunks chunks;
    for (size_t unit = 0; unit < units; ++unit)
    {
        if (is_cancelled.load(std::memory_order_seq_cst))
            return chunks;

        const size_t unit_first_sub = unit * partitions_per_unit;
        const size_t unit_end_sub = unit_first_sub + partitions_per_unit;
        size_t unit_records = 0;
        for (size_t sub = unit_first_sub; sub < unit_end_sub; ++sub)
            unit_records += partition_records[sub];
        if (!unit_records && !unit_source_cells.count(unit))
            continue;
        const auto for_each_cell = [&](auto && callback) { unit_source_cells.forEach(unit, callback); };

        /// A settled threshold skips every unit left (see `AdaptiveTopKThreshold`), and a bucket below the threshold
        /// is skipped as its one unit. Otherwise the pruning keeps the unit's bins that can still hold a group of the
        /// top, at the threshold of the moment (see `AdaptiveTopKPruning::selectUnit`): a unit with none is skipped,
        /// its source cells dropped and its records freed unread; a unit with some drains only theirs.
        const bool * alive_bins = nullptr;
        bool skip = skips_bucket || (threshold && threshold->settled());

        /// The NULL key of the sources (see `AdaptiveUnitSourceCells::forEachSourceTableWithNullKey`) is a
        /// group that no bin holds: the unit keeps it while it can reach the top (see
        /// `AdaptiveTopKNullKey::canReachTop`), whether the unit is skipped or not.
        const auto for_each_source_null_key = [&](auto && f) { unit_source_cells.forEachSourceTableWithNullKey(unit, f); };
        const bool holds_null_keys = unit_source_cells.hasNullKeys(unit);
        bool keeps_null_keys = holds_null_keys && (!threshold || session.top_k_null_key.canReachTop(*threshold, pruning != nullptr));

        if (pruning && !skip)
        {
            const auto selection = pruning->selectUnit(bin_bounds, unit, units, threshold->current(), alive);
            skip = selection == AdaptiveTopKPruning::UnitSelection::Skip;
            if (selection == AdaptiveTopKPruning::UnitSelection::Filter)
                alive_bins = alive.data();
        }
        /// A unit that its bins or a settled threshold skip still takes a NULL key that can reach the top:
        /// the bins, all dead, filter out every record and source cell of the unit.
        if (skip && keeps_null_keys)
        {
            skip = false;
            alive.fill(false);
            alive_bins = alive.data();
        }
        if (skip)
        {
            /// States without destructors leave nothing to do in the source cells, which no one reads again.
            if constexpr (MapAggregationMethod<Method>)
            {
                if (adaptiveSourceStatesHaveDestructors())
                    for_each_cell([&](const auto &, AggregateDataPtr * mapped, size_t) { discardAdaptiveSourceState(*mapped); });
            }
            if (holds_null_keys)
                discardSourceNullKeys<Method>(for_each_source_null_key);
            staged.release(unit_first_sub, unit_end_sub);
            pruned_records += unit_records;
            ProfileEvents::increment(ProfileEvents::AdaptiveAggregationPrunedUnits);
            continue;
        }

        /// Calls `f` with the records in memory of each partition of the unit.
        const auto for_each_in_memory_partition = [&](auto && f)
        {
            staged.forEachInMemoryPartition(unit_first_sub, unit_end_sub, task.ranges, f);
        };

        /// Calls `f` with the records of each block of the spill streams of the unit's partitions, valid only during
        /// the call: whatever keeps a string-like key past it copies the key into the unit's arena, which lives until
        /// the unit is converted. The read ends once the query is cancelled.
        const auto for_each_spilled_block = [&](auto && f)
        {
            staged.forEachSpilledBlock(unit_first_sub, unit_end_sub, task.ranges, [&](const AdaptiveRecordRanges & ranges)
            {
                if (is_cancelled.load(std::memory_order_seq_cst))
                    return false;
                f(ranges);
                return true;
            });
        };

        /// Merges the source cells and the records of the unit that `filter` takes into the bucket's table: the records
        /// of the spill streams, then those in memory. A thread writes its staged records to the spill streams in the
        /// order it staged them and keeps only its latest ones in memory, so this order adds every thread's records to
        /// the states in the order the thread staged them, as the aggregation without staging adds each thread's rows:
        /// `groupArray` lists the values that a thread staged for a key in the order of that thread's rows, unless the
        /// thread took the key into its table, by a thaw or an admission. A function that needs the rows of each state in order does
        /// not take the adaptive path at all (see `AggregateFunctionProperties::requires_ordered_rows_per_state`). The
        /// cells go first: a key a source holds is adopted with its state, so the records of that key update the
        /// adopted state instead of creating one. The states of the other sources that hold the key merge into it last,
        /// as the aggregation without staging merges the states of the threads after adding their rows: a merged state
        /// can take a costlier form, such as the union of `uniqTheta`, which takes every later row through a sketch of
        /// its own. The merge keeps the addresses of the adopted states, which the records' insertions into the table
        /// do not move. Returns how many records `filter` skipped.
        const auto merge_unit = [&](const auto & filter)
        {
            adoptSourceCells<Method>(table, for_each_cell, filter, task);
            if constexpr (keeps_null_key_slot<Method>)
            {
                if (keeps_null_keys)
                    adoptSourceNullKeys<Method>(table, for_each_source_null_key, task);
                else if (holds_null_keys)
                    discardSourceNullKeys<Method>(for_each_source_null_key);
            }
            size_t skipped = 0;
            for_each_spilled_block([&](const AdaptiveRecordRanges & ranges)
            {
                skipped += drainAdaptivePartition<Method, adaptive_key_stages_bytes<AdaptiveRecordKey<Method>>>(
                    table, arena, ranges, filter, task.record_places, task.records);
            });
            for_each_in_memory_partition([&](const AdaptiveRecordRanges & ranges)
            {
                skipped += drainAdaptivePartition<Method, /*copy_keys=*/false>(
                    table, arena, ranges, filter, task.record_places, task.records);
            });
            if (!task.places.empty())
                mergeSourceStates(task.places, task.source_slots, parallel_merge, task.merge_order, task.merge_group, arena, is_cancelled);
            return skipped;
        };

        /// The groups of the unit, which a count-first unit does not keep in its table.
        size_t unit_groups = 0;
        if (count_first)
        {
            if constexpr (MapAggregationMethod<Method>)
            {
                /// The first pass counts the unit's groups and selects its best groups. The second builds the
                /// states of the best groups in the bucket's table for the conversion, as the ordinary merge
                /// does, and the other source cells go with their states. Each pass reads the spill streams
                /// of the unit's partitions back. The count of the NULL key is exact: every row of the NULL
                /// key is in the slots of the sources.
                std::optional<UInt64> null_key_count;
                if (keeps_null_keys)
                {
                    const size_t rank_offset = offsets_of_aggregate_states[params.bucket_top_k_rank_index];
                    null_key_count.emplace(0);
                    for_each_source_null_key(
                        [&](auto & source) { *null_key_count += getCountState(source.getNullKeyData() + rank_offset); });
                }
                const auto selection = selectCountFirstBestGroups<Method>(
                    counting_table,
                    for_each_cell,
                    alive_bins,
                    top_k ? &*top_k : nullptr,
                    *threshold,
                    for_each_in_memory_partition,
                    for_each_spilled_block,
                    null_key_count,
                    arena,
                    task,
                    pruned_records);
                unit_groups = selection.groups;
                /// The second pass merges the NULL key only as one of the best groups.
                keeps_null_keys = selection.keeps_null_key;
                counting_table.clear();
                merge_unit(BestHashFilter(task.best_hashes));
                ProfileEvents::increment(ProfileEvents::AdaptiveAggregationCountFirstUnits);
            }
        }
        else
        {
            if (alive_bins != nullptr)
                pruned_records += merge_unit(AliveBinRecords{alive_bins});
            else
                pruned_records += merge_unit(AllStagedRecords{});
            unit_groups = table.size();
        }

        if (merged_group_count)
            *merged_group_count += unit_groups;
        if (updater)
            updater->recordAggregationStateSizes(dest, bucket);

        /// Filled by a conversion that materializes only some of the unit's groups - the top-K one or the HAVING
        /// pre-filter - when the statistics ask for it: the untruncated key bytes, because the chunk carries only the
        /// kept groups, and a bounded sample of those keys for when it carries none at all.
        UntruncatedAggregationKeys untruncated_keys;
        /// A group ranked worse than the threshold has `bucket_top_k` groups ahead of it in the output of the
        /// units converted so far, so the conversion drops it. Before the first selection the threshold is
        /// the worst rank of the order, which drops nothing.
        /// The unit converts into chunks of at most a block, but into one chunk for a top-K, whose conversion
        /// keeps few rows, and with the dataflow statistics, which price the chunk of a unit.
        auto unit_chunks = convertOneBucketToChunks(
            dest,
            arena,
            final,
            bucket,
            updater ? &untruncated_keys : nullptr,
            /*keep_table_buffer=*/true,
            threshold ? std::optional(threshold->current()) : std::nullopt,
            /*max_rows_per_chunk=*/threshold || updater ? 0 : rows_per_chunk);
        if (updater)
        {
            const auto & chunk = unit_chunks.front();
            if (untruncated_keys.bytes)
                updater->recordAggregationKeySizes(
                    chunk.chunk, keys_positions, key_types, untruncated_keys.bytes, untruncated_keys.sample_columns);
            else
                updater->recordAggregationKeySizes(chunk.chunk, keys_positions, key_types);
        }
        /// The unit holds every record and source cell of its keys, so the ranks it output are exact, and no
        /// other unit outputs its groups.
        if (threshold)
        {
            const auto & chunk = unit_chunks.front();
            std::span<const UInt64> ranks = bucketTopKRanks(chunk.chunk);
            /// The conversion outputs a kept NULL key first (see `convertOneBucketToChunkTopKImpl`). When the
            /// threshold took a rank of it before the merge, its exact rank replaces that one instead of
            /// being offered again, because an offer counts a group once.
            if constexpr (keeps_null_key_slot<Method>)
            {
                const bool outputs_null_key = !ranks.empty() && chunk.chunk.getColumns()[0]->isNullAt(0);
                if (outputs_null_key && session.top_k_null_key.replaceOffer(*threshold, ranks.front()))
                    ranks = ranks.subspan(1);
            }
            threshold->offer(ranks);
        }
        chunks.splice(chunks.end(), unit_chunks);
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationMergeUnits);

        /// The conversion copied the keys out of the records, so the unit's records go now.
        staged.release(unit_first_sub, unit_end_sub);

        /// The next unit creates its states in a fresh arena, so the states of this one free with its arena: at once
        /// where the conversion copied their results out, or with the chunk where they are part of it, as the non-final
        /// and -State results are, whose columns captured the arena.
        if (unit + 1 < units)
        {
            arena_slot = std::make_shared<Arena>();
            arena = arena_slot.get();
        }
    }

    if (pruned_records)
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationPrunedRecords, pruned_records);

    /// Every source cell of the bucket was adopted, merged or discarded, or left by a skipped unit with states that need
    /// no destructor, so the bucket tables of two-level sources only release their buffers. A single-level source keeps
    /// its one buffer, which is freed after the last bucket of the merge stopped the source owning states (see
    /// `releaseAdaptiveMergeSources`).
    for (size_t i = 1; i < data.size(); ++i)
        if (data[i]->isTwoLevel())
            for (size_t b = bucket; b < bucket + buckets; ++b)
                getDataVariant<Method>(*data[i]).data.impls[b].clearAndShrink();

    /// Both tables are empty after conversion, so the bucket retains the counting buffer for the next bucket.
    if (count_first)
    {
        chassert(table.empty() && counting_table.empty());
        std::swap(table, counting_table);
    }

    /// Every unit converted successfully: the output chunks either copied the values out of the arenas of their units or
    /// captured their ownership, so the slot, which holds the arena of the last unit, retires now. A throw or a
    /// cancellation returns before this and leaves every slot that is not retired to the ordinary destruction of the
    /// destination.
    for (size_t b = bucket; b < bucket + buckets; ++b)
        dest.adaptive_merge_bucket_arenas[b].reset();
    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationBucketsRetired, buckets);
    return chunks;
}

void Aggregator::releaseAdaptiveMergeTable(ManyAggregatedDataVariants & data, const AdaptiveMergeTask & task) const
{
    if (task.previous_bucket < 0)
        return;
    /// The conversion of the task's last unit emptied the table and kept its buffer.
    visitTwoLevelVariant(
        *data[0],
        [&](auto & method)
        {
            auto & table = method.data.impls[task.previous_bucket];
            chassert(table.empty());
            table.clearAndShrink();
        });
}

void Aggregator::releaseAdaptiveMergeSources(ManyAggregatedDataVariants & data, AdaptiveAggregationSession & session) const
{
    /// The first variants are the destination, which keeps its states.
    resetAggregatorExceptFirst(data);

    /// The destination took the arenas of the sources over (see `prepareVariantsToMerge`). No unit is left to create
    /// or convert states, so it gives them up, all but its own first one.
    auto & destination_pools = data[0]->aggregates_pools;
    Arenas pools(std::make_move_iterator(destination_pools.begin() + 1), std::make_move_iterator(destination_pools.end()));
    destination_pools.resize(1);

    /// The memory scheduler reads the buffers under the mutex, and finds none from here on.
    std::vector<std::unique_ptr<PartitionedRecordBuffer>> buffers;
    {
        std::lock_guard lock(session.producer_buffers_mutex);
        buffers = std::exchange(session.producer_buffers, {});
    }

    std::vector<AdaptiveTopKCountBins> bins;
    if (session.top_k_pruning)
        bins = session.top_k_pruning->takeProducerBins();

    /// Item `i` is the `i`-th of each kind, about what one producer left: a source table, an arena, a staging buffer
    /// and the bins of a producer.
    const size_t items = std::max({data.size() - 1, pools.size(), buffers.size(), bins.size()});
    std::atomic<size_t> next_item = 0;
    const auto release = [&]
    {
        for (size_t i = next_item.fetch_add(1, std::memory_order_relaxed); i < items;
             i = next_item.fetch_add(1, std::memory_order_relaxed))
        {
            if (i + 1 < data.size())
                data[i + 1].reset();
            if (i < pools.size())
                pools[i].reset();
            if (i < buffers.size())
                buffers[i].reset();
            if (i < bins.size())
                bins[i] = {};
        }
    };

    /// A job per `adaptive_release_producers_per_job` items, one of them on this thread. The runner is declared last,
    /// so it joins its jobs before anything they use goes. It reserves the tracking of the jobs before scheduling any,
    /// because a job that the pool accepted but the runner failed to track would not be joined.
    const size_t jobs = std::min<size_t>(params.max_threads, items / adaptive_release_producers_per_job);
    ThreadPoolCallbackRunnerLocal<void> runner(*thread_pool, ThreadName::AGGREGATOR_POOL);
    runner.reserve(jobs);
    for (size_t job = 1; job < jobs; ++job)
        runner.enqueueAndKeepTrack([&release] { release(); }, Priority{});
    /// `release` returns once every item is taken, so the jobs that have not started by then have nothing to do.
    release();
    runner.cancelScheduledAndWaitForStartedAndRethrowFirstError();
}

AggregatedDataVariantsPtr Aggregator::createAdaptiveMergeDestination() const
{
    auto destination = std::make_shared<AggregatedDataVariants>();
    destination->aggregator = this;
    destination->keys_size = params.keys_size;
    destination->key_sizes = key_sizes;
    destination->init(convertToTwoLevelTypeIfPossible(method_chosen));
    /// The drain and the merge create the destination's states in per-unit arenas, which the slot of each bucket holds
    /// one at a time, for two reasons. Fresh arenas, rather than a source table's, because with a zero-size aggregate
    /// state (`Nothing`) an arena returns one address for every allocation, so a drained state would alias that table's
    /// states and the bucket merge would see a state merged into itself. And per unit, rather than per source, so a
    /// converted unit's states free with its arena (see `mergeAndConvertAdaptiveBucket`). The slots live outside
    /// `aggregates_pools`, which every bucket's output columns capture wholesale; each conversion is handed its own slot
    /// instead.
    destination->adaptive_merge_bucket_arenas.resize(ADAPTIVE_AGGREGATION_NUM_BUCKETS);
    for (auto & slot : destination->adaptive_merge_bucket_arenas)
        slot = std::make_shared<Arena>();
    return destination;
}

Aggregator::ParallelMergeThreshold
Aggregator::parallelMergeThreshold(const AdaptiveAggregationSession * session, size_t workers) const
{
    /// While the workers are busy, a group larger than a worker's share can hold up the merge, and very large states
    /// amortize the pool even when other groups are busy. Without the producers' estimate of the merge work, only a group
    /// of very large states takes the pool then. Small states do not justify its setup even with idle workers.
    chassert(workers > 0);
    ParallelMergeThreshold threshold{.busy = adaptive_parallel_merge_max_work, .idle = adaptive_parallel_merge_min_work};
    if (session)
        threshold.busy = std::clamp(
            session->estimated_merge_work / workers, adaptive_parallel_merge_min_work, adaptive_parallel_merge_max_work);
    return threshold;
}

void Aggregator::mergeSourceStates(
    PaddedPODArray<AggregateDataPtr> & places,
    PaddedSpan<AggregateDataPtr * const> source_slots,
    const ParallelMergeThreshold & parallel_merge,
    PaddedPODArray<UInt32> & order,
    AggregateDataPtrs & group,
    Arena * arena,
    std::atomic<bool> & is_cancelled) const
{
    const size_t merges = places.size();
    chassert(merges == source_slots.size());

    bool ordered = false;
    for (size_t i = 0; i < params.aggregates_size; ++i)
    {
        const IAggregateFunction & function = *aggregate_functions[i];
        const size_t offset = offsets_of_aggregate_states[i];
        if (!function.isAbleToParallelizeMerge() || !function.isParallelizeMergePrepareNeeded())
        {
            group.resize(merges);
            for (size_t j = 0; j < merges; ++j)
                group[j] = *source_slots[j] + offset;
            function.mergeBatch(0, merges, places.data(), offset, group.data(), *thread_pool, is_cancelled, arena);
            continue;
        }

        /// The merges of one destination are contiguous in this order. A giant set of the merge is the state of a group
        /// most producers hold, merged pairwise in one task: the tail of the whole merge. Merged together, the destination
        /// is converted to two-level where the merged set is large (`parallelizeMergePrepare`), and the buckets are merged
        /// on the pool (`parallelizeMergeMulti`).
        if (!ordered)
        {
            order.resize(merges);
            std::iota(order.begin(), order.end(), 0);
            std::ranges::stable_sort(order, [&](UInt32 lhs, UInt32 rhs) { return std::less<AggregateDataPtr>{}(places[lhs], places[rhs]); });
            ordered = true;
        }
        for (size_t begin = 0; begin < merges;)
        {
            size_t end = begin + 1;
            while (end < merges && places[order[end]] == places[order[begin]])
                ++end;
            size_t group_work = function.getEstimatedMergeWork(places[order[begin]] + offset);
            for (size_t k = begin; k < end; ++k)
                group_work += function.getEstimatedMergeWork(*source_slots[order[k]] + offset);

            if (group_work <= parallel_merge.get())
            {
                for (size_t k = begin; k < end; ++k)
                    function.merge(places[order[k]] + offset, *source_slots[order[k]] + offset, arena);
            }
            else
            {
                group.clear();
                group.push_back(places[order[begin]] + offset);
                for (size_t k = begin; k < end; ++k)
                    group.push_back(*source_slots[order[k]] + offset);
                function.parallelizeMergePrepare(group, *thread_pool, is_cancelled);
                function.parallelizeMergeMulti(group, *thread_pool, is_cancelled, arena);
            }
            begin = end;
        }
    }

    /// Source tables retain ownership until every aggregate has merged successfully, so an exception
    /// leaves complete states for their ordinary cleanup. Then the sources are destroyed, which does not throw,
    /// and their slots cleared.
    auto & sources = group;
    sources.resize(merges);
    for (size_t j = 0; j < merges; ++j)
        sources[j] = *source_slots[j];
    for (size_t i = 0; i < params.aggregates_size; ++i)
        if (!aggregate_functions[i]->hasTrivialDestructor())
            aggregate_functions[i]->destroyBatch(0, merges, sources.data(), offsets_of_aggregate_states[i]);
    for (AggregateDataPtr * slot : source_slots)
        *slot = nullptr;
}

}
