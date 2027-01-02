/// The merge kernels of the adaptive aggregation: the partition-wise merge of the staged records with the source
/// tables, and the conversion of each bucket. They are member templates of `Aggregator` (defined here rather than in
/// `Aggregator.cpp`, following `ClientBaseOptimizedParts.cpp`), dispatched over the aggregation-method variants.

#include <algorithm>
#include <bit>
#include <numeric>
#include <utility>

#include <base/arithmeticOverflow.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Arena.h>
#include <Common/CacheLine.h>
#include <Common/FailPoint.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadPool.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/iota.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Interpreters/AdaptiveAggregation/ForEachOnPool.h>
#include <Interpreters/AdaptiveAggregation/SpilledGroupRecord.h>
#include <Interpreters/AdaptiveAggregation/TableCells.h>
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
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_AGGREGATED_DATA_VARIANT;
    extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char adaptive_aggregation_drain_create_states_throw[];
}

namespace
{
    using BlockKind = DB::AdaptiveSpillStreams::BlockKind;

    /// Records already contain the key bytes. Methods that differ only in how they read or serialize
    /// input columns can share a reader as long as they use the same table and hash.
    template <typename Method>
    struct StagedRecordMethod
    {
        using Type = Method;
    };

    template <typename Table, bool nullable, bool prealloc>
    struct StagedRecordMethod<AggregationMethodSerialized<Table, nullable, prealloc>>
    {
        using Type = AggregationMethodSerialized<Table>;
    };

    template <typename Table, bool nullable>
    struct StagedRecordMethod<AggregationMethodFixedStringNoCache<Table, nullable>>
    {
        using Type = AggregationMethodStringNoCache<Table, nullable>;
    };

    /// Applies `f` to the two-level method the variant currently holds. The destination of the adaptive merge is
    /// two-level, so any other type is a logical error.
    template <typename F>
    void visitTwoLevelVariant(DB::AggregatedDataVariants & variants, F && f)
    {
#define M(NAME) \
    else if (variants.type == DB::AggregatedDataVariants::Type::NAME) \
        f(*variants.NAME);

        if (false) {} /// NOLINT
        APPLY_FOR_ADAPTIVE_VARIANTS_TWO_LEVEL(M)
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
    auto ALWAYS_INLINE stagedKeyHolder(const Key & key, DB::Arena * arena)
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
    /// tables by the routing hash, string tables from the key bytes and the hash, a table of
    /// fixed-width values and a string by the hash and by whether the string is empty, which the
    /// record tells, and a table that keeps nullable keys with a NULL apart by the hash and the
    /// sub-table of the key.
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
        else if constexpr (requires { Table::keyClassOfStoredKey(record); })
            table.prefetchByHash(routing_hash, Table::keyClassOfStoredKey(format.key(record).first));
    }

    /// Whether a walk over staged records prefetches the table slots of the records ahead: into a table that has outgrown
    /// the cache, or for string keys, whose emplace compares key bytes behind the slot. Prefetching a cache-resident slot
    /// is pure overhead.
    template <typename Key, typename Table>
    bool constexpr prefetchesStagedKeys(const Table & table)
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
        const DB::AdaptiveTopKPruning::AliveBins & alive_bins;

        [[nodiscard]] bool ALWAYS_INLINE takes(UInt64 hash) const { return alive_bins[DB::bucketCountBin(hash)]; }
    };

    /// A count-first pass tests each record against a bitmap of the qualifying hashes. For a small
    /// list, a binary search checks each hit. With many ties, a larger bitmap alone avoids sorting
    /// and searching the list. Collisions only add groups that the conversion ranks by their counts.
    class BestHashFilter
    {
    public:
        /// The caller keeps both buffers alive. The exact check sorts `keys` in place.
        BestHashFilter(PaddedPODArray<UInt64> & keys, PaddedPODArray<UInt64> & bitmap, bool allow_false_positives)
        {
            /// A word per hash keeps the small bitmap sparse. The larger one fits in the L1 cache.
            constexpr size_t small_words = 64;
            constexpr size_t large_words = 1024;
            const bool bitmap_only = allow_false_positives && keys.size() > small_words;
            bitmap.clear();
            bitmap.resize_fill(bitmap_only ? large_words : small_words);
            for (const UInt64 hash : keys)
                bitmap[(hash >> 6) & (bitmap.size() - 1)] |= UInt64{1} << (hash & 63);
            bits = bitmap;
            if (!bitmap_only)
            {
                std::sort(keys.begin(), keys.end());
                hashes = keys;
            }
        }

        [[nodiscard]] bool ALWAYS_INLINE takes(UInt64 hash) const
        {
            return ((bits[(hash >> 6) & (bits.size() - 1)] >> (hash & 63)) & 1)
                && (hashes.empty() || std::binary_search(hashes.begin(), hashes.end(), hash));
        }

    private:
        std::span<const UInt64> bits;
        std::span<const UInt64> hashes;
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
    template <typename Format, typename Table, typename Filter, typename Apply>
    StagedRecordWalk ALWAYS_INLINE walkStagedRecords(
        Format format, Table & table, const DB::AdaptiveRecordRanges & partition, const Filter & filter, bool prefetch, Apply && apply)
    {
        using Key = StagedRecordKey<Format>;
        StagedRecordWalk walk;
        const auto [ranges, bucket] = partition;

        /// The first cursor to reach a spilled group checks it before hashing its key. The prefetch
        /// cursor always runs ahead of the walk, so the walk can reuse the checked record.
        const auto next_record = [&](const char * pos, const char * end) ALWAYS_INLINE
        {
            if constexpr (requires { format.checkedEnd({pos, end}); })
                return format.checkedEnd({pos, end});
            else
                return pos + format.bytes(pos);
        };

        [&](bool with_prefetch)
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
                const char * next = next_record(ahead, ahead_end);
                const UInt64 hash = DB::stagedRecordHash(format, table, ahead, bucket);
                if (filter.takes(hash))
                    prefetchStagedKey<Key>(table, format, ahead, hash);
                ahead = next;
            };
            if (with_prefetch)
                for (size_t i = 0; i < DB::adaptive_drain_prefetch_look_ahead; ++i)
                    prefetch_next();

            for (size_t range_index = 0; range_index < ranges.size(); ++range_index)
            {
                if (!with_prefetch)
                    request_range(range_index + 1);
                const char * record = ranges[range_index].data();
                const char * const end = record + ranges[range_index].size();
                while (record < end)
                {
                    if (with_prefetch)
                        prefetch_next();
                    const char * next = with_prefetch ? record + format.bytes(record) : next_record(record, end);
                    const UInt64 hash = DB::stagedRecordHash(format, table, record, bucket);
                    if (filter.takes(hash))
                    {
                        apply(record, hash);
                        ++walk.taken;
                    }
                    else
                    {
                        ++walk.skipped;
                    }
                    record = next;
                }
            }
        }(prefetch);
        return walk;
    }

    /// Counts the records that `filter` takes into the mapped values of `counting_table`, as a lone `count`
    /// does, and returns how many it skipped. An argument record adds the rows it stands for (see
    /// `AdaptiveRowSelection`), and a group from a spilled table adds its stored rank. `top_k` keeps its
    /// metadata in the high bits of the counts. With `copy_keys`, the next block overwrites the records,
    /// so the counting table copies its new keys into `arena` and the top keeps copies of its own.
    template <bool copy_keys, typename Table, typename Filter, typename Format, typename TopK>
    size_t countPartitionGroups(
        Table & counting_table,
        Arena * arena,
        const AdaptiveRecordRanges & ranges,
        const Filter & filter,
        const Format & format,
        TopK * top_k)
    {
        using Key = StagedRecordKey<Format>;
        return walkStagedRecords(
            format,
            counting_table,
            ranges,
            filter,
            prefetchesStagedKeys<Key>(counting_table),
            [&](const char * record, UInt64 hash) ALWAYS_INLINE
            {
                typename Table::LookupResult it;
                bool inserted = false;
                const Key key = format.readKey(record, hash);
                emplaceStagedKey<copy_keys>(counting_table, arena, key, hash, it, inserted);

                const UInt64 rows = format.multiplicity(record);
                UInt64 & group_count = getInlineCountState(it->getMapped());
                if (inserted)
                    group_count = rows;
                else
                    group_count += rows;
                if (top_k)
                    top_k->template update<copy_keys>(group_count, key, hash);
            }).skipped;
    }

    /// When most keys occur once, keep only a tag and a one-based group index in the randomly
    /// accessed slots. Append the counts in order and borrow the keys until the end of the pass.
    /// A tag match still needs a comparison of the entire key, even for identical routing hashes.
    class CompactCountTable
    {
        struct Group
        {
            const char * key;
            UInt64 count;
        };

    public:
        /// Twenty bits cover a typical unit with room to spare. Even at the largest size the
        /// slot number uses only the low 21 hash bits, below the partition bits.
        static constexpr UInt32 index_mask = (1U << 20) - 1;

        void reset(size_t inputs)
        {
            chassert(inputs > 0 && inputs <= index_mask);
            slots.clear();
            slots.resize_fill(std::bit_ceil(2 * inputs));
            groups.resize(inputs);
            num_groups = 0;
        }

        [[nodiscard]] size_t size() const { return num_groups; }
        void prefetchByHash(UInt64 hash) const { __builtin_prefetch(&slots[position(hash)], /*rw=*/1); }

        template <typename Key>
        UInt64 & ALWAYS_INLINE add(const StagedFixedKey<Key> & format, const char * key, UInt64 hash, UInt64 rows)
        {
            /// The upper hash bits select the partition. Mix the remaining bits into the tag.
            const UInt32 tag = common::mulIgnoreOverflow(static_cast<UInt32>(hash), 0x9E3779B1U) & ~index_mask;
            size_t pos = position(hash);
            while (const UInt32 slot = slots[pos])
            {
                if ((slot & ~index_mask) == tag)
                {
                    auto & group = groups[(slot & index_mask) - 1];
                    if (format.read(group.key) == format.read(key))
                    {
                        group.count += rows;
                        return group.count;
                    }
                }
                pos = position(pos + 1);
            }
            auto & group = groups[num_groups];
            ++num_groups;
            group = {key, rows};
            slots[pos] = tag | num_groups;
            return group.count;
        }

    private:
        [[nodiscard]] size_t position(UInt64 hash) const { return hash & (slots.size() - 1); }

        PODArray<UInt32> slots;
        PODArray<Group> groups;
        UInt32 num_groups = 0;
    };

    /// Counts the records of a claim before the merge splits it into units. Each producer stores the
    /// counts of consecutive partitions together, so the loop visits one producer at a time.
    VectorWithMemoryTracking<size_t> recordsPerPartition(AdaptiveAggregationSession & session, size_t first_partition, size_t partitions)
    {
        VectorWithMemoryTracking<size_t> records(partitions);
        for (size_t i = 0; i < partitions; ++i)
            records[i] = session.spill_streams.ofPartition(first_partition + i).recordCount();
        for (const auto & producer : session.producer_buffers)
            for (size_t i = 0; i < partitions; ++i)
                records[i] += producer->recordsOf(first_partition + i);
        return records;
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

    /// Visits each mapped value and passes a callable that returns its hash, valid during the call.
    /// For a table without saved hashes, this lets a caller that needs few hashes skip rehashing the other keys.
    template <typename Table, typename Callback>
    void forEachMappedCellWithHashOnDemand(Table & table, Callback && callback)
    {
        if constexpr (IterableCells<Table>)
        {
            for (auto it = table.begin(), end = table.end(); it != end; ++it)
                callback(it->getMapped(), [&it] { return it.getHash(); });
        }
        else
        {
            table.forEachValueWithHash([&](const auto &, auto & mapped, size_t hash) { callback(mapped, [hash] { return hash; }); });
        }
    }

    /// The number of cells of the `buckets` consecutive buckets from `bucket` of a producer's table, where `Method`
    /// is the two-level method.
    template <typename Method>
    size_t countCellsOfBuckets(AggregatedDataVariants & table, const AdaptivePartitionLayout & layout, size_t bucket, size_t buckets)
    {
        if (!table.isTwoLevel())
            return table.cellIndex().cellCount(layout.firstPartition(bucket), layout.firstPartition(bucket + buckets));

        size_t cells = 0;
        for (size_t b = bucket; b < bucket + buckets; ++b)
            cells += getDataVariant<Method>(table).data.impls[b].size();
        return cells;
    }
}

/// A merge unit covers a run of partitions and all contributions to their groups. It routes the
/// two-level cells once, so both passes of a count-first merge visit the same cells, staged rows
/// and spilled groups. The source tables and session own the inputs until the merge takes their
/// states and conversion copies their keys.
template <typename Method>
class Aggregator::AdaptiveMergeUnit
{
    using Table = AdaptiveBucketTable<Method>;
    using RecordMethod = typename StagedRecordMethod<Method>::Type;
    using TopK = GrowingCountTopK<typename Table::key_type, BucketTopK::max_limit>;

    /// Both passes must copy keys that point into a spill block before the reader reuses the buffer.
    static constexpr bool copy_spilled_keys = adaptive_key_stages_bytes<AdaptiveRecordKey<Method>>;

public:
    /// Splits the claimed buckets into equal runs of partitions, aiming for
    /// `adaptive_merge_unit_records` records and source cells per unit. A skipped bucket stays whole.
    static VectorWithMemoryTracking<AdaptiveMergeUnit> split(
        const Aggregator & aggregator,
        std::span<const AggregatedDataVariantsPtr> sources,
        AdaptiveAggregationSession & session,
        AdaptiveMergeTask & task,
        std::atomic<bool> & is_cancelled,
        size_t bucket,
        size_t buckets,
        bool skips_bucket)
    {
        const auto & layout = session.layout;
        const size_t first = layout.firstPartition(bucket);
        const size_t partitions = layout.partitionsPerBucket() * buckets;
        const auto records = recordsPerPartition(session, first, partitions);

        size_t count = 1;
        if (!skips_bucket)
        {
            size_t inputs = std::accumulate(records.begin(), records.end(), size_t{0});
            for (const auto & source : sources)
                inputs += countCellsOfBuckets<Method>(*source, layout, bucket, buckets);
            count = std::min(partitions, std::bit_ceil(std::max<size_t>(1, inputs / adaptive_merge_unit_records)));
        }

        const size_t partitions_per_unit = partitions / count;
        VectorWithMemoryTracking<AdaptiveMergeUnit> units;
        units.reserve(count);
        for (size_t offset = 0; offset < partitions; offset += partitions_per_unit)
        {
            const auto unit_records = std::span(records).subspan(offset, partitions_per_unit);
            units.push_back(AdaptiveMergeUnit(aggregator, sources, session, task, is_cancelled, first + offset, unit_records));
        }

        /// Indexed sources already use the session's partitions. Route the cells of each two-level
        /// table once, using the same hash bits as the staged records.
        const size_t unit_shift = std::countr_zero(partitions_per_unit);
        for (const auto & source : sources)
        {
            if (keeps_null_key_slot<Method> && first == 0)
            {
                if (auto key = findAdaptiveNullKey(*source))
                    units.front().null_keys.push_back(*key);
            }
            if (!source->isTwoLevel())
            {
                chassert(source->cellIndex().numPartitions() == layout.numPartitions());
                continue;
            }

            auto & data = getDataVariant<Method>(*source).data;
            for (size_t b = bucket; b < bucket + buckets; ++b)
            {
                forEachBucketCell(data.impls[b], [&](const auto & key, [[maybe_unused]] auto && mapped, size_t hash)
                {
                    const size_t partition = layout.partitionOf(hash);
                    chassert(layout.bucketOf(partition) == b);
                    auto & cells = units[(partition - first) >> unit_shift].routed;
                    if constexpr (MapAggregationMethod<Method>)
                        cells.push_back({key, &mapped, hash});
                    else
                        cells.push_back({key, nullptr, hash});
                });
            }
        }
        return units;
    }

    [[nodiscard]] bool empty() const
    {
        if (record_count || !routed.empty() || !null_keys.empty())
            return false;
        for (const auto & source : sources)
            if (!source->isTwoLevel() && source->cellIndex().cellCount(first_partition, end_partition))
                return false;
        return true;
    }

    /// A null bin filter accepts all hashed keys. The separate NULL key belongs to partition 0
    /// and competes by its own rank, even when none of the hashed keys can reach the top.
    struct Selection
    {
        const AdaptiveTopKPruning::AliveBins * alive_bins;
        bool keeps_null_key;

        /// Chooses the filter once so the walk can omit the bin lookup when it takes every key.
        template <typename F>
        size_t withFilter(F && f) const
        {
            /// A set has no aggregate to rank by, so all its records reach the merge.
            if constexpr (MapAggregationMethod<Method>)
                if (alive_bins)
                    return f(AliveBinRecords{*alive_bins});
            return f(AllStagedRecords{});
        }
    };

    /// Returns no selection if the whole unit can be discarded unread. The caller supplies the
    /// storage for a partial selection, reused from one unit to the next.
    [[nodiscard]] std::optional<Selection> select(
        bool skips_bucket, const AdaptiveTopKPruning::BucketBounds & bounds, AdaptiveTopKPruning::AliveBins & alive) const
    {
        const bool owns_null_key = keeps_null_key_slot<Method> && first_partition == 0;
        if (!session.top_k_threshold)
            return Selection{nullptr, owns_null_key};

        const auto & threshold = *session.top_k_threshold;
        const auto * pruning = session.top_k_pruning.get();
        const bool skip = skips_bucket || threshold.settled();
        const bool keep_null = owns_null_key && session.top_k_null_key.canReachTop(threshold, pruning);

        using Bins = AdaptiveTopKPruning::BinSelection;
        Bins bins = skip ? Bins::Skip : Bins::KeepAll;
        if (pruning && !skip)
            bins = AdaptiveTopKPruning::selectBins(bounds, session.layout, first_partition, end_partition, threshold.forPruning(), alive);

        if (bins == Bins::Skip)
        {
            if (!keep_null)
                return std::nullopt;
            alive.fill(false);
        }
        return Selection{bins == Bins::KeepAll ? nullptr : &alive, keep_null};
    }

    /// A count-first merge reuses its counting table across units. A descending top-K tracks
    /// the best counts as they grow. An ascending one needs a pass over the final counts.
    struct CountFirst
    {
        explicit CountFirst(const Params & params_)
        {
            if (!params_.bucket_top_k.rankAscending())
                top_k.emplace(params_.bucket_top_k.getLimit());
        }

        Table table;
        std::optional<TopK> top_k;
        CompactCountTable compact;

        /// The compact pass of `walkStagedRecords` uses the same routing hash as the second pass.
        [[nodiscard]] size_t hash(const typename Table::key_type & key) const { return table.hash(key); }
        void prefetchByHash(UInt64 hash_value) const { compact.prefetchByHash(hash_value); }
    };

    /// The group count precedes top-K truncation. A count-first merge counts pruned records in
    /// its first pass only.
    struct Result
    {
        size_t groups;
        size_t pruned_records;
        bool keeps_null_key;
    };

    /// Merges the selected groups and reports whether the NULL group can appear in the output.
    [[nodiscard]] Result merge(
        Table & table,
        Arena * arena,
        const Selection & selection,
        std::optional<CountFirst> & count_first,
        const ParallelMergeThreshold & parallel_merge) const
    {
        if constexpr (MapAggregationMethod<Method>)
        {
            if (count_first)
            {
                if (auto best = selectBestGroups(selection, *count_first, arena))
                {
                    mergeSelected(table, arena, best->filter, best->result.keeps_null_key, parallel_merge);
                    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationCountFirstUnits);
                    return best->result;
                }
            }
        }

        const size_t skipped = selection.withFilter([&](const auto & filter)
        {
            return mergeSelected(table, arena, filter, selection.keeps_null_key, parallel_merge);
        });
        return {table.size(), skipped, selection.keeps_null_key};
    }

    /// Releases the unit and returns the number of records skipped unread. Source states without
    /// destructors need no visit because no one will read their cells again.
    [[nodiscard]] size_t discard() const
    {
        if constexpr (MapAggregationMethod<Method>)
        {
            if (aggregator.adaptiveStatesHaveDestructors())
                forEachCell([&](const auto &, AggregateDataPtr * mapped, size_t) { aggregator.discardAdaptiveSourceState(*mapped); });
        }
        takeNullKeys(nullptr);
        release();
        return record_count;
    }

    /// Frees the unit's records and files even when the top-K skipped the unit unread. Each producer
    /// releases its partitions in one batch while the next producer's partitions are prefetched.
    void release() const
    {
        const auto & producers = session.producer_buffers;
        for (size_t i = 0; i < producers.size(); ++i)
        {
            if (i + 1 < producers.size())
                producers[i + 1]->prefetchRelease(first_partition, end_partition - first_partition);
            producers[i]->releasePartitions(first_partition, end_partition - first_partition);
        }
        for (size_t partition = first_partition; partition < end_partition; ++partition)
            session.spill_streams.ofPartition(partition).release();
    }

private:
    AdaptiveMergeUnit(
        const Aggregator & aggregator_,
        std::span<const AggregatedDataVariantsPtr> sources_,
        AdaptiveAggregationSession & session_,
        AdaptiveMergeTask & task_,
        std::atomic<bool> & is_cancelled_,
        size_t first_partition_,
        std::span<const size_t> records)
        : aggregator(aggregator_)
        , sources(sources_)
        , session(session_)
        , task(task_)
        , is_cancelled(is_cancelled_)
        , first_partition(first_partition_)
        , end_partition(first_partition + records.size())
        , record_count(std::accumulate(records.begin(), records.end(), size_t{0}))
    {
    }

    struct RoutedCell
    {
        Table::key_type key;
        AggregateDataPtr * mapped;
        size_t hash;
    };

    const Aggregator & aggregator;
    std::span<const AggregatedDataVariantsPtr> sources;
    AdaptiveAggregationSession & session;
    AdaptiveMergeTask & task;
    std::atomic<bool> & is_cancelled;
    size_t first_partition;
    size_t end_partition;
    size_t record_count;
    VectorWithMemoryTracking<RoutedCell> routed;
    VectorWithMemoryTracking<AdaptiveNullKeySlot> null_keys;

    /// Visits indexed cells in place before the routed cells. The mapped pointer refers to the
    /// source's slot for the states and is null for a set method.
    template <typename Callback>
    void forEachCell(Callback && callback) const
    {
        for (const auto & source : sources)
        {
            if (source->isTwoLevel())
                continue;
            source->cellIndex().forEachCell<Table>(
                first_partition, end_partition, [&](const auto & key, [[maybe_unused]] auto && mapped, size_t hash)
                {
                    if constexpr (MapAggregationMethod<Method>)
                        callback(key, &mapped, hash);
                    else
                        callback(key, nullptr, hash);
                });
        }
        for (const auto & cell : routed)
            callback(cell.key, cell.mapped, cell.hash);
    }

    /// Visits each partition's staged records in memory across all producers. The keys can
    /// point into these records until `release` frees them after conversion.
    template <typename F>
    void forEachInMemoryPartition(F && f) const
    {
        for (size_t partition = first_partition; partition < end_partition; ++partition)
        {
            task.ranges.clear();
            for (const auto & producer : session.producer_buffers)
                producer->forEachChunk(partition, [&](std::string_view chunk) { task.ranges.push_back(chunk); });
            f(AdaptiveRecordRanges{task.ranges, session.layout.bucketOf(partition)});
        }
    }

    /// Out of line, so that the callers of `forEachSpilledBlock` share one copy per method.
    void NO_INLINE checkStagedBlock(std::string_view block) const
    {
        visitStagedRecordFormat<Method, /*multiplicity_from_layout=*/true>(aggregator.adaptive_argument_layout.get(),
            aggregator.is_simple_count, aggregator.adaptive_packed_key_bytes, aggregator.has_nullable_keys,
            [&](const auto & format) { checkStagedRecords(format, block); });
    }

    /// Visits each partition's blocks in write order until cancelled. A block stays valid only
    /// during its callback because the next read reuses its buffer. The read stays out of line
    /// to keep the code for units that did not spill small.
    template <typename F>
    void forEachSpilledBlock(F && f, ThreadPool * read_ahead = nullptr) const
    {
        const auto group_format = aggregator.spilledGroupRecordFormat<Method>();
        for (size_t partition = first_partition; partition < end_partition; ++partition)
        {
            const size_t bucket = session.layout.bucketOf(partition);
            const auto read_block = [&](BlockKind kind, PaddedSpan<const char> block, SpilledGroupStream * streamed)
            {
                if (is_cancelled.load(std::memory_order_seq_cst))
                    return false;
                if (kind == BlockKind::NullGroup && !keeps_null_key_slot<Method>)
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "Unexpected NULL group in an adaptive aggregation spill block");
                const std::string_view chunk(block.data(), block.size());
                if (kind == BlockKind::StagedRecords)
                    checkStagedBlock(chunk);
                if (kind == BlockKind::NullGroup || streamed)
                    static_cast<void>(group_format.checkedEnd(chunk, kind == BlockKind::NullGroup, streamed != nullptr));
                f(kind, AdaptiveRecordRanges{{&chunk, 1}, bucket}, group_format, streamed);
                return true;
            };
            if (!session.spill_streams.ofPartition(partition).readBack(read_block, read_ahead))
                return;
        }
    }

    [[nodiscard]] size_t largeStateBytes() const
    {
        size_t bytes = 0;
        for (size_t partition = first_partition; partition < end_partition; ++partition)
            bytes += session.spill_streams.ofPartition(partition).largeStateBytes();
        return bytes;
    }

    /// Transfers the separate NULL groups to `table`, or discards them if the group cannot reach
    /// the top. A queued state stays in its source slot until `mergeSourceStates` consumes it, so
    /// the unit can clear the flag as soon as it takes the group.
    void takeNullKeys(Table * table) const
    {
        if constexpr (keeps_null_key_slot<Method>)
        {
            for (const auto & key : null_keys)
            {
                key.present = false;
                if (table)
                {
                    const bool inserted = !std::exchange(table->hasNullKeyData(), true);
                    if constexpr (MapAggregationMethod<Method>)
                        adoptOrCollectSourceState(aggregator.is_simple_count, inserted, table->getNullKeyData(), key.state, task);
                }
                else if constexpr (MapAggregationMethod<Method>)
                    aggregator.discardAdaptiveSourceState(key.state);
            }
        }
    }

    /// Counts the groups of the selected bins from source cells, staged rows and spilled groups.
    /// Returns the number of records skipped by the selection.
    template <typename Filter>
    size_t countGroups(CountFirst & counts, Arena * arena, const Filter & filter, bool keep_null_key) const;

    /// When the heap alone selects the winners, the compact pass needs to return only the group count.
    std::optional<size_t> countCompact(CountFirst & counts) const;

    /// The hashes in the filter belong to the task and stay valid until its next count-first pass.
    struct CountFirstSelection
    {
        BestHashFilter filter;
        Result result;
    };

    /// The NULL group competes with the counted groups using the exact count reported by the
    /// producers, including their spilled tables. The counting table is empty on return.
    /// If too many groups tie, the unit merges the original selection without a hash filter.
    std::optional<CountFirstSelection> selectBestGroups(const Selection & selection, CountFirst & counts, Arena * arena) const;

    /// Merges selected groups into the bucket table and returns the number of skipped records.
    /// A count-first unit already accounted for skipped records in its first pass.
    template <typename Filter>
    size_t mergeSelected(
        Table & table, Arena * arena, const Filter & filter, bool keep_null_key, const ParallelMergeThreshold & parallel_merge) const;

    /// Consumes each block before the next read reuses its buffer. The NULL key has no routing
    /// hash, so its selection is independent of the filter.
    template <typename Filter>
    size_t drainSpilledBlocks(
        Table & table, Arena * arena, const Filter & filter, bool keep_null_key, const ParallelMergeThreshold & parallel_merge) const;
};

template <typename Method, bool copy_keys, typename Table, typename Filter>
size_t Aggregator::drainAdaptivePartition(
    Table & table,
    Arena * arena,
    const AdaptiveRecordRanges & ranges,
    const Filter & filter,
    PaddedPODArray<AggregateDataPtr> & places,
    RowPointers & records,
    PaddedPODArray<UInt32> & diverged_records) const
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
        adaptive_argument_layout.get(), is_simple_count, adaptive_packed_key_bytes, has_nullable_keys,
        [&]<typename Record>(const Record & format) ALWAYS_INLINE
    {
        if constexpr (Record::with_count)
        {
            walk = walkStagedRecords(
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
            walk = walkStagedRecords(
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
            /// The records that carry slot fields (see `AdaptiveArgumentLayout`), which the walk notes while
            /// it reads them anyway. The buffer is the caller's, as `places` and `records` are, so that the
            /// drain has no local with a destructor: its cleanup code would worsen the register allocation of
            /// the walks of all record formats, which this one function holds.
            diverged_records.clear();

            /// The walk writes `records` by index from its start and grows it only past its size, by doubling,
            /// to at least 4096 records, which spares the smallest steps. The records of this drain are its
            /// first `places.size()` entries, and the size stays for the next drain, so a drain fills no zeros
            /// where an earlier one has grown the buffer. `push_back` of a `std::vector` would pass the record
            /// by reference to its out-of-line slow path, which keeps the record pointer in memory for the
            /// whole walk. The flag of `any` is taken by value, so the walk keeps it in a register instead of
            /// loading the member after every call.
            size_t records_end = 0;

            walk = walkStagedRecords(
                format,
                table,
                ranges,
                filter,
                prefetch,
                [&, take_any_row = adaptive_aggregates_take_any_row](const char * record, UInt64 hash) ALWAYS_INLINE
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
                    /// Every aggregate takes any one row of its group, and the key has one already, from the
                    /// record that created it here or from its source cell, so this record changes nothing.
                    else if (take_any_row)
                        return;
                    if (format.slots.mask(record))
                        diverged_records.push_back(static_cast<UInt32>(records_end));
                    places.push_back(it->getMapped());
                    if (records_end == records.size()) [[unlikely]]
                        records.resize(std::max<size_t>(2 * records_end, 4096));
                    records[records_end] = record;
                    ++records_end;

                    /// A record that combined several misses of its key stands for their rows (see
                    /// `AdaptiveMissCombiner`): each `count` takes one of them with the record's arguments
                    /// (see `executeStagedArgumentRecords`), and the others here, from the record's
                    /// multiplicity. The walk has just read the record's key, which follows the multiplicity,
                    /// so the multiplicity costs no wait on memory here, while a pass over the records
                    /// afterwards would wait on each of them once more.
                    const UInt32 further_rows = format.multiplicity(record) - 1;
                    if (further_rows)
                    {
                        for (const size_t aggregate : adaptive_row_selection->count_aggregates)
                            getCountState(it->getMapped() + offsets_of_aggregate_states[aggregate]) += further_rows;
                    }
                });

            if (!places.empty())
                executeStagedArgumentRecords(format, arena, places, records, diverged_records, use_compiled_functions);
        }
    });

    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationDrainedRecords, walk.taken);
    return walk.skipped;
}

template <typename KeyFormat, typename Table, typename Filter>
size_t Aggregator::drainSpilledGroups(
    const SpilledGroupRecord<KeyFormat> & format,
    Table & table,
    Arena * arena,
    const AdaptiveRecordRanges & ranges,
    const Filter & filter,
    AdaptiveMergeTask & task,
    SpilledGroupStream * streamed) const
{
    using Key = SpilledGroupRecord<KeyFormat>::RecordKey;
    return walkStagedRecords(
        format,
        table,
        ranges,
        filter,
        prefetchesStagedKeys<Key>(table),
        [&](const char * record, UInt64 hash) ALWAYS_INLINE
        {
            typename Table::LookupResult it;
            bool inserted = false;
            emplaceStagedKey<adaptive_key_stages_bytes<Key>>(table, arena, format.readKey(record, hash), hash, it, inserted);
            if constexpr (!std::is_void_v<AggregationMethodMapped<Table>>)
                takeSpilledStates(it->getMapped(), inserted, format.states(record), streamed, arena, task);
        }).skipped;
}

template <typename Method>
template <typename Filter>
size_t Aggregator::AdaptiveMergeUnit<Method>::drainSpilledBlocks(
    Table & table, Arena * arena, const Filter & filter, bool keep_null_key, const ParallelMergeThreshold & parallel_merge) const
{
    /// A unit gets a batch proportional to its share of the work. Small units merge in place.
    /// Flush at block boundaries so the reader never has to retain a whole partition.
    const size_t bytes = largeStateBytes();
    const size_t shares = std::min(aggregator.params.settings.max_threads, bytes / std::max<size_t>(parallel_merge.large_state_bytes, 1));
    task.large_state_batch_bytes = bytes > parallel_merge.large_state_bytes
        ? std::max(adaptive_group_buffer_bytes, shares * adaptive_large_states_job_bytes) : 0;
    const auto flush = [&]
    {
        aggregator.mergeLargeSpilledStatesOnPool(task, parallel_merge, arena, is_cancelled);
    };

    size_t skipped = 0;
    forEachSpilledBlock([&](BlockKind kind, const AdaptiveRecordRanges & ranges, const auto & group_format, SpilledGroupStream * streamed)
    {
        if (streamed && !task.large_states.empty() && task.large_state_bytes + streamed->size > task.large_state_batch_bytes)
            flush();
        switch (kind)
        {
            case BlockKind::StagedRecords:
                skipped += aggregator.drainAdaptivePartition<RecordMethod, copy_spilled_keys>(
                    table, arena, ranges, filter, task.record_places, task.records, task.diverged_records);
                break;
            case BlockKind::Groups:
                skipped += aggregator.drainSpilledGroups(group_format, table, arena, ranges, filter, task, streamed);
                break;
            case BlockKind::NullGroup:
                if constexpr (keeps_null_key_slot<Method>)
                {
                    if (keep_null_key)
                    {
                        const bool inserted = !std::exchange(table.hasNullKeyData(), true);
                        if constexpr (MapAggregationMethod<Method>)
                        {
                            const char * record = ranges.chunks.front().data();
                            const auto states = group_format.states_field.read(record);
                            aggregator.takeSpilledStates(table.getNullKeyData(), inserted, states, streamed, arena, task);
                        }
                    }
                    else
                        ++skipped;
                }
                break;
        }
        if (!task.large_states.empty()
            && (task.large_state_bytes >= task.large_state_batch_bytes || task.large_states.size() >= aggregator.params.settings.max_threads))
            flush();
    }, task.large_state_batch_bytes ? aggregator.thread_pool.get() : nullptr);
    if (!task.large_states.empty())
        flush();
    return skipped;
}

ALWAYS_INLINE void Aggregator::discardAdaptiveSourceState(AggregateDataPtr & place) const
{
    if (adaptiveStatesHaveDestructors())
        destroyAggregateStates(place);
    place = nullptr;
}

template <typename Method>
template <typename Filter>
size_t Aggregator::AdaptiveMergeUnit<Method>::mergeSelected(
    Table & table, Arena * arena, const Filter & filter, bool keep_null_key, const ParallelMergeThreshold & parallel_merge) const
{
    /// A new key adopts its first source state so its records can update it in place. The merge
    /// queues further states for the same key with the address of the adopted state, which remains valid
    /// when the table grows.
    task.places.clear();
    task.source_slots.clear();
    forEachCell([&](const auto & key, [[maybe_unused]] AggregateDataPtr * mapped, size_t hash)
    {
        if (!filter.takes(hash))
        {
            if constexpr (MapAggregationMethod<Method>)
                aggregator.discardAdaptiveSourceState(*mapped);
            return;
        }

        typename Table::LookupResult it;
        bool inserted = false;
        table.emplaceIteratedKey(key, it, inserted, hash);
        if constexpr (MapAggregationMethod<Method>)
            adoptOrCollectSourceState(aggregator.is_simple_count, inserted, it->getMapped(), *mapped, task);
    });
    takeNullKeys(keep_null_key ? &table : nullptr);

    /// A producer spills its oldest staged rows first. Reading its blocks before its in-memory
    /// rows preserves their order for `groupArray` unless a table of that producer also holds
    /// the key. Functions that require ordered rows per state bypass adaptive aggregation.
    size_t skipped = 0;
    if (session.spill_streams.hasSpilled())
        skipped = drainSpilledBlocks(table, arena, filter, keep_null_key, parallel_merge);

    forEachInMemoryPartition([&](const AdaptiveRecordRanges & ranges)
    {
        skipped += aggregator.drainAdaptivePartition<RecordMethod, /*copy_keys=*/false>(
            table, arena, ranges, filter, task.record_places, task.records, task.diverged_records);
    });

    /// The queued states merge last. A merged state can make further additions expensive. For
    /// example, the union of `uniqTheta` builds a sketch for each subsequent row.
    if (!task.places.empty())
        aggregator.mergeSourceStates(
            task.places, task.source_slots, parallel_merge, task.merge_order, task.merge_group, arena, is_cancelled);
    return skipped;
}

template <typename Method>
template <typename Filter>
size_t Aggregator::AdaptiveMergeUnit<Method>::countGroups(
    CountFirst & counts, Arena * arena, const Filter & filter, bool keep_null_key) const
{
    auto & counting_table = counts.table;
    auto * top_k = counts.top_k ? &*counts.top_k : nullptr;
    const size_t rank_offset = aggregator.offsets_of_aggregate_states[aggregator.params.bucket_top_k.getAggregateIndex()];
    size_t pruned_records = 0;

    /// Each mapped value holds the count, as for a lone `count`. A source cell adds its count
    /// state and a record adds the rows it represents. For a descending order the top-K tracks
    /// each increase and stores its indices in the high bits of the counts.
    if (top_k)
        top_k->clear();
    forEachCell([&](const auto & key, AggregateDataPtr * mapped, size_t hash)
    {
        if (!filter.takes(hash))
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
        if (top_k)
            top_k->template update</*copy_key=*/false>(group_count, key, hash);
    });

    /// A count-first unit ranks by a count among other aggregates, so its staged records carry arguments.
    /// It reads those in memory first and then the blocks on disk, whose keys need copying.
    chassert(aggregator.adaptive_argument_layout && !aggregator.is_simple_count);
    const auto count_staged = [&]<bool copy_keys>(const AdaptiveRecordRanges & ranges)
    {
        visitStagedArgumentRecordFormat<Method, StagedMultiplicity::from_layout>(
            *aggregator.adaptive_argument_layout, aggregator.adaptive_packed_key_bytes, aggregator.has_nullable_keys,
            [&](const auto & format)
            {
                pruned_records += countPartitionGroups<copy_keys>(counting_table, arena, ranges, filter, format, top_k);
            });
    };
    forEachInMemoryPartition([&](const AdaptiveRecordRanges & ranges)
    {
        count_staged.template operator()</*copy_keys=*/false>(ranges);
    });
    if (!session.spill_streams.hasSpilled())
        return pruned_records;

    forEachSpilledBlock([&](BlockKind kind, const AdaptiveRecordRanges & ranges, const auto & group_format, SpilledGroupStream *)
    {
        switch (kind)
        {
            case BlockKind::StagedRecords:
                count_staged.template operator()<copy_spilled_keys>(ranges);
                break;
            case BlockKind::Groups:
                pruned_records += countPartitionGroups<copy_spilled_keys>(counting_table, arena, ranges, filter, group_format, top_k);
                break;
            case BlockKind::NullGroup:
                if (!keep_null_key)
                    ++pruned_records;
                break;
        }
    });
    return pruned_records;
}

template <typename Method>
auto Aggregator::AdaptiveMergeUnit<Method>::countCompact(CountFirst & counts) const -> std::optional<size_t>
{
    using Key = AdaptiveRecordKey<Method>;
    const auto & layout = *aggregator.adaptive_argument_layout;
    /// Reserve by input size only for large units where even the K-th count is still at most one.
    /// With frequent repeats the ordinary table grows with the much smaller number of groups.
    if (record_count < adaptive_merge_unit_records || session.top_k_threshold->current() > 1
        || session.spill_streams.hasSpilled() || !layout.variable_fields.empty() || layout.divergence_offset)
        return std::nullopt;

    size_t inputs = record_count + routed.size();
    for (const auto & source : sources)
        if (!source->isTwoLevel())
            inputs += source->cellIndex().cellCount(first_partition, end_partition);
    auto & table = counts.compact;
    if (inputs > CompactCountTable::index_mask)
        return std::nullopt;

    table.reset(inputs);
    auto & top = *counts.top_k;
    top.clear();
    const StagedFixedKeyFixedArgumentRecord<Key, StagedMultiplicity::from_layout, NoStagedRecordSlots> format(
        layout, stagedFixedKeyBytes<Method>(aggregator.adaptive_packed_key_bytes, aggregator.has_nullable_keys));
    const size_t rank_offset = aggregator.offsets_of_aggregate_states[aggregator.params.bucket_top_k.getAggregateIndex()];
    /// The compact table points at the keys. Cells and routed copies own theirs through this pass, except in a
    /// table that puts the key together from the cell and its key class: those keys are copied here.
    using IteratedKey = decltype(Table::template iteratedKey<0>(std::declval<const typename Table::cell_type &>()));
    constexpr bool cells_own_keys = std::is_same_v<IteratedKey, const Key &>;
    static_assert(cells_own_keys || is_nullable_fixed_key<Key>);
    PaddedPODArray<Key> key_copies;
    if constexpr (!cells_own_keys)
        key_copies.reserve(inputs - record_count);
    forEachCell([&](const Key & key, AggregateDataPtr * mapped, size_t hash)
    {
        const Key * owned_key = &key;
        if constexpr (!cells_own_keys)
        {
            /// Within the reserved size, so the earlier copies stay in place.
            key_copies.push_back(key);
            owned_key = &key_copies.back();
        }
        auto & count = table.add(format.fixed_key, reinterpret_cast<const char *>(owned_key), hash, getCountState(*mapped + rank_offset));
        top.template update</*copy_key=*/false>(count, key, hash);
    });
    forEachInMemoryPartition([&](const AdaptiveRecordRanges & ranges)
    {
        walkStagedRecords(format, counts, ranges, AllStagedRecords{}, /*prefetch=*/true, [&](const char * record, UInt64 hash) ALWAYS_INLINE
        {
            auto & count = table.add(format.fixed_key, record + format.key_offset, hash, format.multiplicity(record));
            top.template update</*copy_key=*/false>(count, format.readKey(record, hash), hash);
        });
    });
    return table.size();
}

template <typename Method>
auto Aggregator::AdaptiveMergeUnit<Method>::selectBestGroups(
    const Selection & selection, CountFirst & counts, Arena * arena) const -> std::optional<CountFirstSelection>
{
    auto & counting_table = counts.table;
    auto & top_k = counts.top_k;
    const auto & order = aggregator.params.bucket_top_k;
    std::optional<size_t> compact_groups;
    using Key = AdaptiveRecordKey<Method>;
    if constexpr (std::is_same_v<Key, UInt128> || std::is_same_v<Key, UInt256> || is_nullable_fixed_key<Key>)
    {
        if (top_k && !order.keepsTies() && !selection.alive_bins)
            compact_groups = countCompact(counts);
    }

    const size_t pruned_records = compact_groups ? 0 : selection.withFilter([&](const auto & filter)
    {
        return countGroups(counts, arena, filter, selection.keeps_null_key);
    });
    const auto null_key_count = selection.keeps_null_key ? std::optional{session.top_k_null_key.upperBound(BucketTopK::Bound::Count)} : std::nullopt;
    const size_t limit = order.getLimit();
    const UInt64 threshold = session.top_k_threshold->current();
    const size_t group_count = compact_groups.value_or(counting_table.size()) + null_key_count.has_value();

    const auto by_count = [](const auto & lhs, const auto & rhs) { return lhs.first < rhs.first; };
    auto & best = task.best_counts_and_hashes;
    if (!top_k)
    {
        /// A pass over the final counts keeps the smallest ones in a heap with the largest kept count
        /// at the front. Only cells that enter the heap need hashing. A count above the current
        /// threshold cannot reach the top.
        best.clear();
        forEachMappedCellWithHashOnDemand(
            counting_table,
            [&](AggregateDataPtr & mapped, const auto & hash_of)
            {
                const UInt64 count = getInlineCountState(mapped);
                if (count > threshold)
                    return;
                if (best.size() < limit)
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
    }

    bool keeps_null_key = false;
    auto & best_hashes = task.best_hashes;
    best_hashes.clear();
    if (order.keepsTies())
    {
        /// Each heap gives the cutoff, but it can omit groups tied at that count. Scan the final
        /// counts before clearing the table. The separate NULL key can only tighten this cutoff.
        const UInt64 cutoff = top_k ? std::max(threshold, top_k->minCount())
                                   : best.size() == limit ? best.front().first : threshold;
        const auto qualifies = [&](UInt64 count) { return top_k ? count >= cutoff : count <= cutoff; };
        keeps_null_key = null_key_count && qualifies(*null_key_count);
        const size_t max_hashes = order.candidateLimit(group_count);
        forEachMappedCellWithHashOnDemand(
            counting_table,
            [&](AggregateDataPtr & mapped, const auto & hash_of)
            {
                const UInt64 word = getInlineCountState(mapped);
                if (best_hashes.size() <= max_hashes && qualifies(top_k ? TopK::countOf(word) : word))
                    best_hashes.push_back(hash_of());
            });
        if (best_hashes.size() > max_hashes)
        {
            counting_table.clear();
            aggregator.recordDenseTopKTies(group_count);
            return std::nullopt;
        }
    }
    else if (top_k)
    {
        const auto & groups = top_k->getGroups();
        for (const auto & group : groups)
            if (group.count >= threshold)
                best_hashes.push_back(group.hash);

        /// The NULL key, which the counting table does not hold, joins the best groups by its count. A full
        /// top gives up its group of the smallest count when the NULL key's count beats it.
        if (null_key_count && *null_key_count >= threshold)
        {
            if (best_hashes.size() < limit)
            {
                keeps_null_key = true;
            }
            else
            {
                const auto worst = std::ranges::min_element(groups, {}, [](const auto & group) { return group.count; });
                if (*null_key_count > worst->count)
                {
                    keeps_null_key = true;
                    best_hashes.erase(std::ranges::find(best_hashes, worst->hash));
                }
            }
        }
    }
    else
    {
        /// The NULL key joins the smallest counts as a group would.
        if (null_key_count && *null_key_count <= threshold)
        {
            if (best.size() < limit)
            {
                keeps_null_key = true;
            }
            else if (*null_key_count < best.front().first)
            {
                keeps_null_key = true;
                std::pop_heap(best.begin(), best.end(), by_count);
                best.pop_back();
            }
        }
        for (const auto & [count, hash] : best)
            best_hashes.push_back(hash);
    }

    counting_table.clear();

    /// A bitmap collision must not bring back a record from a bin the first pass skipped.
    /// Such a record already counts as pruned and its group is absent from `group_count`.
    const bool allow_false_positives = order.keepsTies() && !selection.alive_bins;
    return CountFirstSelection{
        BestHashFilter(best_hashes, task.best_hash_bits, allow_false_positives), {group_count, pruned_records, keeps_null_key}};
}

template <typename Record>
void Aggregator::executeStagedArgumentRecords(
    const Record & format,
    Arena * arena,
    PaddedPODArray<AggregateDataPtr> & places,
    const RowPointers & records,
    const PaddedPODArray<UInt32> & diverged_records,
    bool use_compiled_functions) const
{
    const auto & argument_layout = *adaptive_argument_layout;
    const size_t rows = places.size();

    /// The arguments are rebuilt into dense columns while the records are hot, so the
    /// ordinary batch executor, and the compiled functions, apply to them as to a block.
    Columns arguments(argument_layout.num_positions);
    /// The argument of `AdaptiveArgumentLayout::key_field` is the key itself, whose bytes the records of a
    /// fixed-width key store whole.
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
        StagedVariableArgumentsReader reader(argument_layout, rows);
        for (size_t i = 0; i < rows; ++i)
            reader.read(format, records[i]);
        reader.releaseInto(arguments);
    }

    /// The slot fields of each sharing slot are rebuilt at their staged positions, one row per record whose
    /// divergence byte names the slot, in the order of the records: the reader rebuilt the variable-size
    /// ones. The slot aggregates take the rows of their slots before the fields.
    if (!diverged_records.empty())
    {
        /// The divergence byte of each diverged record and where its fixed-size slot fields start.
        PaddedPODArray<StagedSlotMask> diverged_masks(diverged_records.size());
        RowPointers diverged_fields(diverged_records.size());
        for (size_t d = 0; d < diverged_records.size(); ++d)
        {
            const char * record = records[diverged_records[d]];
            diverged_masks[d] = format.slots.mask(record);
            diverged_fields[d] = format.slots.fixedFields(record, format.bytes(record), diverged_masks[d]);
        }
        VectorWithMemoryTracking<PaddedPODArray<UInt32>> slot_records(argument_layout.sharing_slots.size());
        RowPointers slot_fields;
        for (size_t k = 0; k < argument_layout.sharing_slots.size(); ++k)
        {
            slot_fields.clear();
            for (size_t d = 0; d < diverged_records.size(); ++d)
            {
                if ((diverged_masks[d] >> k) & 1U)
                {
                    slot_records[k].push_back(diverged_records[d]);
                    slot_fields.push_back(diverged_fields[d] + format.slots.fixedFieldsOffset(diverged_masks[d], k));
                }
            }
            for (const auto & field : argument_layout.sharing_slots[k].fixed_fields)
            {
                auto column = field.type->createColumn();
                column->gatherFromRows(slot_fields, field.offset, field.size, 0, slot_fields.size());
                arguments[field.staged_position] = std::move(column);
            }
        }
        executeStagedSlotArguments(arena, places, slot_records, arguments);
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

void Aggregator::executeStagedSlotArguments(
    Arena * arena,
    const PaddedPODArray<AggregateDataPtr> & places,
    std::span<const PaddedPODArray<UInt32>> slot_records,
    const Columns & arguments) const
{
    const auto & argument_layout = *adaptive_argument_layout;
    AggregateColumns aggregate_columns(params.aggregates_size);
    AggregateFunctionInstructions instructions(params.aggregates_size + 1);
    NestedColumnsHolder nested_columns_holder;
    for (size_t k = 0; k < slot_records.size(); ++k)
    {
        const auto & records = slot_records[k];
        if (records.empty())
            continue;
        PaddedPODArray<AggregateDataPtr> slot_places;
        slot_places.reserve(records.size());
        for (const UInt32 i : records)
            slot_places.push_back(places[i]);

        /// The arguments of the slot's aggregates at the records that carry its fields: their slot fields,
        /// and the columns that every row of a record repeats.
        const auto & sharing = argument_layout.sharing_slots[k];
        Columns slot_arguments(argument_layout.num_positions);
        for (const auto * slot_fields : {&sharing.fixed_fields, &sharing.variable_fields})
            for (const auto & field : *slot_fields)
                slot_arguments[field.staged_position] = arguments[field.staged_position];
        auto rows = ColumnUInt32::create();
        rows->getData().assign(records.begin(), records.end());

        /// The executor of the instructions applies every aggregate, with the compiled functions where it has
        /// them, so each slot aggregate is applied alone.
        for (const auto & [aggregate, positions] : sharing.aggregates)
        {
            aggregate_columns[aggregate].resize(positions.size());
            for (size_t j = 0; j < positions.size(); ++j)
            {
                auto & argument = slot_arguments[positions[j]];
                if (!argument)
                    argument = arguments[positions[j]]->index(*rows, 0);
                chassert(argument->size() == records.size());
                aggregate_columns[aggregate][j] = argument.get();
            }
            buildAggregateFunctionInstruction(
                aggregate, /*has_sparse_arguments=*/false, aggregate_columns, instructions, nested_columns_holder);
            addBatch(0, slot_places.size(), &instructions[aggregate], slot_places.data(), arena, /*all_places_are_non_null=*/true);
        }
    }
}

size_t Aggregator::collectAdaptiveTableStatistics(
    AggregatedDataVariants & variants,
    AdaptiveTopKBins * bins,
    std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> * max_rank_per_bucket,
    AdaptiveTopKThreshold * table_threshold) const
{
    size_t work = 0;
#define M(NAME) \
    else if (variants.type == AggregatedDataVariants::Type::NAME) \
        work = collectAdaptiveTableStatistics(*variants.NAME, variants.aggregates_pool, bins, max_rank_per_bucket, table_threshold);

    if (variants.empty()) {} // NOLINT
    APPLY_FOR_ADAPTIVE_VARIANTS(M)
    APPLY_FOR_ADAPTIVE_VARIANTS_TWO_LEVEL(M)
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
    AdaptiveTopKBins * bins,
    std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> * max_rank_per_bucket,
    AdaptiveTopKThreshold * table_threshold) const
{
    size_t work = 0;
    if constexpr (MapAggregationMethod<Method>)
    {
        if (bins && bins->positiveSumsGivenUp())
            bins = nullptr;
        const bool ranks_groups = bins || max_rank_per_bucket || table_threshold;

        /// A `uniqExact` or `uniqExactIf` rank adds the distinct count of the cell: the distinct count of a merged group
        /// is at most the sum of those of the cells and records merged into it, so the bins bound it as they bound a row
        /// count.
        MutableColumnPtr scratch;
        if (ranks_groups && bucketTopKRankNeedsFinalization())
            scratch = createBucketTopKRankScratch();

        /// The states lie in the arenas in the order in which the groups were created, which is unrelated to
        /// the order of the cells, so reading them misses the cache for almost every group of a large table.
        /// The groups are therefore read in batches, and the walk over the cells prefetches the parts of the
        /// states that a batch reads. They are the lines at these offsets: all of a state, because a
        /// `uniqExact` set keeps its size behind its inline buffer. A lone `count` has no state outside its
        /// cell.
        VectorWithMemoryTracking<size_t> read_offsets;
        const auto add_read_offsets = [&](size_t aggregate)
        {
            for (size_t line = 0; line < aggregate_functions[aggregate]->sizeOfData(); line += CH_CACHE_LINE_SIZE)
                read_offsets.push_back(offsets_of_aggregate_states[aggregate] + line);
        };
        if (ranks_groups && !is_simple_count)
            add_read_offsets(params.bucket_top_k.getAggregateIndex());
        for (size_t aggregate : adaptive_parallel_merge_indices)
            add_read_offsets(aggregate);

        struct Group
        {
            AggregateDataPtr mapped = nullptr;
            size_t hash = 0;
        };
        std::array<Group, adaptive_table_group_batch> batch{};
        std::array<UInt64, adaptive_table_group_batch> ranks{};
        size_t batch_size = 0;
        /// A rank that is a finalized result is finalized for the whole batch at once.
        PaddedPODArray<AggregateDataPtr> batch_places;
        PaddedPODArray<UInt64> batch_keys;
        const auto read_batch = [&]
        {
            if (ranks_groups)
            {
                std::span<const UInt64> batch_ranks;
                if (scratch)
                {
                    batch_places.resize(batch_size);
                    for (size_t i = 0; i < batch_size; ++i)
                        batch_places[i] = batch[i].mapped;
                    batch_ranks = finalizeBucketTopKRanks(batch_places, *scratch, batch_keys, arena);
                }
                else
                {
                    for (size_t i = 0; i < batch_size; ++i)
                        ranks[i] = bucketTopKRank(batch[i].mapped, nullptr, arena);
                    batch_ranks = {ranks.data(), batch_size};
                }

                for (size_t i = 0; i < batch_size; ++i)
                {
                    const UInt64 bound = params.bucket_top_k.contribution(batch_ranks[i], scratch.get(), i);
                    if (bins)
                        bins->addGroup(batch[i].hash, bound);
                    if (max_rank_per_bucket)
                    {
                        UInt64 & maximum = (*max_rank_per_bucket)[adaptiveCountBin(batch[i].hash) / adaptive_count_bins_per_bucket];
                        maximum = std::max(maximum, bound);
                    }
                }

                /// The threshold takes its lock for every offer, so it gets the ranks of a batch at once.
                if (table_threshold)
                    table_threshold->offer(batch_ranks);
            }
            for (size_t aggregate : adaptive_parallel_merge_indices)
                for (size_t i = 0; i < batch_size; ++i)
                    work += aggregate_functions[aggregate]->getEstimatedMergeWork(
                        batch[i].mapped + offsets_of_aggregate_states[aggregate]);
            batch_size = 0;
        };

        const bool reads_hashes = bins || max_rank_per_bucket;
        const auto add = [&](auto & table)
        {
            forEachMappedCellWithHashOnDemand(
                table,
                [&](AggregateDataPtr & mapped, const auto & hash_of)
                {
                    for (size_t offset : read_offsets)
                        __builtin_prefetch(mapped + offset);
                    batch[batch_size] = {mapped, reads_hashes ? hash_of() : 0};
                    ++batch_size;
                    if (batch_size == batch.size())
                        read_batch();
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
        read_batch();

        /// The separate NULL group contributes the same merge work as a cell.
        if constexpr (keeps_null_key_slot<Method>)
        {
            if (method.data.hasNullKeyData())
                for (size_t i : adaptive_parallel_merge_indices)
                    work += aggregate_functions[i]->getEstimatedMergeWork(method.data.getNullKeyData() + offsets_of_aggregate_states[i]);
        }
    }
    return work;
}

template <typename Method>
void Aggregator::addMergeCountedTablesToBounds(
    std::span<const AggregatedDataVariantsPtr> sources,
    const AdaptivePartitionLayout & layout,
    Int32 bucket,
    const AdaptiveTopKPruning & pruning,
    std::span<UInt64> bounds,
    Arena * arena) const
{
    if constexpr (MapAggregationMethod<Method>)
    {
        MutableColumnPtr scratch;
        for (const auto & source : sources)
        {
            if (!pruning.isMergeCounted(*source))
                continue;
            if (!scratch && bucketTopKRankNeedsFinalization())
                scratch = createBucketTopKRankScratch();

            const auto add_to_bounds = [&](const auto &, AggregateDataPtr & mapped, size_t hash)
            {
                const UInt64 rank = bucketTopKRank(mapped, scratch.get(), arena);
                pruning.addToBounds(bounds, hash, params.bucket_top_k.contribution(rank, scratch.get()));
            };
            if (source->isTwoLevel())
                forEachBucketCell(getDataVariant<Method>(*source).data.impls[bucket], add_to_bounds);
            else
                source->cellIndex().forEachCell<AdaptiveBucketTable<Method>>(
                    layout.firstPartition(bucket), layout.firstPartition(bucket + 1), add_to_bounds);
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
                dest, method, std::span(data).subspan(1), session, task, final, bucket, buckets,
                parallel_merge, is_cancelled, updater, merged_group_count);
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
        params.settings.max_block_size,
        max_merge_threads > adaptive_merge_few_threads ? adaptive_merge_unit_records : adaptive_merge_unit_records / 2);
    claim_records = std::min(claim_records, std::max<size_t>(1, adaptive_merge_claim_bytes / adaptiveMergeBytesPerGroup(session)));
    const size_t work = std::max<size_t>(1, session.records + session.table_cells);
    return std::bit_floor(
        std::clamp<size_t>(ADAPTIVE_AGGREGATION_NUM_BUCKETS * claim_records / work, 1, ADAPTIVE_AGGREGATION_NUM_BUCKETS));
}

size_t Aggregator::adaptiveMergeBytesPerGroup(const AdaptiveAggregationSession & session) const
{
    const size_t groups = std::max<size_t>(1, session.records + session.table_cells);
    const size_t bytes = session.record_bytes + session.records * total_size_of_aggregate_states + session.table_arena_bytes;
    return std::max<size_t>(1, bytes / groups);
}

size_t Aggregator::adaptiveMergeRowsPerChunk(const AdaptiveAggregationSession & session) const
{
    return std::clamp<size_t>(adaptive_merge_block_bytes / adaptiveMergeBytesPerGroup(session), 1, params.settings.max_block_size);
}

Aggregator::AggregatedChunks Aggregator::convertAdaptiveUnit(
    AggregatedDataVariants & dest,
    const AdaptiveAggregationSession & session,
    bool final,
    Int32 bucket,
    size_t rows_per_chunk,
    bool may_output_null_key,
    const RuntimeDataflowStatisticsCacheUpdaterPtr & updater) const
{
    if (updater)
        updater->recordAggregationStateSizes(dest, bucket);

    /// A top-K or a `HAVING` filter can remove keys from the output. The statistics need the bytes of
    /// all keys and a sample for a chunk that kept none. Both statistics and top-K use one chunk per unit.
    /// The threshold discards groups that fail `HAVING` or already have K groups ahead.
    UntruncatedAggregationKeys untruncated_keys;
    auto * threshold = session.top_k_threshold.get();
    auto chunks = convertOneBucketToChunks(
        dest,
        dest.adaptive_merge_bucket_arenas[bucket].get(),
        final,
        bucket,
        updater ? &untruncated_keys : nullptr,
        /*keep_table_buffer=*/true,
        threshold ? std::optional(threshold->current()) : std::nullopt,
        /*max_rows_per_chunk=*/threshold || updater ? 0 : rows_per_chunk);

    if (updater)
    {
        const auto & chunk = chunks.front().chunk;
        if (untruncated_keys.bytes)
            updater->recordAggregationKeySizes(chunk, keys_positions, key_types, untruncated_keys.bytes, untruncated_keys.sample_columns);
        else
            updater->recordAggregationKeySizes(chunk, keys_positions, key_types);
    }

    /// Each group belongs to one unit, so its rank is exact. A kept NULL group comes first
    /// (see `convertOneBucketToChunkTopKImpl`). Replace any rank offered for it before the merge
    /// so that the threshold counts the group only once.
    if (threshold && !dense_top_k_ties.load(std::memory_order_relaxed))
    {
        const auto & chunk = chunks.front().chunk;
        PaddedPODArray<UInt64> rank_keys;
        auto ranks = params.bucket_top_k.ranks(*chunk.getColumns()[params.keys_size + params.bucket_top_k.getAggregateIndex()], rank_keys);
        if (may_output_null_key && !ranks.empty() && chunk.getColumns()[0]->isNullAt(0)
            && session.top_k_null_key.replaceOffer(*threshold, ranks.front()))
            ranks = ranks.subspan(1);

        /// Offering a subset only makes the threshold looser. Bound the work under its lock when
        /// many groups tie, including when a small unit left all of them to the final sort.
        threshold->offer(ranks.first(std::min(ranks.size(), params.bucket_top_k.getLimit())));
    }

    ProfileEvents::increment(ProfileEvents::AdaptiveAggregationMergeUnits);
    return chunks;
}

template <typename Method>
Aggregator::AggregatedChunks Aggregator::mergeAndConvertAdaptiveBucketImpl(
    AggregatedDataVariants & dest,
    Method & dest_method,
    std::span<const AggregatedDataVariantsPtr> sources,
    AdaptiveAggregationSession & session,
    AdaptiveMergeTask & task,
    bool final,
    Int32 bucket,
    size_t buckets,
    const ParallelMergeThreshold & parallel_merge,
    std::atomic<bool> & is_cancelled,
    const RuntimeDataflowStatisticsCacheUpdaterPtr & updater,
    size_t * merged_group_count) const
{
    /// The task owns both slots exclusively. Conversion emptied its previous table and kept the
    /// capacity for the next unit or bucket. Insertion grows the table by distinct keys because
    /// reserving by record count would make repeated keys expensive to probe, scan and clear.
    if (task.previous_bucket >= 0)
        std::swap(dest_method.data.impls[bucket], dest_method.data.impls[task.previous_bucket]);
    task.previous_bucket = bucket;

    using Unit = AdaptiveMergeUnit<Method>;
    static_assert(std::decay_t<decltype(dest_method.data)>::NUM_BUCKETS == ADAPTIVE_AGGREGATION_NUM_BUCKETS);
    auto & table = dest_method.data.impls[bucket];
    auto & arena_slot = dest.adaptive_merge_bucket_arenas[bucket];
    const size_t rows_per_chunk = adaptiveMergeRowsPerChunk(session);

    /// Without pruning, `avg` and positive sums use the selection by result (see `prepareAdaptiveMerge`).
    const auto * threshold = session.top_k_threshold.get();
    const auto * pruning = session.top_k_pruning.get();
    chassert(threshold || !params.bucket_top_k.hasRank() || params.bucket_top_k.usesResult());
    chassert(!pruning || threshold);
    chassert(std::has_single_bit(buckets) && static_cast<size_t>(bucket) + buckets <= ADAPTIVE_AGGREGATION_NUM_BUCKETS);
    chassert(buckets == 1 || (final && !threshold && !updater));

    /// Buckets with the largest bounds merge first. Once the threshold exceeds a bucket's bound,
    /// no group there can reach the top, so skip summing the 1,024 bins of every producer.
    const bool skips_bucket = pruning && pruning->bucketBound(bucket) < threshold->forPruning();
    const auto units = Unit::split(*this, sources, session, task, is_cancelled, bucket, buckets, skips_bucket);
    AdaptiveTopKPruning::BucketBounds bin_bounds{};
    AdaptiveTopKPruning::AliveBins alive{};
    if (pruning && !skips_bucket)
    {
        bin_bounds = pruning->boundsForBucket(bucket);
        addMergeCountedTablesToBounds<Method>(sources, session.layout, bucket, *pruning, bin_bounds, arena_slot.get());
        pruning->boundsToKeys(bin_bounds);
    }

    /// A top-K by `count` among other aggregates needs the other states only for the best groups.
    /// A merge collecting statistics needs every group.
    std::optional<typename Unit::CountFirst> count_first;
    if (MapAggregationMethod<Method> && final && ranks_by_count_state && !updater
        && !dense_top_k_ties.load(std::memory_order_relaxed))
    {
        /// The counting table takes the retained buffer because it holds all groups. Integer counts
        /// stay outside `AggregatedDataVariants`, whose destructor treats mapped values as state pointers.
        count_first.emplace(params);
        std::swap(table, count_first->table);
    }

    AggregatedChunks chunks;
    size_t pruned_records = 0;
    for (size_t index = 0; index < units.size(); ++index)
    {
        if (is_cancelled.load(std::memory_order_seq_cst))
            return chunks;

        const auto & unit = units[index];
        if (unit.empty())
            continue;

        const auto selection = unit.select(skips_bucket, bin_bounds, alive);
        if (!selection)
        {
            pruned_records += unit.discard();
            ProfileEvents::increment(ProfileEvents::AdaptiveAggregationPrunedUnits);
            continue;
        }

        const auto result = unit.merge(table, arena_slot.get(), *selection, count_first, parallel_merge);
        pruned_records += result.pruned_records;
        if (merged_group_count)
            *merged_group_count += result.groups;
        chunks.splice(chunks.end(), convertAdaptiveUnit(dest, session, final, bucket, rows_per_chunk, result.keeps_null_key, updater));

        /// Conversion copied the keys out of the records. Non-final and `-State` results can still
        /// refer to the states, so their columns keep the arena alive and the next unit gets a fresh one.
        unit.release();
        if (index + 1 < units.size())
            arena_slot = std::make_shared<Arena>();
    }

    if (pruned_records)
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationPrunedRecords, pruned_records);

    /// Every cell was consumed or skipped without needing a destructor. Two-level tables can
    /// release their bucket buffers now. A single-level table shares its buffer across buckets
    /// and keeps it until `releaseAdaptiveMergeSources`.
    for (const auto & source : sources)
        if (source->isTwoLevel())
            for (size_t b = bucket; b < bucket + buckets; ++b)
                getDataVariant<Method>(*source).data.impls[b].clearAndShrink();

    /// Both tables are empty after conversion, so the bucket retains the counting buffer for the next bucket.
    if (count_first)
    {
        chassert(table.empty() && count_first->table.empty());
        std::swap(table, count_first->table);
    }

    /// Converted chunks copied the results or captured the arenas. On an exception or cancellation
    /// the destination still owns all slots that the merge has yet to retire.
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

    std::vector<AdaptiveTopKBins> bins;
    if (session.top_k_pruning)
        bins = session.top_k_pruning->takeProducerBins();

    /// Each item frees what one producer left in the sources.
    const size_t items = std::max({data.size() - 1, pools.size(), buffers.size(), bins.size()});
    const size_t jobs = std::min<size_t>(params.settings.max_threads, items / adaptive_release_producers_per_job);
    forEachOnPool(*thread_pool, items, jobs, [&](size_t i)
    {
        if (i + 1 < data.size())
            data[i + 1].reset();
        if (i < pools.size())
            pools[i].reset();
        if (i < buffers.size())
            buffers[i].reset();
        if (i < bins.size())
            bins[i] = {};
    });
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
Aggregator::parallelMergeThreshold(const AdaptiveAggregationSession * session, size_t workers) {
    /// While the workers are busy, a group larger than a worker's share can hold up the merge, and very large states
    /// amortize the pool even when other groups are busy. Without the producers' estimate of the merge work, only a group
    /// of very large states takes the pool then. Small states do not justify its setup even with idle workers.
    chassert(workers > 0);
    ParallelMergeThreshold threshold{.busy = adaptive_parallel_merge_max_work, .idle = adaptive_parallel_merge_min_work};
    if (session)
    {
        threshold.busy = std::clamp(
            session->estimated_merge_work / workers, adaptive_parallel_merge_min_work, adaptive_parallel_merge_max_work);

        /// A unit with more large states to read back than a worker's share would hold up the merge in the same
        /// way. With too few of them for two threads, its thread takes them alone.
        threshold.large_state_bytes
            = std::max(session->spill_streams.largeStateBytes() / workers, 2 * adaptive_large_states_job_bytes);
    }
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
            iota(order.data(), order.size(), UInt32{0});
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
