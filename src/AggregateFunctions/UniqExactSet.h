#pragma once

#include <Common/ThreadGroupSwitcher.h>
#include <Common/HashTable/HashSet.h>
#include <Common/PODArray.h>
#include <Common/ThreadPool.h>
#include <Common/scope_guard_safe.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/VectorWithMemoryTracking.h>

#include <base/getL2CacheSize.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <memory>
#include <type_traits>
#include <utility>
#include <variant>

namespace DB
{

namespace ErrorCodes
{
extern const int TOO_LARGE_ARRAY_SIZE;
}

enum class SetLevelHint
{
    singleLevel,
    twoLevel,
    unknown,
};

template <typename Key, typename Hash>
class UniqExactSet
{
    static constexpr size_t initial_size_degree = std::is_same_v<Hash, UInt128TrivialHash> ? 3 : 4;
    static constexpr size_t slot_count = size_t{1} << initial_size_degree;
    static constexpr size_t inline_capacity = slot_count / 2;
    /// The upper byte of `InlineSet::occupied` counts the keys, so that a full set is found by one comparison.
    static constexpr size_t count_shift = 24;
    static_assert(slot_count < count_shift, "The slot bits and the key count must not overlap");

    /// Use the same probe sequence as the initial hash table. A bit per occupied
    /// slot lets a merge visit only live keys, in hash table order. Bit zero
    /// represents the zero key, which the hash table stores separately.
    struct InlineSet
    {
        using Cell = HashTableCell<Key, Hash>;
        std::array<Cell, slot_count + 1> cells;
        /// The bits below `count_shift` mark the slots, the bits above count the keys, the zero key included.
        /// After the cells, so that it shares a cache line with the index of the `std::variant` that holds the set.
        UInt32 occupied = 0;

        InlineSet()
        {
            for (auto & cell : cells)
                cell.setZero();
        }

        [[nodiscard]] size_t size() const { return occupied >> count_shift; }
        [[nodiscard]] bool empty() const { return !occupied; }
        /// The initial hash table grows when an insertion makes it more than half full.
        [[nodiscard]] bool full() const { return occupied >= (UInt32{inline_capacity} << count_shift); }
        [[nodiscard]] UInt32 slots() const { return occupied & ((UInt32{1} << count_shift) - 1); }

        /// Return zero for a duplicate and the empty slot for a new nonzero key.
        [[nodiscard]] size_t ALWAYS_INLINE emptySlot(const Key & key) const
        {
            size_t pos = Hash{}(key) & (slot_count - 1);
            while (!cells[pos + 1].keyEquals(key))
            {
                if (ZeroTraits::check(cells[pos + 1].getKey()))
                    return pos + 1;
                pos = (pos + 1) & (slot_count - 1);
            }
            return 0;
        }

        [[nodiscard]] bool has(const Key & key) const { return ZeroTraits::check(key) ? (occupied & 1) != 0 : emptySlot(key) == 0; }

        struct Iterator
        {
            const Cell * cells;
            UInt32 mask;

            const Cell & operator*() const { return cells[std::countr_zero(mask)]; }
            const Cell * operator->() const { return &**this; }
            Iterator & operator++()
            {
                mask &= mask - 1;
                return *this;
            }
            bool operator==(const Iterator &) const = default;
        };

        [[nodiscard]] Iterator begin() const { return {cells.data(), slots()}; }
        [[nodiscard]] Iterator end() const { return {cells.data(), 0}; }
    };

    using Grower = HashTableGrower<initial_size_degree>;

    struct Table : HashSet<Key, Hash, Grower>
    {
        using Base = HashSet<Key, Hash, Grower>;
        using Base::Base;

        Table(const InlineSet & small, size_t slot, const Key & key) : Base(grownSize())
        {
            std::copy_n(small.cells.begin() + 1, slot_count, this->buf);
            this->buf[slot - 1].key = key;
            relocate(small.slots() | (1U << slot));
        }

        /// Allocate the final buffer once. An empty destination copies the source slots
        /// directly. Otherwise use the same size and probe order as `HashSetTable::merge`.
        Table(const InlineSet & small, const Table & rhs) : Base(mergeGrower(small, rhs))
        {
            if (!small.empty())
            {
                std::copy_n(small.cells.begin() + 1, slot_count, this->buf);
                relocate(small.slots());
            }
            this->merge(rhs);
        }

    private:
        static Grower mergeGrower(const InlineSet & small, const Table & rhs)
        {
            if (small.empty())
                return rhs.grower;
            Grower grower;
            grower.set(small.size() + rhs.size());
            return grower;
        }

        /// Match the relocation order of `HashTable` so colliding keys keep their serialization order.
        void relocate(UInt32 occupied)
        {
            if (occupied & 1)
                this->setHasZero();
            this->m_size = static_cast<size_t>(std::popcount(occupied));
            for (auto mask = occupied >> 1; mask; mask &= mask - 1)
            {
                auto & cell = this->buf[std::countr_zero(mask)];
                this->reinsert(this->buf, this->grower, cell, this->hash(cell.getKey()));
            }
            /// A probe chain can wrap around the end of the original buffer.
            for (size_t i = slot_count; i < this->grower.bufSize() && !ZeroTraits::check(this->buf[i].getKey()); ++i)
            {
                auto & cell = this->buf[i];
                this->reinsert(this->buf, this->grower, cell, this->hash(cell.getKey()));
            }
        }

        static Grower grownSize()
        {
            Grower grower;
            grower.increaseSize();
            return grower;
        }
    };

    using TwoLevelSet = TwoLevelHashSet<Key, Hash>;

    /// Two-level set plus a flag marking whether it has been handed out to another `UniqExactSet`.
    /// `getTwoLevelSet` sets it before the pointee escapes; `doDeepCopyIfNeeded` forks when it is set instead of
    /// using `shared_ptr::use_count()`, which is not a cross-thread synchronization primitive (a holder dropping
    /// its reference 2 -> 1 establishes no happens-before, so an in-place writer could race a concurrent reader).
    struct SharedTwoLevelSet
    {
        TwoLevelSet set;
        std::atomic<bool> is_shared{false};

        SharedTwoLevelSet() = default;
        explicit SharedTwoLevelSet(size_t size_hint) : set(size_hint) {}
        template <typename Source>
        explicit SharedTwoLevelSet(const Source & src) : set(src) {}
    };

    /// Only large groups need a shared two-level set. Reuse the space for the
    /// inline keys instead of reserving a shared pointer in every group.
    using TwoLevelPtr = std::shared_ptr<SharedTwoLevelSet>;
    using Storage = std::variant<InlineSet, Table, TwoLevelPtr>;

public:
    using value_type = Key;

    /// Estimates buffer bytes per distinct value at the maximum load of a single-level set. This
    /// excludes fixed state storage and the spare capacity immediately after a buffer grows.
    static size_t getEstimatedBytesPerValue()
    {
        const typename Table::grower_type grower;
        return sizeof(typename Table::cell_type) * grower.bufSize() / grower.maxFill();
    }

    template <typename Arg, SetLevelHint hint>
    auto ALWAYS_INLINE insert(Arg && arg)
    {
        if constexpr (hint == SetLevelHint::twoLevel)
            asTwoLevel().insert(std::forward<Arg>(arg));
        else
        {
            if constexpr (hint == SetLevelHint::unknown)
            {
                if (isTwoLevel())
                {
                    asTwoLevel().insert(std::forward<Arg>(arg));
                    return;
                }
            }
            insertSingleLevel<hint>(arg);
        }
    }

    /// Prefetches the cell of a value that is inserted soon. Only a two-level set is large enough to need it.
    void ALWAYS_INLINE prefetch(const value_type & value) const
    {
        if (const auto * two_level = std::get_if<TwoLevelPtr>(&storage))
            (*two_level)->set.prefetch(value);
    }

    /// Batch-inserts a run of keys.
    ///
    /// Once the set spills out of L2 the inserts become cache-miss bound and mutually independent, so
    /// while inserting the current key we software-prefetch the destination cell of a look-ahead key.
    template <SetLevelHint hint>
    void ALWAYS_INLINE insertMany(const value_type * values, size_t n)
    {
        if constexpr (hint == SetLevelHint::twoLevel)
        {
            insertManyIntoSet(asTwoLevel(), values, n, /*prefetch=*/ true);
        }
        else
        {
            if constexpr (hint == SetLevelHint::unknown)
            {
                if (isTwoLevel())
                    return insertManyIntoSet(asTwoLevel(), values, n, /*prefetch=*/ true);
            }

            while (n && std::holds_alternative<InlineSet>(storage))
            {
                insertSingleLevel(*values);
                ++values;
                --n;
            }
            if (!n)
                return;

            auto & set = std::get<Table>(storage);
            insertManyIntoSet(set, values, n, set.getBufferSizeInBytes() > getL2CacheSize());
            if constexpr (hint == SetLevelHint::unknown)
            {
                if (worthConvertingToTwoLevel(set.size()))
                    convertToTwoLevel();
            }
        }
    }

    /// Prepares `places` for a parallel merge into the first one. If the sets have mixed levels or more than 6000 values on average
    /// (#50748, #52973) and the merged set will be two-level, the destination is converted on the pool; the sources stay as they are.
    /// A lone set with more than 6000 values is converted too: it can be a state kept for later merges.
    template <typename Places, typename Accessor>
    static void parallelizeMergePrepare(const Places & places, Accessor && accessor, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled)
    {
        if (places.empty())
            return;

        auto * first = accessor(places[0]);
        if (!first->isSingleLevel())
            return;

        if (places.size() == 1)
        {
            if (first->size() > 6000 && !is_cancelled.load(std::memory_order_seq_cst))
                first->convertToTwoLevel();
            return;
        }

        size_t single_level_set_num = 0;
        size_t total_size = 0;
        for (size_t i = 0; i < places.size(); ++i)
        {
            const auto * set = accessor(places[i]);
            if (set->isSingleLevel())
                ++single_level_set_num;
            total_size += set->size();
        }

        const bool mixed_levels = single_level_set_num < places.size();
        if ((mixed_levels || total_size / places.size() > 6000) && worthConvertingToTwoLevel(total_size))
            parallelizeMergeMultiScattered(std::array{first}, [](UniqExactSet * set) { return set; }, thread_pool, is_cancelled);
    }

    /// Batch merge multiple UniqExactSet into the first one in parallel.
    /// Each thread processes one bucket at a time across all hash tables,
    /// reducing thread pool overhead from O(N) to O(1) compared to pairwise merge.
    /// Accepts a container of places and an accessor that returns `UniqExactSet *` for each element.
    template <typename Places, typename Accessor>
    static void parallelizeMergeMulti(const Places & places, Accessor && accessor, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled)
    {
        if (places.size() <= 1)
            return;

        auto * first = accessor(places[0]);

        /// An empty destination adopts a large source by pointer in `merge`, without copying it.
        if (places.size() == 2 && first->size() == 0)
        {
            first->merge(*accessor(places[1]), &thread_pool, &is_cancelled);
            return;
        }

        /// If not all are two-level, fall back to pairwise merge with thread pool.
        bool all_two_level = true;
        for (size_t i = 0; i < places.size(); ++i)
        {
            if (!accessor(places[i])->isTwoLevel())
            {
                all_two_level = false;
                break;
            }
        }

        if (!all_two_level)
        {
            size_t total_size = 0;
            for (size_t i = 0; i < places.size(); ++i)
                total_size += accessor(places[i])->size();

            /// The scattered merge costs an extra pass over the keys of the single-level sets, which only pays off
            /// if other threads of the pool help. When the pool is already busy (e.g. many groups of similar size
            /// are merged concurrently, each one by its own thread), merge serially instead, unless the destination is two-level
            /// (e.g. converted by `parallelizeMergePrepare`).
            /// `active` counts the running and the queued jobs; the check is racy, but it is only a heuristic.
            if (worthConvertingToTwoLevel(total_size) && (first->isTwoLevel() || thread_pool.active() < thread_pool.getMaxThreads()))
            {
                parallelizeMergeMultiScattered(places, accessor, thread_pool, is_cancelled);
                return;
            }

            for (size_t j = 1; j < places.size(); ++j)
            {
                if (is_cancelled.load(std::memory_order_seq_cst))
                    return;
                first->merge(*accessor(places[j]), &thread_pool, &is_cancelled);
            }
            return;
        }

        /// All sets are two-level, perform parallel bucket-wise merge.
        auto & first_two_level = first->asTwoLevelChecked();
        constexpr size_t NUM_BUCKETS = TwoLevelSet::NUM_BUCKETS;

        /// Pre-fetch all two-level set pointers to avoid concurrent access to getTwoLevelSet().
        VectorWithMemoryTracking<TwoLevelSet *> two_level_ptrs;
        two_level_ptrs.reserve(places.size());
        for (size_t i = 0; i < places.size(); ++i)
            two_level_ptrs.emplace_back(&accessor(places[i])->asTwoLevelChecked());

        ThreadPoolCallbackRunnerLocal<void> runner(thread_pool, ThreadName::UNIQ_EXACT_MERGER);
        try
        {
            auto next_bucket_to_merge = std::make_shared<std::atomic_uint32_t>(0);

            auto thread_func = [&two_level_ptrs, &first_two_level, next_bucket_to_merge, &is_cancelled]()
            {
                while (true)
                {
                    if (is_cancelled.load(std::memory_order_seq_cst))
                        return;

                    const auto bucket = next_bucket_to_merge->fetch_add(1);
                    if (bucket >= NUM_BUCKETS)
                        return;

                    for (size_t j = 1; j < two_level_ptrs.size(); ++j)
                    {
                        if (is_cancelled.load(std::memory_order_seq_cst))
                            return;

                        first_two_level.impls[bucket].merge(two_level_ptrs[j]->impls[bucket]);
                    }
                }
            };

            /// The calling thread takes part in the work too, so one job less is enqueued (`i` starts from 1).
            const size_t max_threads_to_enqueue = std::min<size_t>(thread_pool.getMaxThreads(), NUM_BUCKETS);
            runner.reserve(max_threads_to_enqueue);
            for (size_t i = 1; i < max_threads_to_enqueue
                 && next_bucket_to_merge->load(std::memory_order_relaxed) < NUM_BUCKETS; ++i)
                runner.enqueueAndKeepTrack(thread_func, Priority{});

            thread_func();
        }
        catch (...)
        {
            is_cancelled.store(true);
            throw;
        }
        runner.cancelScheduledAndWaitForStartedAndRethrowFirstError();
    }

    auto merge(const UniqExactSet & other, ThreadPool * thread_pool = nullptr, std::atomic<bool> * is_cancelled = nullptr)
    {
        if (const auto * small = std::get_if<InlineSet>(&other.storage))
        {
            if (small->empty())
                return;
            if (auto * dst = std::get_if<InlineSet>(&storage); dst && dst->empty())
            {
                *dst = *small;
                return;
            }
            if (isSingleLevel())
            {
                for (const auto & cell : *small)
                    insertSingleLevel(cell.getKey());
            }
            else
            {
                auto & dst = asTwoLevelChecked();
                for (const auto & cell : *small)
                    dst.insert(cell.getKey());
            }
            return;
        }

        if (size() == 0 && worthConvertingToTwoLevel(other.size()))
        {
            storage.template emplace<TwoLevelPtr>(other.getTwoLevelSet());
            return;
        }

        if (isSingleLevel() && other.isTwoLevel())
            convertToTwoLevel();

        if (isSingleLevel())
        {
            const auto & rhs = std::get<Table>(other.storage);
            if (const auto * small = std::get_if<InlineSet>(&storage))
            {
                /// Keep the inline state intact if the allocation fails.
                Table merged(*small, rhs);
                storage.template emplace<Table>(std::move(merged));
            }
            else
                std::get<Table>(storage).merge(rhs);
        }
        else
        {
            auto & lhs = asTwoLevelChecked();

            if (other.isSingleLevel())
                return lhs.merge(std::get<Table>(other.storage));

            /// `getTwoLevelSet` marked the pointee shared, so no other holder mutates it in place while we read it.
            const auto rhs_ptr = other.getTwoLevelSet();
            const auto & rhs = rhs_ptr->set;
            if (!thread_pool)
            {
                for (size_t i = 0; i < rhs.NUM_BUCKETS; ++i)
                {
                    lhs.impls[i].merge(rhs.impls[i]);
                }
            }
            else
            {

                /// Usage of lhs and rhs is fine. The references belong to *this and will outlive `runner`, so the order of destruction is ok
                ThreadPoolCallbackRunnerLocal<void> runner(*thread_pool, ThreadName::UNIQ_EXACT_MERGER);
                try
                {
                    auto next_bucket_to_merge = std::make_shared<std::atomic_uint32_t>(0);

                    auto thread_func = [&lhs, &rhs, next_bucket_to_merge, is_cancelled]()
                    {
                        while (true)
                        {
                            if (is_cancelled->load())
                                return;

                            const auto bucket = next_bucket_to_merge->fetch_add(1);
                            if (bucket >= rhs.NUM_BUCKETS)
                                return;
                            lhs.impls[bucket].merge(rhs.impls[bucket]);
                        }
                    };

                    const size_t max_threads_to_enqueue = std::min<size_t>(thread_pool->getMaxThreads(), rhs.NUM_BUCKETS);
                    runner.reserve(max_threads_to_enqueue);
                    for (size_t i = 0; i < max_threads_to_enqueue
                         && next_bucket_to_merge->load(std::memory_order_relaxed) < rhs.NUM_BUCKETS; ++i)
                        runner.enqueueAndKeepTrack(thread_func, Priority{});
                }
                catch (...)
                {
                    is_cancelled->store(true);
                    throw;
                }
                runner.waitForAllToFinishAndRethrowFirstError();
            }
        }
    }

    /// Leave only the keys that `other` has too. The smaller set is iterated and the larger one is probed.
    /// The result is built anew rather than by erasing in place: the two-level pointee may be shared.
    void intersect(const UniqExactSet & other)
    {
        const bool iterate_other = other.size() < size();
        const UniqExactSet & iterated = iterate_other ? other : *this;
        const UniqExactSet & probed = iterate_other ? *this : other;

        if (iterated.isSingleLevel())
        {
            UniqExactSet result;
            iterated.visitSingleLevel([&](const auto & src)
            {
                for (const auto & cell : src)
                    if (probed.has(cell.getKey()))
                        result.insertSingleLevel(cell.getKey());
            });

            storage = std::move(result.storage);
        }
        else
        {
            auto result = std::make_shared<SharedTwoLevelSet>();
            const TwoLevelSet & src = iterated.asTwoLevel();
            for (size_t bucket = 0; bucket < TwoLevelSet::NUM_BUCKETS; ++bucket)
                for (const auto & cell : src.impls[bucket])
                    if (probed.has(cell.getKey()))
                        result->set.impls[bucket].insert(cell.getKey());

            storage.template emplace<TwoLevelPtr>(std::move(result));
        }
    }

    [[nodiscard]] bool has(const value_type & key) const
    {
        if (isTwoLevel())
            return asTwoLevel().find(key) != nullptr;
        if (const auto * small = std::get_if<InlineSet>(&storage))
            return small->has(key);
        return std::get<Table>(storage).has(key);
    }

    void read(ReadBuffer & in)
    {
        size_t new_size = 0;
        readVarUInt(new_size, in);
        if (new_size > 100'000'000'000)
            throw DB::Exception(
                DB::ErrorCodes::TOO_LARGE_ARRAY_SIZE, "The size of serialized hash table is suspiciously large: {}", new_size);

        if (worthConvertingToTwoLevel(new_size))
        {
            storage.template emplace<TwoLevelPtr>(std::make_shared<SharedTwoLevelSet>(new_size));
            for (size_t i = 0; i < new_size; ++i)
            {
                typename Table::Cell x;
                x.read(in);
                asTwoLevel().insert(x.getValue());
            }
        }
        else
        {
            if (new_size > inline_capacity)
                ensureTable(new_size);

            for (size_t i = 0; i < new_size; ++i)
            {
                typename Table::Cell x;
                x.read(in);
                insertSingleLevel(x.getValue());
            }
        }
    }

    void write(WriteBuffer & out) const
    {
        if (isSingleLevel())
        {
            if (const auto * small = std::get_if<InlineSet>(&storage))
            {
                DB::writeVarUInt(small->size(), out);
                for (const auto & cell : *small)
                    cell.write(out);
            }
            else
                std::get<Table>(storage).write(out);
        }
        else
            /// We have to preserve compatibility with the old implementation that used only single level hash sets.
            asTwoLevel().writeAsSingleLevel(out);
    }

    [[nodiscard]] size_t size() const
    {
        if (const auto * small = std::get_if<InlineSet>(&storage))
            return small->size();
        if (const auto * table = std::get_if<Table>(&storage))
            return table->size();
        return asTwoLevel().size();
    }

    /// Hand out the two-level pointee for reading or merging. It is `const` and may run concurrently for the same
    /// source (ROLLUP/CUBE/GROUPING SETS merge one state into several destinations at once), so it must not mutate the
    /// buckets. Marking the pointee shared before it escapes lets `doDeepCopyIfNeeded` fork before any later in-place
    /// mutation, keeping the shared instance read-only. A freshly built pointee is solely owned by the caller, so it
    /// stays unshared and mutable in place.
    [[nodiscard]] TwoLevelPtr getTwoLevelSet() const
    {
        if (const auto * ptr = std::get_if<TwoLevelPtr>(&storage))
        {
            (*ptr)->is_shared.store(true, std::memory_order_release);
            return *ptr;
        }
        if (const auto * small = std::get_if<InlineSet>(&storage))
        {
            auto result = std::make_shared<SharedTwoLevelSet>();
            for (const auto & cell : *small)
                result->set.insert(cell.getKey());
            return result;
        }
        return std::make_shared<SharedTwoLevelSet>(std::get<Table>(storage));
    }

    static constexpr bool worthConvertingToTwoLevel(size_t size) { return size > 100'000; }

    /// Whether merging `other` into this set is heavy enough to be worth handing over to a thread pool
    /// (via `parallelizeMergeMulti`) instead of merging serially in place.
    /// A two-level set is always past the threshold: it converted at `worthConvertingToTwoLevel` size.
    /// Both `size()` calls are O(1) here since they are only reached when the set is single-level.
    [[nodiscard]] bool worthMergingInParallel(const UniqExactSet & other) const
    {
        /// An empty destination adopts a two-level source by pointer in `merge` (or fills from a small
        /// single-level one), which is cheaper than any parallel merge.
        if (isSingleLevel() && size() == 0)
            return false;
        /// An empty source (e.g. `uniqExactIf` where the predicate never matched, or all-`NULL` input under the
        /// `Nullable` adapter) makes `merge` a no-op; deferring it would only add the overhead of a parallel merge.
        if (other.isSingleLevel() && other.size() == 0)
            return false;
        return isTwoLevel() || other.isTwoLevel() || worthConvertingToTwoLevel(size() + other.size());
    }

    void convertToTwoLevel()
    {
        if (isSingleLevel())
            storage.template emplace<TwoLevelPtr>(getTwoLevelSet());
    }

    [[nodiscard]] bool isSingleLevel() const { return !isTwoLevel(); }
    [[nodiscard]] bool isTwoLevel() const { return std::holds_alternative<TwoLevelPtr>(storage); }

private:
    static constexpr size_t insert_prefetch_look_ahead = 16;

    template <typename F>
    void visitSingleLevel(F && visit) const
    {
        if (const auto * small = std::get_if<InlineSet>(&storage))
            visit(*small);
        else
            visit(std::get<Table>(storage));
    }

    /// The keys of a single-level set grouped by the bucket of the two-level set they belong to:
    /// the keys of bucket `b` are `keys[offsets[b]] .. keys[offsets[b + 1] - 1]`.
    static_assert(TwoLevelSet::NUM_BUCKETS <= 256, "Bucket indices are stored as UInt8");

    struct ScatteredSet
    {
        PODArray<value_type> keys;
        std::array<size_t, TwoLevelSet::NUM_BUCKETS + 1> offsets{};
    };

    template <typename Source>
    static void scatterByBucket(const Source & src, const TwoLevelSet & dst, ScatteredSet & res)
    {
        constexpr size_t NUM_BUCKETS = TwoLevelSet::NUM_BUCKETS;
        const size_t size = src.size();

        PODArray<value_type> keys(size);
        PODArray<UInt8> buckets(size);
        std::array<size_t, NUM_BUCKETS> counts{};

        size_t i = 0;
        for (auto it = src.begin(); it != src.end(); ++it, ++i)
        {
            const auto & key = it->getValue();
            const auto bucket = TwoLevelSet::getBucketFromHash(dst.hash(key));
            keys[i] = key;
            buckets[i] = static_cast<UInt8>(bucket);
            ++counts[bucket];
        }
        chassert(i == size);

        for (size_t b = 0; b < NUM_BUCKETS; ++b)
            res.offsets[b + 1] = res.offsets[b] + counts[b];

        std::array<size_t, NUM_BUCKETS> positions{};
        std::copy_n(res.offsets.begin(), NUM_BUCKETS, positions.begin());

        res.keys.resize(size);
        for (i = 0; i < size; ++i)
        {
            res.keys[positions[buckets[i]]] = keys[i];
            ++positions[buckets[i]];
        }
    }

    /// Merge the sets of `places` into the first one in parallel, when some of them are single-level.
    /// Converting a single-level set to two-level allocates `NUM_BUCKETS` hash tables of the initial size,
    /// which costs far more than the set itself when it is small (e.g. per-thread partial states of one
    /// of many groups), so the single-level sets are not converted. Instead, their keys are grouped by
    /// bucket into flat arrays in parallel, and then each bucket of the destination absorbs its share of
    /// every source, with the buckets processed in parallel.
    template <typename Places, typename Accessor>
    static void parallelizeMergeMultiScattered(const Places & places, Accessor && accessor, ThreadPool & thread_pool, std::atomic<bool> & is_cancelled)
    {
        constexpr size_t NUM_BUCKETS = TwoLevelSet::NUM_BUCKETS;
        auto * first = accessor(places[0]);

        /// The single-level sets to scatter. If the destination is single-level, it becomes an empty
        /// two-level set, and its former content is scattered as one more source.
        VectorWithMemoryTracking<const UniqExactSet *> single_level_sources;
        VectorWithMemoryTracking<TwoLevelPtr> two_level_sources;
        single_level_sources.reserve(places.size());
        two_level_sources.reserve(places.size());

        if (first->isSingleLevel())
            single_level_sources.push_back(first);

        for (size_t i = 1; i < places.size(); ++i)
        {
            const auto * src = accessor(places[i]);
            if (src->isSingleLevel())
            {
                if (src->size() != 0)
                    single_level_sources.push_back(src);
            }
            else
            {
                /// `getTwoLevelSet` marks the pointee shared, so nobody mutates it in place while we read it.
                two_level_sources.push_back(src->getTwoLevelSet());
            }
        }

        /// Keep the destination's original keys alive until all scatter jobs finish.
        TwoLevelPtr new_destination;
        if (first->isSingleLevel())
            new_destination = std::make_shared<SharedTwoLevelSet>();
        auto & dst = new_destination ? new_destination->set : first->asTwoLevelChecked();
        VectorWithMemoryTracking<ScatteredSet> scattered(single_level_sources.size());

        {
            ThreadPoolCallbackRunnerLocal<void> runner(thread_pool, ThreadName::UNIQ_EXACT_CONVERT);
            try
            {
                auto next_source = std::make_shared<std::atomic_size_t>(0);
                auto thread_func = [&single_level_sources, &scattered, &dst, next_source, &is_cancelled]()
                {
                    while (true)
                    {
                        if (is_cancelled.load(std::memory_order_seq_cst))
                            return;

                        const size_t i = next_source->fetch_add(1);
                        if (i >= single_level_sources.size())
                            return;

                        single_level_sources[i]->visitSingleLevel([&](const auto & src) { scatterByBucket(src, dst, scattered[i]); });
                    }
                };

                /// The calling thread takes part in the work too: when the pool is busy (e.g. with the merges
                /// of other groups), it does not wait idle for the jobs to be picked up. So one job less is enqueued.
                const size_t num_jobs = std::min<size_t>(thread_pool.getMaxThreads(), single_level_sources.size());
                runner.reserve(num_jobs);
                for (size_t i = 1; i < num_jobs && next_source->load(std::memory_order_relaxed) < single_level_sources.size(); ++i)
                    runner.enqueueAndKeepTrack(thread_func, Priority{});

                thread_func();
            }
            catch (...)
            {
                is_cancelled.store(true);
                throw;
            }
            runner.cancelScheduledAndWaitForStartedAndRethrowFirstError();
        }

        if (is_cancelled.load(std::memory_order_seq_cst))
            return;

        if (new_destination)
            first->storage.template emplace<TwoLevelPtr>(std::move(new_destination));

        ThreadPoolCallbackRunnerLocal<void> runner(thread_pool, ThreadName::UNIQ_EXACT_MERGER);
        try
        {
            auto next_bucket = std::make_shared<std::atomic_uint32_t>(0);
            auto thread_func = [&two_level_sources, &scattered, &dst, next_bucket, &is_cancelled]()
            {
                while (true)
                {
                    if (is_cancelled.load(std::memory_order_seq_cst))
                        return;

                    const auto bucket = next_bucket->fetch_add(1);
                    if (bucket >= NUM_BUCKETS)
                        return;

                    auto & dst_bucket = dst.impls[bucket];
                    for (const auto & src : two_level_sources)
                        dst_bucket.merge(src->set.impls[bucket]);

                    for (const auto & src : scattered)
                        for (size_t i = src.offsets[bucket]; i < src.offsets[bucket + 1]; ++i)
                            dst_bucket.insert(src.keys[i]);
                }
            };

            /// The calling thread takes part in the work too, so one job less is enqueued (`i` starts from 1).
            const size_t num_jobs = std::min<size_t>(thread_pool.getMaxThreads(), NUM_BUCKETS);
            runner.reserve(num_jobs);
            for (size_t i = 1; i < num_jobs && next_bucket->load(std::memory_order_relaxed) < NUM_BUCKETS; ++i)
                runner.enqueueAndKeepTrack(thread_func, Priority{});

            thread_func();
        }
        catch (...)
        {
            is_cancelled.store(true);
            throw;
        }
        runner.cancelScheduledAndWaitForStartedAndRethrowFirstError();
    }

    template <typename Set>
    static void ALWAYS_INLINE insertManyIntoSet(Set & set, const value_type * values, size_t n, bool prefetch)
    {
        size_t i = 0;

        if (prefetch)
        {
            for (; i + insert_prefetch_look_ahead < n; ++i)
            {
                set.prefetch(values[i + insert_prefetch_look_ahead]);
                set.insert(values[i]);
            }
        }

        for (; i < n; ++i)
            set.insert(values[i]);
    }

    void ensureTable(size_t reserve)
    {
        if (auto * table = std::get_if<Table>(&storage))
        {
            table->reserve(reserve);
            return;
        }

        Table table(reserve);
        for (const auto & cell : std::get<InlineSet>(storage))
            table.insert(cell.getKey());
        storage.template emplace<Table>(std::move(table));
    }

    void NO_INLINE grow(const InlineSet & small, size_t slot, const Key & key)
    {
        /// Keep the inline state intact until the allocation succeeds.
        Table table(small, slot, key);
        storage.template emplace<Table>(std::move(table));
    }

    template <SetLevelHint hint = SetLevelHint::singleLevel>
    void ALWAYS_INLINE insertSingleLevel(const Key & key)
    {
        if (auto * small = std::get_if<InlineSet>(&storage))
        {
            if (ZeroTraits::check(key))
            {
                /// The zero key uses no probe slot and cannot trigger a resize.
                if (!(small->occupied & 1))
                    small->occupied += (UInt32{1} << count_shift) | 1;
                return;
            }
            if (const size_t slot = small->emptySlot(key))
            {
                if (unlikely(small->full()))
                    return grow(*small, slot, key);
                small->cells[slot].key = key;
                small->occupied += (UInt32{1} << count_shift) | (UInt32{1} << slot);
            }
            return;
        }
        auto & table = std::get<Table>(storage);
        const bool inserted = table.insert(key).second;
        if constexpr (hint == SetLevelHint::unknown)
        {
            if (inserted && worthConvertingToTwoLevel(table.size()))
                convertToTwoLevel();
        }
    }

    TwoLevelSet & asTwoLevelChecked()
    {
        doDeepCopyIfNeeded();
        return std::get<TwoLevelPtr>(storage)->set;
    }

    TwoLevelSet & asTwoLevel() { return std::get<TwoLevelPtr>(storage)->set; }
    [[nodiscard]] const TwoLevelSet & asTwoLevel() const { return std::get<TwoLevelPtr>(storage)->set; }

    /// Fork a private copy before mutating a pointee that may be shared (adopted by another `UniqExactSet` via the fast
    /// path in `merge`, or handed out for reading). Forks on the pointee's `is_shared` flag, not `shared_ptr::use_count()`,
    /// which is not a cross-thread synchronization primitive. The fork is solely owned, so later mutations stay in place.
    void doDeepCopyIfNeeded()
    {
        auto & two_level_set = std::get<TwoLevelPtr>(storage);
        if (two_level_set->is_shared.load(std::memory_order_acquire))
        {
            const auto & src = two_level_set->set;
            auto copy = std::make_shared<SharedTwoLevelSet>(src.size());
            for (size_t i = 0; i < TwoLevelSet::NUM_BUCKETS; ++i)
                copy->set.impls[i].merge(src.impls[i]);
            two_level_set = std::move(copy);
        }
    }

    Storage storage;
};
}
