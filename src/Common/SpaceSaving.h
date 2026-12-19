#pragma once

#include <IO/VarInt.h>
#include <base/sort.h>
#include <base/arithmeticOverflow.h>
#include <base/sanitizer_defs.h>
#include <Common/AllocatorWithMemoryTracking.h>
#include <Common/ArenaUtils.h>
#include <Common/ArenaWithFreeLists.h>
#include <Common/HashTable/ClearableHashMap.h>
#include <Common/HashTable/Hash.h>
#include <Common/transformEndianness.h>

#include <Common/FailPoint.h>

#include <cstdint>
#include <cstring>
#include <memory>
#include <vector>


/*
 * Implementation of the Filtered Space-Saving for TopK streaming analysis.
 *   http://www.l2f.inesc-id.pt/~fmmb/wiki/uploads/Work/misnis.ref0a.pdf
 * It implements suggested reduce-and-combine algorithm from Parallel Space Saving:
 *   https://arxiv.org/pdf/1401.0702.pdf
 */

namespace DB
{

namespace ErrorCodes
{
extern const int CANNOT_ALLOCATE_MEMORY;
extern const int SIZES_OF_ARRAYS_DONT_MATCH;
extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace FailPoints
{
extern const char space_saving_copy_arena_throw[];
}

/*
 * Arena interface to allow specialized storage of keys.
 * POD keys do not require additional storage, so this interface is empty.
 */
template <typename TKey>
struct SpaceSavingArena
{
    SpaceSavingArena() = default;
    TKey emplace(const TKey & key) { return key; }
    void free(const TKey & /*key*/) {}
    void clear() {}
};

/*
 * Specialized storage for std::string_view.
 * Keys of this type that are retained on insertion must be serialized into local storage,
 * otherwise the reference would be invalid after the processed block is released.
 *
 * The first keys are copied into a small buffer inside the state. The freelist arena is used
 * only for the keys that do not fit there: its first chunk takes at least a page, and with many
 * aggregation states that each keep a few short keys that page dominated the memory and the time.
 * Space of a freed key in the buffer is reused only after `clear`. A state is never moved, and copying
 * a state copies each key again, so no key points into the buffer of another state.
 */
template <>
struct SpaceSavingArena<std::string_view> /// NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
{
    /// Not `= default`: with a defaulted constructor, value-initialization (`SpaceSavingArena<TKey> arena{}`)
    /// would zero the key buffer for every state.
    SpaceSavingArena() {} /// NOLINT(modernize-use-equals-default,cppcoreguidelines-pro-type-member-init,hicpp-member-init)
    /// Keys point into `inline_buffer`, so the storage is neither copied nor moved.
    SpaceSavingArena(const SpaceSavingArena &) = delete;
    SpaceSavingArena & operator=(const SpaceSavingArena &) = delete;

    std::string_view emplace(std::string_view key)
    {
        if (!key.data())
            return key;

        /// An empty key takes no space. It must not be placed at the end of a full buffer.
        if (key.empty())
            return std::string_view{inline_buffer, key.size()};

        if (key.size() <= inline_size - inline_used)
        {
            char * place = inline_buffer + inline_used;
            memcpy(place, key.data(), key.size());
            inline_used += key.size();
            return std::string_view{place, key.size()};
        }

        if (!arena)
            arena = std::make_unique<ArenaWithFreeLists>();
        return copyStringInArena(*arena, key);
    }

    void free(std::string_view key)
    {
        if (!key.data() || isInline(key))
            return;

        arena->free(const_cast<char *>(key.data()), key.size());
    }

    /// Call it only when every key was freed. The arena keeps its freed blocks for the next keys.
    void clear() { inline_used = 0; }

    /// The size of the buffer inside the state. A few short keys, for example identifiers, fit into it.
    /// Every state has it, so it is small.
    static constexpr size_t inline_size = 128;

private:
    /// Compared as integers: a key in the arena is another allocation, and the relational operators
    /// on pointers into different objects have an unspecified result.
    [[nodiscard]] bool isInline(std::string_view key) const
    {
        const auto addr = reinterpret_cast<uintptr_t>(key.data()); /// NOLINT(bugprone-suspicious-stringview-data-usage)
        const auto start = reinterpret_cast<uintptr_t>(inline_buffer);
        return addr >= start && addr < start + inline_size;
    }

    /// Not initialized on purpose: only the part that holds keys is read.
    char inline_buffer[inline_size];
    size_t inline_used = 0;
    /// Created at the first key that does not fit into the buffer. Behind a pointer, because the arena itself
    /// is larger than everything else here, and most small states never need it.
    std::unique_ptr<ArenaWithFreeLists> arena;
};


template
<
    typename TKey,
    typename Hash = DefaultHash<TKey>
>
class SpaceSaving
{
private:
    // Suggested constants in the paper "Finding top-k elements in data streams", chap 6. equation (24)
    // Round to nearest power of 2 for cheaper binning without modulo
    constexpr UInt64 nextAlphaSize(UInt64 x)
    {
        constexpr UInt64 alpha_map_elements_per_counter = 6;
        return 1ULL << (sizeof(UInt64) * 8 - std::countl_zero(x * alpha_map_elements_per_counter));
    }

    /// The number of counters that the first key makes room for. See `reserveCounters`.
    static constexpr size_t initial_reserved_counters = 4;
    static constexpr size_t min_target_capacity = 64;

    /// Limit the max alpha value to avoid overflow with merges or topKWeighted with huge weights
    /// Better to have a less precise value than an overflow (which will lead to incorrect results)
    static constexpr UInt64 MAX_ALPHA_VALUE = UInt64{UINT32_MAX};

public:
    using Self = SpaceSaving;

    struct Counter
    {
        Counter() = default;

        explicit Counter(const TKey & k, UInt64 c = 0, UInt64 e = 0, size_t h = 0)
            : key(k)
            , hash(h)
            , count(c)
            , error(e)
        {
        }

        void write(WriteBuffer & wb) const
        {
            if constexpr (std::is_same_v<TKey, std::string_view>)
                writeBinary(key, wb);
            else
                writeBinaryLittleEndian(key, wb);
            writeVarUInt(count, wb);
            writeVarUInt(error, wb);
        }

        void read(ReadBuffer & rb, SpaceSavingArena<TKey> & space_arena)
        {
            if constexpr (std::is_same_v<TKey, std::string_view>)
            {
                String skey;
                readBinary(skey, rb);
                key = space_arena.emplace(skey);
            }
            else
                readBinaryLittleEndian(key, rb);
            readVarUInt(count, rb);
            readVarUInt(error, rb);
        }

        /// The weights are modular (see `insert`), so `count` may be less than `error`.
        [[nodiscard]] UInt64 countMinusError() const { return common::subIgnoreOverflow(count, error); }

        // greater() taking error into account
        bool operator> (const Counter & b) const
        {
            return (countMinusError() > b.countMinusError()) || (countMinusError() == b.countMinusError() && count > b.count);
        }

        TKey key{};
        size_t hash{};
        UInt64 count{};
        UInt64 error{};
    };

    explicit SpaceSaving(size_t c = 0)
    {
        if (c != 0)
            resize(c);
    }

    ~SpaceSaving() { destroyElements(); }

    [[nodiscard]] bool empty() const { return counter_list.empty(); }

    [[nodiscard]] size_t size() const
    {
        return counter_list.size();
    }

    [[nodiscard]] size_t capacity() const { return requested_capacity; }

    void clear()
    {
        return destroyElements();
    }

    void resize(size_t new_capacity)
    {
        if (requested_capacity != new_capacity)
        {
            chassert(empty());
            alpha_map.resize(nextAlphaSize(new_capacity), 0);
            requested_capacity = new_capacity;
            /// If the requested capacity is really small we would end up sorting and truncating too often
            target_capacity = std::max(min_target_capacity, requested_capacity * 2);
        }
    }

    /// A window can rebuild the state for each row. Reserve once for the first batch,
    /// but limit the allocation because many rows can have the same key.
    void reserveForBatch(size_t rows)
    {
        if (empty() && rows > initial_reserved_counters)
            counter_list.reserve(std::min(rows, min_target_capacity));
    }

    /// Every sum here is over weights straight from the caller's column, so `topKWeighted(k)(x, -2)`
    /// contributes 2^64-2 and all of them are modular, as `merge` below already states. The attribute
    /// is on the function rather than its individual sums because there are three of them - the two
    /// below and the alpha-map one at the end - and annotating them one at a time kept missing one.
    NO_SANITIZE_UNSIGNED_OVERFLOW
    void insert(const TKey & key, UInt64 increment = 1, UInt64 error = 0)
    {
        // Increase weight of a key that already exists
        auto hash = counter_map.hash(key);

        if (auto * counter = findCounter(key, hash))
        {
            counter->count += increment;
            counter->error += error;
            return;
        }

        // Key doesn't exist, but can fit in the top K
        if (unlikely(counter_list.size() < capacity()))
        {
            push(key, increment, error, hash);
            return;
        }

        const UInt64 alpha_mask = alpha_map.size() - 1;
        auto & alpha = alpha_map[hash & alpha_mask];
        push(key, alpha + increment, alpha + error, hash);
    }

    /*
     * Parallel Space Saving reduction and combine step from:
     *  https://arxiv.org/pdf/1401.0702.pdf
     */
    NO_SANITIZE_UNSIGNED_OVERFLOW
    void merge(const Self & rhs)
    {
        if (rhs.empty())
            return;

        if (empty())
        {
            *this = rhs;
            return;
        }

        UInt64 m1 = 0;
        UInt64 m2 = 0;

        if (size() >= capacity())
        {
            m1 = *std::ranges::max_element(alpha_map);
        }

        if (rhs.counter_list.size() >= rhs.capacity())
        {
            m2 = *std::ranges::max_element(rhs.alpha_map);
        }

        /*
         * Updated algorithm to mutate current table in place
         * without mutating rhs table or creating new one
         * in the first step we expect that no elements overlap
         * and in the second sweep we correct the error if they do.
         */
        if (m2 > 0)
        {
            for (auto & counter : counter_list)
            {
                counter.count += m2;
                counter.error += m2;
            }
        }

        for (const auto & counter : rhs.counter_list)
        {
            size_t hash = counter.hash;
            if (auto * current = findCounter(counter.key, hash))
            {
                // Subtract m2 previously added, guaranteed not negative
                current->count += (counter.count - m2);
                current->error += (counter.error - m2);
            }
            else
            {
                // Counters not monitored in S1
                reserveCounters(counter_list.size() + 1);
                counter_list.push_back(Counter{arena.emplace(counter.key), counter.count + m1, counter.error + m1, hash});
            }
        }

        if (alpha_map.size() == rhs.alpha_map.size())
        {
            for (size_t i = 0; i < alpha_map.size(); i++)
                alpha_map[i] = std::min(alpha_map[i] + rhs.alpha_map[i], MAX_ALPHA_VALUE);
        }

        truncateIfNeeded(true);
    }

    [[nodiscard]] std::vector<Counter> topK(size_t k) const
    {
        std::vector<Counter> new_list;
        new_list.reserve(counter_list.size());
        for (auto & counter : counter_list)
            new_list.push_back(counter);

        size_t return_size = std::min(new_list.size(), k);
        ::partial_sort(
            new_list.begin(), new_list.begin() + return_size, new_list.end(), [](const auto & l, const auto & r) { return l > r; });

        new_list.resize(return_size);

        return new_list;
    }

    /// All counters, in no particular order.
    [[nodiscard]] const auto & getCounters() const { return counter_list; }

    void write(WriteBuffer & wb) const
    {
        std::vector<Counter> new_list;
        new_list.reserve(counter_list.size());
        for (auto & counter : counter_list)
            new_list.push_back(counter);

        size_t return_size = std::min(new_list.size(), capacity());
        /// A total order on the written bytes: the same counters are written as the same bytes on every host, whatever the order of ties.
        ::partial_sort(
            new_list.begin(), new_list.begin() + return_size, new_list.end(),
            [](const auto & l, const auto & r)
            {
                if (l > r)
                    return true;
                if (r > l)
                    return false;
                if constexpr (std::is_same_v<TKey, std::string_view>)
                    return l.key < r.key;
                else
                {
                    TKey l_key = l.key;
                    TKey r_key = r.key;
                    transformEndianness<std::endian::little>(l_key);
                    transformEndianness<std::endian::little>(r_key);
                    /// NOLINTNEXTLINE(bugprone-suspicious-memory-comparison,cert-exp42-c,cert-flp37-c)
                    return memcmp(&l_key, &r_key, sizeof(TKey)) < 0;
                }
            });

        writeVarUInt(return_size, wb);
        for (size_t i = 0; i < return_size; i++)
            new_list[i].write(wb);

        writeVarUInt(alpha_map.size(), wb);
        for (auto alpha : alpha_map)
            writeVarUInt(alpha, wb);
    }

    void read(ReadBuffer & rb, size_t capacity)
    {
        size_t count = 0;
        readVarUInt(count, rb);
        if (count > capacity)
            throw DB::Exception(
                DB::ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Found too large when reading counters (Passed: {}. Maximum: {})", count, capacity);

        if (!count)
        {
            /// It is possible that the state was written before the set was initialized, which would add 0 Counters and the alpha map
            /// The size of the alpha map depends on the version and what was the default but we can just ignore it (no Counters mean there
            /// should be no errors in the alpha map)
            skipAlphaMap(rb);
            return;
        }

        resize(capacity);
        counter_list.reserve(count);
        for (size_t i = 0; i < count; ++i)
        {
            counter_list.emplace_back();
            auto & counter = counter_list.back();
            counter.read(rb, arena);
            counter.hash = counter_map.hash(counter.key);
        }

        readAlphaMap(rb);
        truncateIfNeeded(true);
    }

    void readAlphaMap(ReadBuffer & rb)
    {
        size_t alpha_size = 0;
        readVarUInt(alpha_size, rb);

        size_t expected_capacity = alpha_map.size();

        /// A smaller-than-expected alpha map is not produced by any known
        /// version (the writers always allocate at least nextAlphaSize(reserved)
        /// before serialize), so treat it as data corruption.
        if (alpha_size < expected_capacity)
            throw DB::Exception(
                DB::ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                "Found incorrect alpha vector size (Passed: {}. Expected: {})",
                alpha_size,
                expected_capacity);

        /// A larger-than-expected alpha map can come from states written by
        /// versions before the readAlphaMap fix: those used `push_back` while
        /// AggregateFunctionTopKGeneric::deserialize had already pre-allocated
        /// the alpha map via `set.resize(...)`, so every read+rewrite cycle
        /// grew alpha_size by `nextAlphaSize(min(size + 1, reserved))`. The
        /// stored values are indexed against the writer's alpha_map.size(),
        /// not ours, so they are no longer addressable by `hash & (size - 1)`
        /// and would corrupt the algorithm. Drain them and start with the
        /// zero-initialized alpha_map left by `resize(...)` — a valid (just
        /// less precise) starting point. The next merge or rewrite re-emits
        /// a state with the right size and self-heals the part.
        if (alpha_size > expected_capacity)
        {
            for (size_t i = 0; i < alpha_size; ++i)
            {
                UInt64 alpha = 0;
                readVarUInt(alpha, rb);
            }
            return;
        }

        for (size_t i = 0; i < alpha_size; ++i)
        {
            UInt64 alpha = 0;
            readVarUInt(alpha, rb);
            alpha_map[i] = alpha;
        }
    }

    void skipAlphaMap(ReadBuffer & rb)
    {
        size_t alpha_size = 0;
        readVarUInt(alpha_size, rb);

        for (size_t i = 0; i < alpha_size; ++i)
        {
            UInt64 alpha = 0;
            readVarUInt(alpha, rb);
        }
    }

protected:
    /// Fields and not a `Counter`: a `Counter` temporary would escape into this `NO_INLINE` call and give the
    /// per-row `insert` a `-fstack-protector-strong` canary.
    /// The key is copied here, after the list has room for its counter: the counter owns the copy
    /// before anything else can throw.
    NO_INLINE void push(const TKey & key, UInt64 count, UInt64 error, size_t hash)
    {
        size_t pos = counter_list.size();
        reserveCounters(pos + 1);
        counter_list.push_back(Counter{arena.emplace(key), count, error, hash});
        try
        {
            counter_map.insertIfNotPresent(counter_list[pos].key, hash, pos);
        }
        catch (...)
        {
            /// The map can allocate. A counter without its entry in the map would never be found again.
            arena.free(counter_list[pos].key);
            counter_list.pop_back();
            throw;
        }
        truncateIfNeeded(false);
    }

    /// Makes room for `min_capacity` counters. Call it before a key is copied for a new counter:
    /// if the allocation throws after the copy, no counter owns the copy.
    /// The list starts small and grows geometrically: with many aggregation states that keep a few keys each,
    /// room for `target_capacity` counters from the start is most of the memory of a state.
    /// `insert` never has more than `target_capacity` counters, so the growth stops there.
    /// Only `merge` can need more, until it truncates.
    ALWAYS_INLINE void reserveCounters(size_t min_capacity)
    {
        if (likely(min_capacity <= counter_list.capacity()))
            return;

        size_t new_capacity = std::max({min_capacity, counter_list.capacity() * 2, initial_reserved_counters});
        if (min_capacity <= target_capacity)
            new_capacity = std::min(new_capacity, target_capacity);
        counter_list.reserve(new_capacity);
    }

    ALWAYS_INLINE void truncateIfNeeded(bool force_counter_map_rebuild)
    {
        if (unlikely(counter_list.size() >= target_capacity))
        {
            ::nth_element(
                counter_list.begin(),
                counter_list.begin() + capacity(),
                counter_list.end(),
                [](const auto & l, const auto & r) { return l > r; });

            const UInt64 alpha_mask = alpha_map.size() - 1;
            for (size_t i = requested_capacity; i < counter_list.size(); ++i)
            {
                size_t pos = counter_list[i].hash & alpha_mask;
                alpha_map[pos] = std::min(common::addIgnoreOverflow(alpha_map[pos], counter_list[i].countMinusError()), MAX_ALPHA_VALUE);
                arena.free(counter_list[i].key);
            }

            counter_list.resize(requested_capacity);
            force_counter_map_rebuild = true;
        }

        if (force_counter_map_rebuild)
        {
            /// Rebuild the counter map
            counter_map.clear();
            for (size_t i = 0; i < counter_list.size(); ++i)
                counter_map.insertIfNotPresent(counter_list[i].key, counter_list[i].hash, i);
        }
    }

private:
    void destroyElements()
    {
        for (auto & counter : counter_list)
            arena.free(counter.key);
        arena.clear();

        counter_map.clear();
        counter_list.clear();
        alpha_map.clear();
        requested_capacity = 0;
    }

    ALWAYS_INLINE Counter * findCounter(const TKey & key, size_t hash)
    {
        auto it = counter_map.find(key, hash);
        if (!it)
            return nullptr;

        return &counter_list[it->getMapped()];
    }

    SpaceSaving & operator=(const SpaceSaving & rhs)
    {
        if (&rhs == this)
            return *this;

        if (!empty())
            destroyElements();
        resize(rhs.capacity());

        counter_list = rhs.counter_list;
        alpha_map = rhs.alpha_map;

        if constexpr (std::is_same_v<TKey, std::string_view>)
        {
            /// Copy each key into our own arena. If arena.emplace throws
            /// (e.g. under OOM), keys [copied..end) still reference rhs arena.
            /// Truncate to the successfully-copied prefix so that
            /// destroyElements does not double-free the rhs-owned keys.
            size_t copied = 0;
            try
            {
                for (size_t i = 0; i < counter_list.size(); ++i)
                {
                    counter_list[i].key = arena.emplace(counter_list[i].key);
                    ++copied;
                    fiu_do_on(FailPoints::space_saving_copy_arena_throw,
                    {
                        throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY,
                            "Injected fault in SpaceSaving operator=");
                    });
                }
            }
            catch (...)
            {
                counter_list.resize(copied);
                throw;
            }
        }
        truncateIfNeeded(true);

        return *this;
    }


    using CounterMap = ClearableHashMapWithStackMemoryAndSavedHash<TKey, size_t, Hash, 4>;

    CounterMap counter_map{};
    std::vector<Counter, AllocatorWithMemoryTracking<Counter>> counter_list{};
    std::vector<UInt64, AllocatorWithMemoryTracking<UInt64>> alpha_map{};
    SpaceSavingArena<TKey> arena{};
    /// Capacity requested by the user. We will never return more than this many elements in topK().
    size_t requested_capacity = 0;
    /// Internal target capacity to avoid frequent truncations.
    size_t target_capacity = 0;
};

}
