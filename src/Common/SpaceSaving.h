#pragma once

#include <IO/VarInt.h>
#include <base/arithmeticOverflow.h>
#include <base/sanitizer_defs.h>
#include <base/sort.h>
#include <Common/FailPoint.h>
#include <Common/PODArray.h>
#include <Common/SpaceSavingCompact.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/memcpySmall.h>
#include <Common/transformEndianness.h>

#include <array>
#include <bit>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int CANNOT_ALLOCATE_MEMORY;
extern const int SIZES_OF_ARRAYS_DONT_MATCH;
extern const int TOO_LARGE_ARRAY_SIZE;
}

namespace FailPoints
{
extern const char space_saving_copy_arena_throw[];
}

/** Filtered Space-Saving for `topK` and `topKWeighted`.
  * Small states keep exact counts in `SpaceSavingCompact`. Larger states use an index for lookups.
  * Both representations keep counters in insertion order until eviction. Merges process all counters before eviction.
  * The alpha map records estimates for discarded keys. An empty map represents all zeros.
  *
  * Filtered Space-Saving: https://doi.org/10.1016/j.ins.2010.08.024
  * Parallel Space Saving: https://arxiv.org/pdf/1401.0702.pdf
  */
template <typename TKey, typename Hash = DefaultHash<TKey>>
class SpaceSaving
{
private:
    /// Equation (24) recommends six bins per counter. Use a power of two for indexing with a bit mask.
    static constexpr UInt64 nextAlphaSize(UInt64 x)
    {
        constexpr UInt64 alpha_map_elements_per_counter = 6;
        return 1ULL << (sizeof(UInt64) * 8 - std::countl_zero(x * alpha_map_elements_per_counter));
    }

    /// Bound the estimates when `topKWeighted` merges states with large weights.
    static constexpr UInt64 MAX_ALPHA_VALUE = UInt64{UINT32_MAX};

public:
    using Self = SpaceSaving;

    struct Counter
    {
        Counter() = default;

        explicit Counter(const TKey & key_, UInt64 count_ = 0, UInt64 error_ = 0, size_t hash_ = 0)
            : key(key_)
            , hash(hash_)
            , count(count_)
            , error(error_)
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

        /// The weights are modular (see `insert`), so `count` may be less than `error`.
        [[nodiscard]] UInt64 countMinusError() const { return common::subIgnoreOverflow(count, error); }

        bool operator>(const Counter & rhs) const
        {
            return countMinusError() > rhs.countMinusError() || (countMinusError() == rhs.countMinusError() && count > rhs.count);
        }

        TKey key{};
        size_t hash{};
        UInt64 count{};
        UInt64 error{};
    };

private:
    static constexpr bool is_string = std::is_same_v<TKey, std::string_view>;
    using Compact = SpaceSavingCompact<TKey>;

    /// A short string fits in the fingerprint. Its length disambiguates trailing zeros.
    /// The alpha map always uses the original hash, including after deserialization.
    template <bool padded = false>
    static ALWAYS_INLINE size_t fingerprint(const TKey & key)
    {
        if constexpr (is_string)
        {
            if (key.size() <= sizeof(size_t))
            {
                if constexpr (padded)
                {
                    /// Both `ColumnString` and `ColumnFixedString` provide padding after the last key.
                    if (key.empty())
                        return 0;
                    const size_t bits = (sizeof(size_t) - key.size()) * 8;
                    const size_t word = unalignedLoad<size_t>(key.data());
                    if constexpr (std::endian::native == std::endian::little)
                        return word & (std::numeric_limits<size_t>::max() >> bits);
                    else
                        return word & (std::numeric_limits<size_t>::max() << bits);
                }
                size_t word = 0;
                memcpySmall(&word, key.data(), key.size());
                return word;
            }
        }
        return Hash{}(key);
    }

    static size_t alphaHash(const TKey & key, size_t hash)
    {
        if constexpr (is_string)
            if (key.size() <= sizeof(size_t))
                return Hash{}(std::string_view{reinterpret_cast<const char *>(&hash), key.size()});
        return hash;
    }

    /// The index stores positions, so moving either the keys or the counters leaves it valid.
    /// Keep a fingerprint fragment in each slot to reject misses without reading the counter.
    struct Indexed
    {
        struct Slot
        {
            UInt32 pos = 0; /// One-based. Zero marks an empty slot.
            UInt32 tag = 0;
        };

        static_assert(std::is_trivially_copyable_v<Counter> && alignof(Counter) <= alignof(std::max_align_t));
        PODArray<Counter> counters;
        VectorWithMemoryTracking<Slot> slots;
        VectorWithMemoryTracking<UInt64> alpha;
        PODArray<char, 256> bytes;

        static UInt32 indexHash(const TKey & key, size_t hash)
        {
            if constexpr (is_string)
                if (key.size() <= sizeof(size_t))
                    return static_cast<UInt32>(intHashCRC32(hash));
            return static_cast<UInt32>(hash);
        }

        struct Lookup
        {
            Counter * counter;
            Slot * empty_slot;
        };

        /// A miss already found the insertion point. Reuse it until the index grows.
        [[nodiscard]] ALWAYS_INLINE Lookup find(const TKey & key, size_t hash)
        {
            const UInt32 tag = indexHash(key, hash);
            const size_t mask = slots.size() - 1;
            size_t i = tag & mask;
            for (; slots[i].pos; i = (i + 1) & mask)
            {
                if (slots[i].tag != tag)
                    continue;
                auto & candidate = counters[slots[i].pos - 1];
                if (candidate.hash != hash)
                    continue;
                if constexpr (is_string)
                {
                    if (candidate.key.size() == key.size() && (key.size() <= sizeof(size_t) || candidate.key == key))
                        return {&candidate, nullptr};
                }
                else if (bitEquals(candidate.key, key))
                    return {&candidate, nullptr};
            }
            return {nullptr, &slots[i]};
        }

        void index(size_t pos)
        {
            const auto & counter = counters[pos];
            const UInt32 tag = indexHash(counter.key, counter.hash);
            const size_t mask = slots.size() - 1;
            size_t i = tag & mask;
            while (slots[i].pos)
                i = (i + 1) & mask;
            slots[i] = {static_cast<UInt32>(pos + 1), tag};
        }

        void rebuild()
        {
            std::fill(slots.begin(), slots.end(), Slot{});
            for (size_t i = 0; i < counters.size(); ++i)
                index(i);
        }

        void reserve(size_t count)
        {
            counters.reserve_exact(count);
            if (count * 2 > slots.size())
            {
                slots.resize(std::bit_ceil(std::max<size_t>(128, count * 2)));
                rebuild();
            }
        }

        static void copyKey(char * destination, std::string_view key)
        {
            /// `memcpySmall` needs at most two word loads for these keys.
            if (key.size() <= 2 * sizeof(UInt64))
                memcpySmall(destination, key.data(), key.size());
            else
                memcpy(destination, key.data(), key.size());
        }

        static constexpr size_t small_buffer_size = 4096;

        /// Eviction can reorder keys. Copy small sets through a temporary buffer to reuse the allocation safely.
        NO_INLINE void repack(size_t extra)
        requires is_string
        {
            size_t live = 0;
            for (const auto & counter : counters)
                live += counter.key.size();

            const size_t required = 2 * live + extra;
            const bool reuse = extra && live <= small_buffer_size && required <= bytes.capacity();
            std::array<char, small_buffer_size> scratch; /// NOLINT(cppcoreguidelines-pro-type-member-init) The loop writes all `live` bytes before the copy.
            PODArray<char, 256> next;
            if (!reuse)
                next.reserve(std::max<size_t>(256, required));

            char * destination = reuse ? bytes.data() : next.data();
            char * out = reuse ? scratch.data() : destination;
            size_t offset = 0;
            for (auto & counter : counters)
            {
                const auto key = counter.key;
                if (key.empty())
                    counter.key = std::string_view{""};
                else
                {
                    copyKey(out + offset, key);
                    counter.key = {destination + offset, key.size()};
                    offset += key.size();
                }
            }
            if (reuse)
                memcpy(destination, scratch.data(), live);
            else
                bytes.swap(next);
            bytes.resize_assume_reserved(live);
        }

        TKey own(const TKey & key)
        {
            if constexpr (is_string)
            {
                if (key.empty())
                    return std::string_view{""};
                if (key.size() > bytes.capacity() - bytes.size())
                    repack(key.size());
                char * destination = bytes.data() + bytes.size();
                copyKey(destination, key);
                bytes.resize_assume_reserved(bytes.size() + key.size());
                return {destination, key.size()};
            }
            else
                return key;
        }

        [[nodiscard]] bool shouldCompact(size_t dropped) const
        requires is_string
        {
            return dropped > small_buffer_size && dropped > bytes.size() / 2;
        }

        /// Eviction can reorder the counters. Identify surviving borrowed views by their address.
        void finishStringBatch()
        requires is_string
        {
            const auto owns = [begin = bytes.data(), end = bytes.data() + bytes.size()](std::string_view key)
            {
                const auto * data = &key.front();
                return !std::less<const char *>{}(data, begin) && std::less<const char *>{}(data, end);
            };

            size_t dropped = bytes.size();
            size_t borrowed = 0;
            for (auto & counter : counters)
            {
                if (counter.key.empty())
                    counter.key = std::string_view{""};
                else if (owns(counter.key))
                    dropped -= counter.key.size();
                else
                    borrowed += counter.key.size();
            }

            if (borrowed > bytes.capacity() - bytes.size() || shouldCompact(dropped))
                return repack(0);

            /// The remaining keys fit, so all existing views stay valid.
            if (borrowed)
                for (auto & counter : counters)
                    if (!counter.key.empty() && !owns(counter.key))
                        counter.key = own(counter.key);
        }

        template <bool borrow = false>
        void append(TKey key, UInt64 count, UInt64 error, size_t hash, Slot * empty_slot = nullptr)
        {
            const size_t pos = counters.size();
            if (unlikely(pos == counters.capacity() || pos * 2 >= slots.size()))
            {
                reserve(std::max<size_t>(4, pos * 2));
                empty_slot = nullptr;
            }
            counters.emplace_back(borrow ? key : own(key), count, error, hash);
            if (empty_slot)
                *empty_slot = {static_cast<UInt32>(pos + 1), indexHash(key, hash)};
            else
                index(pos);
        }
    };

    /// Keep both storage pointers on the first cache line for the second prefetch.
    UInt32 requested_capacity = 0;
    UInt8 compact_size = 0;
    std::unique_ptr<Indexed> large;
    Compact compact;

    static constexpr size_t min_target_capacity = 64;
    static_assert(Compact::max_size < min_target_capacity);
    [[nodiscard]] size_t targetCapacity() const { return std::max(min_target_capacity, 2 * capacity()); }
    [[nodiscard]] size_t alphaSize() const { return capacity() ? nextAlphaSize(capacity()) : 0; }

    /// Before the first eviction, an empty vector represents an all-zero alpha map.
    void ensureAlpha()
    {
        if (large->alpha.empty())
            large->alpha.resize(alphaSize());
    }

    NO_INLINE void promote(size_t expected_size)
    {
        auto next = std::make_unique<Indexed>();
        next->reserve(std::max<size_t>(compact_size, expected_size));
        if constexpr (is_string)
            next->bytes.reserve(compact.bytesUsed(compact_size));
        for (size_t i = 0; i < compact_size; ++i)
        {
            auto key = compact.keyAt(i);
            next->append(key, compact.countAt(i), 0, fingerprint(key));
        }
        large = std::move(next);
        compact.clear();
        compact_size = 0;
    }

    template <bool borrow = false>
    NO_INLINE void truncate()
    {
        if (unlikely(!capacity()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot truncate a `SpaceSaving` state with zero capacity");
        ensureAlpha();
        auto & counters = large->counters;
        ::nth_element(
            counters.begin(), counters.begin() + capacity(), counters.end(), [](const auto & l, const auto & r) { return l > r; });

        size_t dropped_bytes = 0;
        for (size_t i = capacity(); i < counters.size(); ++i)
        {
            const auto & counter = counters[i];
            auto & alpha = large->alpha[alphaHash(counter.key, counter.hash) & (large->alpha.size() - 1)];
            alpha = std::min(common::addIgnoreOverflow(alpha, counter.countMinusError()), MAX_ALPHA_VALUE);
            if constexpr (is_string && !borrow)
                dropped_bytes += counter.key.size();
        }
        counters.resize_assume_reserved(capacity());
        large->rebuild();
        if constexpr (is_string && !borrow)
        {
            /// Release a large buffer when most of its bytes belong to discarded keys.
            if (large->shouldCompact(dropped_bytes))
                large->repack(0);
        }
    }

    template <bool borrow = false, bool padded = false>
    NO_SANITIZE_UNSIGNED_OVERFLOW bool insertIndexed(const TKey & key, UInt64 increment, UInt64 error)
    {
        const size_t hash = fingerprint<padded>(key);
        const auto lookup = large->find(key, hash);
        if (lookup.counter)
        {
            lookup.counter->count += increment;
            lookup.counter->error += error;
            return false;
        }

        UInt64 alpha = 0;
        if (!large->alpha.empty() && size() >= capacity())
            alpha = large->alpha[alphaHash(key, hash) & (large->alpha.size() - 1)];
        large->template append<borrow>(key, alpha + increment, alpha + error, hash, lookup.empty_slot);
        if (unlikely(large->counters.size() >= targetCapacity()))
            truncate<borrow>();
        return true;
    }

    /// Each distinct byte can add at most one counter. Stop at the first possible eviction,
    /// then replay the sums in first occurrence order and process the remaining rows normally.
    template <typename GetKey, typename GetWeight, typename Skip>
    NO_INLINE size_t insertBytePrefix(size_t begin, size_t end, GetKey get_key, GetWeight get_weight, Skip skip)
    {
        std::array<UInt64, 256> sums{};
        std::array<bool, 256> seen{};
        std::array<TKey, 256> order{};
        const size_t room = targetCapacity() - size();
        size_t distinct = 0;
        size_t i = begin;
        for (; i < end && distinct < room; ++i)
        {
            if (skip(i))
                continue;
            const auto key = get_key(i);
            const auto byte = static_cast<UInt8>(key);
            if (!seen[byte])
            {
                order[distinct++] = key;
                seen[byte] = true;
            }
            sums[byte] = common::addIgnoreOverflow(sums[byte], get_weight(i));
        }
        for (size_t j = 0; j < distinct; ++j)
            insert(order[j], sums[static_cast<UInt8>(order[j])]);
        return i;
    }

    /// Evict at the usual rows, then copy the surviving keys once.
    /// On failure, discard the entire state. Eviction can mix borrowed keys with keys from earlier batches.
    template <bool padded, typename GetKey, typename GetWeight, typename Skip>
    NO_INLINE void insertStringBatch(size_t begin, size_t end, GetKey get_key, GetWeight get_weight, Skip skip)
    {
        bool added = false;
        try
        {
            for (size_t i = begin; i < end; ++i)
                if (!skip(i))
                    [[clang::always_inline]] added |= insertIndexed<true, padded>(get_key(i), get_weight(i), 0);
            if (added)
                large->finishStringBatch();
        }
        catch (...)
        {
            clear();
            throw;
        }
    }

    [[nodiscard]] UInt64 maxAlpha() const
    {
        if (!large || large->alpha.empty() || size() < capacity())
            return 0;
        return *std::ranges::max_element(large->alpha);
    }

    /// Make a temporary copy for selection. Sorting in place would invalidate the index and change tie order.
    using Scratch = PODArrayWithStackMemory<Counter, min_target_capacity * sizeof(Counter)>;

    void copyCounters(Scratch & list) const
    {
        if (large)
            list.insert(large->counters.begin(), large->counters.end());
        else
            for (size_t i = 0; i < compact_size; ++i)
                list.emplace_back(compact.keyAt(i), compact.countAt(i));
    }

public:
    explicit SpaceSaving(size_t capacity_ = 0) { resize(capacity_); }

    SpaceSaving(const SpaceSaving &) = delete;
    SpaceSaving & operator=(const SpaceSaving &) = delete;

    [[nodiscard]] bool empty() const { return size() == 0; }
    [[nodiscard]] size_t size() const { return large ? large->counters.size() : compact_size; }
    [[nodiscard]] size_t capacity() const { return requested_capacity; }

    void clear()
    {
        large.reset();
        compact.clear();
        compact_size = 0;
        requested_capacity = 0;
    }

    void resize(size_t new_capacity)
    {
        if (requested_capacity != new_capacity)
        {
            chassert(empty());
            if (new_capacity > std::numeric_limits<UInt32>::max())
                throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "The capacity of `SpaceSaving` exceeds the index range");
            clear();
            requested_capacity = static_cast<UInt32>(new_capacity);
        }
    }

    void insert(const TKey & key, UInt64 increment = 1, UInt64 error = 0)
    {
        if (!large)
        {
            if (!error && compact.insert(key, increment, compact_size, compact_size))
                return;
            promote(std::min(targetCapacity(), std::max<size_t>(4, 2 * compact_size)));
        }
        insertIndexed(key, increment, error);
    }

    /// A row can update a group that already has an index.
    /// Keep that lookup in the row loop without duplicating it in the compact batch loop.
    ALWAYS_INLINE void insertRow(const TKey & key, UInt64 increment)
    {
        if (large)
            [[clang::always_inline]] insertIndexed(key, increment, 0);
        else
            [[clang::always_inline]] insert(key, increment);
    }

    /// For string keys, `get_key` must return views that stay valid until `insertBatch` returns.
    /// Set `padded` only if each nonempty string has at least seven readable bytes after its end.
    template <bool padded = false, typename GetKey, typename GetWeight, typename Skip>
    void insertBatch(size_t begin, size_t end, GetKey && get_key, GetWeight && get_weight, Skip && skip)
    {
        if constexpr (std::is_same_v<TKey, UInt8> || std::is_same_v<TKey, Int8>)
            if (end - begin > 256)
                begin = insertBytePrefix(begin, end, get_key, get_weight, skip);

        /// For long batches, build the index once instead of scanning several groups per row.
        /// Promotion preserves insertion order and leaves the eviction threshold unchanged.
        constexpr size_t rows_for_index = 1024;
        size_t i = begin;
        for (; i < end && !large; ++i)
        {
            if (skip(i))
                continue;
            if (compact_size > Compact::inline_capacity && end - i >= rows_for_index)
            {
                promote(min_target_capacity);
                break;
            }
            /// Inline the compact lookup in unfiltered batches for short sliding windows.
            if constexpr (std::is_empty_v<std::remove_cvref_t<Skip>>)
                [[clang::always_inline]] insert(get_key(i), get_weight(i));
            else
                insert(get_key(i), get_weight(i));
        }
        if constexpr (is_string)
            if (end - i >= targetCapacity())
                return insertStringBatch<padded>(i, end, get_key, get_weight, skip);

        for (; i < end; ++i)
            if (!skip(i))
                [[clang::always_inline]] insertIndexed(get_key(i), get_weight(i), 0);
    }

    void prefetch() const
    {
        if (large)
            prefetchAddress(large.get());
        else
            compact.prefetch();
    }

    /// Defer eviction until the end of the merge. A late match can increase the weight of an existing counter.
    NO_SANITIZE_UNSIGNED_OVERFLOW
    void merge(const Self & rhs)
    {
        if (rhs.empty())
            return;

        const size_t left_size = size();
        if (!left_size)
            resize(rhs.capacity());

        if (!large && rhs.large)
            promote(left_size + rhs.size());

        const UInt64 m1 = maxAlpha();
        const UInt64 m2 = rhs.maxAlpha();
        if (large)
        {
            /// Let `append` grow the list geometrically. Reserving the sum on each merge
            /// would copy the entire list for every new key in a series of small merges.
            if (rhs.large && !rhs.large->alpha.empty() && alphaSize() == rhs.large->alpha.size())
                ensureAlpha();
            if (m2)
                for (auto & counter : large->counters)
                {
                    counter.count += m2;
                    counter.error += m2;
                }
        }

        for (size_t i = 0; i < rhs.size(); ++i)
        {
            /// Overlapping keys can keep the merged state compact. If a new key does not fit,
            /// promote the counters so far and process that same key with the index.
            if (!large && !compact.insert(rhs.compact.keyAt(i), rhs.compact.countAt(i), compact_size, left_size))
                promote(left_size + rhs.size());

            if (large)
            {
                const Counter source = rhs.large ? rhs.large->counters[i] : Counter(rhs.compact.keyAt(i), rhs.compact.countAt(i));
                const size_t hash = rhs.large ? source.hash : fingerprint(source.key);
                const auto lookup = large->find(source.key, hash);
                if (auto * current = lookup.counter; current && current < large->counters.data() + left_size)
                {
                    current->count += source.count - m2;
                    current->error += source.error - m2;
                }
                else
                    large->append(source.key, source.count + m1, source.error + m1, hash, lookup.empty_slot);
            }

            if constexpr (is_string)
                if (!left_size)
                    fiu_do_on(FailPoints::space_saving_copy_arena_throw, {
                        throw Exception(ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Injected fault in SpaceSaving copy");
                    });
        }

        if (rhs.large && !rhs.large->alpha.empty() && alphaSize() == rhs.large->alpha.size())
            for (size_t i = 0; i < large->alpha.size(); ++i)
                large->alpha[i] = left_size ? std::min(large->alpha[i] + rhs.large->alpha[i], MAX_ALPHA_VALUE) : rhs.large->alpha[i];
        if (size() >= targetCapacity())
            truncate();
    }

    /// Use the key, count and error in the callback. Call `topK` for results with a full hash.
    template <typename Callback>
    void forEachTopK(size_t k, Callback && callback) const
    {
        Scratch list;
        copyCounters(list);
        const size_t return_size = std::min(list.size(), k);
        ::partial_sort(list.begin(), list.begin() + return_size, list.end(), [](const auto & l, const auto & r) { return l > r; });
        for (size_t i = 0; i < return_size; ++i)
            callback(list[i]);
    }

    [[nodiscard]] std::vector<Counter> topK(size_t k) const
    {
        std::vector<Counter> result;
        result.reserve(std::min(size(), k));
        forEachTopK(
            k, [&](const Counter & counter) { result.emplace_back(counter.key, counter.count, counter.error, Hash{}(counter.key)); });
        return result;
    }

    void write(WriteBuffer & wb) const
    {
        Scratch list;
        copyCounters(list);
        const size_t return_size = std::min(list.size(), capacity());
        /// Break ties by key bytes so every host writes the same state.
        ::partial_sort(
            list.begin(),
            list.begin() + return_size,
            list.end(),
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
        for (size_t i = 0; i < return_size; ++i)
            list[i].write(wb);

        writeVarUInt(alphaSize(), wb);
        if (large && !large->alpha.empty())
        {
            for (auto alpha : large->alpha)
                writeVarUInt(alpha, wb);
        }
        else
        {
            /// Each zero takes one byte in the existing `VarUInt` encoding.
            static constexpr char zeros[256]{};
            for (size_t left = alphaSize(); left > 0;)
            {
                const size_t n = std::min(left, sizeof(zeros));
                wb.write(zeros, n);
                left -= n;
            }
        }
    }

    void read(ReadBuffer & rb, size_t capacity_)
    {
        size_t count = 0;
        readVarUInt(count, rb);
        if (count > capacity_)
            throw Exception(
                ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Found too large when reading counters (Passed: {}. Maximum: {})", count, capacity_);

        if (count)
        {
            resize(capacity_);
            /// The stream may end early. Reserve only the first index block until we read the keys.
            if (!large && count > Compact::max_size)
                promote(min_target_capacity);
        }

        for (size_t i = 0; i < count; ++i)
        {
            String bytes;
            Counter counter;
            if constexpr (is_string)
            {
                readBinary(bytes, rb);
                counter.key = bytes;
            }
            else
                readBinaryLittleEndian(counter.key, rb);
            readVarUInt(counter.count, rb);
            readVarUInt(counter.error, rb);

            /// Preserve duplicate entries and their order when reading old states.
            if (!large && !counter.error && compact.insert(counter.key, counter.count, compact_size, 0))
                continue;
            if (!large)
                promote(compact_size + 1);
            large->append(counter.key, counter.count, counter.error, fingerprint(counter.key));
        }

        size_t alpha_size = 0;
        readVarUInt(alpha_size, rb);
        if (count && alpha_size < alphaSize())
            throw Exception(
                ErrorCodes::SIZES_OF_ARRAYS_DONT_MATCH,
                "Found incorrect alpha vector size (Passed: {}. Expected: {})",
                alpha_size,
                alphaSize());

        /// Empty states can have any alpha size. Older writers sometimes appended a second map.
        /// Its hash mask differs from ours, so consume the excess map without applying it.
        const bool use_alpha = count && alpha_size == alphaSize();
        for (size_t i = 0; i < alpha_size; ++i)
        {
            UInt64 alpha = 0;
            readVarUInt(alpha, rb);
            if (use_alpha && alpha)
            {
                if (!large)
                    promote(compact_size + 1);
                ensureAlpha();
                large->alpha[i] = alpha;
            }
        }

        if (count && size() >= targetCapacity())
            truncate();
    }
};

}
