#pragma once

#include <algorithm>
#include <atomic>
#include <cstring>
#include <limits>
#include <span>
#include <string_view>

#include <base/arithmeticOverflow.h>
#include <base/defines.h>
#include <base/memcmpSmall.h>
#include <base/types.h>
#include <base/unaligned.h>
#include <Common/PODArray.h>
#include <Interpreters/AdaptiveAggregation/StagedRecords.h>

namespace DB
{

/// One generation of the table shared by producers of an adaptive aggregation. A slot keeps one
/// identity until the table retires. Its ranks can improve and its count can grow, but a lookup
/// never replaces a key. Exhausting the probe or memory budget leaves a record to its own writer.
class AdaptiveSharedTable
{
public:
    static constexpr UInt32 skip = std::numeric_limits<UInt32>::max();

    /// The sample chooses the representation, but every lookup checks the actual key. Center the
    /// sample in the available range so that keys just outside either end fit too.
    struct KeyRange
    {
        UInt64 low = std::numeric_limits<UInt64>::max();
        UInt64 high = 0;

        void extend(const KeyRange & other)
        {
            low = std::min(low, other.low);
            high = std::max(high, other.high);
        }

        [[nodiscard]] bool fits(UInt64 size) const { return low <= high && high - low < size; }

        [[nodiscard]] UInt64 base(UInt64 size) const
        {
            chassert(fits(size));
            const auto margin = (size - 1 - (high - low)) / 2;
            return std::min(low - std::min(low, margin), std::numeric_limits<UInt64>::max() - (size - 1));
        }
    };

    /// A sample stores a digest in one word. The active table stores exact keys and, when required,
    /// the arguments that have to repeat with a key.
    struct Layout
    {
        size_t capacity;
        size_t width;
        size_t groups;
        bool counts;
        bool compares;

        [[nodiscard]] bool needsKeyBytes() const { return width > sizeof(UInt64) || compares; }
    };

    enum class Storage : UInt8
    {
        Word,
        Dense,
        PackedCount,
        Wide,
        Indirect,
    };

    const size_t capacity;
    const Storage storage;

    AdaptiveSharedTable(const Layout & layout, const KeyRange & range)
        : capacity(layout.capacity)
        , storage(chooseStorage(layout, range))
        , width(layout.width)
        , groups(layout.groups)
    {
        if (groups)
            ranks.resize(capacity * groups);
        if (storage == Storage::Dense)
        {
            base = range.base(capacity);
            if (!layout.counts)
                cells.resize(capacity / 64);
        }
        else if (storage == Storage::Wide)
        {
            states.resize(capacity);
            identities.resize(capacity * width);
        }
        else
        {
            cells.resize(capacity);
            if (storage != Storage::Indirect)
                fingerprints.resize(capacity);
        }
        if (layout.counts)
        {
            if (storage == Storage::PackedCount)
                base = range.base(packed_key_capacity);
            else
                counters.resize(capacity);
            targets.resize(capacity);
        }
        if (storage == Storage::Indirect)
            identities.resize(identity_bytes);
    }

    /// The exact identity of a record is its key and the tuple of arguments that must repeat. Every
    /// component of the tuple has a fixed size or a self-delimiting serialization. The key has one
    /// width for the aggregation.
    struct Identity
    {
        std::string_view key;
        std::string_view arguments;

        [[nodiscard]] bool matches(const char * from) const
        {
            /// A wide key occupies whole 16-byte words. Read exactly its bytes because another
            /// producer can still be filling the adjacent identity.
            if (key.size() % 16 == 0)
            {
                if (memcmpSmallMultipleOf16(key.data(), from, key.size()))
                    return false;
            }
            else if (key != std::string_view(from, key.size()))
                return false;
            from += key.size();
            const size_t bytes = unalignedLoad<size_t>(from);
            return bytes == arguments.size() && (!bytes || memcmp(arguments.data(), from + sizeof(size_t), bytes) == 0);
        }

        [[nodiscard]] size_t size() const { return key.size() + sizeof(size_t) + arguments.size(); }

        void write(char * to) const
        {
            memcpy(to, key.data(), key.size());
            to += key.size();
            unalignedStore<size_t>(to, arguments.size());
            if (!arguments.empty())
                memcpy(to + sizeof(size_t), arguments.data(), arguments.size());
        }
    };

    struct Lookup
    {
        UInt32 slot = skip;
        bool found = false;

        /// A dense or packed count can update the cell it matched without loading it again.
        UInt64 word = 0;
    };

    template <Storage layout, bool counts, bool orders>
    ALWAYS_INLINE void prefetch(UInt64 hash)
    {
        const size_t home = hash & (capacity - 1);
        if constexpr (layout == Storage::Wide)
        {
            __builtin_prefetch(states.data() + home);
            __builtin_prefetch(identities.data() + home * width);
        }
        else
            __builtin_prefetch(cells.data() + home, layout == Storage::PackedCount);
        if constexpr (counts && layout != Storage::PackedCount)
            __builtin_prefetch(counters.data() + home, 1);
        if constexpr (orders)
            __builtin_prefetch(ranks.data() + groups * home);
    }

    /// Only the later comparison needs an acquire.
    ALWAYS_INLINE void prefetchIdentity(UInt64 hash)
    {
        const size_t slot = hash & (capacity - 1);
        const auto offset = std::atomic_ref<UInt64>(cells[slot]).load(std::memory_order_relaxed);
        __builtin_prefetch(identities.data() + offset);
    }

    /// Zero marks an empty word. A packed cell uses a nonzero offset code, so its interval
    /// can include the key zero.
    template <Storage layout>
    ALWAYS_INLINE Lookup findOrInsert(UInt64 hash, UInt64 key, bool require_repeat = true)
    {
        static_assert(layout == Storage::Word || layout == Storage::PackedCount);
        UInt64 code = key;
        if constexpr (layout == Storage::PackedCount)
        {
            const UInt64 offset = common::subIgnoreOverflow(key, base);
            if (offset >= packed_key_capacity)
                return {skip, false};
            code = (offset + 1) << count_bits;
        }
        else if (!key)
            return {skip, false};

        return probe<layout>(
            hash,
            [&] { return (require_repeat && !seenBefore(hash)) ? 0 : code; },
            [code](UInt64 stored)
            {
                if constexpr (layout == Storage::PackedCount)
                    return (stored & ~UInt64{staged_multiplicity_max}) == code;
                else
                    return stored == code;
            });
    }

    /// Allocates the identity only when an empty cell can take it. The caller reuses the same
    /// block for consecutive insertions in a batch.
    ALWAYS_INLINE Lookup findOrInsert(UInt64 hash, const Identity & identity, std::span<char> & block)
    {
        return probe<Storage::Indirect>(
            hash,
            [&] { return save(identity, block); },
            [&](UInt64 offset) { return identity.matches(identities.data() + offset); });
    }

    /// A dense key identifies its slot by offset. The first producer claims the slot and writes the
    /// record. A count acts as its own presence bit. Mark it full until the writer publishes the real
    /// count, so concurrent producers keep their own records in the meantime.
    template <bool counts>
    ALWAYS_INLINE Lookup findOrInsertDense(UInt64 key)
    {
        const UInt64 offset = common::subIgnoreOverflow(key, base);
        if (offset >= capacity)
            return {};
        if constexpr (counts)
        {
            std::atomic_ref<UInt8> counter(counters[offset]);
            UInt8 value = counter.load(std::memory_order_relaxed);
            const bool found = value != 0
                || !counter.compare_exchange_strong(value, staged_multiplicity_max, std::memory_order_relaxed);
            return {static_cast<UInt32>(offset), found, value};
        }
        const UInt64 bit = UInt64{1} << (offset % 64);
        std::atomic_ref<UInt64> word(cells[offset / 64]);
        const bool found = (word.load(std::memory_order_relaxed) & bit) || (word.fetch_or(bit, std::memory_order_relaxed) & bit);
        return {static_cast<UInt32>(offset), found};
    }

    /// A producer owns the bytes of a wide key until it publishes them. Other producers can
    /// write an extra record instead of waiting for the copy to finish.
    ALWAYS_INLINE Lookup findOrInsert(UInt64 hash, const char * key)
    {
        chassert(width == sizeof(UInt128) || width == sizeof(UInt256));
        enum : UInt8 { Empty, Writing, Ready };
        for (size_t i = 0; i < max_probes; ++i)
        {
            const auto slot = static_cast<UInt32>(common::addIgnoreOverflow(hash, i) & (capacity - 1));
            std::atomic_ref<UInt8> state(states[slot]);
            UInt8 value = state.load(std::memory_order_acquire);
            char * stored = identities.data() + slot * width;
            if (value == Empty && state.compare_exchange_strong(value, Writing, std::memory_order_acq_rel))
            {
                memcpy(stored, key, width);
                state.store(Ready, std::memory_order_release);
                return {slot, false};
            }
            if (value == Writing)
                return {skip, false};
            if (!memcmpSmallMultipleOf16(key, stored, width))
                return {slot, true};
        }
        return {skip, false};
    }

    /// Every stored rank comes from a record that goes to the merge. Two producers can improve the
    /// same rank concurrently and both keep their records. Even the lower rank still proves that a
    /// later row below it cannot win.
    ALWAYS_INLINE bool improveRank(UInt32 slot, size_t group, Int64 rank)
    {
        /// Flipping the sign bit makes zero the lowest possible rank in the zero-filled array.
        const UInt64 candidate = static_cast<UInt64>(rank) ^ (1ULL << 63);
        std::atomic_ref<UInt64> best(ranks[groups * slot + group]);
        if (candidate <= best.load(std::memory_order_relaxed))
            return false;
        best.store(candidate, std::memory_order_relaxed);
        return true;
    }

    /// Only the first writer of an identity supplies a count. Until it publishes that count,
    /// racing records go to their own buffers. A full counter also leaves further records alone.
    template <Storage layout>
    ALWAYS_INLINE bool addCount(Lookup lookup, UInt32 rows)
    {
        if constexpr (layout == Storage::PackedCount)
        {
            /// A carry into the key would corrupt it. Check that the entire count fits before adding it.
            const auto count = static_cast<UInt8>(lookup.word);
            return count && stagedMultiplicityTakes(count, rows)
                && std::atomic_ref<UInt64>(cells[lookup.slot]).compare_exchange_strong(
                    lookup.word, lookup.word + rows, std::memory_order_relaxed);
        }

        std::atomic_ref<UInt8> counter(counters[lookup.slot]);
        UInt8 count = layout == Storage::Dense ? static_cast<UInt8>(lookup.word) : counter.load(std::memory_order_relaxed);
        return count && stagedMultiplicityTakes(count, rows)
            && counter.compare_exchange_strong(count, static_cast<UInt8>(count + rows), std::memory_order_relaxed);
    }

    void publish(UInt32 slot, char * target)
    {
        targets[slot] = target;
        const auto count = readStagedMultiplicity(target);
        if (storage == Storage::PackedCount)
            std::atomic_ref<UInt64>(cells[slot]).fetch_or(count, std::memory_order_relaxed);
        else
            std::atomic_ref<UInt8>(counters[slot]).store(static_cast<UInt8>(count), std::memory_order_relaxed);
    }

    void flush()
    {
        for (size_t i = 0; i < targets.size(); ++i)
            if (targets[i])
            {
                const auto count = storage == Storage::PackedCount ? static_cast<UInt8>(cells[i]) : counters[i];
                writeStagedMultiplicity(targets[i], count);
            }
    }

private:
    static constexpr size_t max_probes = 12;
    static constexpr size_t identity_bytes = 16 << 20;

    /// A packed cell has a nonzero key code above the low count byte. An empty cell is zero.
    static constexpr size_t count_bits = std::numeric_limits<UInt8>::digits;
    static constexpr UInt64 packed_key_capacity = std::numeric_limits<UInt64>::max() >> count_bits;

    static Storage chooseStorage(const Layout & layout, const KeyRange & range)
    {
        if (layout.needsKeyBytes())
        {
            /// A fixed stride saves the dependent lookup of the key's address. Keep the same memory
            /// budget when a large table cannot give every slot its own copy of a wide key.
            if (!layout.compares && layout.width * layout.capacity <= identity_bytes)
                return Storage::Wide;
            return Storage::Indirect;
        }
        if (range.fits(layout.capacity))
            return Storage::Dense;
        if (layout.counts && !layout.groups && range.fits(packed_key_capacity))
            return Storage::PackedCount;
        return Storage::Word;
    }

    /// A sparse key competes for a slot only after a probable repeat across producers. An unrelated
    /// key can overwrite the hint or match it by chance. Only an exact key match can skip a record.
    ALWAYS_INLINE bool seenBefore(UInt64 hash)
    {
        /// The low bits select the slot. Use the high byte of the routing hash and reserve zero for empty.
        const auto fingerprint = std::max<UInt8>(1, static_cast<UInt8>(hash >> 24));
        std::atomic_ref<UInt8> previous(fingerprints[hash & (capacity - 1)]);
        if (previous.load(std::memory_order_relaxed) == fingerprint)
            return true;
        previous.store(fingerprint, std::memory_order_relaxed);
        return false;
    }

    /// An indirect cell publishes the bytes behind its offset. A word holds the key itself,
    /// so no other memory needs to become visible when the cell changes.
    template <Storage layout, typename MakeCode, typename Matches>
    ALWAYS_INLINE Lookup probe(UInt64 hash, MakeCode make_code, Matches matches)
    {
        constexpr bool indirect = layout == Storage::Indirect;
        for (size_t i = 0; i < max_probes; ++i)
        {
            const auto slot = static_cast<UInt32>(common::addIgnoreOverflow(hash, i) & (capacity - 1));
            std::atomic_ref<UInt64> cell(cells[slot]);
            auto stored = cell.load(indirect ? std::memory_order_acquire : std::memory_order_relaxed);
            if (!stored)
            {
                const auto code = make_code();
                if (!code)
                    return {skip, false};
                if (cell.compare_exchange_strong(stored, code, indirect ? std::memory_order_acq_rel : std::memory_order_relaxed))
                    return {slot, false};
            }
            if (matches(stored))
                return {slot, true, stored};
        }
        return {skip, false};
    }

    /// A producer reserves space for several identities at once. Running out of space or probes
    /// leaves a record to the ordinary writer.
    UInt64 save(const Identity & identity, std::span<char> & block)
    {
        const size_t bytes = identity.size();
        if (bytes > block.size())
        {
            if (bytes > identities.size() || next.load(std::memory_order_relaxed) >= identities.size())
                return 0;
            const size_t allocation = std::max<size_t>(bytes, 4096);
            const size_t pos = next.fetch_add(allocation, std::memory_order_relaxed);
            if (pos + allocation > identities.size())
                return 0;
            block = {identities.data() + pos, allocation};
        }
        char * to = block.data();
        block = block.subspan(bytes);
        identity.write(to);
        return static_cast<UInt64>(to - identities.data());
    }

    template <typename T>
    using Array = PODArray<T, 4096, Allocator<true>>;

    const size_t width;
    const size_t groups;
    UInt64 base = 0;
    Array<UInt64> cells;
    Array<UInt8> states;
    Array<UInt64> ranks;
    Array<UInt8> counters;
    Array<char *> targets;
    PODArray<char> identities;
    Array<UInt8> fingerprints;
    std::atomic<size_t> next{1};
};

}
