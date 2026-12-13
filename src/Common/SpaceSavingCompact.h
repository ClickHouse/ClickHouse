#pragma once

#include <base/StringViewHash.h>
#include <base/arithmeticOverflow.h>
#include <Common/AllocatorWithMemoryTracking.h>
#include <Common/CacheLine.h>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashTable.h>
#include <Common/HashTable/Prefetching.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <limits>
#include <memory>
#include <string_view>
#include <type_traits>

namespace DB
{

/// Exact counters before the first eviction. Each group holds four keys for a single scan.
/// Strings use offsets into a shared buffer. Only a tag match requires a byte comparison.
template <typename Key>
class SpaceSavingCompact
{
    static constexpr bool is_string = std::is_same_v<Key, std::string_view>;
    /// Four 32-bit tags fit in one 128-bit vector.
    static constexpr size_t width = 4;
    static constexpr size_t inline_bytes = width * sizeof(UInt64);
    using Tag = std::conditional_t<is_string, UInt32, Key>;

    struct Empty
    {
    };

    struct Group
    {
        std::array<Tag, width> tags{};
        std::array<UInt64, width> counts{};

        /// Compare all lanes, including the initialized lanes after the last key.
        [[nodiscard]] ALWAYS_INLINE UInt64 matchMask(const Tag & tag) const
        {
            UInt64 mask = 0;
            for (size_t lane = 0; lane < width; ++lane)
                mask |= static_cast<UInt64>(bitEquals(tags[lane], tag)) << lane;
            return mask;
        }
    };

    struct InlineStrings
    {
        static_assert(inline_bytes <= std::numeric_limits<UInt8>::max());
        std::array<UInt8, width> ends{};
        std::array<char, inline_bytes> bytes{};
    };

    /// Keep offsets small and limit the bytes that each doubling of the group array must copy.
    using Offset = UInt16;
    struct alignas(Group) Block
    {
        UInt32 groups;
        UInt32 bytes;

        [[nodiscard]] size_t allocationSize() const
        {
            constexpr size_t offsets = is_string ? width * sizeof(Offset) : 0;
            return sizeof(Block) + groups * (sizeof(Group) + offsets) + bytes;
        }

        Group * data() { return reinterpret_cast<Group *>(this + 1); }
        Offset * ends()
        requires is_string
        {
            return reinterpret_cast<Offset *>(data() + groups);
        }
        char * strings()
        requires is_string
        {
            return reinterpret_cast<char *>(ends() + groups * width);
        }
    };

    struct FreeBlock
    {
        void operator()(Block * ptr) const noexcept { deallocateWithMemoryTracking(ptr, ptr->allocationSize()); }
    };

    static_assert(std::is_trivially_destructible_v<Group> && std::is_nothrow_default_constructible_v<Group>);

    std::unique_ptr<Block, FreeBlock> block;
    Group first;
    [[no_unique_address]] std::conditional_t<is_string, InlineStrings, Empty> local;

    [[nodiscard]] const Group * data() const { return block ? block->data() : &first; }
    [[nodiscard]] const char * strings() const
    requires is_string
    {
        return block ? block->strings() : local.bytes.data();
    }

    [[nodiscard]] size_t end(size_t i) const
    requires is_string
    {
        return block ? block->ends()[i] : local.ends[i];
    }

    /// Strings can share a tag. Check the full key in `findMatch` before updating a count.
    static ALWAYS_INLINE Tag tagFor(const Key & key)
    {
        if constexpr (!is_string)
            return key;
        else
        {
            UInt32 head = 0;
            UInt32 tail = 0;
            if (key.size() >= sizeof(UInt32))
            {
                head = unalignedLoad<UInt32>(key.data());
                tail = unalignedLoad<UInt32>(key.data() + key.size() - sizeof(UInt32));
            }
            else if (!key.empty())
            {
                /// For one to three bytes these positions cover the whole key.
                head = static_cast<UInt8>(key.front());
                tail = (static_cast<UInt32>(static_cast<UInt8>(key[key.size() / 2])) << 8) | static_cast<UInt8>(key.back());
            }
            return static_cast<UInt32>(intHashCRC32((static_cast<UInt64>(head) << 32) | tail)) ^ static_cast<UInt32>(key.size());
        }
    }

    [[nodiscard]] ALWAYS_INLINE size_t findMatch(const Key & key, UInt64 mask, size_t size) const
    {
        mask &= (UInt64{1} << size) - 1;
        while (mask)
        {
            const size_t i = std::countr_zero(mask);
            if constexpr (!is_string)
                return i;
            /// Use the overload from `StringViewHash.h` so short matches use `memequalWide`.
            else if (::operator==(keyAt(i), key))
                return i;
            mask &= mask - 1;
        }
        return size;
    }

    [[nodiscard]] ALWAYS_INLINE UInt64 * findCount(const Key & key, const Tag & tag, size_t size)
    {
        /// The inline group has a fixed width. Check it without a loop over groups or a heap lookup.
        if (likely(!block))
        {
            const size_t pos = findMatch(key, first.matchMask(tag), size);
            return pos == size ? nullptr : &first.counts[pos];
        }

        Group * groups = block->data();
        UInt64 mask = 0;
        for (size_t base = 0; base < size; base += width)
            mask |= groups[base / width].matchMask(tag) << base;

        const size_t pos = findMatch(key, mask, size);
        return pos == size ? nullptr : &groups[pos / width].counts[pos % width];
    }

    NO_INLINE void grow(size_t size, size_t required_bytes)
    {
        const UInt32 groups = std::bit_ceil(static_cast<UInt32>(size / width + 1));
        const UInt32 bytes = std::bit_ceil(static_cast<UInt32>(std::max(required_bytes, is_string ? inline_bytes : 0)));
        Block layout{groups, is_string ? bytes : 0};
        constexpr size_t alignment = alignof(Block) > alignof(std::max_align_t) ? alignof(Block) : 0;
        void * storage = allocateWithMemoryTracking(layout.allocationSize(), alignment);
        auto * next = new (storage) Block(layout);
        std::uninitialized_value_construct_n(next->data(), groups);
        std::copy_n(data(), (size + width - 1) / width, next->data());
        if constexpr (is_string)
        {
            if (block)
                std::copy_n(block->ends(), size, next->ends());
            else
                std::copy_n(local.ends.begin(), size, next->ends());
            memcpy(next->strings(), strings(), bytesUsed(size));
        }
        block.reset(next);
    }

public:
    static constexpr size_t inline_capacity = width;

    /// Leave one bit unused so the scan can shift by the number of keys.
    static constexpr size_t max_size = std::numeric_limits<UInt64>::digits - 1;
    static constexpr size_t max_bytes = std::numeric_limits<Offset>::max();

    void clear() { block.reset(); }

    void prefetch() const
    {
        if (!block)
            return;
        prefetchAddress(block.get());
        /// Every string block holds at least one group, its offsets and the inline byte budget.
        if constexpr (is_string && sizeof(Block) + sizeof(Group) + width * sizeof(Offset) + inline_bytes > CH_CACHE_LINE_SIZE)
            prefetchAddress(reinterpret_cast<const char *>(block.get()) + CH_CACHE_LINE_SIZE);
    }

    [[nodiscard]] size_t bytesUsed(size_t size) const
    {
        if constexpr (is_string)
            return size ? end(size - 1) : 0;
        return 0;
    }

    [[nodiscard]] Key keyAt(size_t i) const
    {
        if constexpr (is_string)
        {
            const size_t begin = i ? end(i - 1) : 0;
            return {strings() + begin, end(i) - begin};
        }
        else
            return data()[i / width].tags[i % width];
    }

    [[nodiscard]] UInt64 countAt(size_t i) const { return data()[i / width].counts[i % width]; }

    /// During a merge, match only keys that were present before the merge began.
    ALWAYS_INLINE bool insert(const Key & key, UInt64 increment, UInt8 & size, size_t search_size)
    {
        const auto tag = tagFor(key);
        if (auto * count = findCount(key, tag, search_size))
        {
            *count = common::addIgnoreOverflow(*count, increment);
            return true;
        }

        if (size == max_size)
            return false;
        size_t bytes = 0;
        if constexpr (is_string)
        {
            bytes = bytesUsed(size);
            if (key.size() > max_bytes - bytes)
                return false;
            bytes += key.size();
        }

        const size_t slots = block ? block->groups * width : width;
        if (unlikely(size == slots || bytes > (block ? block->bytes : inline_bytes)))
            grow(size, bytes);

        auto & group = (block ? block->data() : &first)[size / width];
        const size_t lane = size % width;
        group.tags[lane] = tag;
        group.counts[lane] = increment;
        if constexpr (is_string)
        {
            char * dest = block ? block->strings() : local.bytes.data();
            if (!key.empty())
                memcpy(dest + (bytes - key.size()), key.data(), key.size());
            if (block)
                block->ends()[size] = static_cast<Offset>(bytes);
            else
                local.ends[size] = static_cast<UInt8>(bytes);
        }
        ++size;
        return true;
    }
};

}
