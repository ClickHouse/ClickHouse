#pragma once

#include <Interpreters/RowRefs.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <atomic>
#include <ranges>

namespace DB
{
namespace JoinStuff
{

/// Indexed by hash table cell or by stored block and row. The build does not mark any flags.
class JoinUsedFlags
{
public:
    /// Cell layout: `row_offsets` is empty, and `offsetFlags` indexes the flags by `FindResult` offset.
    /// Row layout: the flag of row `r` of block `b` is `per_offset_flags[row_offsets[b] + r]`, and `offsetFlags` is null.
    VectorWithMemoryTracking<UInt8> per_offset_flags;
    VectorWithMemoryTracking<size_t> row_offsets;

    UInt8 * offsetFlags() { return row_offsets.empty() ? per_offset_flags.data() : nullptr; }

    /// Null in the cell layout.
    [[nodiscard]] const size_t * rowOffsets() const { return row_offsets.empty() ? nullptr : row_offsets.data(); }

    /// `word` is the match word of a unique key: the ref of its only row.
    static size_t offsetOfRow(const size_t * offsets, UInt64 word)
    {
        chassert(refWordIsInline(word));
        return offsets[refWordBlockNo(word)] + refWordRowNo(word);
    }

    /// Could be set simultaneously from different threads.
    static void setUsedAt(UInt8 * flags, size_t offset)
    {
        std::atomic_ref<UInt8> flag(flags[offset]);
        if (!flag.load(std::memory_order_relaxed))
            flag.store(1, std::memory_order_relaxed);
    }

    static bool setUsedOnceAt(UInt8 * flags, size_t offset)
    {
        std::atomic_ref<UInt8> flag(flags[offset]);
        /// fast check to prevent heavy CAS with seq_cst order
        if (flag.load(std::memory_order_relaxed))
            return false;
        UInt8 expected = 0;
        return flag.compare_exchange_strong(expected, 1);
    }

    bool need_flags{};

    /// Call after the blocks are numbered and before the probe.
    void reinitPerRowFlags(const std::ranges::sized_range auto & rows_per_block)
    {
        need_flags = true;
        row_offsets.clear();
        row_offsets.reserve(std::ranges::size(rows_per_block) + 1);
        row_offsets.push_back(0);
        for (size_t rows : rows_per_block)
            row_offsets.push_back(row_offsets.back() + rows);
        per_offset_flags.assign(row_offsets.back(), 0);
    }

    [[nodiscard]] bool getUsedSafe(size_t i) const
    {
        return std::atomic_ref<UInt8>(const_cast<UInt8 &>(per_offset_flags[i])).load() != 0;
    }

    [[nodiscard]] bool getUsedSafe(UInt32 block_no, size_t row_idx) const
    {
        return row_offsets.empty() ? !need_flags : getUsedSafe(row_offsets[block_no] + row_idx);
    }

    template <bool use_flags>
    void setUsed(UInt32 block_no, size_t row_num)
    {
        if constexpr (use_flags)
            setUsedAt(per_offset_flags.data(), row_offsets[block_no] + row_num);
    }

    template <bool use_flags>
    bool setUsedOnce(UInt32 block_no, size_t row_num)
    {
        if constexpr (use_flags)
            return setUsedOnceAt(per_offset_flags.data(), row_offsets[block_no] + row_num);
        return true;
    }
};

}
}
