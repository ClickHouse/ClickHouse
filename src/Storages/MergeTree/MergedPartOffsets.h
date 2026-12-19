#pragma once

#include <algorithm>
#include <memory>
#include <optional>
#include <span>
#include <vector>

#include <base/arithmeticOverflow.h>
#include <base/types.h>
#include <Common/Allocator.h>
#include <Common/Arena.h>
#include <Common/BitHelpers.h>
#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
}

/// Stores _part_offset mapping in a memory-efficient format.
/// When parts merge, source rows may scatter into the destination,
/// but their relative ordering is preserved:
///
/// Part A:              part B:             After merge (alternating):
/// row | _part_offset   row | _part_offset  row from | original_offset | new_offset
/// A0  | 0              B0  | 0                A0    | 0               | 0
/// A1  | 1              B1  | 1                B0    | 0               | 1
/// A2  | 2              B2  | 2                A1    | 1               | 2
///                                             B1    | 1               | 3
///                                             A2    | 2               | 4
///                                             B2    | 2               | 5
///
/// Part A mapping: 0→0, 1→2, 2→4 (still monotonically increasing)
/// Part B mapping: 0→1, 1→3, 2→5 (still monotonically increasing)
///
/// Uses fixed-size pages for efficient random access.
class PackedPartOffsets
{
private:
    /// Represents a compressed page of monotonically increasing _part_offset values.
    /// A run page holds min_val + i * step and packs nothing. Other pages use Frame-of-Reference encoding:
    /// they store the minimum value and the differences from it, each in a fixed number of bits
    /// determined by the range of values.
    struct Page
    {
    public:
        /// Run page: min_val, step and num_vals describe it fully, nothing is packed
        Page(UInt64 min_val_, UInt64 step_, size_t num_vals_)
            : num_vals(num_vals_)
            , min_val(min_val_)
            , step(step_)
            , bits_per_val(0)
            , compressed_data(nullptr)
        {
        }

        /// @param vals Vector of monotonic increasing _part_offset values
        /// @param bits_per_val_ Number of bits used to represent each value
        /// @param compressed_data_ Pre-allocated memory to store compressed values into 64-bit words
        Page(const PODArray<UInt64> & vals, size_t bits_per_val_, UInt64 * compressed_data_)
            : num_vals(vals.size())
            , min_val(vals.front())
            , step(0)
            , bits_per_val(bits_per_val_)
            , compressed_data(compressed_data_)
        {
            size_t pos = 0;
            size_t offset = 0;

            // Skip first value (minimum value) and compress subsequent values
            for (size_t i = 1; i < num_vals; ++i)
            {
                auto val = vals[i] - min_val;

                // Pack value into compressed storage
                if (offset == 0)
                {
                    compressed_data[pos] = val;
                }
                else
                {
                    compressed_data[pos] |= val << offset;

                    // Handle overflow to next 64-bit word
                    if (offset + bits_per_val > 64)
                        compressed_data[pos + 1] = val >> (64 - offset);
                }

                // Update position and offset
                offset += bits_per_val;
                if (offset >= 64)
                {
                    ++pos;
                    offset -= 64;
                }
            }
        }

        /// Retrieves a value from the compressed page
        UInt64 operator[](size_t i) const
        {
            chassert(i < num_vals);

            // Nothing is packed for a run page, and min_val is also the first value of a packed page, whose step is 0
            if (bits_per_val == 0 || i == 0)
                return min_val + i * step;

            // Calculate bit position and decode compressed value
            size_t bits = (i - 1) * bits_per_val;
            size_t pos = bits / 64;
            size_t offset = bits % 64;

            UInt64 value = compressed_data[pos] >> offset;

            // Handle value spanning multiple 64-bit words
            if (offset + bits_per_val > 64)
                value |= compressed_data[pos + 1] << (64 - offset);

            return min_val + (value & maskLowBits<UInt64>(static_cast<unsigned char>(bits_per_val)));
        }

        size_t num_vals;
        UInt64 min_val;
        UInt64 step;
        size_t bits_per_val;
        UInt64 * compressed_data;
    };

    static constexpr UInt8 PACKED_PAGE_SIZE_DEGREE = 10;
    static constexpr size_t PACKED_PAGE_SIZE = 1 << PACKED_PAGE_SIZE_DEGREE;
    static constexpr size_t PACKED_PAGE_MASK = PACKED_PAGE_SIZE - 1;

    PODArray<Page> pages;
    PODArray<UInt64> current_page_values;
    Arena arena;
    size_t num_values = 0;
    bool allow_repeated_values = false;
    /// The i-th value is the first value plus i, across all pages.
    bool is_contiguous = true;

public:
    /// Allows a value equal to the previous one, which the mapping with dropped rows inserts (see MergedPartOffsetsWithDrops).
    void allowRepeatedValues() { allow_repeated_values = true; }

    /// @param val The value to insert (must be greater than all previously inserted values, or equal if repeated values are allowed)
    void insert(UInt64 val)
    {
        if (current_page_values.size() >= PACKED_PAGE_SIZE)
            flush();

        chassert(current_page_values.empty() || current_page_values.back() < val || (allow_repeated_values && current_page_values.back() == val));
        current_page_values.push_back(val);
        ++num_values;
    }

    /// Number of inserted values.
    [[nodiscard]] size_t size() const { return num_values; }

    /// Compresses and finalizes the current page of values.
    /// Called automatically when a page is full or at the end to finalize the structure.
    void flush()
    {
        if (current_page_values.empty())
            return;

        const size_t num_page_values = current_page_values.size();
        const UInt64 first_value = current_page_values.front();
        const UInt64 range = current_page_values.back() - first_value;

        /// A merge that does not interleave this part's rows - parts covering disjoint ranges of the sorting key,
        /// or a table without one - inserts runs with step 1. Its surviving and dropped rows in
        /// MergedPartOffsetsWithDrops give steps 2 and 0, and parts merged row by row give the number of parts.
        if (num_page_values == 1 || range % (num_page_values - 1) == 0)
        {
            const UInt64 step = num_page_values == 1 ? 0 : range / (num_page_values - 1);
            UInt64 expected_value = first_value;
            bool is_run = true;
            for (UInt64 value : current_page_values)
            {
                is_run &= value == expected_value;
                expected_value += step;
            }

            if (is_run)
            {
                /// Only the last page can be incomplete, so pages.size() * PACKED_PAGE_SIZE values precede this one.
                if ((step != 1 && num_page_values != 1)
                    || (!pages.empty() && first_value != pages.front().min_val + (pages.size() * PACKED_PAGE_SIZE)))
                    is_contiguous = false;

                pages.emplace_back(first_value, step, num_page_values);
                current_page_values.clear();
                return;
            }
        }

        is_contiguous = false;

        /// A page that repeats a single value is a run with step 0, so the range of a packed page is not 0.
        chassert(range > 0);
        size_t bits_per_val = 64 - getLeadingZeroBits(range);
        size_t num_uint64 = (((num_page_values - 1) * bits_per_val) + 63) / 64;
        chassert(num_uint64 >= 1);

        pages.emplace_back(
            current_page_values,
            bits_per_val,
            reinterpret_cast<UInt64 *>(arena.alignedAlloc(num_uint64 * sizeof(UInt64), alignof(UInt64))));
        current_page_values.clear();
    }

    /// Decompresses the _part_offset value at the specified index
    UInt64 operator[](size_t i) const
    {
        size_t page_pos = i >> PACKED_PAGE_SIZE_DEGREE;
        chassert(page_pos < pages.size());
        size_t page_idx = i & PACKED_PAGE_MASK;
        return pages[page_pos][page_idx];
    }

    /// Replaces every offset with its value, as operator[] does. Offsets must be less than size(), values must fit into UInt32.
    void mapOffsets(std::span<UInt32> offsets) const
    {
        if (offsets.empty())
            return;

        chassert(!pages.empty());

        if (is_contiguous)
        {
            const UInt32 delta = static_cast<UInt32>(pages.front().min_val);
            for (UInt32 & offset : offsets)
                offset += delta;
            return;
        }

        static constexpr size_t min_offsets_per_page_for_runs = 32;
        const size_t first_page = offsets.front() >> PACKED_PAGE_SIZE_DEGREE;
        const size_t last_page = offsets.back() >> PACKED_PAGE_SIZE_DEGREE;

        if (last_page < first_page || offsets.size() < (last_page - first_page + 1) * min_offsets_per_page_for_runs)
        {
            for (UInt32 & offset : offsets)
                offset = static_cast<UInt32>((*this)[offset]);
            return;
        }

        for (size_t i = 0; i < offsets.size();)
        {
            const size_t page_pos = offsets[i] >> PACKED_PAGE_SIZE_DEGREE;
            chassert(page_pos < pages.size());
            const Page & page = pages[page_pos];
            const UInt32 page_begin = static_cast<UInt32>(page_pos << PACKED_PAGE_SIZE_DEGREE);

            /// An offset below the page wraps around and ends the run like an offset beyond it.
            if (page.bits_per_val == 0 && page.step == 1)
            {
                const UInt32 delta = common::subIgnoreOverflow(static_cast<UInt32>(page.min_val), page_begin);
                for (; i < offsets.size() && common::subIgnoreOverflow(offsets[i], page_begin) < PACKED_PAGE_SIZE; ++i)
                    offsets[i] = common::addIgnoreOverflow(offsets[i], delta);
            }
            else
            {
                for (; i < offsets.size() && common::subIgnoreOverflow(offsets[i], page_begin) < PACKED_PAGE_SIZE; ++i)
                    offsets[i] = static_cast<UInt32>(page[offsets[i] - page_begin]);
            }
        }
    }

    void clearTemporaryStorage() { current_page_values = {}; }

    [[nodiscard]] size_t totalAllocatedMemory() const { return pages.allocated_bytes() + current_page_values.allocated_bytes() + arena.allocatedBytes(); }
};


/// Manages _part_offset mapping during data part merges.
/// Tracks how rows from original parts are positioned in the merged result.
/// Provides efficient lookup from original _part_offset to new _part_offset in merged data.
/// A merge creates it only if text indexes or projections with `_parent_part_offset` need it.
///
/// A merge in which every source row survives records the mapping in `MergedPartOffsets`,
/// a merge that may drop source rows records it in `MergedPartOffsetsWithDrops`,
/// and a merge without a sorting key, which concatenates the source parts, uses `ConcatenatedPartOffsets`.
class IMergedPartOffsets
{
public:
    virtual ~IMergedPartOffsets() = default;

    /// Finalizes all _part_offset maps and releases temporary buffers.
    /// Must be called after all offsets have been inserted.
    virtual void flush() = 0;

    /// Releases the memory of the mapping.
    virtual void clear()
    {
        offset_maps.clear();
        num_rows = 0;
    }

    /// Number of rows of the part, which is the number of its mapped offsets.
    [[nodiscard]] size_t getPartRowsCount(UInt64 part_index) const
    {
        chassert(part_index < offset_maps.size());
        return offset_maps[part_index].size();
    }

    [[nodiscard]] bool isFinalized() const { return finalized; }

    /// Number of rows of the merged part.
    [[nodiscard]] bool empty() const { return num_rows == 0; }
    [[nodiscard]] size_t size() const { return num_rows; }

protected:
    explicit IMergedPartOffsets(size_t num_parts)
        : offset_maps(num_parts)
    {
    }

    /// Compresses the last page of every map, releases the temporary buffers and returns the allocated memory.
    size_t flushOffsetMaps()
    {
        size_t total_allocated_memory = 0;
        for (auto & map : offset_maps)
        {
            map.flush();
            map.clearTemporaryStorage();
            total_allocated_memory += map.totalAllocatedMemory();
        }
        return total_allocated_memory;
    }

    std::vector<PackedPartOffsets> offset_maps;
    size_t num_rows = 0;
    bool finalized = false;
    LoggerPtr logger = getLogger("MergedPartOffsets");
};

using MergedPartOffsetsPtr = std::shared_ptr<IMergedPartOffsets>;


/// Mapping of a merge in which every source row survives: the entry of a source row is its new offset.
class MergedPartOffsets final : public IMergedPartOffsets
{
public:
    explicit MergedPartOffsets(size_t num_parts)
        : IMergedPartOffsets(num_parts)
    {
    }

    /// Records _part_offset mappings for a batch of _part_index values.
    void insert(const UInt64 * begin_part_index, const UInt64 * end_part_index)
    {
        for (const UInt64 * it = begin_part_index; it != end_part_index; ++it)
        {
            offset_maps[*it].insert(num_rows);
            ++num_rows;
        }
    }

    /// Looks up the new _part_offset in the merged data.
    UInt64 operator[](UInt64 part_index, UInt64 part_offset) const
    {
        chassert(part_index < offset_maps.size());
        return offset_maps[part_index][part_offset];
    }

    void mapOffsets(UInt64 part_index, std::span<UInt32> offsets) const
    {
        chassert(part_index < offset_maps.size());
        offset_maps[part_index].mapOffsets(offsets);
    }

    void flush() override
    {
        chassert(!finalized);
        finalized = true;

        if (num_rows == 0)
            return;

        size_t total_allocated_memory = flushOffsetMaps();

        LOG_DEBUG(
            logger,
            "Holding {} merged _part_offset in memory with {} total allocated memory",
            num_rows,
            formatReadableSizeWithBinarySuffix(total_allocated_memory));
    }
};


/// Mapping of a merge without a sorting key in which every source row survives. Such a merge concatenates the source
/// parts, so nothing is recorded: the new offset of a row is shifted by the starting offset of its part.
/// It tells such a merge apart from the merge of the temporary parts of one rebuilt projection, which runs without
/// a mapping, because their `_parent_part_offset` already points to the new parent part and must not be shifted.
class ConcatenatedPartOffsets final : public IMergedPartOffsets
{
public:
    ConcatenatedPartOffsets()
        : IMergedPartOffsets(0)
    {
        finalized = true;
    }

    void flush() override {}
};


/// Mapping of a merge that may drop source rows (e.g. by ReplacingMergeTree, lightweight deletes or TTL).
/// Each source row of a part has one entry indexed by its original _part_offset, so getPartRowsCount
/// includes the dropped rows once the mapping is flushed:
///   surviving row with new offset n -> (n << 1) | 1
///   dropped row                     -> (m + 1) << 1, where m is the new offset of the part's
///                                      previous surviving row (or -1 if there is none yet)
/// Values stay non-decreasing per part, which keeps the frame-of-reference pages compact.
/// A page of a part's surviving rows that no other part interleaves is a run with step 2,
/// and a page of dropped rows is a run with step 0, so neither is packed.
class MergedPartOffsetsWithDrops final : public IMergedPartOffsets
{
public:
    /// Per-part numbers of source rows are required to record the rows dropped after each part's last surviving row.
    explicit MergedPartOffsetsWithDrops(std::vector<UInt64> source_part_rows_)
        : IMergedPartOffsets(source_part_rows_.size())
        , source_part_rows(std::move(source_part_rows_))
        , next_part_offsets(source_part_rows.size())
        , dropped_values(source_part_rows.size())
        , surviving_rows(source_part_rows.size())
    {
        /// Consecutive dropped rows of a part have equal values.
        for (auto & map : offset_maps)
            map.allowRepeatedValues();
    }

    /// Records mappings for a batch of (_part_index, _part_offset) pairs of surviving rows.
    /// Source rows missing from the per-part offset sequences are recorded as dropped.
    void insert(const UInt64 * begin_part_index, const UInt64 * end_part_index, const UInt64 * begin_part_offset)
    {
        const UInt64 * offset_it = begin_part_offset;
        for (const UInt64 * it = begin_part_index; it != end_part_index; ++it, ++offset_it)
        {
            UInt64 part_index = *it;
            UInt64 part_offset = *offset_it;
            chassert(part_index < offset_maps.size());

            if (part_offset >= source_part_rows[part_index])
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Got row with offset {} for source part {} that has only {} rows",
                    part_offset, part_index, source_part_rows[part_index]);

            UInt64 & next_offset = next_part_offsets[part_index];

            /// Surviving rows of one part must keep their relative order in the merged part.
            /// A violation means the data is corrupted, e.g. the sign column
            /// of CollapsingMergeTree has values other than 1 and -1.
            if (part_offset < next_offset)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Rows of source part {} are merged out of order: got row with offset {} after {} rows of the part have been consumed. "
                    "It may be caused by corrupted data, e.g. incorrect values of the sign column in CollapsingMergeTree",
                    part_index, part_offset, next_offset);

            auto & offset_map = offset_maps[part_index];
            UInt64 & dropped_value = dropped_values[part_index];

            for (; next_offset < part_offset; ++next_offset)
            {
                offset_map.insert(dropped_value);
                ++num_dropped;
            }

            offset_map.insert((num_rows << 1) | 1);
            dropped_value = (num_rows + 1) << 1;
            ++next_offset;
            ++surviving_rows[part_index];
            ++num_rows;
        }
    }

    /// Looks up the new _part_offset in the merged data.
    /// Returns std::nullopt if the source row was dropped by the merge.
    [[nodiscard]] std::optional<UInt64> tryGetNewOffset(UInt64 part_index, UInt64 part_offset) const
    {
        chassert(part_index < offset_maps.size());

        UInt64 value = offset_maps[part_index][part_offset];
        if (!(value & 1))
            return std::nullopt;
        return value >> 1;
    }

    /// Whether every source row of the part in [first, last] was dropped by the merge.
    /// Values of a part do not decrease and each surviving row has its own odd value,
    /// so the rows are all dropped if and only if both ends hold the same even value.
    [[nodiscard]] bool areRowsDropped(UInt64 part_index, UInt64 first, UInt64 last) const
    {
        chassert(part_index < offset_maps.size());
        chassert(first <= last && last < offset_maps[part_index].size());

        UInt64 value = offset_maps[part_index][first];
        return !(value & 1) && offset_maps[part_index][last] == value;
    }

    /// Number of source rows of the part that survive the merge.
    [[nodiscard]] UInt64 getPartSurvivingRowsCount(UInt64 part_index) const
    {
        chassert(part_index < surviving_rows.size());
        return surviving_rows[part_index];
    }

    [[nodiscard]] bool hasDroppedRows() const
    {
        chassert(finalized);
        return num_dropped > 0;
    }

    void flush() override
    {
        chassert(!finalized);
        finalized = true;

        /// Record the rows dropped after the last surviving row of each part.
        for (size_t part_index = 0; part_index < offset_maps.size(); ++part_index)
        {
            for (UInt64 & next_offset = next_part_offsets[part_index]; next_offset < source_part_rows[part_index]; ++next_offset)
            {
                offset_maps[part_index].insert(dropped_values[part_index]);
                ++num_dropped;
            }
        }

        if (num_rows == 0 && num_dropped == 0)
            return;

        size_t total_allocated_memory = flushOffsetMaps();

        LOG_DEBUG(
            logger,
            "Holding {} merged _part_offset ({} dropped) in memory with {} total allocated memory",
            num_rows,
            num_dropped,
            formatReadableSizeWithBinarySuffix(total_allocated_memory));
    }

    void clear() override
    {
        IMergedPartOffsets::clear();
        source_part_rows.clear();
        next_part_offsets.clear();
        dropped_values.clear();
        surviving_rows.clear();
        num_dropped = 0;
    }

private:
    std::vector<UInt64> source_part_rows;   /// Number of source rows per part
    std::vector<UInt64> next_part_offsets;  /// Next expected source offset per part
    std::vector<UInt64> dropped_values;     /// Encoded value for dropped rows per part
    std::vector<UInt64> surviving_rows;     /// Number of surviving source rows per part

    size_t num_dropped = 0;
};

/// Whether the mapping is set and is of the given kind.
inline bool isConcatenatedPartOffsets(const MergedPartOffsetsPtr & offsets)
{
    return typeid_cast<const ConcatenatedPartOffsets *>(offsets.get()) != nullptr;
}

inline bool isMergedPartOffsetsWithDrops(const MergedPartOffsetsPtr & offsets)
{
    return typeid_cast<const MergedPartOffsetsWithDrops *>(offsets.get()) != nullptr;
}

}
