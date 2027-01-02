#pragma once

#include <IO/WriteBuffer.h>
#include <IO/ReadBuffer.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmap_fwd.h>
#include <Storages/MergeTree/VectorSearchUtils.h>

#include <deque>
#include <memory>
#include <unordered_map>

namespace DB
{

class IMergeTreeDataPart;
using DataPartPtr = std::shared_ptr<const IMergeTreeDataPart>;

/// The only purpose of this struct is that serialize and deserialize methods
/// they look natural here because we can fully serialize and then deserialize original DataPart class.
struct RangesInDataPartDescription
{
    MergeTreePartInfo info{};
    MarkRanges ranges{};
    size_t rows = 0;
    String projection_name;

    /// Initiator-provided hint for task sizing on replicas. Technically, all replicas send this value with the
    /// initial announcement request, but we always use the value from the replica local to the coordinator.
    /// The initiator computes this per part after PK analysis and propagates back to replicas in read request responses.
    size_t min_marks_per_task = 0;

    /// `AlterConversions::getReadOverlayHash` of the part. Sent only in `InitialAllRangesAnnouncement`, not by `serialize`.
    UInt64 read_overlay_hash = 0;

    void serialize(WriteBuffer & out, UInt64 parallel_replicas_protocol_version) const;
    /// Writes the part info at `part_info_version` (see `MergeTreePartInfo::serialize`).
    void serialize(WriteBuffer & out, UInt64 parallel_replicas_protocol_version, UInt64 part_info_version) const;
    [[nodiscard]] String describe() const;
    void deserialize(ReadBuffer & in, UInt64 parallel_replicas_protocol_version);
    [[nodiscard]] String getPartOrProjectionName() const;
};

struct RangesInDataPartsDescription: public std::deque<RangesInDataPartDescription>
{
    using std::deque<RangesInDataPartDescription>::deque;

    void serialize(WriteBuffer & out, UInt64 parallel_replicas_protocol_version) const;
    void serialize(WriteBuffer & out, UInt64 parallel_replicas_protocol_version, UInt64 part_info_version) const;
    [[nodiscard]] String describe() const;
    /// Only the totals, without listing every part and range (the full list can be megabytes in size).
    [[nodiscard]] String describeShort() const;
    void deserialize(ReadBuffer & in, UInt64 parallel_replicas_protocol_version);

    void merge(const RangesInDataPartsDescription & other);
};

struct PartOffsetRange
{
    size_t begin;
    size_t end;
};

struct PartOffsetRanges : public std::vector<PartOffsetRange>
{
    /// Tracks the total number of rows to determine if using the projection index is worthwhile.
    size_t total_rows = 0;

    /// Used to determine whether offsets can fit in 32-bit or require 64-bit.
    size_t max_part_offset = 0;

    /// Returns true if the ranges collectively cover the full range [0, total_rows)
    [[nodiscard]] bool isContiguousFullRange() const { return total_rows == max_part_offset + 1; }

    /// Checks if the given offset falls within any of the stored ranges.
    /// Each range is treated as a half-open interval: [begin, end)
    [[nodiscard]] bool contains(UInt64 offset) const
    {
        if (empty())
            return false;

        /// Binary search for the first range whose 'begin' is greater than offset.
        auto it = std::upper_bound(begin(), end(), offset, [](UInt64 value, const auto & range) { return value < range.begin; });

        if (it == begin())
            return false;

        /// The range before 'it' might contain the offset.
        --it;
        return offset < it->end;
    }
};

struct IMergeTreeIndexGranule;
using MergeTreeIndexGranulePtr = std::shared_ptr<IMergeTreeIndexGranule>;
using IndexGranulesMap = std::unordered_map<String, MergeTreeIndexGranulePtr>;

/// A vehicle which transports additional information to optimize searches
struct RangesInDataPartReadHints
{
    std::optional<NearestNeighbours> vector_search_results;
    /// If false, `vector_search_results` may still be used for mark pruning or
    /// to fill `_distance`, but the reader must not filter individual rows by
    /// these offsets. If true, the reader also keeps only the candidate rows
    /// from these offsets inside the selected mark ranges.
    bool use_vector_search_result_filter = false;
    /// A hinted predicate can read and write the query condition cache only for parts storing all of its inputs.
    bool can_use_condition_cache_hint = false;
    bool condition_cache_hint_miss = false;
    /// Pre-computed index granules for indexes that are
    /// created for the whole part. For example, text indexes.
    IndexGranulesMap index_granules;
};

struct RangesInDataPart
{
    DataPartPtr data_part;
    DataPartPtr parent_part;
    size_t part_index_in_query;
    size_t part_starting_offset_in_query;
    MarkRanges ranges;
    MarkRanges exact_ranges;
    RangesInDataPartReadHints read_hints;

    /// The above "ranges" member is the selected ranges after index analysis.
    /// Index analysis has 2 steps : 1) Filter by primary key   2) Filter by skip indexes
    /// Below member saves a snapshot of the selected ranges after primary key analysis (optional),
    /// currently done only for use_skip_indexes_if_final_exact_mode=1
    std::optional<MarkRanges> ranges_snapshot_after_pk_analysis;

    /// Offset ranges from parent part, used during projection index reading.
    PartOffsetRanges parent_ranges;

    /// Rows a merge drops from this source part (`MergeTreeSequentialSource`). A query read
    /// resolves its bitmaps through the storage snapshot instead.
    ConstDeleteBitmapPtr delete_bitmap;

    RangesInDataPart(
        const DataPartPtr & data_part_,
        const DataPartPtr & parent_part_,
        size_t part_index_in_query_,
        size_t part_starting_offset_in_query_,
        const MarkRanges & ranges_,
        const RangesInDataPartReadHints & read_hints_);

    explicit RangesInDataPart(
        const DataPartPtr & data_part_,
        const DataPartPtr & parent_part_ = nullptr,
        size_t part_index_in_query_ = 0,
        size_t part_starting_offset_in_query_ = 0);

    [[nodiscard]] RangesInDataPartDescription getDescription() const;

    [[nodiscard]] size_t getMarksCount() const;
    [[nodiscard]] size_t getRowsCount() const;
};

class IMergeTreeDataPart;
using DataPartPtr = std::shared_ptr<const IMergeTreeDataPart>;
using DataPartsVector = std::vector<DataPartPtr>;

struct RangesInDataParts : public std::vector<RangesInDataPart>
{
    using std::vector<RangesInDataPart>::vector; /// NOLINT(modernize-type-traits)

    explicit RangesInDataParts(const DataPartsVector & parts);
    [[nodiscard]] RangesInDataPartsDescription getDescriptions() const;

    [[nodiscard]] size_t getMarksCountAllParts() const;
    [[nodiscard]] size_t getRowsCountAllParts() const;
};
using RangesInDataPartsPtr = std::shared_ptr<const RangesInDataParts>;

}
