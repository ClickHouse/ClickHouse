#pragma once

#include <Common/MapWithMemoryTracking.h>
#include <Common/ServerOwnedMemory.h>
#include <base/types.h>

#include <map>

namespace DB
{

/// The cost of writing one data skipping index into a new part, for `system.part_log`.
struct DataSkippingIndexWriteStats
{
    /// How the index of the new part was made.
    enum class Mode : uint8_t
    {
        /// From the rows of the new part. Inserts and mutations do it, and merges do it for all indexes except text indexes,
        /// and for text indexes too when the merge can remove rows.
        Calculated = 1,
        /// From the indexes of the source parts, as text indexes do on merges that keep all rows.
        Merged = 2,
        /// Copied without a change from the source part into a new packed archive (`skp_idx.packed`), as a mutation does with
        /// the indexes that it does not calculate again when it calculates another index of the archive.
        Copied = 3,
    };

    Mode mode = Mode::Calculated;
    /// The rows the index was calculated from. Zero when the index was merged or copied.
    UInt64 rows = 0;
    /// The bytes of the index files in the new part. Filled from the part when the stats go to `system.part_log`.
    UInt64 bytes = 0;
    /// The bytes written to temporary files and removed in the same operation, such as the temporary segments of a text index.
    UInt64 temporary_bytes = 0;
    /// The time to calculate the index from rows.
    UInt64 build_us = 0;
    /// The time to merge the index data, such as the segments of a text index.
    UInt64 merge_us = 0;

    void add(const DataSkippingIndexWriteStats & other)
    {
        if (other.mode != Mode::Calculated)
            mode = other.mode;
        rows += other.rows;
        bytes += other.bytes;
        temporary_bytes += other.temporary_bytes;
        build_us += other.build_us;
        merge_us += other.merge_us;
    }
};

using DataSkippingIndexWriteStatsByName = MapWithMemoryTracking<String, DataSkippingIndexWriteStats>;

/// The stats that a new part keeps until they go to `system.part_log`. They are the server's memory, like the other metadata
/// of the part: the part can outlive the query that wrote it, and nothing takes the stats when `system.part_log` is disabled.
using DataSkippingIndexWriteStatsOfPart = std::map<
    String,
    DataSkippingIndexWriteStats,
    std::less<>,
    ServerOwnedObjectAllocator<std::pair<const String, DataSkippingIndexWriteStats>>>;

/// The work and the result of one data skipping index in the index analysis of a query, for `system.query_log`.
struct DataSkippingIndexReadStats
{
    /// The parts the index was applied to.
    UInt64 parts = 0;
    /// The granules that came to the index.
    UInt64 granules_before = 0;
    /// The granules that the index kept.
    UInt64 granules_after = 0;
    /// The time to read and check the index.
    UInt64 elapsed_us = 0;

    void add(const DataSkippingIndexReadStats & other)
    {
        parts += other.parts;
        granules_before += other.granules_before;
        granules_after += other.granules_after;
        elapsed_us += other.elapsed_us;
    }
};

using DataSkippingIndexReadStatsByName = MapWithMemoryTracking<String, DataSkippingIndexReadStats>;

}
