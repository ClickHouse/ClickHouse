#include <Storages/MergeTree/UniqueKey/UniqueKeyMergedIndex.h>

#include "config.h"

#include <Interpreters/Context.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeSequentialSource.h>
#include <Storages/MergeTree/MergedPartOffsets.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapSnapshot.h>
#include <Storages/MergeTree/UniqueKey/SSTIndexWriter.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/ThrottlerArray.h>
#include <Common/VectorWithMemoryTracking.h>

#if USE_ROCKSDB
#include <Storages/MergeTree/UniqueKey/UniqueKeySSTProbe.h>
#include <rocksdb/table_properties.h>
#endif

#include <limits>
#include <queue>

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
    extern const int ROCKSDB_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

UniqueKeyMergeRowMap::UniqueKeyMergeRowMap(
    const MergeTreeDataPartsVector & sources_,
    const DeleteBitmapSnapshot & read_snapshot,
    const MergedPartOffsets & merged_part_offsets_)
    : sources(sources_)
    , merged_part_offsets(merged_part_offsets_)
    , merged_start(sources.size())
{
    chassert(merged_part_offsets.isFinalized());

    source_bitmaps.reserve(sources.size());
    for (size_t i = 0; i < sources.size(); ++i)
    {
        source_bitmaps.push_back(read_snapshot.bitmapAt(sources[i]->info));
        if (source_bitmaps[i]->rangeCardinality(0, sources[i]->rows_count) != source_bitmaps[i]->cardinality())
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "UNIQUE KEY merge: delete bitmap of source part {} kills a row past the part's {} rows",
                sources[i]->name, sources[i]->rows_count);
        const UInt64 live_at_snapshot = sources[i]->rows_count - source_bitmaps[i]->cardinality();
        if (merged_part_offsets.isMappingEnabled() && merged_part_offsets.getPartRowsCount(i) != live_at_snapshot)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "UNIQUE KEY merge: mapped {} row(s) of source part {}, which had {} live at the snapshot",
                merged_part_offsets.getPartRowsCount(i), sources[i]->name, live_at_snapshot);

        merged_start[i] = merged_rows_count;
        merged_rows_count += live_at_snapshot;

        auto & dead_before = dead_before_container.emplace_back();
        if (source_bitmaps[i]->empty())
            continue;
        dead_before.reserve(sources[i]->rows_count / DeleteBitmap::CONTAINER_ROWS + 1);
        UInt64 dead = 0;
        for (UInt64 container_start = 0; container_start < sources[i]->rows_count; container_start += DeleteBitmap::CONTAINER_ROWS)
        {
            dead_before.push_back(dead);
            dead += source_bitmaps[i]->rangeCardinality(container_start, container_start + DeleteBitmap::CONTAINER_ROWS);
        }
    }
}

/// The merge skipped the rows dead at the snapshot, so its row mapping indexes the rows each source
/// sent: source row `r` is the `r - rank(r)`-th, where `rank(r)` counts the snapshot bitmap's rows
/// before `r`. Without a sorting key the merge appends the sources in order.
std::optional<UInt64> UniqueKeyMergeRowMap::toMergedRow(size_t source_index, UInt64 source_row) const
{
    const IMergeTreeDataPart & source = *sources[source_index];
    if (source_row >= source.rows_count)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "UNIQUE KEY merge: row {} of source part {} is past the part's {} rows", source_row, source.name, source.rows_count);

    const DeleteBitmap & source_bitmap = *source_bitmaps[source_index];
    if (source_bitmap.contains(source_row))
        return std::nullopt;

    UInt64 live_rank = source_row;
    if (const auto & dead_before = dead_before_container[source_index]; !dead_before.empty())
    {
        const UInt64 container = source_row / DeleteBitmap::CONTAINER_ROWS;
        chassert(container < dead_before.size());
        live_rank -= dead_before[container] + source_bitmap.rangeCardinality(container * DeleteBitmap::CONTAINER_ROWS, source_row);
    }
    if (merged_part_offsets.isMappingEnabled())
        return merged_part_offsets[source_index, live_rank];
    return merged_start[source_index] + live_rank;
}

#if USE_ROCKSDB
namespace
{
    constexpr size_t CANCELLATION_CHECK_INTERVAL = 65536;

    /// One source's index, read in key order.
    struct SourceCursor
    {
        size_t source_index;
        const IMergeTreeDataPart * part;
        SSTFileReaderPtr reader;
        /// After `reader`, so it is destroyed first.
        std::unique_ptr<rocksdb::Iterator> iterator;
        /// Rows a key already points at: the index maps each row to exactly one key.
        VectorWithMemoryTracking<bool> seen_rows;

        /// False once the source is exhausted; a read error throws instead of ending the scan early.
        [[nodiscard]] bool hasEntry() const
        {
            if (iterator->Valid())
                return true;
            const auto status = iterator->status();
            if (status.ok())
                return false;
            throw Exception(status.IsCorruption() ? ErrorCodes::CORRUPTED_DATA : ErrorCodes::ROCKSDB_ERROR,
                "Failed to read the dense index of source part {}: {}", part->name, status.ToString());
        }
    };

    /// Each non-empty source positioned at its first entry; its entry count is checked first, so a
    /// grossly stale index fails before anything is written. A row a repeated key shadowed at INSERT has
    /// no entry, and is dead at the snapshot. The exact check is the merged entry count against the rows.
    std::vector<SourceCursor> openSourceCursors(
        const MergeTreeDataPartsVector & sources, const DeleteBitmapSnapshot & read_snapshot, const ReadSettings & read_settings)
    {
        std::vector<SourceCursor> cursors;
        for (size_t i = 0; i < sources.size(); ++i)
        {
            const IMergeTreeDataPart & part = *sources[i];
            if (part.rows_count == 0)
                continue;
            if (!part.checksums.has(SSTIndexWriter::FILE_NAME))
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "UNIQUE KEY source part {} has {} rows but no dense index", part.name, part.rows_count);

            auto reader = openSSTReaderFromStorage(part.getDataPartStoragePtr(), SSTIndexWriter::FILE_NAME);
            const auto properties = reader->getProperties();
            const UInt64 entries = properties ? properties->num_entries : 0;
            const UInt64 dead_at_snapshot = read_snapshot.bitmapAt(part.info)->cardinality();
            if (entries > part.rows_count || entries + dead_at_snapshot < part.rows_count)
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "Dense index of source part {} has {} entries, but the part has {} rows, {} of them dead",
                    part.name, entries, part.rows_count, dead_at_snapshot);

            SourceCursor cursor{
                .source_index = i, .part = &part, .reader = reader, .iterator = reader->newIterator(read_settings), .seen_rows = VectorWithMemoryTracking<bool>(part.rows_count)};
            cursor.iterator->SeekToFirst();
            if (cursor.hasEntry())
                cursors.push_back(std::move(cursor));
        }
        return cursors;
    }
}

void writeDenseIndexOnMerge(
    const MergeTreeDataPartsVector & sources,
    const DeleteBitmapSnapshot & read_snapshot,
    const MergedPartOffsets & merged_part_offsets,
    IDataPartStorage & merged_part_storage,
    const ContextPtr & context,
    const MergeTreeSettings & storage_settings,
    MergeTreeDataPartChecksums & out_checksums,
    bool fsync)
{
    const UniqueKeyMergeRowMap row_map(sources, read_snapshot, merged_part_offsets);
    const UInt64 merged_rows_count = row_map.mergedRowsCount();
    if (merged_rows_count > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::LIMIT_EXCEEDED,
            "UNIQUE KEY merge: merged part has {} rows, exceeds the dense index's UInt32 row-number capacity",
            merged_rows_count);

    /// Throttled and cached like the merge's own reads in `MergeTreeSequentialSource`.
    auto read_settings = context->getReadSettings();
    setMergeCachePolicy(read_settings, storage_settings);
    addThrottler(read_settings.remote_throttler, context->getMergesThrottler());
    addThrottler(read_settings.local_throttler, context->getMergesThrottler());
    std::vector<SourceCursor> cursors = openSourceCursors(sources, read_snapshot, read_settings);

    /// Min-heap on each source's current key: entries leave in ascending order across the sources,
    /// as `SSTIndexWriter::addEncoded` requires.
    auto key_greater = [&](size_t lhs, size_t rhs)
    {
        return cursors[lhs].iterator->key().compare(cursors[rhs].iterator->key()) > 0;
    };
    std::priority_queue<size_t, std::vector<size_t>, decltype(key_greater)> heap(key_greater);
    for (size_t c = 0; c < cursors.size(); ++c)
        heap.push(c);

    SSTIndexWriter writer(merged_part_storage, context);
    for (size_t entries_read = 0; !heap.empty(); ++entries_read)
    {
        if (entries_read % CANCELLATION_CHECK_INTERVAL == 0)
        {
            CurrentThread::checkIfNotCancelled();
            /// TODO(unique-key): RocksDB's full Bloom filter keeps a hash per key until `Finish`; a partitioned filter would bound it.
            CurrentMemoryTracker::check();
        }

        const size_t c = heap.top();
        heap.pop();
        SourceCursor & cursor = cursors[c];

        const rocksdb::Slice value = cursor.iterator->value();
        const UInt64 source_row = decodeRowNumberBE(value.data(), value.size());
        /// Before `seen_rows`: it throws for a row past the part's rows.
        const auto merged_row = row_map.toMergedRow(cursor.source_index, source_row);
        if (cursor.seen_rows[source_row])
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "Dense index of source part {} points at row {} twice", cursor.part->name, source_row);
        cursor.seen_rows[source_row] = true;

        if (merged_row)
        {
            const rocksdb::Slice key = cursor.iterator->key();
            writer.addEncoded(std::string_view(key.data(), key.size()), static_cast<UInt32>(*merged_row));
        }

        cursor.iterator->Next();
        if (cursor.hasEntry())
            heap.push(c);
    }

    if (writer.entriesAdded() != merged_rows_count)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "UNIQUE KEY merge: the sources' dense indexes hold {} entries live at the snapshot, but the merged part has {} rows",
            writer.entriesAdded(), merged_rows_count);

    writer.finish(out_checksums, fsync);
}
#else
void writeDenseIndexOnMerge(
    const MergeTreeDataPartsVector &,
    const DeleteBitmapSnapshot &,
    const MergedPartOffsets &,
    IDataPartStorage &,
    const ContextPtr &,
    const MergeTreeSettings &,
    MergeTreeDataPartChecksums &,
    bool)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "UNIQUE KEY merge requires RocksDB support (USE_ROCKSDB=1)");
}
#endif

}
