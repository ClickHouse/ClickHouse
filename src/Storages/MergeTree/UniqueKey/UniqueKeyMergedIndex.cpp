#include <Storages/MergeTree/UniqueKey/UniqueKeyMergedIndex.h>

#include "config.h"

#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeSequentialSource.h>
#include <Storages/MergeTree/MergedPartOffsets.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapSnapshot.h>
#include <Storages/MergeTree/UniqueKey/SSTIndexWriter.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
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
        if (merged_part_offsets.getPartRowsCount(i) != live_at_snapshot)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "UNIQUE KEY merge: mapped {} row(s) of source part {}, which had {} live at the snapshot",
                merged_part_offsets.getPartRowsCount(i), sources[i]->name, live_at_snapshot);

        merged_rows_count += live_at_snapshot;
        dead_prefix_counts.emplace_back(*source_bitmaps[i], sources[i]->rows_count);
    }

    if (merged_rows_count > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::LIMIT_EXCEEDED,
            "UNIQUE KEY merge: merged part has {} rows, exceeds the dense index's UInt32 row-number capacity",
            merged_rows_count);
}

/// The merge read only the rows live at the snapshot, so a live source row lands at `source_row` minus
/// the dead rows before it.
std::optional<UInt64> UniqueKeyMergeRowMap::toMergedRow(size_t source_index, UInt64 source_row) const
{
    const IMergeTreeDataPart & source = *sources[source_index];
    if (source_row >= source.rows_count)
        throw Exception(ErrorCodes::CORRUPTED_DATA,
            "UNIQUE KEY merge: row {} of source part {} is past the part's {} rows", source_row, source.name, source.rows_count);

    if (source_bitmaps[source_index]->contains(source_row))
        return std::nullopt;

    const UInt64 live_rank = source_row - dead_prefix_counts[source_index].countBefore(source_row);
    return merged_part_offsets[source_index, live_rank];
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
    std::vector<SourceCursor> cursors = openSourceCursors(sources, read_snapshot, getMergeReadSettings(context, storage_settings));

    /// Min-heap on each source's current key: entries leave in ascending order across the sources,
    /// as `SSTIndexWriter::addEncoded` requires.
    auto key_greater = [](const SourceCursor * lhs, const SourceCursor * rhs)
    {
        return lhs->iterator->key().compare(rhs->iterator->key()) > 0;
    };
    std::priority_queue<SourceCursor *, std::vector<SourceCursor *>, decltype(key_greater)> heap(key_greater);
    for (auto & cursor : cursors)
        heap.push(&cursor);

    SSTIndexWriter writer(merged_part_storage, context);
    String last_added_key;
    const IMergeTreeDataPart * last_added_part = nullptr;
    for (size_t entries_read = 0; !heap.empty(); ++entries_read)
    {
        if (entries_read % CANCELLATION_CHECK_INTERVAL == 0)
        {
            CurrentThread::checkIfNotCancelled();
            /// TODO(unique-key): RocksDB's full Bloom filter keeps a hash per key until `Finish`; a partitioned filter would bound it.
            CurrentMemoryTracker::check();
        }

        SourceCursor & cursor = *heap.top();
        heap.pop();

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
            const std::string_view encoded_key(key.data(), key.size());
            /// A dead entry may share a live entry's key (an overwritten row); two live entries may not.
            if (last_added_part && encoded_key == last_added_key)
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "UNIQUE KEY merge: row {} of source part {} repeats a key live in source part {}",
                    source_row, cursor.part->name, last_added_part->name);
            writer.addEncoded(encoded_key, static_cast<UInt32>(*merged_row));
            last_added_key = encoded_key;
            last_added_part = cursor.part;
        }

        cursor.iterator->Next();
        if (cursor.hasEntry())
            heap.push(&cursor);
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
