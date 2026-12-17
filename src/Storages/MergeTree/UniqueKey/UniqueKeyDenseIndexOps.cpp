#include <Storages/MergeTree/UniqueKey/UniqueKeyDenseIndexOps.h>

#include <Core/Settings.h>
#include <IO/copyData.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTSelectQuery.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/StorageFromMergeTreeDataPart.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapFileOps.h>
#include <Storages/MergeTree/UniqueKey/SSTIndexWriter.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeySSTProbe.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageSnapshot.h>

#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>

#if USE_ROCKSDB
#include <rocksdb/status.h>
#include <rocksdb/table_properties.h>
#endif

#include <limits>


namespace ProfileEvents
{
    extern const Event UniqueKeyLoadTimeSSTRebuildCount;
    extern const Event UniqueKeyLoadTimeSSTRebuildMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CORRUPTED_DATA;
    extern const int FILE_DOESNT_EXIST;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNIQUE_KEY_DENSE_INDEX_UNREADABLE;
}

namespace Setting
{
    extern const SettingsNonZeroUInt64 max_block_size;
}


/// ============================================================================
/// Stateless write path — produces the dense index for one part's block.
/// ============================================================================

namespace
{

#if USE_ROCKSDB
/// The part's own kills, which hold every row a key repeated in its INSERT block shadowed; null if it has none. A
/// listed but missing file throws: from `classifyDenseIndexSST` the load fails for retry, from a rebuild the part is
/// detached as broken.
DeleteBitmapPtr readOwnKills(const IMergeTreeDataPart & part)
{
    const DeleteBitmapFileOps::BitmapFile file{0, part.info.getPartNameV1()};
    if (!part.checksums.files.contains(file.fileName()))
        return nullptr;

    auto own_kills = DeleteBitmapFileOps::tryReadBitmap(part.getDataPartStorage(), file);
    if (!own_kills)
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "Part {} lists its delete bitmap {}, but it is missing", part.name, file.fileName());
    return own_kills;
}

/// A key the part repeats keeps the rows outside its own kills, which hold every row its INSERT shadowed.
void dropOwnKilledRowsOfRepeatedKeys(SSTIndexWriter::SortedKeys & keys, const DeleteBitmap & own_kills)
{
    auto & [encoded, part_offsets] = keys;
    size_t kept_entries = 0;
    for (size_t begin = 0, end = 0; begin < encoded.size(); begin = end)
    {
        end = begin + 1;
        while (end < encoded.size() && encoded[end] == encoded[begin])
            ++end;

        for (size_t i = begin; i < end; ++i)
        {
            if (end - begin > 1 && own_kills.contains(part_offsets[i]))
                continue;
            if (kept_entries != i)
                encoded[kept_entries] = std::move(encoded[i]);
            part_offsets[kept_entries] = part_offsets[i];
            ++kept_entries;
        }
    }
    encoded.resize(kept_entries);
    part_offsets.resize(kept_entries);
}

/// Outcome of validating an existing `unique_key_index.sst`.
enum class DenseIndexSSTStatus
{
    Valid,      /// opens, checksums verify, entry count matches the part → trust it
    Corrupt,    /// damage that survives the size check (bad block / stale index) → remove + rebuild
    Transient,  /// could not determine (I/O error / exception) → leave file, fail the load
};

/// Validate an existing `unique_key_index.sst`. Presence is not trust.
/// A missing or wrongly-sized file never reaches here: the SST is recorded in
/// `checksums.txt`, so `checkConsistencyBase` rejects the part first. What is
/// left for this function is damage that keeps the size intact - flipped bytes
/// inside a block, or a stale index that still checksum-verifies.
/// `SSTIndexWriter` does one `Put` per row, except for the rows a key repeated in
/// the INSERT block shadowed, which are among the part's own kills; an entry
/// count outside that range flags that stale case.
/// `reason` is filled for the log/exception message.
DenseIndexSSTStatus classifyDenseIndexSST(const IMergeTreeDataPart & part, String & reason)
{
    try
    {
        auto reader = openSSTReaderFromStorage(part.getDataPartStoragePtr(), SSTIndexWriter::FILE_NAME);

        auto verify_status = reader->verifyChecksum();
        if (!verify_status.ok())
        {
            reason = "checksum verify failed: " + verify_status.ToString();
            return verify_status.IsCorruption() ? DenseIndexSSTStatus::Corrupt : DenseIndexSSTStatus::Transient;
        }

        /// Table properties are read during `Open`; after a successful open +
        /// verify they are populated without an extra read.
        auto props = reader->getProperties();
        if (!props)
        {
            reason = "table properties unavailable after open";
            return DenseIndexSSTStatus::Transient;
        }
        UInt64 own_killed_rows = 0;
        if (props->num_entries < part.rows_count)
            if (const auto own_kills = readOwnKills(part))
                own_killed_rows = own_kills->cardinality();

        if (props->num_entries > part.rows_count || props->num_entries + own_killed_rows < part.rows_count)
        {
            reason = fmt::format("entry count {} for part rows_count {}, {} of them killed by the part itself (truncated/stale index)",
                                 props->num_entries, part.rows_count, own_killed_rows);
            return DenseIndexSSTStatus::Corrupt;
        }
        return DenseIndexSSTStatus::Valid;
    }
    catch (const Exception & e)
    {
        reason = "exception: " + e.message();
        return e.code() == ErrorCodes::CORRUPTED_DATA ? DenseIndexSSTStatus::Corrupt : DenseIndexSSTStatus::Transient;
    }
    catch (...)
    {
        reason = "exception: " + getCurrentExceptionMessage(/*with_stacktrace=*/false);
        return DenseIndexSSTStatus::Transient;
    }
}
#endif

}


/// ============================================================================
/// Per-storage load lifecycle - load-time rebuild over parts.
/// ============================================================================

void UniqueKeyDenseIndexOps::ensureValidDenseIndex(MutableDataPartPtr & part, bool storage_is_writable) const
{
    if (!part || part->rows_count == 0)
        return;

    auto & log = data.log;
    /// The handle is kept rather than `data.hasUniqueKey()`: the body needs the column list and
    /// the snapshot below, so asking the storage would be an extra fetch.
    auto metadata_snapshot = data.getInMemoryMetadataPtr(data.getContext(), /*bypass_metadata_cache=*/false);
    if (!metadata_snapshot || !metadata_snapshot->hasUniqueKey())
        return;

    const auto & uk_names = metadata_snapshot->getUniqueKeyColumns();
    if (uk_names.empty())
        return;

    auto & storage = part->getDataPartStorage();
    if (storage.existsFile(SSTIndexWriter::FILE_NAME))
    {
#if USE_ROCKSDB
        /// An existing SST is not trusted on presence alone: validate the RocksDB
        /// block checksums and the entry count, then branch on the outcome.
        ///
        /// The SST is recorded in `checksums.txt`, so a missing or wrongly-sized
        /// file has already failed `checkConsistencyBase` and the part was
        /// detached as broken before reaching this point. Only size-preserving
        /// damage is left to detect here.
        ///
        /// Cost: `classifyDenseIndexSST` runs `VerifyChecksum`, which re-reads
        /// every block, so this is O(index-size) per part on every load / ATTACH
        /// - the inherent price of the corruption guarantee for this experimental
        /// feature.
        /// TODO(unique-key): skip re-verification for a known-good SST via a
        /// validity/generation marker written alongside it, so an unchanged file
        /// loads without a full re-read.
        String reason;
        switch (classifyDenseIndexSST(*part, reason))
        {
            case DenseIndexSSTStatus::Valid:
                return;
            case DenseIndexSSTStatus::Corrupt:
                /// On readonly storage neither removal nor rebuild (both writes)
                /// is possible; fail the load closed instead of activating an
                /// unprobeable part. The file is left untouched.
                if (!storage_is_writable)
                    throw Exception(ErrorCodes::UNIQUE_KEY_DENSE_INDEX_UNREADABLE,
                        "ensureValidDenseIndex: part {} has a corrupt `{}` ({}) and the "
                        "storage is readonly, so it cannot be rebuilt; failing the load",
                        part->name, SSTIndexWriter::FILE_NAME, reason);
                LOG_WARNING(log, "ensureValidDenseIndex: part {} has a corrupt `{}` ({}); "
                            "removing and rebuilding",
                            part->name, SSTIndexWriter::FILE_NAME, reason);
                storage.removeFileIfExists(SSTIndexWriter::FILE_NAME);
                break;  /// fall through to the rebuild path below
            case DenseIndexSSTStatus::Transient:
                /// Do not delete or rebuild: the file may be healthy but momentarily
                /// unreadable. Fail the load with a distinguished code the caller
                /// re-raises (instead of detaching the part as broken) so a
                /// retry/restart can recover the untouched file.
                throw Exception(ErrorCodes::UNIQUE_KEY_DENSE_INDEX_UNREADABLE,
                    "ensureValidDenseIndex: could not validate `{}` for part {} ({}); "
                    "leaving it in place and failing the load for retry",
                    SSTIndexWriter::FILE_NAME, part->name, reason);
        }
#else
        /// Without RocksDB we cannot open/validate the SST; presence is all we
        /// can check (and the probe path is unavailable anyway). Keep the part.
        return;
#endif
    }

    /// Rebuild path, reached only by a part with no SST checksum entry (a
    /// missing file on a part that has one is already rejected by
    /// `checkConsistencyBase`). A rebuild is a write: on readonly storage fail
    /// the load closed - the part must not activate without a probeable index,
    /// and detaching (a rename) is not possible either.
    if (!storage_is_writable)
        throw Exception(ErrorCodes::UNIQUE_KEY_DENSE_INDEX_UNREADABLE,
            "ensureValidDenseIndex: part {} is missing `{}` and the storage is "
            "readonly, so it cannot be rebuilt; failing the load",
            part->name, SSTIndexWriter::FILE_NAME);

    /// Fail closed if any UK column is missing from the part: a non-empty UK
    /// part with no dense index would let duplicate keys slip past the probe.
    /// The caller detaches the part as broken rather than activating it.
    const auto & part_cols = part->getColumns();
    for (const auto & uk_name : uk_names)
    {
        if (!part_cols.tryGetByName(uk_name).has_value())
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "ensureValidDenseIndex: part {} is missing UK column '{}'; cannot rebuild dense index",
                part->name, uk_name);
    }

    try
    {
#if USE_ROCKSDB
        Stopwatch rebuild_watch;
        Block accumulated = readUniqueKeyColumns(data, part, metadata_snapshot, uk_names);
        /// The index maps part offsets, so the read must yield every row of the part.
        if (accumulated.rows() != part->rows_count)
            throw Exception(ErrorCodes::CORRUPTED_DATA,
                "ensureValidDenseIndex: part {} has rows_count={} but sequential read yielded {} rows; "
                "cannot rebuild dense index",
                part->name, part->rows_count, accumulated.rows());

        const UInt64 rows = accumulated.rows();
        const auto own_kills = readOwnKills(*part);
        /// Densify the accumulated UK columns: chunk columns are densified in
        /// `readUniqueKeyColumns`, but the accumulator is cloned from the
        /// pipeline header, which may carry a `ColumnSparse`, so the merged
        /// column can still be sparse. `ColumnSparse` has no comparable
        /// serialization for the SST encoding. No-op for already dense columns.
        for (size_t col = 0; col < accumulated.columns(); ++col)
        {
            auto & column = accumulated.getByPosition(col);
            column.column = column.column->convertToFullColumnIfSparse();
        }

        /// `unique_key_max_encoded_size` is an INSERT-time ingestion policy (a
        /// check-only bound in `encodeBlock`); the rebuild re-encodes rows the
        /// server already accepted at INSERT, so no cap applies here.
        ///
        /// `SSTIndexWriter::writeSortedKeys` commits in one step: it records the file in
        /// `part->checksums` (overwriting the stale entry of the removed corrupt
        /// SST) and finalizes + fsyncs it inline before `writeChecksums` below -
        /// the SST must be durable before its checksum is, or a crash would
        /// reintroduce the missing-SST inconsistency the rebuild fixes.
        auto keys = SSTIndexWriter::sortKeys(
            accumulated,
            uk_names,
            metadata_snapshot->getSortingKeyColumns(),
            metadata_snapshot->getSortingKeyReverseFlags(),
            /*permutation=*/nullptr,
            /*max_encoded_size=*/std::numeric_limits<UInt64>::max());
        if (own_kills)
            dropOwnKilledRowsOfRepeatedKeys(keys, *own_kills);
        SSTIndexWriter::writeSortedKeys(storage, keys, part->checksums, /*fsync=*/true, data.getContext());

        part->writeChecksums(part->checksums, data.getContext()->getWriteSettings());
        part->setBytesOnDisk(part->checksums.getTotalSizeOnDisk());
        part->setBytesUncompressedOnDisk(part->checksums.getTotalSizeUncompressedOnDisk());

        const UInt64 elapsed_us = rebuild_watch.elapsedMicroseconds();
        ProfileEvents::increment(ProfileEvents::UniqueKeyLoadTimeSSTRebuildCount);
        ProfileEvents::increment(ProfileEvents::UniqueKeyLoadTimeSSTRebuildMicroseconds, elapsed_us);

        LOG_INFO(log, "ensureValidDenseIndex: rebuilt `{}` for part {} ({} rows, {} us)",
                 SSTIndexWriter::FILE_NAME, part->name, rows, elapsed_us);
#else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "ensureValidDenseIndex: part {} needs a UNIQUE KEY dense index but the server was built without RocksDB",
            part->name);
#endif
    }
    catch (...)
    {
        /// A rebuild that throws leaves the part without a usable dense index;
        /// surface it to the caller so the part is detached as broken rather
        /// than activated. (Re-throw the original error.)
        tryLogCurrentException(log,
            "ensureValidDenseIndex: SST rebuild failed for part " + part->name);
        throw;
    }
}


void UniqueKeyDenseIndexOps::copyDenseIndex(const IDataPartStorage & source, IDataPartStorage & destination, bool fsync)
{
    auto in = source.readFile(SSTIndexWriter::FILE_NAME, getReadSettings(), std::nullopt);
    auto out = destination.writeFile(SSTIndexWriter::FILE_NAME, DBMS_DEFAULT_BUFFER_SIZE, {});
    copyData(*in, *out);
    out->finalize();
    if (fsync)
        out->sync();
}

void UniqueKeyDenseIndexOps::onPartAttach(MutableDataPartPtr & part) const
{
    if (!part)
        return;
    /// Attach paths write (the part was just moved/created), so the storage is
    /// writable by construction.
    ensureValidDenseIndex(part, /*storage_is_writable=*/true);
}


Block UniqueKeyDenseIndexOps::readUniqueKeyColumns(
    const MergeTreeData & data,
    const std::shared_ptr<const IMergeTreeDataPart> & part,
    const StorageMetadataPtr & metadata_snapshot,
    const Names & uk_names)
{
    /// Read the part's UK columns through a single-part storage view — the same
    /// `StorageFromMergeTreeDataPart` path projection materialization and MutateTask
    /// use. Force an unmasked read: the dense index must map every physical row's
    /// `_part_offset`, so `apply_deleted_mask=false` keeps the `_row_exists`
    /// lightweight-delete filter out (deadness is tracked by the DeleteBitmap).
    auto context = Context::createCopy(data.getContext());
    context->setSetting("apply_deleted_mask", false);
    auto mutations_snapshot = data.getMutationsSnapshot({});
    auto storage_from_part = std::make_shared<StorageFromMergeTreeDataPart>(
        std::const_pointer_cast<const IMergeTreeDataPart>(part), mutations_snapshot);

    auto storage_snapshot = storage_from_part->getStorageSnapshot(metadata_snapshot, context);

    QueryPlan plan;
    SelectQueryInfo query_info;
    /// The `ReadFromMergeTree` ctor calls `SelectQueryInfo::isFinal()`, which
    /// dereferences `query` when neither `query_tree` nor
    /// `table_expression_modifiers` is set — so a plain (non-FINAL) `ASTSelectQuery`
    /// is required here.
    query_info.query = make_intrusive<ASTSelectQuery>();
    const size_t max_block_size = context->getSettingsRef()[Setting::max_block_size];
    storage_from_part->read(
        plan, uk_names, storage_snapshot, query_info, context,
        QueryProcessingStage::FetchColumns, max_block_size, /*num_streams=*/1);

    /// An uninitialized plan means the storage produced no reader (nothing to
    /// read). Return an empty block; the caller fails closed on a non-empty part.
    if (!plan.isInitialized())
        return storage_snapshot->getSampleBlockForColumns(uk_names).cloneEmpty();

    auto builder = plan.buildQueryPipeline(
        QueryPlanOptimizationSettings(context), BuildQueryPipelineSettings(context));
    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(*builder));

    /// Snapshot the header before binding to the executor — once bound, the
    /// pipeline transitions out of the state `getHeader()` asserts on.
    const auto pipeline_header = pipeline.getHeader();
    PullingPipelineExecutor executor(pipeline);

    MutableColumns accum_columns = pipeline_header.cloneEmptyColumns();
    Block chunk;
    while (executor.pull(chunk))
    {
        if (chunk.rows() == 0)
            continue;
        for (size_t c = 0; c < chunk.columns(); ++c)
        {
            /// Chunk columns may arrive sparsely serialized; inserting them into
            /// the dense accumulator would fail, and `ColumnSparse` has no
            /// comparable serialization for the SST encoding either. No-op for
            /// already dense columns.
            auto chunk_column = chunk.getByPosition(c).column->convertToFullColumnIfSparse();
            accum_columns[c]->insertRangeFrom(*chunk_column, 0, chunk.rows());
        }
    }

    Block accumulated = pipeline_header.cloneEmpty();
    for (size_t c = 0; c < accum_columns.size(); ++c)
        accumulated.getByPosition(c).column = std::move(accum_columns[c]);
    return accumulated;
}

}
