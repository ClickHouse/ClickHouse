#include <base/pathToString.h>
#include <Storages/ColumnSize.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/IMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/PrimaryIndexLoader.h>
#include <Storages/MergeTree/MergeTreeDataPartCompact.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/ReplicatedMergeTreePartHeader.h>
#include <Storages/MergeTree/DataPartStorageOnDiskBase.h>
#include <Storages/MergeTree/ColumnsCache.h>

#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNullable.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedReadBufferFromFile.h>
#include <Compression/CompressionCodecMultiple.h>
#include <Compression/CompressionFactory.h>
#include <Compression/getCompressionCodecForFile.h>
#include <Core/Defines.h>
#include <Core/NamesAndTypes.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/hasNullable.h>
#include <IO/HashingWriteBuffer.h>
#include <IO/PackedFilesReader.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/MergeTreeTransaction.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadataOnDisk.h>
#if CLICKHOUSE_CLOUD
#include <Interpreters/MergeTreeTransaction/VersionMetadataOnKeeper.h>
#endif
#include <Interpreters/TransactionManager.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/parseQuery.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MergeTree/Backup.h>
#include <Storages/MergeTree/LoadedMergeTreeDataPartInfoForReader.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityAdaptive.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityConstant.h>
#include <Storages/MergeTree/MergeTreeIndices.h>
#include <Storages/MergeTree/MergeTreeMarksLoader.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/PatchParts/PatchPartsUtils.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapCache.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapFileOps.h>
#include <Storages/MergeTree/PrimaryIndexCache.h>
#include <Storages/MergeTree/StatisticsCache.h>
#include <Storages/MergeTree/StatisticsSerialization.h>
#include <Storages/MergeTree/UniqueKey/SSTIndexWriter.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyIndexCache.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeySSTProbe.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeySSTReaderCache.h>
#include <Storages/MergeTree/checkDataPart.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <base/JSON.h>
#include <base/getThreadId.h>

#include <unordered_set>

#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/ProfileEvents.h>
#include <Common/StackTrace.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUTImpl.h>
#include <Common/DimensionalMetrics.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/FieldAccurateComparison.h>
#include <Common/Jemalloc.h>
#include <Common/JemallocMergeTreeArena.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/ThreadStatus.h>
#include <Common/TransactionID.h>
#include <Common/UniqueLock.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/thread_local_rng.h>

#include <Disks/DiskObjectStorage/DiskObjectStorage.h>
#include <Disks/IO/CachedOnDiskReadBufferFromFile.h>
#include <Disks/IDiskTransaction.h>
#include <Disks/IDisk.h>

#include <base/defines.h>
#include <atomic>
#include <exception>
#include <mutex>
#include <optional>
#include <string_view>
#include <ranges>


namespace CurrentMetrics
{
    extern const Metric PartsTemporary;
    extern const Metric PartsPreCommitted;
    extern const Metric PartsCommitted;
    extern const Metric PartsPreActive;
    extern const Metric PartsActive;
    extern const Metric PartsOutdated;
    extern const Metric PartsDeleting;
    extern const Metric PartsDeleteOnDestroy;

    extern const Metric PartsWide;
    extern const Metric PartsCompact;
}

namespace ProfileEvents
{
    extern const Event LoadedStatisticsMicroseconds;
    extern const Event LoadedPartStatistics;
    extern const Event LoadedPartStatisticsMicroseconds;
    extern const Event UniqueKeySSTReaderCacheHits;
    extern const Event UniqueKeySSTReaderCacheMisses;
}

namespace DimensionalMetrics
{
    extern MetricFamily & MergeTreeParts;
}

namespace DB
{

namespace ServerSetting
{
    extern const ServerSettingsDouble statistics_cache_prewarm_ratio;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_remote_fs_zero_copy_replication;
    extern const MergeTreeSettingsBool exclude_deleted_rows_for_part_size_in_merge;
    extern const MergeTreeSettingsBool fsync_part_directory;
    extern const MergeTreeSettingsBool load_existing_rows_count_for_old_parts;
    extern const MergeTreeSettingsBool primary_key_lazy_load;
    extern const MergeTreeSettingsFloat primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns;
    extern const MergeTreeSettingsFloat ratio_of_defaults_for_sparse_serialization;
    extern const MergeTreeSettingsBool columns_and_secondary_indices_sizes_lazy_calculation;
    extern const MergeTreeSettingsMergeTreeSerializationInfoVersion serialization_info_version;
}

namespace Setting
{
    extern const SettingsBool merge_tree_use_prefixes_deserialization_thread_pool;
    extern const SettingsBool use_streaming_marks_compression;
}

namespace ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
    extern const int DIRECTORY_ALREADY_EXISTS;
    extern const int LOGICAL_ERROR;
    extern const int NO_FILE_IN_DATA_PART;
    extern const int CORRUPTED_DATA;
    extern const int NOT_FOUND_EXPECTED_DATA_PART;
    extern const int BAD_SIZE_OF_FILE_IN_DATA_PART;
    extern const int BAD_TTL_FILE;
    extern const int NOT_IMPLEMENTED;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int NUMBER_OF_COLUMNS_DOESNT_MATCH;
    extern const int BROKEN_PROJECTION;
}

namespace FailPoints
{
    extern const char remove_merge_tree_part_delay[];
    extern const char merge_tree_load_statistics_throw[];
}

void MergeTreePartMinMaxIndex::load(const IMergeTreeDataPart & part)
{
    const auto metadata_snapshot = part.getMetadataSnapshot();
    const auto data_settings = part.storage.getSettings();

    const auto & part_info = part.isProjectionPart() ? part.getParentPart()->info : part.info;
    const bool fill_virtuals = !part_info.isPatch() && part_info.getBlocksCount() == 1 && part_info.level == 0 && part_info.mutation == 0;

    for (const auto & [column_name, column_type] : MergeTreeData::getMinMaxColumns(*metadata_snapshot, data_settings))
    {
        if (fill_virtuals || part.isSystemColumnInvalidated(column_name))
        {
            if (auto range = getComputedBlockColumnRange(column_name, part, part.rows_count, *metadata_snapshot))
            {
                hyperrectangle.push_back(std::move(*range));
                continue;
            }
        }

        const String file_name = "minmax_" + getFileColumnName(column_name, part.checksums) + ".idx";

        /// Treat missing columns as universe range so they don't prune; the file gets created on the next merge or mutation.
        auto file = part.readFileIfExists(file_name);
        if (!file)
        {
            hyperrectangle.emplace_back(Range::createWholeUniverse());
            continue;
        }

        hyperrectangle.push_back(readRange(*column_type, *file));
    }
    initialized = true;
}

void MergeTreePartMinMaxIndex::writeRange(const Range & range, const IDataType & type, WriteBuffer & out)
{
    auto serialization = type.getDefaultSerialization();
    serialization->serializeBinary(range.left, out, getDefaultFormatSettings());
    serialization->serializeBinary(range.right, out, getDefaultFormatSettings());
}

Range MergeTreePartMinMaxIndex::readRange(const IDataType & type, ReadBuffer & in)
{
    auto serialization = type.getDefaultSerialization();
    auto read_bound = [&]
    {
        Field bound;
        serialization->deserializeBinary(bound, in, getDefaultFormatSettings());
        normalizeBoolFields(bound);
        // NULL_LAST
        if (bound.isNull())
            bound = POSITIVE_INFINITY;
        return bound;
    };
    Field min_val = read_bound();
    Field max_val = read_bound();
    return Range(min_val, true, max_val, true);
}

MergeTreePartMinMaxIndex::WrittenFiles MergeTreePartMinMaxIndex::store(
    StorageMetadataPtr metadata_snapshot, IDataPartStorage & part_storage, Checksums & out_checksums, const MergeTreeSettingsPtr & storage_settings, const WriteSettings & settings) const
{
    return store(MergeTreeData::getMinMaxColumns(*metadata_snapshot, storage_settings), part_storage, out_checksums, storage_settings, settings);
}

MergeTreePartMinMaxIndex::WrittenFiles MergeTreePartMinMaxIndex::store(
    const NamesAndTypesList & columns_to_write,
    IDataPartStorage & part_storage,
    Checksums & out_checksums,
    const MergeTreeSettingsPtr & storage_settings,
    const WriteSettings & settings) const
{
    if (!initialized)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Attempt to store uninitialized MinMax index for part {}. This is a bug",
            part_storage.getFullPath());

    WrittenFiles written_files;

    /// This index is materialized as a prefix of `columns_to_write`, never as an arbitrary subset of it.
    /// The columns come in a fixed order, grouped into segments that are appended as the index is extended -
    /// see the note on `MergeTreePartMinMaxIndexColumns` in `Core/SettingsEnums.h` - and everything that
    /// reads the index expresses "how much of it this part has" as a single width rather than as a set of
    /// columns: `merge` truncates to the shorter of two indices, `getProbablyWrittenFiles` derives the file
    /// names from the leading columns, and `KeyCondition::checkInHyperrectangle` treats every column past
    /// the width as unknown. So both loops below stop rather than skip ahead: a part that materialized
    /// column `k + 1` but not column `k` cannot be described by a width.
    size_t i = 0;
    for (const auto & [column_name, column_type] : columns_to_write)
    {
        /// The caller's index is narrower than the current set of minmax columns: it was built before the
        /// index was extended, and the columns it does not know about are not materialized yet.
        if (i >= hyperrectangle.size())
            break;

        /// An unknown range: `load` gives the whole universe to a column whose file is missing, and its
        /// infinite bounds cannot be serialized into a non-nullable column. Stopping here is not only what
        /// the prefix rule demands, it is also the only sound thing to do, because this guard is per column
        /// type: a `Nullable` column further down the list would not hit it, and its whole-universe range
        /// would serialize as `NULL, NULL` - which `load` reads back, under `NULL_LAST`, as `[+inf, +inf]`,
        /// the range of a part holding nothing but `NULL`s, and the part would be pruned away from queries
        /// whose result it belongs to.
        if (!isNullableOrLowCardinalityNullable(column_type) && (hyperrectangle[i].left.isNull() || hyperrectangle[i].right.isNull()))
            break;

        String file_name = "minmax_" + getFileColumnName(column_name, storage_settings, part_storage) + ".idx";

        /// The caller may have carried the file over already — a mutation that does not rewrite the whole
        /// part hardlinks the source part's files, so the file in the new part shares its inode with the
        /// source part and writing through it would corrupt the source part. The column is materialized
        /// either way, so the prefix does not end here and the remaining columns are still written.
        if (out_checksums.files.contains(file_name))
        {
            ++i;
            continue;
        }

        auto out = part_storage.writeFile(file_name, 4096, settings);
        HashingWriteBuffer out_hashing(*out);
        writeRange(hyperrectangle[i], *column_type, out_hashing);
        out_hashing.finalize();
        out_checksums.files[file_name].file_size = out_hashing.count();
        out_checksums.files[file_name].file_hash = out_hashing.getHash();
        out->preFinalize();
        written_files.emplace_back(std::move(out));
        ++i;
    }

    return written_files;
}

void MergeTreePartMinMaxIndex::update(const Block & block, const NamesAndTypesList & columns_to_update, const ColumnsDescription & table_columns)
{
    if (block.rows() == 0)
        return;

    if (!initialized)
        hyperrectangle.reserve(columns_to_update.size());

    size_t i = 0;
    for (const auto & [column_name, column_type] : columns_to_update)
    {
        FieldRef min_value = NEGATIVE_INFINITY;
        FieldRef max_value = POSITIVE_INFINITY;
        if (hasMeaningfulFieldExtremes(*column_type))
        {
            /// Next to a `Map` column `a` and a `Tuple` column `a.key_x`, the subcolumn `a.key_x.y` is the element
            /// of `a.key_x`, not a subcolumn of the value of the key `x.y` of `a`.
            const ColumnWithTypeAndName column_and_type = block.has(column_name)
                ? block.getByName(column_name)
                : table_columns.getSubcolumnFromBlock(block, column_name);
            const auto & src_column = column_and_type.column;
            /// Only LowCardinality needs unwrapping to expose a nested Nullable; gate the call so other
            /// columns are untouched. LC(Nullable(T)) then takes getExtremesNullLast (keeps the +inf NULL
            /// sentinel; otherwise mixed NULL/non-NULL parts lose it and IS NULL wrongly prunes). getExtremes
            /// on LC materializes internally too, so this adds no extra work.
            const auto column = src_column->lowCardinality() ? src_column->convertToFullColumnIfLowCardinality() : src_column;
            if (const auto * column_nullable = typeid_cast<const ColumnNullable *>(column.get()))
                column_nullable->getExtremesNullLast(min_value, max_value, 0, column->size());
            else
                column->getExtremes(min_value, max_value, 0, column->size());
        }

        if (!initialized)
            hyperrectangle.emplace_back(min_value, true, max_value, true);
        else
        {
            if (hyperrectangle.size() != columns_to_update.size())
                throw Exception(ErrorCodes::NUMBER_OF_COLUMNS_DOESNT_MATCH,
                    "Part-level min-max index size ({}) does not match the number of columns to update ({})",
                    hyperrectangle.size(), columns_to_update.size());

            hyperrectangle[i].left = accurateLess(hyperrectangle[i].left, min_value) ? hyperrectangle[i].left : min_value;
            hyperrectangle[i].right = accurateLess(hyperrectangle[i].right, max_value) ? max_value : hyperrectangle[i].right;
        }

        ++i;
    }

    initialized = true;
}

void MergeTreePartMinMaxIndex::merge(const MergeTreePartMinMaxIndex & other)
{
    if (!other.initialized)
        return;

    if (!initialized)
    {
        hyperrectangle = other.hyperrectangle;
        initialized = true;
    }
    else
    {
        while (hyperrectangle.size() > other.hyperrectangle.size())
            hyperrectangle.pop_back();

        for (size_t i = 0; i < hyperrectangle.size(); ++i)
        {
            hyperrectangle[i].left = accurateLess(hyperrectangle[i].left, other.hyperrectangle[i].left)
                ? hyperrectangle[i].left
                : other.hyperrectangle[i].left;
            hyperrectangle[i].right = accurateLess(hyperrectangle[i].right, other.hyperrectangle[i].right)
                ? other.hyperrectangle[i].right
                : hyperrectangle[i].right;
        }
    }
}

/// A part that was mutated before the index started to be materialized for mutated parts has no
/// `minmax__block_number.idx` of its own, and `load` is not allowed to synthesize the range for it, so the
/// range came back as the whole universe; a part loaded before `part_minmax_index_columns` was widened to
/// cover the block columns carries an index without their slots at all. Re-deriving the ranges here heals
/// the part on the next column-only mutation or merge instead of carrying the lost ranges forward.
///
/// The repaired `_block_number` range is the block range of the source part's own name,
/// `[min_block, max_block]`: the `_block_number` of every row is the number of the block that inserted it,
/// and merges and mutations only ever combine parts whose blocks lie within the resulting part's range (a
/// part without a physically stored `_block_number` column even reads the column back as the constant
/// `min_block`). For a part that still covers a single block the range degenerates to the exact value
/// `load` would have synthesized.
///
/// The `_block_offset` range is repairable only while the source part is a single never-mutated block -
/// exactly the shape `load` still synthesizes the range for. Such a part holds every row of its block, so
/// the offsets are `[0, rows_count - 1]`, and a mutation that does not rewrite the whole part or an
/// ordinary non-row-reducing merge keeps every row, so the range carries over to the new part unchanged.
/// Once the chain has passed through a row-dropping mutation, rows may have been dropped and the row count
/// of the original block is no longer recoverable, so the range is left as the whole universe, which does
/// not prune but is not wrong either.
void MergeTreePartMinMaxIndex::repairInheritedBlockColumns(const IMergeTreeDataPart & source_part, const StorageMetadataPtr & metadata_snapshot)
{
    const auto & source_info = source_part.info;
    if (!initialized || source_part.isProjectionPart() || source_info.isPatch())
        return;

    const auto columns = MergeTreeData::getMinMaxColumns(*metadata_snapshot, source_part.storage.getSettings());

    /// The inherited index may be narrower than the current set of minmax columns: the block columns are
    /// appended to the set when `part_minmax_index_columns` is widened, and changing the setting does not
    /// reload the parts already in memory, so a part loaded (or written) before the change carries an index
    /// without the block column slots at all. Grow it with unknown (whole universe) ranges - the same value
    /// `load` gives a column whose file is missing - so the block columns are repaired and stored too.
    while (hyperrectangle.size() < columns.size())
        hyperrectangle.emplace_back(Range::createWholeUniverse());

    const bool source_offsets_are_whole_block
        = source_info.getBlocksCount() == 1 && source_info.level == 0 && source_info.mutation == 0 && source_part.rows_count != 0;

    size_t i = 0;
    for (const auto & [column_name, _] : columns)
    {
        if (hyperrectangle[i].left.isNegativeInfinity())
        {
            if (column_name == BlockNumberColumn::name && metadata_snapshot->isVirtualColumn(BlockNumberColumn::name))
                hyperrectangle[i] = Range(source_info.min_block, true, source_info.max_block, true);

            if (column_name == BlockOffsetColumn::name && metadata_snapshot->isVirtualColumn(BlockOffsetColumn::name)
                && source_offsets_are_whole_block)
                hyperrectangle[i] = Range(Field(UInt64(0)), true, Field(UInt64(source_part.rows_count - 1)), true);
        }

        ++i;
    }
}

std::optional<Range> MergeTreePartMinMaxIndex::getComputedBlockColumnRange(
    const String & column_name, const IMergeTreeDataPart & part, size_t rows_count, const StorageInMemoryMetadata & metadata)
{
    if (!metadata.isVirtualColumn(column_name))
        return std::nullopt;

    if (column_name == BlockNumberColumn::name)
    {
        const Field block_number = getFieldForConstVirtualColumn(BlockNumberColumn::name, part);
        return Range(block_number, true, block_number, true);
    }

    if (column_name == BlockOffsetColumn::name)
    {
        if (rows_count == 0)
            return Range::createWholeUniverse();
        return Range(Field(UInt64(0)), true, Field(UInt64(rows_count - 1)), true);
    }

    return std::nullopt;
}

void MergeTreePartMinMaxIndex::setComputedBlockColumns(const IMergeTreeDataPart & part, size_t rows_count, const StorageMetadataPtr & metadata_snapshot)
{
    if (!initialized)
        return;

    size_t i = 0;
    for (const auto & [column_name, _] : MergeTreeData::getMinMaxColumns(*metadata_snapshot, part.storage.getSettings()))
    {
        if (i >= hyperrectangle.size())
            break;

        if (auto range = getComputedBlockColumnRange(column_name, part, rows_count, *metadata_snapshot))
            hyperrectangle[i] = std::move(*range);

        ++i;
    }
}

Names MergeTreePartMinMaxIndex::getProbablyWrittenFiles(const IMergeTreeDataPart & part) const
{
    if (hyperrectangle.empty())
        return {};

    const auto metadata_snapshot = part.getMetadataSnapshot();
    const auto data_settings = part.storage.getSettings();
    const auto & data_part_storage = part.getDataPartStorage();

    /// The hyperrectangle may hold more columns than the current setting prescribes (a wider index that
    /// has not been re-materialized yet), so clamp to what `store` actually writes: its leading prefix.
    auto minmax_columns = MergeTreeData::getMinMaxColumns(*metadata_snapshot, data_settings);
    if (minmax_columns.size() > hyperrectangle.size())
        minmax_columns.resize(hyperrectangle.size());

    return minmax_columns.getNames()
        | std::views::transform([&](const auto & column_name) { return "minmax_" + getFileColumnName(column_name, data_settings, data_part_storage) + ".idx"; })
        | std::ranges::to<Names>();
}

String MergeTreePartMinMaxIndex::getFileColumnName(const String & column_name, const MergeTreeSettingsPtr & storage_settings_, const IDataPartStorage & data_part_storage)
{
    return replaceFileNameToHashIfNeeded(escapeForFileName(column_name), *storage_settings_, &data_part_storage);
}

String MergeTreePartMinMaxIndex::getFileColumnName(const String & column_name, const Checksums & checksums_)
{
    String stream_name = escapeForFileName(column_name);
    if (checksums_.files.contains("minmax_" + stream_name + ".idx"))
        return stream_name;

    auto hash = sipHash128String(stream_name);
    if (checksums_.files.contains("minmax_" + hash + ".idx"))
        return hash;
    return stream_name;
}

IMergeTreeDataPart::MinMaxIndexPtr IMergeTreeDataPart::getMinMaxIndex() const
{
    std::lock_guard lock(minmax_idx_mutex);

    if (minmax_idx)
        return minmax_idx;

    /// Build the lazily-materialized index in the parts arena. Reloaded parts and the zero-level path
    /// that resets a virtual minmax column to null (see MergeTreeDataWriter) first create it here.
    /// Part-lifetime metadata, so it is not charged to whichever query happens to materialize it
    /// either; see `setColumns` for why.
    ServerOwnedMemoryScope not_charged_to_the_query;
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

    if (is_temp || isEmpty())
    {
        minmax_idx = std::make_shared<MinMaxIndex>();
    }
    else
    {
        minmax_idx = std::make_shared<MinMaxIndex>();
        minmax_idx->load(*this);
    }

    return minmax_idx;
}

void IMergeTreeDataPart::setMinMaxIndex(MinMaxIndexPtr minmax_index) const
{
    /// Part-lifetime metadata: not charged to the query that builds it, see `setColumns`. Kept outside
    /// the `isEnabled` check below so the exclusion does not depend on the arena feature.
    ServerOwnedMemoryScope not_charged_to_the_query;

    /// Re-home the index into the parts arena (deep copy under the scope, then adopt), same rationale as
    /// `setColumns`. The index is one of the larger part-lifetime metadata structures and is built outside
    /// the arena on the insert and mutation paths.
    if (minmax_index && JemallocMergeTreeArena::isEnabled())
    {
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        minmax_index = std::make_shared<MinMaxIndex>(*minmax_index);
    }

    std::lock_guard lock(minmax_idx_mutex);
    minmax_idx = std::move(minmax_index);
}

void IMergeTreeDataPart::incrementStateMetric(MergeTreeDataPartState state_) const
{
    switch (state_)
    {
        case MergeTreeDataPartState::Temporary:
            CurrentMetrics::add(CurrentMetrics::PartsTemporary);
            return;
        case MergeTreeDataPartState::PreActive:
            CurrentMetrics::add(CurrentMetrics::PartsPreActive);
            CurrentMetrics::add(CurrentMetrics::PartsPreCommitted);
            return;
        case MergeTreeDataPartState::Active:
            CurrentMetrics::add(CurrentMetrics::PartsActive);
            CurrentMetrics::add(CurrentMetrics::PartsCommitted);
            return;
        case MergeTreeDataPartState::Outdated:
            storage.total_outdated_parts_count.fetch_add(1, std::memory_order_relaxed);
            CurrentMetrics::add(CurrentMetrics::PartsOutdated);
            return;
        case MergeTreeDataPartState::Deleting:
            CurrentMetrics::add(CurrentMetrics::PartsDeleting);
            return;
        case MergeTreeDataPartState::DeleteOnDestroy:
            CurrentMetrics::add(CurrentMetrics::PartsDeleteOnDestroy);
            return;
    }
}

void IMergeTreeDataPart::decrementStateMetric(MergeTreeDataPartState state_) const
{
    switch (state_)
    {
        case MergeTreeDataPartState::Temporary:
            CurrentMetrics::sub(CurrentMetrics::PartsTemporary);
            return;
        case MergeTreeDataPartState::PreActive:
            CurrentMetrics::sub(CurrentMetrics::PartsPreActive);
            CurrentMetrics::sub(CurrentMetrics::PartsPreCommitted);
            return;
        case MergeTreeDataPartState::Active:
            CurrentMetrics::sub(CurrentMetrics::PartsActive);
            CurrentMetrics::sub(CurrentMetrics::PartsCommitted);
            return;
        case MergeTreeDataPartState::Outdated:
            storage.total_outdated_parts_count.fetch_sub(1, std::memory_order_relaxed);
            CurrentMetrics::sub(CurrentMetrics::PartsOutdated);
            return;
        case MergeTreeDataPartState::Deleting:
            CurrentMetrics::sub(CurrentMetrics::PartsDeleting);
            return;
        case MergeTreeDataPartState::DeleteOnDestroy:
            CurrentMetrics::sub(CurrentMetrics::PartsDeleteOnDestroy);
            return;
    }
}

static void incrementTypeMetric(MergeTreeDataPartType type)
{
    switch (type.getValue())
    {
        case MergeTreeDataPartType::Wide:
            CurrentMetrics::add(CurrentMetrics::PartsWide);
            return;
        case MergeTreeDataPartType::Compact:
            CurrentMetrics::add(CurrentMetrics::PartsCompact);
            return;
        case MergeTreeDataPartType::Unknown:
            return;
    }
}

static void decrementTypeMetric(MergeTreeDataPartType type)
{
    switch (type.getValue())
    {
        case MergeTreeDataPartType::Wide:
            CurrentMetrics::sub(CurrentMetrics::PartsWide);
            return;
        case MergeTreeDataPartType::Compact:
            CurrentMetrics::sub(CurrentMetrics::PartsCompact);
            return;
        case MergeTreeDataPartType::Unknown:
            return;
    }
}

IMergeTreeDataPart::IMergeTreeDataPart(
    const MergeTreeData & storage_,
    const MergeTreeSettings & storage_settings,
    const String & name_,
    const MergeTreePartInfo & info_,
    const MutableDataPartStoragePtr & data_part_storage_,
    Type part_type_,
    const IMergeTreeDataPart * parent_part_,
    PartDirIntent intent,
    [[maybe_unused]] bool persist_version_metadata)
    : DataPartStorageHolder(data_part_storage_)
    , storage(storage_)
    , name(mutable_name)
    , info(info_)
    , index_granularity_info(storage_, storage_settings, part_type_)
    , columns_sizes(std::make_shared<ColumnSizeByName>())
    , secondary_index_sizes(std::make_shared<IndexSizeByName>())
    , part_type(part_type_)
    , parent_part(parent_part_)
    , parent_part_name(parent_part ? parent_part->name : "")
    , mutable_name(name_)
{
    auto component_guard = Coordination::setCurrentComponent("IMergeTreeDataPart::IMergeTreeDataPart");
#if CLICKHOUSE_CLOUD
    /// NOLINT(storage-cast): `storage` is the part's own table, never a proxy.
    if (const auto * smt = dynamic_cast<const StorageSharedMergeTree *>(&storage))
    {
        /// Temporary, attaching and projection parts are not committed, so they have no version znode.
        auto part_dir = getDataPartStorage().getPartDirectory();
        bool persist_data = persist_version_metadata
            && !part_dir.starts_with("tmp_")
            && !part_dir.starts_with("detached/attaching_")
            && !part_dir.ends_with(".proj")
            && !part_dir.ends_with(".tmp_proj");

        LOG_TEST(storage.log, "IMergeTreeDataPart {}, part_dir {}, persist_data {}", name, part_dir, persist_data);

        /// No znode exists at this path, so a Keeper access by mistake fails.
        String version_metadata_zk_path;
        if (persist_data)
            version_metadata_zk_path = smt->getZooKeeperVirtualPartsPathInPartition(info.getPartitionId()) + "/" + name;
        else
            version_metadata_zk_path = smt->getZooKeeperPath() + "/not_existing_path/" + name;

        version = std::make_unique<VersionMetadataOnKeeper>(name, &storage, version_metadata_zk_path, persist_data);
    }
    else
#endif
    {
        version = std::make_unique<VersionMetadataOnDisk>(this, intent);
    }

    if (parent_part)
    {
        chassert(parent_part_name.starts_with(parent_part->info.getPartitionId()));     /// Make sure there's no prefix
        state = MergeTreeDataPartState::Active;
    }

    incrementStateMetric(state);
    incrementTypeMetric(part_type);

    DimensionalMetrics::add(
        DimensionalMetrics::MergeTreeParts,
        {stateToString(), part_type.toString(), std::to_string(isProjectionPart())});

    if (intent == PartDirIntent::OpenExisting)
    {
        /// The on-disk mark type wins over the current settings, which the member initializer applied.
        if (auto mrk_type = MergeTreeIndexGranularityInfo::getMarksTypeFromFilesystem(getDataPartStorage()))
            index_granularity_info = MergeTreeIndexGranularityInfo(storage_settings, *mrk_type);
    }

    /// It may be converted to constant index granularity after loading.
    index_granularity = std::make_unique<MergeTreeIndexGranularityAdaptive>();

    /// By default set the order of common metadata files. Later on it can be changed by the part itself.
    getDataPartStorage().setPreferredFileOrder(getCommonMetadataFiles());
}

IMergeTreeDataPart::~IMergeTreeDataPart()
{
    decrementStateMetric(state);
    decrementTypeMetric(part_type);

    /// `shared_part_columns` returns its reference to the per-table cache in its own destructor.

    DimensionalMetrics::sub(
        DimensionalMetrics::MergeTreeParts,
        {stateToString(), part_type.toString(), std::to_string(isProjectionPart())});
}

SharedPartColumnsHolder & SharedPartColumnsHolder::operator=(SharedPartColumnsHolder && other) noexcept
{
    if (this != &other)
    {
        release();
        storage = std::exchange(other.storage, nullptr);
        bundle = std::exchange(other.bundle, SharedPartColumns::getEmpty());
    }
    return *this;
}

SharedPartColumnsHolder::~SharedPartColumnsHolder()
{
    release();
}

void SharedPartColumnsHolder::release() noexcept
{
    if (storage && bundle != SharedPartColumns::getEmpty())
        storage->releaseSharedPartColumns(std::move(bundle));
    storage = nullptr;
    bundle = SharedPartColumns::getEmpty();
}

IMergeTreeDataPart::IndexPtr IMergeTreeDataPart::getIndex() const
{
    std::scoped_lock lock(index_mutex);

    if (index)
        return index;

    if (auto index_cache = storage.getPrimaryIndexCache())
        return loadIndexToCache(*index_cache);

    index = loadIndex();
    return index;
}

IMergeTreeDataPart::IndexPtr IMergeTreeDataPart::tryGetIndex() const
{
    std::scoped_lock lock(index_mutex);
    return index;
}

IMergeTreeDataPart::IndexPtr IMergeTreeDataPart::loadIndexToCache(PrimaryIndexCache & index_cache) const
{
    auto key = PrimaryIndexCache::hash(getPathForCacheKey());
    auto callback = [this] { return loadIndex(); };
    return index_cache.getOrSet(key, callback);
}

void IMergeTreeDataPart::moveIndexToCache(PrimaryIndexCache & index_cache)
{
    std::scoped_lock lock(index_mutex);
    if (!index)
        return;

    auto key = PrimaryIndexCache::hash(getPathForCacheKey());
    index_cache.set(key, std::const_pointer_cast<Index>(index));
    index.reset();

    for (const auto & [_, projection] : projection_parts)
        projection->moveIndexToCache(index_cache);
}

void IMergeTreeDataPart::removeIndexFromCache(PrimaryIndexCache * index_cache) const
{
    if (!index_cache)
        return;

    auto key = PrimaryIndexCache::hash(getPathForCacheKey());
    index_cache->remove(key);
}

/// Remove all vector similarity index cache entries for this part.
/// The cache key must use `getPathForCacheKey` to match the
/// key used during insertion in `MergeTreeIndexReader::read`.
void IMergeTreeDataPart::removeFromVectorIndexCache(VectorSimilarityIndexCache * vector_similarity_index_cache) const
{
    if (!vector_similarity_index_cache)
        return;

    vector_similarity_index_cache->removeEntriesFromCache(getPathForCacheKey());
}

void IMergeTreeDataPart::setIndex(Columns index_columns, bool server_owned)
{
    std::scoped_lock lock(index_mutex);
    if (index)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The index of data part can be set only once");

    /// The index of a written part outlives the query: it is the server's on both sides and lives in the parts arena,
    /// like the one `loadIndex` makes. Arena 0 is the default one.
    std::optional<ServerOwnedMemoryScope> not_charged_to_the_query;
    if (server_owned)
        not_charged_to_the_query.emplace();
    ScopedJemallocThreadArena mergetree_arena_scope(server_owned ? JemallocMergeTreeArena::getArenaIndex() : 0);
    optimizeIndexColumns(index_granularity->getMarksCount(), index_columns);
    /// A copy: the vector may be the caller's, the columns are the server's.
    index = server_owned ? makeServerOwned<Index>(index_columns) : std::make_shared<Index>(std::move(index_columns));
}

void IMergeTreeDataPart::unloadIndex()
{
    std::scoped_lock lock(index_mutex);
    index.reset();
}

bool IMergeTreeDataPart::isIndexLoaded() const
{
    std::scoped_lock lock(index_mutex);
    return index != nullptr;
}

bool IMergeTreeDataPart::isIndexInMemory() const
{
    if (isIndexLoaded())
        return true;

    auto index_cache = storage.getPrimaryIndexCache();
    return index_cache
        && index_cache->contains(PrimaryIndexCache::hash(getPathForCacheKey()));
}

void IMergeTreeDataPart::setName(const String & new_name)
{
    mutable_name = new_name;
    for (auto & proj_part : projection_parts)
        proj_part.second->parent_part_name = new_name;
}

String IMergeTreeDataPart::getNewName(const MergeTreePartInfo & new_part_info) const
{
    if (storage.format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
    {
        /// NOTE: getting min and max dates from the part name (instead of part data) because we want
        /// the merged part name be determined only by source part names.
        /// It is simpler this way when the real min and max dates for the block range can change
        /// (e.g. after an ALTER DELETE command).
        DayNum min_date;
        DayNum max_date;
        MergeTreePartInfo::parseMinMaxDatesFromPartName(name, min_date, max_date);
        return new_part_info.getPartNameV0(min_date, max_date);
    }
    return new_part_info.getPartNameV1();
}

std::optional<size_t> IMergeTreeDataPart::getColumnPosition(const String & column_name) const
{
    const auto & column_name_to_position = shared_part_columns->column_name_to_position;
    auto it = column_name_to_position.find(column_name);
    if (it == column_name_to_position.end())
        return {};
    return it->second;
}


void IMergeTreeDataPart::setState(MergeTreeDataPartState new_state) const
{
    decrementStateMetric(state);
    DimensionalMetrics::sub(
        DimensionalMetrics::MergeTreeParts,
        {stateToString(), part_type.toString(), std::to_string(isProjectionPart())});

    state.store(new_state);

    /// The stamp says since when the part has been outdated, and stays while its removal is retried. A part that
    /// becomes active again (the commit of the part that covered it was rolled back) can be taken by the queries of
    /// the other servers again, so it gets a new stamp when it becomes outdated the next time.
    if (new_state != MergeTreeDataPartState::Outdated && new_state != MergeTreeDataPartState::Deleting)
        removal_lease_sequence.store(0, std::memory_order_release);

    incrementStateMetric(state);
    DimensionalMetrics::add(
        DimensionalMetrics::MergeTreeParts,
        {stateToString(), part_type.toString(), std::to_string(isProjectionPart())});
}

std::string_view IMergeTreeDataPart::stateString(MergeTreeDataPartState state)
{
    return magic_enum::enum_name(state);
}

std::pair<DayNum, DayNum> IMergeTreeDataPart::getMinMaxDate() const
{
    if (storage.minmax_idx_date_column_pos != -1 && getMinMaxIndex()->initialized && !info.isPatch())
    {
        const auto & hyperrectangle = getMinMaxIndex()->hyperrectangle[storage.minmax_idx_date_column_pos];
        /// The range of a column without a file in the part is unknown, see `MergeTreePartMinMaxIndex::load`.
        if (hyperrectangle.left.isNull() || hyperrectangle.right.isNull())
            return {};
        return {
            DayNum(static_cast<DayNum::UnderlyingType>(hyperrectangle.left.safeGet<UInt64>())),
            DayNum(static_cast<DayNum::UnderlyingType>(hyperrectangle.right.safeGet<UInt64>()))};
    }
    return {};
}

std::pair<time_t, time_t> IMergeTreeDataPart::getMinMaxTime() const
{
    if (storage.minmax_idx_time_column_pos != -1 && getMinMaxIndex()->initialized && !info.isPatch())
    {
        const auto & hyperrectangle = getMinMaxIndex()->hyperrectangle[storage.minmax_idx_time_column_pos];
        /// See `getMinMaxDate`.
        if (hyperrectangle.left.isNull() || hyperrectangle.right.isNull())
            return {};

        /// The case of DateTime
        if (hyperrectangle.left.getType() == Field::Types::UInt64)
        {
            chassert(hyperrectangle.right.getType() == Field::Types::UInt64);
            return {hyperrectangle.left.safeGet<UInt64>(), hyperrectangle.right.safeGet<UInt64>()};
        }
        /// The case of DateTime64
        if (hyperrectangle.left.getType() == Field::Types::Decimal64)
        {
            chassert(hyperrectangle.right.getType() == Field::Types::Decimal64);

            auto left = hyperrectangle.left.safeGet<DecimalField<Decimal64>>();
            auto right = hyperrectangle.right.safeGet<DecimalField<Decimal64>>();

            chassert(left.getScale() == right.getScale());

            return {left.getValue() / left.getScaleMultiplier(), right.getValue() / right.getScaleMultiplier()};
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Part minmax index by time is neither DateTime or DateTime64");
    }
    return {};
}


void IMergeTreeDataPart::setColumns(const NamesAndTypesList & new_columns, const SerializationInfoByName & new_infos, int32_t new_metadata_version)
{
    /// Per-part metadata lives as long as the part, and the interned bundle below lives as long as the
    /// cache that shares it between parts — both far longer than the query that writes the part. So the
    /// bytes must not be charged to that query: they are freed much later by a background thread (part
    /// removal, or the cache sweep), which cannot credit them back to the per-user tracker. That tracker
    /// is only reset once the user has no queries left (`ProcessList::remove`), so for a user who always
    /// has one query in flight the charge drifts up forever and eventually trips
    /// `max_memory_usage_for_user` with memory the user does not hold. Charging one unlucky query for a
    /// bundle shared by every other part would be arbitrary on top of that.
    ///
    /// The read path already excludes this (`loadColumnsChecksumsIndexes`, `loadIndex`); the blocker
    /// does the same for every path that builds a part. It stops the `User` tracker and the narrower
    /// ones, so `total_memory_tracker` still accounts the bytes and the server limit still sees them.
    /// Unlike the narrow arena scopes, it covers the whole function: the transient work is freed on
    /// this same thread, so it nets out either way.
    ServerOwnedMemoryScope not_charged_to_the_query;

    {
        /// We avoid covering the whole function with the scope so that transient work stays in the default arena (avoid contention)
        /// The shared bundle and serializations manage their own arena scopes
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        /// A copy, so that the part does not keep objects the writer was charged for.
        serialization_infos = new_infos.clone();
    }

    metadata_version = new_metadata_version;

    /// This runs again on the same part in the empty-column rewrite paths, and the nested caches only
    /// reclaim entries that are already expired when they sweep (below, or inside `getSerializations`).
    serializations = SharedPartColumns::getEmptySerializations();

    /// Install the bundle into the part before anything below can throw: the holder returns the
    /// reference to the cache in its destructor, so once it is in the member the part is
    /// responsible for it even when building the serializations fails and this part never finishes
    /// loading. The move-assignment returns the previously held reference.
    if (auto new_shared_part_columns = storage.getSharedPartColumnsForColumns(new_columns); shared_part_columns.get() != new_shared_part_columns.get())
        shared_part_columns = std::move(new_shared_part_columns);

    serializations = shared_part_columns->getSerializations(serialization_infos);
}

String IMergeTreeDataPart::getProjectionName() const
{
    if (!parent_part)
        return "";

    if (!temp_projection_block_number)
        return name;

    if (!is_temp)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary block number {} is set but projection part {} is not temporary", *temp_projection_block_number, name);

    String suffix = "_" + std::to_string(*temp_projection_block_number);

    if (!name.ends_with(suffix))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Temporary block number {} is set but projection part {} doesn't have it in name's suffix", *temp_projection_block_number, name);

    auto pos = name.rfind(suffix);
    chassert(pos != std::string::npos);
    return name.substr(0, pos);
}

StorageMetadataPtr IMergeTreeDataPart::getMetadataSnapshot() const
{
    if (info.isPatch())
        return storage.getPatchPartMetadata(*this, storage.getContext()).metadata;

    const auto metadata_snapshot = storage.getInMemoryMetadataPtr(storage.getContext(), false);
    if (!parent_part)
        return StorageMetadataPtr(metadata_snapshot);

    return metadata_snapshot->projections.get(getProjectionName()).metadata;
}

NameAndTypePair IMergeTreeDataPart::getColumn(const String & column_name) const
{
    return getColumnsDescription().getColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name);
}

std::optional<NameAndTypePair> IMergeTreeDataPart::tryGetColumn(const String & column_name) const
{
    return getColumnsDescription().tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name);
}

std::optional<NameAndTypePair> tryGetColumnOfPartForTable(
    const ColumnsDescription & part_columns, const String & column_name, const ColumnsDescription & table_columns)
{
    /// A name without a dot is not a subcolumn, neither in the table nor in the part, so it can only be answered by
    /// the column that the part stores under that name. This is the common case, and it costs one lookup instead
    /// of two (the lookups are noticeable for tables with thousands of columns).
    if (!column_name.contains('.'))
        return part_columns.tryGetPhysical(column_name);

    if (table_columns.hasPhysical(column_name))
        return part_columns.tryGetPhysical(column_name);

    auto column_in_part = part_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name);
    if (!column_in_part)
        return {};

    /// The table can resolve the name through another column than the part only if it has a column, named like a
    /// prefix of the name, other than the column that holds the name in the part. That is rare, so the lookup in the
    /// table, which is as costly as the one in the part for a dynamic subcolumn, is done only in that case.
    const auto & name_in_part_storage = column_in_part->getNameInStorage();
    bool table_may_resolve_otherwise = false;
    for (const auto & [prefix, _] : Nested::getAllColumnAndSubcolumnPairs(column_name))
    {
        if (prefix != name_in_part_storage && table_columns.hasPhysical(String(prefix)))
        {
            table_may_resolve_otherwise = true;
            break;
        }
    }

    if (!table_may_resolve_otherwise)
        return column_in_part;

    auto column_in_table = table_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name);
    if (column_in_table && column_in_table->isSubcolumn() && column_in_table->getNameInStorage() != name_in_part_storage)
        return {};

    return column_in_part;
}

std::optional<NameAndTypePair> IMergeTreeDataPart::tryGetColumnForTable(const String & column_name, const ColumnsDescription & table_columns) const
{
    return tryGetColumnOfPartForTable(getColumnsDescription(), column_name, table_columns);
}

SerializationPtr IMergeTreeDataPart::getSerialization(const String & column_name) const
{
    auto serialization = tryGetSerialization(column_name);
    if (!serialization)
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
            "There is no column or subcolumn {} in part {}", column_name, name);

    return serialization;
}

SerializationPtr IMergeTreeDataPart::tryGetSerialization(const String & column_name) const
{
    return serializations->tryGet(column_name);
}

SerializationPtr IMergeTreeDataPart::tryGetSubcolumnSerialization(const String & column_name, const String & subcolumn_name) const
{
    return serializations->tryGetSubcolumnSerialization(column_name, subcolumn_name);
}

bool IMergeTreeDataPart::isMovingPart() const
{
    fs::path part_directory_path = getDataPartStorage().getRelativePath();
    if (part_directory_path.filename().empty())
        part_directory_path = part_directory_path.parent_path();
    return part_directory_path.parent_path().filename() == "moving";
}

void IMergeTreeDataPart::loadIndexMarksToCache(MarkCache * index_mark_cache) const
{
    if (!index_mark_cache)
        return;

    auto metadata_snapshot = storage.getInMemoryMetadataPtr(storage.getContext(), false);
    const auto & secondary_indices = metadata_snapshot->getSecondaryIndices();
    if (secondary_indices.empty())
        return;

    auto info_for_read = std::make_shared<LoadedMergeTreeDataPartInfoForReader>(shared_from_this(), std::make_shared<AlterConversions>());
    auto read_settings = storage.getContext()->getReadSettings();
    std::vector<std::unique_ptr<MergeTreeMarksLoader>> loaders;

    for (const auto & index_description : secondary_indices)
    {
        auto skip_index = MergeTreeIndexFactory::instance().get(metadata_snapshot, index_description, *storage.getSettings());
        auto index_name = skip_index->getFileName();
        auto index_format = skip_index->getDeserializedFormat(*this, index_name);

        if (!index_format)
            continue;

        for (const auto & substream : index_format.substreams)
        {
            auto full_stream_name = index_name + substream.suffix;
            auto stream_name_opt = getStreamNameOrHash(full_stream_name, substream.extension, checksums);
            /// For packed substreams the per-virtual-file entry is not in checksums; use the
            /// non-hashed name and rely on the storage overlay to resolve it.
            String stream_name = stream_name_opt.value_or(full_stream_name);

            const size_t marks_count = MergeTreeIndexSubstream::hasMarkPerDataGranule(substream.type)
                ? index_granularity->getMarksCountWithoutFinal()
                : index_granularity->getMarksCountForSkipIndex(index_description.granularity);

            loaders.emplace_back(std::make_unique<MergeTreeMarksLoader>(
                info_for_read,
                index_mark_cache,
                index_granularity_info.getMarksFilePath(stream_name),
                marks_count,
                index_granularity_info,
                /*save_marks_in_cache=*/ true,
                read_settings,
                /*load_marks_threadpool=*/ nullptr,
                /*num_columns_in_mark=*/ 1,
                storage.getContext()->getSettingsRef()[Setting::use_streaming_marks_compression],
                /*decode_all_marks=*/ true));

            loaders.back()->startAsyncLoad();
        }
    }

    for (auto & loader : loaders)
        loader->loadMarks();
}

void IMergeTreeDataPart::removeIndexMarksFromCache(MarkCache * index_mark_cache) const
{
    if (!index_mark_cache)
        return;

    auto component_guard = Coordination::setCurrentComponent("IMergeTreeDataPart::removeIndexMarksFromCache");

    /// Bypass QueryMetadataCache: this runs during part destruction, and caching a dying
    /// storage's pointer would poison lookups if a new storage is allocated at the same address.
    auto metadata_snapshot = storage.getInMemoryMetadataPtr(storage.getContext(), true);

    /// A projection part holds the indices of its projection, not those of the table.
    if (isProjectionPart())
    {
        if (!metadata_snapshot->projections.has(name))
            return;
        metadata_snapshot = metadata_snapshot->projections.get(name).metadata;
    }

    const auto & secondary_indices = metadata_snapshot->getSecondaryIndices();
    if (secondary_indices.empty())
        return;

    for (const auto & index_description : secondary_indices)
    {
        /// Do not build the index: it may analyze its expressions, and a part may outlive the global context shutdown.
        auto index_name = getIndexFileName(index_description.name, index_description.escape_filenames);

        /// Not what this part holds: resolving that needs I/O, which must not run during part
        /// destruction. Evicting an absent key is a no-op, so the superset is free.
        for (const auto & substream : MergeTreeIndexFactory::instance().getPotentialSubstreams(index_description.type))
        {
            auto full_stream_name = index_name + substream.suffix;
            auto stream_name_opt = getStreamNameOrHash(full_stream_name, substream.extension, checksums);
            String stream_name = stream_name_opt.value_or(full_stream_name);

            auto marks_file = index_granularity_info.getMarksFilePath(stream_name);
            auto key = MarkCache::hash(getDataPartStorage().getDiskName() + ":" + (fs::path(getRelativePathOfActivePart()) / marks_file).string() + getCacheKeySuffix());
            index_mark_cache->remove(key);
        }
    }
}

void IMergeTreeDataPart::registerMarkCacheKey(UInt128 key) const
{
    std::lock_guard lock(registered_mark_cache_keys_mutex);
    if (!registered_mark_cache_keys)
        registered_mark_cache_keys = makeServerOwned<MarkCacheKeys>();
    registered_mark_cache_keys->insert(key);
}

void IMergeTreeDataPart::removeRegisteredMarksFromCache(MarkCache * mark_cache) const
{
    if (!mark_cache)
        return;

    std::lock_guard lock(registered_mark_cache_keys_mutex);
    if (!registered_mark_cache_keys)
        return;
    for (const auto & key : *registered_mark_cache_keys)
        mark_cache->remove(key);
    registered_mark_cache_keys->clear();
}

#if USE_ROCKSDB
namespace
{
/// Nullopt when the part has no SST checksum entry (non-UNIQUE KEY or legacy): never cached.
std::optional<UniqueKeySSTReaderCacheKey> getSSTReaderCacheKey(const IMergeTreeDataPart & part)
{
    const auto it = part.checksums.files.find(SSTIndexWriter::FILE_NAME);
    if (it == part.checksums.files.end())
        return std::nullopt;
    /// Same shape as `getPathForCacheKey` (private, so not reusable here).
    return UniqueKeySSTReaderCacheKey{
        part.getDataPartStorage().getDiskName() + ":" + part.getRelativePathOfActivePart(), it->second.file_hash};
}
}
#endif

void IMergeTreeDataPart::clearCaches()
{
    if (cleared_data_in_caches.exchange(true) || is_duplicate)
        return;

    /// Remove index and marks from the cache, because otherwise the cache will grow to its maximum size
    /// even if the overall index size is much less.
    removeMarksFromCache(storage.getContext()->getMarkCache().get());
    removeIndexMarksFromCache(storage.getContext()->getIndexMarkCache().get());
    removeIndexFromCache(storage.getPrimaryIndexCache().get());
    removeStatisticsFromCache(storage.getContext()->getStatisticsCache().get());

    /// Remove from other caches of secondary indexes
    removeFromVectorIndexCache(storage.getContext()->getVectorSimilarityIndexCache().get());

#if USE_ROCKSDB
    /// A cached SST reader keeps the part's index + filter blocks resident.
    if (auto key = getSSTReaderCacheKey(*this))
    {
        if (auto sst_reader_cache = storage.getContext()->getUniqueKeySSTReaderCache())
            sst_reader_cache->remove(*key);
    }
#endif

    /// Remove deserialized columns from cache
    if (mayStoreColumnsInColumnsCache())
    {
        /// From the destructor of the part and for outdated parts that are uniquely owned, no reader
        /// can hold this part any more: a reader owns the part through its `data_part_info_for_read`
        /// as long as it may still write to the cache, so removing the entries is enough. A part moved
        /// to `detached` may still be held by a running read, which can write entries again after this.
        if (auto columns_cache = storage.getContext()->getColumnsCache())
        {
            columns_cache->removePart(storage.getStorageID().uuid, getColumnsCachePartName(name, parent_part_name) + getCacheKeySuffix());
        }
    }

    /// The projection parts go away with this part. Their entries are removed when they are destroyed, but a part
    /// whose caches are cleared early (an outdated part that nobody else holds) should not keep them until then.
    /// Neither should a part about to be renamed to `detached`: the rename moves the paths their keys are built from.
    /// A reader of a projection part holds its parent part, so only a reader of this part can still write them.
    for (const auto & [_, projection_part] : projection_parts)
        projection_part->clearCaches();
}

bool IMergeTreeDataPart::mayStoreColumnsInColumnsCache() const
{
    /// Only these parts are ever written to the columns cache, see `clearCaches`: the entries are
    /// keyed by the UUID of the table and the name of the part, see `getColumnsCachePartName`.
    return canUseColumnsCacheForPart(storage.getStorageID().uuid);
}

bool IMergeTreeDataPart::mayStoreDataInCaches() const
{
    if (cleared_data_in_caches)
        return false;

    auto caches = storage.getCachesToPrewarm(getBytesUncompressedOnDisk());
    if (caches.hasAny())
        return true;

    /// The statistics cache is filled by queries even if it is not prewarmed.
    if (may_store_data_in_statistics_cache)
        return true;

    /// The columns cache holds deserialized columns of this part, and the prewarmable caches above
    /// know nothing about it: a part whose only footprint is there has to be cleared as well, or its
    /// entries stay resident until a much later filesystem cleanup and evict entries of live parts
    /// in the meantime. Asking the cache is one lookup in its per-part index.
    auto columns_cache = storage.getContext()->getColumnsCache();
    if (!columns_cache)
        return false;

    if (mayStoreColumnsInColumnsCache() && columns_cache->containsPart(storage.getStorageID().uuid, getColumnsCachePartName(name, parent_part_name) + getCacheKeySuffix()))
        return true;

    /// The entries of the projection parts are removed with the caches of this part, see `clearCaches`.
    for (const auto & [_, projection_part] : projection_parts)
    {
        if (projection_part->mayStoreColumnsInColumnsCache()
            && columns_cache->containsPart(storage.getStorageID().uuid, getColumnsCachePartName(projection_part->name, name) + projection_part->getCacheKeySuffix()))
            return true;
    }
    return false;
}

void IMergeTreeDataPart::removeIfNeeded()
{
    auto component_guard = Coordination::setCurrentComponent("IMergeTreeDataPart::removeIfNeeded");

    if (is_removed)
        return;

    fiu_do_on(FailPoints::remove_merge_tree_part_delay,
    {
        std::chrono::milliseconds sleep_time{1300 + thread_local_rng() % 200};
        std::this_thread::sleep_for(sleep_time);
    });

    chassert(assertHasValidVersionMetadata());
    std::string path;

    try
    {
        path = getDataPartStorage().getRelativePath();
        clearCaches();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("while removing part {} with path {}", name, path));
    }

    if (!is_temp && state != MergeTreeDataPartState::DeleteOnDestroy)
        return;

    /// Keep the retries of this cleanup when the query or merge is cancelled (`plain_rewritable` removes synchronously).
    ThreadStatus::QueryCancellationBlocker cancellation_blocker;

    try
    {
        /// On object storage the directory of a temporary part and the blobs it has written exist only in its uncommitted transaction.
        auto & part_storage = getDataPartStorage();
        if (is_temp && part_storage.hasActiveTransaction() && !part_storage.hasSharedTransaction())
        {
            LOG_DEBUG(storage.log, "Rolling back the uncommitted transaction of temporary part {}", part_storage.getPartDirectory());
            part_storage.undoTransaction();
        }

        if (!getDataPartStorage().exists()) // path
            return;

        if (is_temp)
        {
            const auto & part_directory = getDataPartStorage().getPartDirectory();

            String file_name = fileName(part_directory);

            if (file_name.empty())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "relative_path {} of part {} is invalid or not set",
                                getDataPartStorage().getPartDirectory(), name);

            bool is_moving_part = isMovingPart();
            if (!startsWith(file_name, "tmp") && !endsWith(file_name, ".tmp_proj") && !is_moving_part)
            {
                LOG_ERROR(
                    storage.log,
                    "~DataPart() should remove part {} but its name doesn't start with \"tmp\" or end with \".tmp_proj\". Too "
                    "suspicious, keeping the part.",
                    path);
                return;
            }

            if (is_moving_part)
            {
                LOG_TRACE(storage.log, "Removing unneeded moved part from {}", path);
            }
        }

        /// The source of a part moved to another disk is removed only when its last reader releases
        /// it, which can be long after the move. Under `leader_election` this node may have lost the
        /// lease in between, and the new leader may have taken over with this very copy as the active
        /// one (it still existed at the takeover scan), so removing it here would leave that leader
        /// reading a deleted path. Holding the lease again is not enough either: after a
        /// lose-and-reacquire cycle, the intermediate leader may have removed the other copy as a
        /// duplicate, and this node's takeover then made this copy active again. The same applies
        /// to a temporary moving clone, whose deterministic `moving/` path the next leader may be
        /// using for its own move of the same part. So only the lease holder in the epoch of the
        /// move may remove it; otherwise the directory is kept and reconciled like any other
        /// duplicate or stale moving directory when the parts are loaded again.
        const bool removal_needs_lease_of_move = state == MergeTreeDataPartState::DeleteOnDestroy || (is_temp && isMovingPart());

        /// The check of the lease below does not cover the removal itself: the lease may be lost right after the
        /// check, and the next leader may then remove this directory and create its own under the same name (for
        /// a moving clone, the deterministic `moving/<part>`), which a refresh of the disk brings here. So the
        /// storage is bound to the directory that has the name before the lease is checked (the order matters,
        /// see `removeDirectoryOfFailedCopy`), and the removal renames the directory only if the name still refers
        /// to it (see `DataPartStorageOnDiskBase::remove`). A part that was loaded or committed under
        /// `leader_election` is already bound to its directory.
        if (removal_needs_lease_of_move && storage.hasLeaderElection() && !part_storage.isPinnedToSharedStorageIdentity())
        {
            const auto identity = part_storage.getSharedStorageIdentity();
            if (!identity)
            {
                LOG_WARNING(storage.log, "Keeping part {} at {}: its directory cannot be told from a directory of another server", name, path);
                return;
            }
            part_storage.pinSharedStorageIdentity(*identity);
        }

        if (removal_needs_lease_of_move
            && (!storage.mayMutateSharedStorage()
                || (move_leadership_epoch && *move_leadership_epoch != storage.currentLeadershipEpoch())))
        {
            LOG_WARNING(storage.log, "Keeping part {} at {}: this node does not hold the leader lease in the epoch of its move", name, path);
            return;
        }

        remove();

        if (state == MergeTreeDataPartState::DeleteOnDestroy)
        {
            LOG_TRACE(storage.log, "Removed part from old location {}", path);
        }

        is_removed = true;
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("while removing part {} with path {}", name, path));

        /// FIXME If part it temporary, then directory will not be removed for 1 day (temporary_directories_lifetime).
        /// If it's tmp_merge_<part_name> or tmp_fetch_<part_name>,
        /// then all future attempts to execute part producing operation will fail with "directory already exists".
    }
}


UInt64 IMergeTreeDataPart::getIndexSizeInBytes() const
{
    std::scoped_lock lock(index_mutex);
    if (!index)
        return 0;

    UInt64 res = 0;
    for (const auto & column : *index)
        res += column->byteSize();
    return res;
}

UInt64 IMergeTreeDataPart::getIndexSizeInAllocatedBytes() const
{
    std::scoped_lock lock(index_mutex);
    if (!index)
        return 0;

    UInt64 res = 0;
    for (const auto & column : *index)
        res += column->allocatedBytes();
    return res;
}

UInt64 IMergeTreeDataPart::getIndexGranularityBytes() const
{
    return index_granularity->getBytesSize();
}

UInt64 IMergeTreeDataPart::getIndexGranularityAllocatedBytes() const
{
    return index_granularity->getBytesAllocated();
}

void IMergeTreeDataPart::assertState(const std::initializer_list<MergeTreeDataPartState> & affordable_states) const
{
    if (!checkState(affordable_states))
    {
        String states_str;
        for (auto affordable_state : affordable_states)
        {
            states_str += stateString(affordable_state);
            states_str += ' ';
        }

        if (!states_str.empty())
            states_str.pop_back();

        throw Exception(ErrorCodes::NOT_FOUND_EXPECTED_DATA_PART, "Unexpected state of part {}. Expected: {}", getNameWithState(), states_str);
    }
}

UInt64 IMergeTreeDataPart::getMarksCount() const
{
    return index_granularity->getMarksCount();
}

UInt64 IMergeTreeDataPart::getExistingBytesOnDisk() const
{
    if ((*storage.getSettings())[MergeTreeSetting::exclude_deleted_rows_for_part_size_in_merge] && supportLightweightDeleteMutate() && hasLightweightDelete()
        && existing_rows_count.has_value() && existing_rows_count.value() < rows_count && rows_count > 0)
        return static_cast<UInt64>(UInt128(bytes_on_disk) * existing_rows_count.value() / rows_count);
    return bytes_on_disk;
}

size_t IMergeTreeDataPart::getFileSizeOrZero(const String & file_name) const
{
    auto checksum = checksums.files.find(file_name);
    if (checksum == checksums.files.end())
        return 0;
    return checksum->second.file_size;
}

size_t IMergeTreeDataPart::getFileSizeOrZeroResolved(const String & stream_name, const String & extension) const
{
    auto component_guard = Coordination::setCurrentComponent("IMergeTreeDataPart::getFileSizeOrZeroResolved");

    /// Resolve the stream's actual on-disk name (original or hashed) from checksums and read its
    /// size there (no I/O). A stream with no checksums entry -- e.g. a substream bundled in
    /// skp_idx.packed -- is sized via the storage instead. Lets callers ask for a stream's size
    /// without knowing its on-disk name or layout. Mirrors getStreamNameOrHashResolved.
    if (auto actual = getStreamNameOrHash(stream_name, extension, checksums))
        return getFileSizeOrZero(*actual + extension);
    const auto & part_storage = getDataPartStorage();
    const String file_name = stream_name + extension;
    return part_storage.existsFile(file_name) ? part_storage.getFileSize(file_name) : 0;
}

String IMergeTreeDataPart::getColumnNameWithMinimumCompressedSize(const NamesAndTypesList & available_columns) const
{
    std::optional<std::string> minimum_size_column;
    UInt64 minimum_size = std::numeric_limits<UInt64>::max();

    for (const auto & column : available_columns)
    {
        if (!hasColumnFiles(column))
            continue;

        const auto size = getColumnSize(column.name).data_compressed;
        if (size < minimum_size)
        {
            minimum_size = size;
            minimum_size_column = column.name;
        }
    }

    if (!minimum_size_column)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Could not find a column of minimum size in MergeTree, part {}",
                        getDataPartStorage().getFullPath());

    return *minimum_size_column;
}

PackedFilesReader * IMergeTreeDataPart::getStatisticsPackedReader() const
{
    std::lock_guard lock(statistics_reader_mutex);
    if (statistics_reader)
        return statistics_reader.get();

    const String filename = String(ColumnsStatistics::FILENAME);
    if (!checksums.has(filename))
        return nullptr;

    const auto & storage_path = getDataPartStorage().getRelativePath();
    const String packed_file = pathToGenericString(fs::path(storage_path) / filename);
    const auto * disk_storage = dynamic_cast<const DataPartStorageOnDiskBase *>(&getDataPartStorage());

    if (!disk_storage)
        return nullptr;

    auto reader = std::make_unique<PackedFilesReader>(
        disk_storage->getDisk(),
        packed_file,
        storage.getContext()->getReadSettings());

    /// The archive is opened by its path, not through the part storage. Its index was read from the directory the
    /// name of the part refers to now, and it is remembered for the lifetime of the part, so it is kept only if
    /// that is still the directory of this part. See `IDataPartStorage::pinSharedStorageIdentity`.
    getDataPartStorage().assertSharedStorageIdentityUnchanged();

    statistics_reader = std::move(reader);
    return statistics_reader.get();
}

const PackedFilesReader * IMergeTreeDataPart::getDeleteBitmapsPackReader() const
{
    std::lock_guard lock(delete_bitmaps_pack_mutex);
    if (!delete_bitmaps_pack_reader && checksums.has(DeleteBitmapFileOps::PACKED_FILE_NAME))
    {
        /// Part-lifetime metadata: not charged to the query that reads it first, see `setColumns`.
        ServerOwnedMemoryScope not_charged_to_the_query;
        delete_bitmaps_pack_reader = std::make_unique<PackedFilesReader>(PackedFilesReader::readIndex(*getDataPartStorage().readFile(
            DeleteBitmapFileOps::PACKED_FILE_NAME, ReadSettings{}.adjustBufferSize(4096), /*read_hint=*/{})));
    }
    return delete_bitmaps_pack_reader.get();
}

static const ColumnDescription * getColumnForStatisticsFile(const String & filename, const ColumnsDescription & all_columns)
{
    chassert(filename.starts_with(STATS_FILE_PREFIX));
    chassert(filename.ends_with(STATS_FILE_SUFFIX));

    size_t num_chars_to_truncate = STATS_FILE_PREFIX.size() + STATS_FILE_SUFFIX.size();
    String column_name = unescapeForFileName(filename.substr(STATS_FILE_PREFIX.size(), filename.size() - num_chars_to_truncate));
    return all_columns.tryGet(column_name);
}

/// Owns the cell, so the last reference destroys it as the server's when it was cached.
static ColumnStatisticsPtr sharedStatistics(const std::shared_ptr<StatisticsCacheCell> & cell)
{
    return ColumnStatisticsPtr(cell, cell->stats.get());
}

std::shared_ptr<StatisticsCacheCell> IMergeTreeDataPart::loadStatisticsFile(
    const PackedFilesReader * packed_reader, const String & filename, const ColumnDescription & column_desc, bool server_owned) const
{
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::LoadedStatisticsMicroseconds);
    ProfileEventTimeIncrement<Microseconds> part_watch(ProfileEvents::LoadedPartStatisticsMicroseconds);
    ProfileEvents::increment(ProfileEvents::LoadedPartStatistics);
    auto read_settings = storage.getContext()->getReadSettings();

    std::unique_ptr<ReadBufferFromFileBase> file_buf;
    if (packed_reader)
    {
        /// The reader holds only the index; resolve the archive's current location here so a part
        /// that has since been renamed or moved still reads from the right place.
        const auto * disk_storage = dynamic_cast<const DataPartStorageOnDiskBase *>(&getDataPartStorage());
        if (!disk_storage)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Statistics packed reader requires on-disk part storage");
        const String packed_file = pathToGenericString(fs::path(getDataPartStorage().getRelativePath()) / String(ColumnsStatistics::FILENAME));
        file_buf = packed_reader->readFile(disk_storage->getDisk(), packed_file, filename, read_settings, packed_reader->getFileSize(filename));
        /// The archive is opened by its path, not through the part storage, so the directory it was found in is
        /// checked here, after the open. See `IDataPartStorage::pinSharedStorageIdentity`.
        getDataPartStorage().assertSharedStorageIdentityUnchanged();
    }
    else
    {
        file_buf = getDataPartStorage().readFile(filename, read_settings, checksums.files.at(filename).file_size);
    }

    CompressedReadBuffer compressed_buf(*file_buf);
    try
    {
        fiu_do_on(FailPoints::merge_tree_load_statistics_throw,
        {
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Injected failure in loadStatistics");
        });

        /// A cached cell is freed wherever its last reference goes, so it is destroyed as the server's.
        auto cell = server_owned ? makeServerOwned<StatisticsCacheCell>() : std::make_shared<StatisticsCacheCell>();
        cell->stats = ColumnStatistics::deserialize(compressed_buf, column_desc.type);
        if (cell->stats)
            cell->memory_bytes = cell->stats->allocatedBytes();
        return cell;
    }
    catch (Exception & e)
    {
        if (packed_reader)
            e.addMessage(
                "(while loading statistics for column {} from file {} in packed file {} of part {})",
                column_desc.name,
                filename,
                ColumnsStatistics::FILENAME,
                name);
        else
            e.addMessage("(while loading statistics for column {} from file {} in part {})", column_desc.name, filename, name);
        throw;
    }
}

std::vector<std::pair<String, const ColumnDescription *>> IMergeTreeDataPart::getStatisticsFilesToLoad(
    const NameSet & required_columns, const PackedFilesReader * packed_reader) const
{
    const auto & all_columns = getColumnsDescription();

    /// Pairs of a statistics file and the column it belongs to.
    std::vector<std::pair<String, const ColumnDescription *>> files_to_load;
    if (!required_columns.empty())
    {
        /// A query usually needs the statistics of a few columns, so probe the files of these columns
        /// directly instead of scanning the statistics files of every column of the part.
        NameSet probed_columns;
        auto probe = [&](const String & column_name)
        {
            if (!probed_columns.emplace(column_name).second)
                return;
            const auto * column_desc = all_columns.tryGet(column_name);
            if (!column_desc)
                return;
            String filename = getStatisticsFilename(column_name);
            if (packed_reader ? packed_reader->exists(filename) : checksums.has(filename))
                files_to_load.emplace_back(std::move(filename), column_desc);
        };

        for (const auto & required_column : required_columns)
        {
            probe(required_column);
            /// `<col>.null` subcolumn may appear in required_columns when
            /// `optimize_functions_to_subcolumns=1`, keep stats for the parent column in that case.
            if (required_column.ends_with(".null"))
                probe(required_column.substr(0, required_column.size() - std::string_view(".null").size()));
        }
    }
    else
    {
        Names filenames;
        if (packed_reader)
        {
            filenames = packed_reader->getFileNames();
            for (const auto & filename : filenames)
                if (!filename.ends_with(STATS_FILE_SUFFIX) || !filename.starts_with(STATS_FILE_PREFIX))
                    throw Exception(ErrorCodes::CORRUPTED_DATA, "File {} is not a statistics file", filename);
        }
        else
        {
            for (const auto & [filename, _] : checksums.files)
                if (filename.ends_with(STATS_FILE_SUFFIX) && filename.starts_with(STATS_FILE_PREFIX))
                    filenames.push_back(filename);
        }

        for (auto & filename : filenames)
            if (const auto * column_desc = getColumnForStatisticsFile(filename, all_columns))
                files_to_load.emplace_back(std::move(filename), column_desc);
    }

    return files_to_load;
}

ColumnsStatistics IMergeTreeDataPart::loadStatistics(const NameSet & required_columns, StatisticsCache * cache) const
{
    auto component_guard = Coordination::setCurrentComponent("IMergeTreeDataPart::loadStatistics");

    /// The list of statistics files is known without reading them: it is the index of the packed
    /// archive, which is read once per part, or the checksums of a part that stores every file separately.
    const PackedFilesReader * packed_reader = getStatisticsPackedReader();
    const auto files_to_load = getStatisticsFilesToLoad(required_columns, packed_reader);

    /// `clearCaches` is one-shot: once it has run, nothing evicts the entries of this part again,
    /// so a part whose caches are cleared must not fill the cache any more.
    if (cleared_data_in_caches)
        cache = nullptr;

    const String part_path = cache ? getPathForCacheKey() : "";

    /// The statistics cache is filled on demand by queries, not only by the prewarm, so remember that
    /// this part may own entries there: `mayStoreDataInCaches` reports it then, and the entries of an
    /// outdated part are evicted as soon as the part is no longer used, not when it is finally removed.
    if (cache && !files_to_load.empty())
        may_store_data_in_statistics_cache = true;

    ColumnsStatistics result;
    for (const auto & [filename, column_desc] : files_to_load)
    {
        auto load = [&] { return loadStatisticsFile(packed_reader, filename, *column_desc, /* server_owned */ cache != nullptr); };
        StatisticsCache::MappedPtr cell;
        if (cache)
        {
            /// The loaded statistics and the bookkeeping of the cache outlive the query in the server-wide
            /// cache, so they are not charged to the query or the user, like the marks and the primary index
            /// in their caches. The merged statistics of the query are built by the caller and still charged.
            ServerOwnedMemoryScope not_charged_to_the_query;
            const auto key = StatisticsCache::hash(part_path, column_desc->name);
            cell = cache->getOrSet(key, load);
            /// `clearCaches` sets the flag before it removes the entries, so if it ran concurrently
            /// with the insertion above, either its removal comes after the insertion or the flag is
            /// already visible here.
            if (cleared_data_in_caches)
                cache->remove(key);
        }
        else
            cell = load();

        if (cell->stats)
            result.emplace(column_desc->name, sharedStatistics(cell));
    }

    return result;
}

void IMergeTreeDataPart::loadStatisticsToCache(StatisticsCache & cache) const
{
    /// Once the cache is filled up to `statistics_cache_prewarm_ratio`, the statistics of a new part would
    /// only be read from disk to evict other entries, so prewarming is skipped.
    double ratio_to_prewarm = storage.getContext()->getServerSettings()[ServerSetting::statistics_cache_prewarm_ratio];
    if (static_cast<double>(cache.sizeInBytes()) >= static_cast<double>(cache.maxSizeInBytes()) * ratio_to_prewarm)
        return;

    /// Prewarming runs after the part is committed (insert, merge, fetch) or while the table is being
    /// loaded, so a failure to read the statistics (an I/O error, a corrupted file) must not fail the
    /// operation: an insert would report an error for a part that is already visible, and a retry would
    /// duplicate the data. Nothing is cached then, and a query reads the statistics on demand and gets the error.
    try
    {
        loadStatistics({}, &cache);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__, fmt::format("while prewarming the statistics cache for part {}", name));
    }
}

void IMergeTreeDataPart::removeStatisticsFromCache(StatisticsCache * cache) const
{
    if (!cache)
        return;

    /// The list of statistics files is not consulted, because that may read the index of the packed
    /// archive from disk while a part is being removed. Removing an absent key is a no-op, so remove
    /// the key of every column of the part instead.
    const String part_path = getPathForCacheKey();
    for (const auto & column : getColumns())
        cache->remove(StatisticsCache::hash(part_path, column.name));
}

void IMergeTreeDataPart::setSharedStorageIncarnation(const std::optional<String> & incarnation)
{
    shared_storage_incarnation = incarnation;
    for (const auto & [_, projection_part] : projection_parts)
        projection_part->setSharedStorageIncarnation(incarnation);

    if (!incarnation)
        return;

    /// The caches are not the only place where the name of the part is not enough: its files are opened by the
    /// name of the directory too, so a reader that still holds this part after the directory was replaced would
    /// open the files of the replacement. Bind the storage to the directory, so that it throws instead.
    auto & part_storage = getDataPartStorage();
    if (!isProjectionPart())
    {
        part_storage.pinSharedStorageIdentity(*incarnation);

        /// The projections above were bound to the directories found under the name of this part. They belong to
        /// this part only if the name still refers to its directory (see `pinSharedStorageIdentity`).
        if (!projection_parts.empty())
            part_storage.assertSharedStorageIdentityUnchanged();
    }
    else if (!part_storage.isPinnedToSharedStorageIdentity())
    {
        /// A projection has its own directory: `incarnation` is the identity of the directory of the parent.
        /// The storage of a projection loaded from a bound parent is bound already, when it is created; this
        /// is for a projection written by this server, whose parent is bound only when it is committed.
        if (auto projection_identity = part_storage.getSharedStorageIdentity())
            part_storage.pinSharedStorageIdentity(*projection_identity);
    }
}

String IMergeTreeDataPart::getCacheKeySuffix() const
{
    /// Not taken from the parent part: this is called from the destructor of a projection part (via
    /// `clearCaches`), which may run after the parent is destroyed.
    if (!shared_storage_incarnation)
        return {};
    return "@" + *shared_storage_incarnation;
}

String IMergeTreeDataPart::getPathForCacheKey() const
{
    return getDataPartStorage().getDiskName() + ":" + getRelativePathOfActivePart() + getCacheKeySuffix();
}

String IMergeTreeDataPart::getNameForQueryConditionCache() const
{
    String res = isProjectionPart() ? fmt::format("{}:{}", getParentPartName(), name) : name;
    return res + getCacheKeySuffix();
}

Estimates IMergeTreeDataPart::getEstimates(const NameSet & required_columns) const
{
    return *getEstimatesImpl(required_columns, /* only_from_memory = */ false);
}

std::optional<Estimates> IMergeTreeDataPart::tryGetEstimatesFromMemory(const NameSet & required_columns) const
{
    return getEstimatesImpl(required_columns, /* only_from_memory = */ true);
}

std::optional<Estimates> IMergeTreeDataPart::getEstimatesImpl(const NameSet & required_columns, bool only_from_memory) const
{
    std::lock_guard lock(estimates_mutex);

    if (estimates_complete)
        return estimates;

    /// Read only the statistics of the columns that were not looked up before, so that a query that
    /// needs the estimates of a few columns does not read the statistics of every column of a wide part.
    NameSet columns_to_load;
    for (const auto & column_name : required_columns)
        if (!estimates_loaded_columns.contains(column_name))
            columns_to_load.insert(column_name);

    if (!required_columns.empty() && columns_to_load.empty())
        return estimates;

    /// The statistics themselves are owned by the statistics cache; only the estimates map is
    /// kept on the part (until reload), so build it in the dedicated arena, like the rest of the
    /// part's metadata.
    auto statistics_cache = storage.getContext()->getStatisticsCache();
    ColumnsStatistics statistics;
    if (only_from_memory)
    {
        auto cached_statistics = tryLoadStatisticsFromCache(columns_to_load, statistics_cache.get());
        if (!cached_statistics)
            return std::nullopt;
        statistics = std::move(*cached_statistics);
    }
    else
    {
        statistics = loadStatistics(columns_to_load, statistics_cache.get());
    }

    {
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        for (const auto & [column_name, stats] : statistics)
            estimates.try_emplace(column_name, stats->getEstimate());

        if (columns_to_load.empty())
        {
            estimates_complete = true;
            estimates_loaded_columns.clear();
        }
        else
        {
            estimates_loaded_columns.insert(columns_to_load.begin(), columns_to_load.end());
        }
    }
    return estimates;
}

bool IMergeTreeDataPart::areStatisticsCached(const NameSet & required_columns, const StatisticsCache * cache) const
{
    /// A part whose caches are cleared does not use the cache any more, see `loadStatistics`.
    if (!cache || cleared_data_in_caches || required_columns.empty())
        return false;

    /// The index of the packed archive must not be read here: if it is not loaded yet, the statistics
    /// of the part have not been read and the files of the uncached columns are assumed to exist.
    const bool is_packed = checksums.has(String(ColumnsStatistics::FILENAME));
    const PackedFilesReader * packed_reader = nullptr;
    if (is_packed)
    {
        std::lock_guard lock(statistics_reader_mutex);
        packed_reader = statistics_reader.get();
    }

    const auto & all_columns = getColumnsDescription();
    const String part_path = getPathForCacheKey();

    auto is_cached = [&](const String & column_name)
    {
        if (!all_columns.tryGet(column_name) || cache->contains(StatisticsCache::hash(part_path, column_name)))
            return true;

        const String filename = getStatisticsFilename(column_name);
        if (is_packed)
            return packed_reader && !packed_reader->exists(filename);
        return !checksums.has(filename);
    };

    for (const auto & column_name : required_columns)
    {
        if (!is_cached(column_name))
            return false;
        /// `loadStatistics` also loads the statistics of the parent column of a `.null` subcolumn.
        if (column_name.ends_with(".null")
            && !is_cached(column_name.substr(0, column_name.size() - std::string_view(".null").size())))
            return false;
    }

    return true;
}

bool IMergeTreeDataPart::mayHaveStatistics(const NameSet & columns) const
{
    if (columns.empty())
        return false;

    const PackedFilesReader * packed_reader = nullptr;
    if (checksums.has(String(ColumnsStatistics::FILENAME)))
    {
        std::lock_guard lock(statistics_reader_mutex);
        if (!statistics_reader)
            return true;
        packed_reader = statistics_reader.get();
    }
    return !getStatisticsFilesToLoad(columns, packed_reader).empty();
}

bool IMergeTreeDataPart::hasAnyStatistics() const
{
    if (checksums.has(String(ColumnsStatistics::FILENAME)))
        return true;

    /// The files are sorted by name, so the ones with the prefix are adjacent. The data of a column named `statistics_...` can be among them.
    for (auto it = checksums.files.lower_bound(String(STATS_FILE_PREFIX)); it != checksums.files.end() && it->first.starts_with(STATS_FILE_PREFIX); ++it)
        if (it->first.ends_with(STATS_FILE_SUFFIX))
            return true;
    return false;
}

std::optional<ColumnsStatistics> IMergeTreeDataPart::tryLoadStatisticsFromCache(const NameSet & required_columns, StatisticsCache * cache) const
{
    if (!cache || cleared_data_in_caches)
        return std::nullopt;

    /// The index of the packed archive is read from disk on first access, so the statistics are not in memory until it is read.
    const PackedFilesReader * packed_reader = nullptr;
    if (checksums.has(String(ColumnsStatistics::FILENAME)))
    {
        std::lock_guard lock(statistics_reader_mutex);
        if (!statistics_reader)
            return std::nullopt;
        packed_reader = statistics_reader.get();
    }

    const String part_path = getPathForCacheKey();
    ColumnsStatistics result;
    for (const auto & [filename, column_desc] : getStatisticsFilesToLoad(required_columns, packed_reader))
    {
        auto cell = cache->get(StatisticsCache::hash(part_path, column_desc->name));
        if (!cell)
            return std::nullopt;
        if (cell->stats)
            result.emplace(column_desc->name, sharedStatistics(cell));
    }
    return result;
}

void IMergeTreeDataPart::setEstimates(const Estimates & new_estimates)
{
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

    /// Statistics are built from table metadata, which can name columns this part does not store:
    /// an expired column `TTL` removes a column from the part after the statistics set is decided.
    const auto & part_columns = getColumnsDescription();
    Estimates stored_estimates;
    for (const auto & [column_name, estimate] : new_estimates)
        if (part_columns.tryGet(column_name))
            stored_estimates.emplace(column_name, estimate);

    std::lock_guard lock(estimates_mutex);
    estimates = std::move(stored_estimates);
    estimates_loaded_columns.clear();
    estimates_complete = true;
}

void IMergeTreeDataPart::loadColumnsChecksumsIndexes(bool require_columns_checksums, bool check_consistency, bool load_metadata_version)
{
    /// Memory should not be limited during ATTACH TABLE query.
    /// This is already true at the server startup but must be also ensured for manual table ATTACH.
    /// Motivation: memory for index is shared between queries - not belong to the query itself.
    ServerOwnedMemoryScope temporarily_disable_memory_tracker;

    /// Long-lived per-part metadata (columns substreams, checksums, index granularity, patch part
    /// index, primary index, per-column sizes, partition / minmax index, TTL infos, projections)
    /// is routed into the dedicated parts arena by the inner block below. Deliberately kept OUT
    /// of that arena:
    ///   - `loadColumns`: its file read and text/JSON parsing are short-lived scratch; the
    ///     persistent columns/serializations it produces are arena-scoped inside `setColumns`.
    ///   - `checkConsistency`: pure file-existence/size verification, allocates nothing persistent.
    ///   - `loadDefaultCompressionCodec`: a tiny per-part codec pointer.
    /// These paths churn many short-lived allocations; keeping them in the default per-CPU arenas
    /// avoids serializing that churn on the single arena's locks under many concurrent merges.

    try
    {
        if (!isStoredOnReadonlyDisk())
            loadUUID();

        loadColumns(require_columns_checksums, load_metadata_version);

        bool has_broken_projections = false;
        {
            ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

            loadColumnsSubstreams();
            loadInvalidatedSystemColumns();
            loadChecksums(require_columns_checksums);
            loadIndexGranularity();

            /// Load `source_parts.dat` before the primary index: a v2 patch's rebuilt metadata takes
            /// the sort-key columns from it, and the index cannot be deserialized without them.
            loadPatchPartIndex();

            /// It's important to load index after index granularity.
            if (!(*storage.getSettings())[MergeTreeSetting::primary_key_lazy_load])
                index = loadIndex();

            loadRowsCount(); /// Must be called after loadIndexGranularity() as it uses the value of `index_granularity`.

            /// Missing checksums, or checksums regenerated from the files on disk by `loadChecksums`, cannot
            /// vouch for a marks file torn by a crash: if it was cut at a compressed block boundary, it still
            /// decompresses, only to fewer marks, and the rows past them would become unreadable. Such marks
            /// cover fewer rows than the part has. This runs before `fixFromRowsCount`, so constant granularity
            /// counts every mark as a full granule here, and intact marks always cover all rows.
            if (check_consistency && !hasTrustworthyChecksums() && index_granularity->getTotalRows() < rows_count)
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "Part {} is broken: its marks cover {} rows, but it has {} rows",
                    getDataPartStorage().getFullPath(), index_granularity->getTotalRows(), rows_count);

            /// For constant granularity parts (non-adaptive marks), the last mark granularity
            /// is assumed to be a full granule because the mark file does not store per-granule
            /// row counts, and the final mark is not distinguished from data marks.
            /// Now that we know the actual rows_count, fix the last mark and detect the final mark.
            if (auto * constant_granularity = dynamic_cast<MergeTreeIndexGranularityConstant *>(index_granularity.get()))
                constant_granularity->fixFromRowsCount(rows_count);

            /// A patch part that holds rows names the parts it patches, so an index without source
            /// parts is not a patch that applies to nothing - it is a file that lost its content.
            /// Failing here is what keeps the acknowledged update recoverable: an empty index reports
            /// data version 0, so `clearUnusedPatchParts` would find the patch materialized everywhere
            /// and delete the only copy of it. An empty index belongs to an empty part alone (the
            /// covering parts `cloneEmpty` creates).
            if (info.isPatch() && rows_count > 0 && patch_part_index && patch_part_index->empty())
                throw Exception(ErrorCodes::CORRUPTED_DATA,
                    "Patch part {} has {} rows, but its index in {} references no source parts",
                    name, rows_count, PatchPartIndex::FILENAME);

            loadExistingRowsCount(); /// Must be called after loadRowsCount() as it uses the value of `rows_count`.
            loadPartitionAndMinMaxIndex();

            if (!parent_part && !isStoredOnReadonlyDisk())
                loadTTLInfos();
        }

        /// Projections are full sub-parts; loading each one runs its own `loadColumnsChecksumsIndexes`,
        /// so keep it outside the arena scope above (each child re-enters the arena for its own
        /// persistent metadata, and its transient load scratch stays on the default per-CPU arenas).
        if (!parent_part)
            loadProjections(require_columns_checksums, check_consistency, has_broken_projections, false /* if_not_loaded */);

        /// A broken projection does not break its part on purpose, and this check tolerates one by
        /// itself: `loadProjections` above marks such a projection broken instead of failing, and the
        /// file-size loop of `checkConsistencyBase` does the same for the `.proj` entry of the part's
        /// checksums. Skipping the check entirely instead used to take the part's own crash-corruption
        /// protection away with it: a marks file left empty by a power loss loads as an empty
        /// `index_granularity`, `loadRowsCount` then reports zero rows, and the part's acknowledged
        /// rows disappear from every query - with nothing detached to recover them from.
        if (check_consistency)
            checkConsistency(require_columns_checksums);

        /// Kept out of the dedicated arena scope above on purpose: the size computation is heavy
        /// short-lived churn (a sample column per column/substream). The finished, part-lifetime maps
        /// are re-homed into the arena inside `calculateColumnsAndSecondaryIndicesSizesOnDiskUnlocked`.
        /// It runs after `checkConsistency`: computing the size of a `Dynamic` column reads the column,
        /// which fails with a less helpful error on a broken part.
        if (!(*storage.getSettings())[MergeTreeSetting::columns_and_secondary_indices_sizes_lazy_calculation])
            calculateColumnsAndSecondaryIndicesSizesOnDisk();

        loadDefaultCompressionCodec();
    }
    catch (...)
    {
        auto load_exception = std::current_exception();

        /// Don't scare people with broken part error if it's retryable, an I/O error or an object store not-found.
        if (!isRetryableException(load_exception) && !isIOErrorException(load_exception) && !isObjectStorageNotFoundException(load_exception))
        {
            if (Exception * e = current_exception_cast<Exception *>())
            {
                /// Probably there is something wrong with files of this part.
                /// So it can be helpful to add to the error message some information about those files.
                String files_in_part;

                for (auto it = getDataPartStorage().iterate(); it->isValid(); it->next())
                {
                    std::string file_info;
                    if (!getDataPartStorage().existsDirectory(it->name()))
                        file_info = fmt::format(" ({} bytes)", getDataPartStorage().getFileSize(it->name()));

                    files_in_part += fmt::format("{}{}{}", (files_in_part.empty() ? "" : ", "), it->name(), file_info);
                }
                if (!files_in_part.empty())
                    e->addMessage("Part contains files: {}", files_in_part);
                if (isEmpty())
                    e->addMessage("Part is empty");
            }

            auto message = getCurrentExceptionMessage(true);
            LOG_ERROR(storage.log, "Part {} is broken and needs manual correction. Reason: {}",
                getDataPartStorage().getFullPath(), message);
        }

        throw;
    }
}

MergeTreeDataPartBuilder IMergeTreeDataPart::getProjectionPartBuilder(
    const String & projection_name, ProjectionDescriptionRawPtr projection, PartDirIntent intent, bool is_temp_projection)
{
    const char * projection_extension = is_temp_projection ? ".tmp_proj" : ".proj";
    /// The projection storage is stored on the resulting projection part for its lifetime, so create
    /// it in the dedicated arena (this is the part-lifetime projection-storage creation site).
    /// `CreateFresh` takes the non-initializing variant, so nothing is seeded from a nested leftover.
    MutableDataPartStoragePtr projection_storage;
    {
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        projection_storage = intent == PartDirIntent::OpenExisting
            ? getDataPartStorage().getProjection(projection_name + projection_extension, !is_temp_projection)
            : getDataPartStorage().getProjectionNoInitialize(projection_name + projection_extension, !is_temp_projection);
    }
    if (intent == PartDirIntent::CreateFresh && projection_storage->exists())
    {
        /// Nested projection directories have no claim (the cleaner cannot see inside part directories),
        /// so a retried materialization reclaims the leftover of an interrupted attempt here.
        /// A fresh projection is only ever written into a temporary parent directory, or as a
        /// `.tmp_proj`. Anything else is the payload of a committed part and must never be removed,
        /// the same rule `MergeTreeData::reclaimStaleTemporaryPartDirectory` enforces for part names.
        if (!is_temp_projection && !startsWith(getDataPartStorage().getPartDirectory(), "tmp"))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Cannot reclaim projection directory {}: it belongs to a committed part",
                projection_storage->getFullPath());

        LOG_WARNING(storage.log, "Removing stale temporary projection directory {}", projection_storage->getFullPath());
        projection_storage->removeRecursive();
    }
    MergeTreeDataPartBuilder builder(storage, projection_name, projection_storage, getReadSettings(), intent);
    return builder.withPartInfo(MergeListElement::FAKE_RESULT_PART_FOR_PROJECTION).withParentPart(this).withProjection(projection);
}

void IMergeTreeDataPart::addProjectionPart(
    const String & projection_name,
    std::shared_ptr<IMergeTreeDataPart> && projection_part)
{
    if (hasProjection(projection_name))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Projection part {} in part {} is already loaded. This is a bug", projection_name, name);

    if (projection_name != projection_part->name)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The name of projection part ({}) is inconsistent with the name of projection ({})", projection_part->name, projection_name);

    /// The parent keeps this map node (and the copied projection name key) for its whole lifetime,
    /// so build it in the dedicated arena. Scoping here covers every caller (insert, merge,
    /// projection merge, load).
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
    projection_part->setSharedStorageIncarnation(shared_storage_incarnation);
    projection_parts[projection_name] = std::move(projection_part);
}

void IMergeTreeDataPart::loadProjections(
    bool require_columns_checksums, bool check_consistency, bool & has_broken_projection, bool if_not_loaded, bool only_metadata)
{
    /// Each loaded projection becomes its own `IMergeTreeDataPart` whose part-lifetime allocations are
    /// already routed into the arena by their own helpers (`build()`, `addProjectionPart`, and the
    /// child's own `loadColumnsChecksumsIndexes`). The projection load's transient scratch is
    /// deliberately left on the default per-CPU arenas, so no arena scope is taken here.
    auto metadata_snapshot = storage.getInMemoryMetadataPtr(storage.getContext(), false);
    for (const auto & projection : metadata_snapshot->projections)
    {
        if (projection.with_block_number && isSystemColumnInvalidated(BlockNumberColumn::name))
            continue;

        if (projection.with_block_offset && isSystemColumnInvalidated(BlockOffsetColumn::name))
            continue;

        auto path = projection.name + ".proj";
        if (getDataPartStorage().existsDirectory(path))
        {
            if (hasProjection(projection.name))
            {
                if (!if_not_loaded)
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR, "Projection part {} in part {} is already loaded. This is a bug", projection.name, name);
            }
            else
            {
                auto part = getProjectionPartBuilder(projection.name, &projection, PartDirIntent::OpenExisting).withPartFormatFromDisk().build();

                try
                {
                    part->modification_time = part->getDataPartStorage().getLastModified().epochTime();

                    if (only_metadata)
                    {
                        /// The metadata-only path does not go through `loadColumnsChecksumsIndexes`, so
                        /// route the projection's part-lifetime checksums into the arena here.
                        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
                        part->loadChecksums(require_columns_checksums);
                    }
                    else
                    {
                        part->loadColumnsChecksumsIndexes(require_columns_checksums, check_consistency);
                        if (String reason = getProjectionPartDeletedRowsReason(*part); !reason.empty())
                        {
                            LOG_WARNING(storage.log, "Will consider projection broken. Reason: {}", reason);
                            has_broken_projection = true;
                            part->setBrokenReason(reason, ErrorCodes::BROKEN_PROJECTION);
                        }
                    }
                }
                catch (...)
                {
                    if (isRetryableException(std::current_exception()))
                        throw;

                    auto message = getCurrentExceptionMessage(true);
                    LOG_WARNING(storage.log, "Cannot load projection {}, "
                                "will consider it broken. Reason: {}", projection.name, message);

                    has_broken_projection = true;
                    part->setBrokenReason(message, getCurrentExceptionCode());
                }

                addProjectionPart(projection.name, std::move(part));
            }
        }
        else if (check_consistency && checksums.has(path))
        {
            auto part = getProjectionPartBuilder(projection.name, &projection, PartDirIntent::OpenExisting).withPartFormatFromDisk().build();
            part->setBrokenReason(
                "Projection directory " + path + " does not exist while loading projections. Stacktrace: " + StackTrace().toString(),
                ErrorCodes::NO_FILE_IN_DATA_PART);
            addProjectionPart(projection.name, std::move(part));
            has_broken_projection = true;
        }
    }
}

void IMergeTreeDataPart::loadIndexGranularity()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "Method 'loadIndexGranularity' is not implemented for part with type {}", getType().toString());
}


template <typename Columns>
void IMergeTreeDataPart::optimizeIndexColumns(size_t marks_count, Columns & index_columns) const
{
    if (marks_count == 0)
    {
        chassert(isEmpty());
        return;
    }

    /// Do not optimize index for patch parts because patch parts
    /// use manual index analysis which requires all index columns.
    if (info.isPatch())
        return;

    if (dropPrimaryIndexSuffixColumns(
            marks_count,
            index_columns,
            static_cast<Float64>((*storage.getSettings())[MergeTreeSetting::primary_key_ratio_of_unique_prefix_values_to_skip_suffix_columns])))
        LOG_TEST(storage.log, "Loaded primary key index for part {}, {} columns are kept in memory", name, index_columns.size());
}

std::shared_ptr<IMergeTreeDataPart::Index> IMergeTreeDataPart::loadIndex() const
{
    auto component_guard = Coordination::setCurrentComponent("IMergeTreeDataPart::loadIndex");
    /// Memory for index must not be accounted as memory usage for query, because it belongs to a table.
    ServerOwnedMemoryScope temporarily_disable_memory_tracker;

    /// The loaded primary-index `Columns` are long-lived (kept on the part or handed to
    /// `PrimaryIndexCache`), so route them into the dedicated parts arena. Keeping cache-owned indices
    /// here too (rather than the cache arena) is deliberate: re-homing on the prewarm path would run
    /// after the part is committed and could fail the INSERT, so the primary index lives in one arena.
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

    auto metadata_snapshot = getMetadataSnapshot();
    const size_t marks_count = index_granularity->getMarksCount();
    auto loaded_index = loadPrimaryIndexFromStorage(
        getDataPartStorage(),
        metadata_snapshot->getPrimaryKey(),
        marks_count,
        getReadSettings(),
        [&](MutableColumns & index_columns) { optimizeIndexColumns(marks_count, index_columns); });

    return makeServerOwned<Index>(std::move(loaded_index));
}

NameSet IMergeTreeDataPart::getFileNamesWithoutChecksums() const
{
    NameSet result = {"checksums.txt", "columns.txt"};

    if (getDataPartStorage().existsFile(DEFAULT_COMPRESSION_CODEC_FILE_NAME))
        result.emplace(DEFAULT_COMPRESSION_CODEC_FILE_NAME);

    if (getDataPartStorage().existsFile(VersionMetadata::TXN_VERSION_METADATA_FILE_NAME))
        result.emplace(VersionMetadata::TXN_VERSION_METADATA_FILE_NAME);

    if (getDataPartStorage().existsFile(METADATA_VERSION_FILE_NAME))
        result.emplace(METADATA_VERSION_FILE_NAME);

    if (getDataPartStorage().existsFile(COLUMNS_SUBSTREAMS_FILE_NAME))
        result.emplace(COLUMNS_SUBSTREAMS_FILE_NAME);

    if (getDataPartStorage().existsFile(INVALIDATED_SYSTEM_COLUMNS_FILE_NAME))
        result.emplace(INVALIDATED_SYSTEM_COLUMNS_FILE_NAME);

    return result;
}

bool IMergeTreeDataPart::isSystemColumnInvalidated(const String & column_name) const
{
    return invalidated_system_columns.contains(column_name);
}

NameSet IMergeTreeDataPart::getSystemColumnsToInvalidate(const MergeTreePartInfo & part_info)
{
    if (part_info.isPatch())
        return {};

    return {BlockNumberColumn::name, BlockOffsetColumn::name};
}

void IMergeTreeDataPart::loadInvalidatedSystemColumns()
{
    if (parent_part)
        return;

    /// Patch parts must never have invalidated system columns: _block_number and _block_offset are their payload.
    if (info.isPatch())
        return;

    if (auto file_buf = readFileIfExists(INVALIDATED_SYSTEM_COLUMNS_FILE_NAME))
        invalidated_system_columns = readInvalidatedSystemColumns(*file_buf);
}

void IMergeTreeDataPart::writeInvalidatedSystemColumns(WriteBuffer & out, const NameSet & columns)
{
    for (const auto & column_name : columns)
    {
        writeEscapedString(column_name, out);
        writeChar('\n', out);
    }
}

NameSet IMergeTreeDataPart::readInvalidatedSystemColumns(ReadBuffer & in)
{
    NameSet columns;
    while (!in.eof())
    {
        String column_name;
        readEscapedStringUntilEOL(column_name, in);
        if (!in.eof())
            in.ignore(); /// skip '\n'

        columns.insert(column_name);
    }

    return columns;
}

namespace
{

template <typename Storage>
void writeInvalidatedSystemColumnsFileImpl(Storage & storage, bool is_plain_disk, const std::filesystem::path & part_dir, const NameSet & columns, const WriteSettings & settings)
{
    /// An empty set means the caller has nothing new to invalidate. Keep the file inherited from
    /// the source part (it is hardlinked/copied by the clone): removing it would resurrect stale
    /// physically stored values that were disclaimed when the source part was adopted.
    if (columns.empty())
        return;

    const std::string path = pathToGenericString(part_dir / IMergeTreeDataPart::INVALIDATED_SYSTEM_COLUMNS_FILE_NAME);

    /// Whether an existing file must be unlinked before it is rewritten depends on the storage.
    ///
    /// A part cloned with hardlinks (`REPLACE PARTITION FROM`, `MOVE PARTITION TO TABLE`, `FREEZE`)
    /// shares the blobs of this file with the source part, and `WriteMode::Rewrite` retires the blobs
    /// of the file it replaces without regard to other links to them - it would delete the source
    /// part's copy. Unlinking first lets the hardlink accounting keep the shared blobs alive; on a local
    /// disk it likewise keeps the rewrite from going into the shared inode.
    ///
    /// On the `plain` and `plain_rewritable` metadata types the removal must NOT be issued, whether the
    /// disk makes hard links (`enable_hard_links` of `plain_rewritable`) or not. A file that is not a hard
    /// link is rewritten there under the object key it already has, so the removal addresses the very same
    /// object as the write. When both are queued in one transaction - as they are under a part-storage
    /// transaction - the write uploads the object first, and the removal deletes it at the commit, leaving
    /// the part with metadata that points at a missing object. `WriteMode::Rewrite` alone is right there:
    /// it replaces the object in place, and `plain_rewritable` writes a file that shares its blob through
    /// a hard link under a new key, so the blob of the source part stays.
    if (!is_plain_disk)
        storage.removeFileIfExists(path);

    auto out = storage.writeFile(path, 4096, WriteMode::Rewrite, settings);
    IMergeTreeDataPart::writeInvalidatedSystemColumns(*out, columns);
    out->finalize();
}

}

void IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(IDataPartStorage & storage, const std::filesystem::path & part_dir, const NameSet & columns, const WriteSettings & settings)
{
    writeInvalidatedSystemColumnsFileImpl(storage, storage.isStoredOnPlainDisk(), part_dir, columns, settings);
}

void IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(IDisk & disk, const std::filesystem::path & part_dir, const NameSet & columns, const WriteSettings & settings)
{
    writeInvalidatedSystemColumnsFileImpl(disk, disk.isPlain(), part_dir, columns, settings);
}

void IMergeTreeDataPart::writeInvalidatedSystemColumnsFile(IDiskTransaction & transaction, const IDisk & disk, const std::filesystem::path & part_dir, const NameSet & columns, const WriteSettings & settings)
{
    writeInvalidatedSystemColumnsFileImpl(transaction, disk.isPlain(), part_dir, columns, settings);
}

std::optional<String> IMergeTreeDataPart::getDenseIndexBackingPath() const
{
    /// Neutral name for the on-disk dense-index file. The concrete on-disk
    /// format is owned by the dense-index backend (currently SST);
    /// cross-module callers treat this as "is there an on-disk dense index
    /// for this part?" and let backend code open + verify the file.
    if (!getDataPartStorage().existsFile(SSTIndexWriter::FILE_NAME))
        return std::nullopt;
    return getDataPartStorage().getFullPath() + "/" + SSTIndexWriter::FILE_NAME;
}

std::string IMergeTreeDataPart::getDeleteBitmapCacheIdentity() const
{
    if (uuid == UUIDHelpers::Nil)
        return getPathForCacheKey();
    return toString(uuid);
}

#if USE_ROCKSDB
SSTFileReaderPtr IMergeTreeDataPart::getOrOpenSSTReader() const
{
    const auto block_cache = storage.getContext()->getUniqueKeyIndexCache();
    const auto direct_open = [&]
    {
        return openSSTReaderFromStorage(getDataPartStoragePtr(), SSTIndexWriter::FILE_NAME, block_cache);
    };

    auto cache = storage.getContext()->getUniqueKeySSTReaderCache();
    if (!cache)
        return direct_open();

    /// A non-Active part is transient (its SST may still be rewritten under the same name);
    /// after `clearCaches` the part must not re-populate the cache.
    if (getState() != MergeTreeDataPartState::Active || cleared_data_in_caches)
        return direct_open();
    const auto key = getSSTReaderCacheKey(*this);
    if (!key)
        return direct_open();

    /// An open failure propagates out of `getOrSet` and is never cached.
    auto [reader, loaded] = cache->getOrSet(*key, [&]
    {
        return openCachedSSTReaderFromStorage(getDataPartStoragePtr(), SSTIndexWriter::FILE_NAME, block_cache);
    });
    /// `clearCaches` may have run while the reader was opening.
    if (getState() != MergeTreeDataPartState::Active || cleared_data_in_caches)
        cache->remove(*key);
    ProfileEvents::increment(loaded ? ProfileEvents::UniqueKeySSTReaderCacheMisses : ProfileEvents::UniqueKeySSTReaderCacheHits);
    return reader;
}
#endif

void IMergeTreeDataPart::loadDefaultCompressionCodec()
{
    String path = pathToGenericString(fs::path(getDataPartStorage().getRelativePath()) / DEFAULT_COMPRESSION_CODEC_FILE_NAME);

    if (auto file_buf = readFileIfExists(DEFAULT_COMPRESSION_CODEC_FILE_NAME))
    {
        String codec_line;
        readEscapedStringUntilEOL(codec_line, *file_buf);

        /// A column-only mutation can hardlink all data columns from a part whose default codec was
        /// only recovered approximately. In particular, a legacy part with explicitly coded columns
        /// has no column that can prove its default on the next load. Keep an explicit durable marker
        /// for that unknown state instead of trying to recover it from the new `checksums.txt`, whose
        /// compression describes this version of ClickHouse rather than the old part's data.
        if (codec_line == UNKNOWN_DEFAULT_COMPRESSION_CODEC)
        {
            default_codec = CompressionCodecFactory::instance().getDefaultCodec();
            default_codec_is_approximate = true;
            return;
        }

        ReadBufferFromString buf(codec_line);

        if (!checkString("CODEC", buf))
        {
            LOG_WARNING(
                storage.log,
                "Cannot parse default codec for part {} from file {}, content '{}'. Default compression codec will be recovered "
                "from data on disk.",
                name,
                path,
                codec_line);
            /// The codec file is present but malformed, so its recorded default cannot be parsed. When
            /// no column proves the codec either, determine whether this is a legacy part from
            /// `checksums.txt`. A post-change part with an unusable codec file has no authoritative
            /// fallback and must not be silently relabelled with an unrelated codec.
            default_codec = detectDefaultCompressionCodec([&] { return detectDefaultCompressionCodecFromChecksums(); });
            return;
        }

        try
        {
            ParserCodec codec_parser;
            auto codec_ast = parseQuery(codec_parser, codec_line.data() + buf.getPosition(), codec_line.data() + codec_line.length(), "codec parser", 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
            default_codec = CompressionCodecFactory::instance().get(codec_ast, {});
        }
        catch (const DB::Exception & ex)
        {
            LOG_WARNING(storage.log, "Cannot parse default codec for part {} from file {}, content '{}', error '{}'. Default compression codec will be recovered from data on disk.", name, path, codec_line, ex.what());
            /// Same recovery as the malformed-content branch above and the missing-file branch
            /// below. A post-change part with no column proof must fail closed rather than report
            /// an unrelated default codec.
            default_codec = detectDefaultCompressionCodec([&] { return detectDefaultCompressionCodecFromChecksums(); });
        }
    }
    else
    {
        /// The `default_compression_codec.txt` file is missing. When no column proves the codec
        /// (every column has an explicit `CODEC`), only a legacy pre-change part can be recovered
        /// safely. A post-change part must contain this file; otherwise its actual default is no
        /// longer recorded on disk, so fail closed instead of reporting a guess.
        default_codec = detectDefaultCompressionCodec([&] { return detectDefaultCompressionCodecFromChecksums(); });
    }
}

CompressionCodecPtr IMergeTreeDataPart::detectDefaultCompressionCodecFromChecksums() const
{
    /// Called when the part's `default_compression_codec.txt` is unusable (missing or malformed) and
    /// no column proves the codec. `checksums.txt` is written with the built-in default, not the
    /// part's selected default, so it cannot recover an arbitrary modern part. It can establish
    /// that the part predates the change: older compressed checksums frames use `LZ4`, while new
    /// ones use `ZSTD`. For a new-format frame, the missing codec file is corruption and must fail
    /// closed rather than misreporting a size-aware, configured, or recompressed part as `ZSTD`.
    /// Only an uncompressed legacy `checksums.txt` (version < 4) proves that `LZ4` is safe. A
    /// missing or regenerated file has no trustworthy write-time provenance and must fail closed.
    auto lz4 = CompressionCodecFactory::instance().get("LZ4", {});

    /// If `checksums.txt` was missing and `loadChecksums` regenerated it earlier in this load, the file
    /// now on disk is a fresh frame compressed with the *current* built-in default codec, not the one
    /// the part was written with. Reading its codec family would recover the current default (e.g.
    /// `ZSTD(3)` -> `ZSTD(1)`) rather than the write-time codec, defeating the purpose of this recovery.
    /// It has no trustworthy write-time provenance, so fail closed.
    if (checksums_were_regenerated)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Cannot recover the default compression codec for part {}: {} was regenerated", name, DEFAULT_COMPRESSION_CODEC_FILE_NAME);

    auto buf = readFileIfExists("checksums.txt");
    if (!buf)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Cannot recover the default compression codec for part {}: {} is missing", name, DEFAULT_COMPRESSION_CODEC_FILE_NAME);

    if (!checkString("checksums format version: ", *buf))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Cannot recover the default compression codec for part {}: {} has an unknown format", name, DEFAULT_COMPRESSION_CODEC_FILE_NAME);

    size_t format_version = 0;
    readText(format_version, *buf);
    assertChar('\n', *buf);

    /// Only the compressed format carries a codec frame to read; earlier versions are plain text.
    if (format_version < 4)
        return lz4;

    /// `getCompressionCodecForFile` reads the codec family from the compressed frame. Before this
    /// change the built-in default was always `LZ4`; any other frame denotes a part written after
    /// the codec-file contract was introduced.
    UInt32 size_compressed = 0;
    UInt32 size_decompressed = 0;
    auto codec = getCompressionCodecForFile(*buf, size_compressed, size_decompressed, /* skip_to_next_block */ false);
    if (codec->getMethodByte() == lz4->getMethodByte())
        return lz4;

    throw Exception(
        ErrorCodes::CORRUPTED_DATA,
        "Cannot recover the default compression codec for part {}: {} is missing or malformed and the part was written after the codec-file contract was introduced",
        name,
        DEFAULT_COMPRESSION_CODEC_FILE_NAME);
}

void IMergeTreeDataPart::setPatchPartIndex(PatchPartIndex patch_part_index_)
{
    patch_part_index = std::move(patch_part_index_);
}

const PatchPartIndex & IMergeTreeDataPart::getPatchPartIndex() const
{
    if (!patch_part_index)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Patch part index is not initialized for part {}", name);

    return *patch_part_index;
}

void IMergeTreeDataPart::loadPatchPartIndex()
{
    if (!info.isPatch())
        return;

    if (auto in = readFileIfExists(PatchPartIndex::FILENAME))
    {
        patch_part_index = PatchPartIndex::readBinary(*in);

        /// The file holds nothing but this index, so bytes left over mean its content is not what was
        /// written. One corruption shape makes this check the difference between a loud and a silent
        /// failure: a zeroed block parses as an index of format version `V1` with no source parts at
        /// all, and everything after those nine bytes would otherwise be ignored.
        assertEOF(*in);
    }
    else
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Missing file {} in patch part {}", PatchPartIndex::FILENAME, name);
}

template <typename Writer>
void IMergeTreeDataPart::writeMetadata(const String & filename, const WriteSettings & settings, Writer && writer)
{
    auto & data_part_storage = getDataPartStorage();

    /// Rewrite the metadata file atomically and durably (write to a temp file, fsync, rename),
    /// because it goes into an already-committed part directory with no enclosing rename to rely
    /// on. An interrupted in-place write could otherwise leave an empty checksums.txt, which
    /// bricks the whole part. Mirrors VersionMetadataOnDisk::storeInfoToDataPartStorage.
    /// The temp name carries the thread id so two concurrent repairs of the same part (from
    /// separate CHECK TABLE queries) do not rename each other's half-written file. It keeps the
    /// .tmp suffix so checkDataPart skips it if a crash leaves it behind.
    const String tmp_filename = fmt::format("{}.{}.tmp", filename, getThreadId());

    try
    {
        auto out = data_part_storage.writeFile(tmp_filename, 4096, settings);
        writer(*out);
        out->finalize();
        out->sync();

        SyncGuardPtr sync_guard;
        if ((*storage.getSettings())[MergeTreeSetting::fsync_part_directory])
            sync_guard = data_part_storage.getDirectorySyncGuard();
        data_part_storage.replaceFile(tmp_filename, filename);
    }
    catch (...)
    {
        try
        {
            data_part_storage.removeFileIfExists(tmp_filename);
        }
        catch (...)
        {
            tryLogCurrentException(storage.log, __PRETTY_FUNCTION__);
        }
        throw;
    }
}

void IMergeTreeDataPart::writeChecksums(const MergeTreeDataPartChecksums & checksums_, const WriteSettings & settings)
{
    writeMetadata("checksums.txt", settings, [&checksums_](auto & buffer)
    {
        checksums_.write(buffer);
    });
}

void IMergeTreeDataPart::writeColumns(const NamesAndTypesList & columns_, const WriteSettings & settings)
{
    writeMetadata("columns.txt", settings, [&columns_](auto & buffer)
    {
        columns_.writeText(buffer);
    });
}

void IMergeTreeDataPart::writeMetadataVersion(ContextPtr context, int32_t metadata_version_, bool sync)
{
    getDataPartStorage().beginTransaction();
    {
        // We need to remove the old file first to overwrite it only, not all its hard links.
        getDataPartStorage().removeFileIfExists(METADATA_VERSION_FILE_NAME);

        auto out_metadata = getDataPartStorage().writeFile(METADATA_VERSION_FILE_NAME, 4096, context->getWriteSettings());
        writeText(metadata_version_, *out_metadata);
        out_metadata->finalize();
        if (sync)
            out_metadata->sync();
    }
    getDataPartStorage().commitTransaction();
    old_part_with_no_metadata_version_on_disk = false;
}

void IMergeTreeDataPart::removeDeleteOnDestroyMarker()
{
    getDataPartStorage().removeFileIfExists(DELETE_ON_DESTROY_MARKER_FILE_NAME_DEPRECATED);
}

void IMergeTreeDataPart::removeVersionMetadata()
{
    /// Remove both the committed metadata file and any leftover temporary file. A stale
    /// `txn_version.txt.tmp` left behind without `txn_version.txt` makes the part load as a
    /// rolled-back transaction (see `VersionMetadataOnDisk::loadMetadata`) and get discarded as
    /// `Outdated`, so it must be cleaned up together with the main file. Remove the temporary file
    /// first so the cleanup is fail-closed: a failure between the two removals leaves a valid
    /// `txn_version.txt` rather than the dangerous tmp-only state.
    getDataPartStorage().removeFileIfExists(VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME);
    getDataPartStorage().removeFileIfExists(VersionMetadata::TXN_VERSION_METADATA_FILE_NAME);
}


void IMergeTreeDataPart::removeMetadataVersion()
{
    getDataPartStorage().removeFileIfExists(METADATA_VERSION_FILE_NAME);
}

CompressionCodecPtr IMergeTreeDataPart::detectDefaultCompressionCodec(const std::function<CompressionCodecPtr()> & get_fallback_codec) const
{
    /// Consult the metadata that actually describes this part's columns: for a projection part the
    /// table's columns say nothing about the projection's columns (which can be expressions such as
    /// aggregates), so resolve through `getMetadataSnapshot`, which returns the projection's own
    /// metadata for it.
    auto metadata_snapshot = getMetadataSnapshot();

    const auto & storage_columns = metadata_snapshot->getColumns();

    /// A column with no CODEC at all, and a column whose codec pipeline contains a `Default` stage
    /// (`CODEC(Default)`, `CODEC(Delta, Default)`, ...), are both compressed with the part's default
    /// codec in their generic-compression stage, so their data proves the default codec family. Only
    /// a column with an explicit non-default codec must be skipped (its data does not represent the
    /// default codec).
    auto is_default_coded = [&](const String & column_name)
    {
        return !storage_columns.hasCompressionCodec(column_name)
            || storage_columns.hasExplicitDefaultCompressionCodec(column_name);
    };

    /// The column proof is sound only when the codec declarations consulted above are the ones the
    /// part was written under. After `ALTER TABLE ... MODIFY COLUMN ... CODEC(...)` (or a change
    /// adding or removing a `Default` stage in a pipeline), the current declarations can make the
    /// proof skip the only genuinely default-coded column - or, worse, read the frame of a column
    /// that was explicitly coded at write time as proof of the default. Historical metadata is not
    /// available here, so when the part records a metadata version different from the current one,
    /// do not trust the column proof at all and take the approximate fallback. The fence is
    /// best-effort: only `ReplicatedMergeTree` increments the metadata version on `ALTER` (for plain
    /// `MergeTree` it stays 0), and a legacy part with no version recorded on disk had it fabricated
    /// from the current metadata in `loadColumns` (`old_part_with_no_metadata_version_on_disk`), so
    /// in both cases a mismatch is undetectable and the proof is kept, as before.
    bool column_data_proves_default_codec = old_part_with_no_metadata_version_on_disk
        || metadata_version == metadata_snapshot->getMetadataVersion();

    /// In a Compact part all columns share a single data file, and `getCompressionCodecForFile`
    /// reads that file's first frame, which belongs to whichever column was written first - not
    /// necessarily to the column being inspected. The first frame proves the default codec only when
    /// every stored column is default-coded; with mixed codecs the frame cannot be attributed to a
    /// particular column, so the column proof must be skipped in favor of the fallback.
    if (column_data_proves_default_codec && getType() == MergeTreeDataPartType::Compact)
    {
        for (const auto & part_column : getColumns())
        {
            if (!is_default_coded(part_column.name))
            {
                column_data_proves_default_codec = false;
                break;
            }
        }
    }

    CompressionCodecPtr result = nullptr;
    if (column_data_proves_default_codec)
    {
        for (const auto & part_column : getColumns())
        {
            /// It was compressed with default codec and it's not empty.
            auto column_size = getColumnSize(part_column.name);
            /// Compact parts account all column data in the shared `data.bin`, so their per-column
            /// compressed sizes are always zero. After verifying above that every stored column is
            /// default-coded, its nonempty shared file proves the codec independently of those sizes.
            if ((column_size.data_compressed != 0 || getType() == MergeTreeDataPartType::Compact) && is_default_coded(part_column.name))
            {
                String path_to_data_file;
                if (getType() == MergeTreeDataPartType::Compact)
                {
                    /// A Compact part has no per-column streams to look for: every column is written
                    /// into the shared data file, and its first frame is what proves the default codec
                    /// once every stored column is known to be default-coded (checked above).
                    const String data_file_name = MergeTreeDataPartCompact::DATA_FILE_NAME_WITH_EXTENSION;
                    if (getDataPartStorage().existsFile(data_file_name) && getDataPartStorage().getFileSize(data_file_name) != 0)
                        path_to_data_file = data_file_name;
                }
                else
                {
                    getSerialization(part_column.name)->enumerateStreams([&](const ISerialization::SubstreamPath & substream_path)
                    {
                        if (path_to_data_file.empty())
                        {
                            auto stream_name = getStreamNameForColumn(part_column, substream_path, ".bin", getDataPartStorage(), storage.getSettings());
                            if (!stream_name)
                                return;

                            auto file_name = *stream_name + ".bin";
                            /// We can have existing, but empty .bin files. Example: LowCardinality(Nullable(...)) columns and column_name.dict.null.bin file.
                            if (getDataPartStorage().getFileSize(file_name) != 0)
                                path_to_data_file = file_name;
                        }
                    });
                }

                if (path_to_data_file.empty())
                {
                    LOG_WARNING(storage.log, "Part's {} column {} has non zero data compressed size, but all data files don't exist or empty", name, backQuoteIfNeed(part_column.name));
                    continue;
                }

                auto recovered = getCompressionCodecForFile(getDataPartStorage(), path_to_data_file);

                /// The default is the chain's generic or encryption stage, searched for because structural substreams drop type-specific ones.
                /// A bare `NONE` frame counts too.
                if (const auto * multiple = typeid_cast<const CompressionCodecMultiple *>(recovered.get()))
                {
                    for (const auto & stage : multiple->getCodecs())
                    {
                        if (stage->isGenericCompression() || stage->isEncryption())
                        {
                            result = stage;
                            break;
                        }
                    }
                }
                else if (recovered->isGenericCompression() || recovered->isNone() || recovered->isEncryption())
                    result = recovered;

                /// No generic-compression stage in the frame: it cannot prove the default codec
                /// (e.g. a pipeline whose generic stage was substituted by a `NONE` default), so try
                /// the next column.
                if (!result)
                    continue;

                /// `getCompressionCodecForFile` reconstructs codecs from the frame's method bytes
                /// only. A method byte identifies neither the codec's numeric parameters (a
                /// `ZSTD(3)` default reads back as `ZSTD(1)`) nor even always the exact family
                /// (`LZ4` and `LZ4HC` share the byte `0x82`, see `CompressionInfo.h`, so an
                /// `LZ4HC(N)` default reads back as plain `LZ4`). The recovery is therefore never
                /// provably exact - mark `default_codec` approximate, for the same reasons as the
                /// `!result` fallback below: consumers must treat it as "unknown" rather than trust
                /// a descriptor that the on-disk frame does not preserve.
                default_codec_is_approximate = true;

                break;
            }
        }
    }

    if (!result)
    {
        result = get_fallback_codec();
        default_codec_is_approximate = true;
    }

    return result;
}

/// On s390x, `getSipHash128AsHexString` returned zeros for a number of releases, so every partition with a key
/// that is not a number got the identifier of 32 zeros there. The parts written with it keep it: they are
/// loaded as they are, and only new parts of the same partition value get the calculated identifier.
static bool isPartitionIdWrittenWithZeroHash(const String & partition_id, const String & calculated_partition_id)
{
    if constexpr (std::endian::native == std::endian::big)
        return partition_id == "00000000000000000000000000000000" && calculated_partition_id.size() == partition_id.size();
    else
        return false;
}

void IMergeTreeDataPart::loadPartitionAndMinMaxIndex()
{
    auto metadata_snaphost = getMetadataSnapshot();

    if (storage.format_version < MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING && !parent_part)
    {
        DayNum min_date;
        DayNum max_date;
        MergeTreePartInfo::parseMinMaxDatesFromPartName(name, min_date, max_date);

        const auto & date_lut = DateLUT::serverTimezoneInstance();
        partition = MergeTreePartition(date_lut.toNumYYYYMM(min_date));
        setMinMaxIndex(std::make_shared<MinMaxIndex>(min_date, max_date));
    }
    else
    {
        if (parent_part)
        {
            /// Projection parts don't have minmax_idx, and it's always initialized
            auto idx = std::make_shared<MinMaxIndex>();
            idx->initialized = !isEmpty();
            setMinMaxIndex(std::move(idx));
            return;
        }

        partition.load(*this);

        auto idx = std::make_shared<MinMaxIndex>();
        if (!isEmpty())
            idx->load(*this);
        setMinMaxIndex(std::move(idx));
    }

    String calculated_partition_id;
    if (info.isPatch())
        calculated_partition_id = getPartitionIdForPatch(partition);
    else
        calculated_partition_id = partition.getID(metadata_snaphost->getPartitionKey().sample_block);

    if (calculated_partition_id != info.getPartitionId()
        && !isPartitionIdWrittenWithZeroHash(info.getPartitionId(), calculated_partition_id))
        throw Exception(ErrorCodes::CORRUPTED_DATA, "While loading part {}: "
            "calculated partition ID: {} differs from partition ID in part name: {}",
            getDataPartStorage().getFullPath(), calculated_partition_id, info.getPartitionId());
}

void IMergeTreeDataPart::loadChecksums(bool require)
{
    /// Arena-agnostic: the real part-load callers (`loadColumnsChecksumsIndexes`, the projection load)
    /// already run inside the parts-arena scope, while transient checksum-only probes must stay on the
    /// default arenas. So the caller picks the arena rather than pinning it here.
    auto buf = readFileIfExists("checksums.txt");

    /// An existing but empty checksums.txt is treated like an absent one (recalculated from the
    /// data files), not as fatal: a zero-byte file left by an interrupted repair would otherwise
    /// brick an intact part, which is strictly worse than the missing-file state that self-heals.
    /// Except in a UNIQUE KEY part, see below.
    if (buf && !buf->eof())
    {
        if (checksums.read(*buf))
        {
            assertEOF(*buf);
            bytes_on_disk = checksums.getTotalSizeOnDisk();
            bytes_uncompressed_on_disk = checksums.getTotalSizeUncompressedOnDisk();
        }
        else
            bytes_on_disk = getDataPartStorage().calculateTotalSizeOnDisk();
    }
    else
    {
        if (require)
            throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART, "No checksums.txt in part {}", name);

        /// Not calculated for a UNIQUE KEY part, which fails to load instead: the power loss that emptied `checksums.txt`
        /// can have lost a delete bitmap too, and checksums of the files that are left would not show it.
        if (storage.hasUniqueKey())
            throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART,
                "checksums.txt of part {} is missing or empty, and a UNIQUE KEY part does not calculate it from the files on disk", name);

        /// If the checksums file is not present (or empty), calculate the checksums and write
        /// them to disk. Check the data while we are at it.
        LOG_WARNING(storage.log, "Checksums for part {} not found or empty. Will calculate them from data on disk.", name);

        /// Drop an empty checksums.txt before it is rewritten below. Any leftover .tmp from an
        /// interrupted rewrite is skipped by checkDataPart.
        /// Under `leader_election` a part does not repair its files while it is loaded, on the leader either.
        /// The removal and the write below open the directory by its name, and the part may no longer be the
        /// one that has this name: the load keeps running across the changes of the leadership, so by the
        /// time this node holds the lease, another leader may have removed the directory and reused its name
        /// for other data. A check of the lease does not tell that, and the file would end up in the
        /// directory of another part. `checkDataPart` ignores an empty checksums.txt when the checksums are
        /// not required, so the file can stay in place, and `checksums.txt` is optional for a part.
        const bool may_repair_files = !storage.hasLeaderElection();
        if (buf && !getDataPartStorage().isReadonly() && may_repair_files)
        {
            buf.reset();
            getDataPartStorage().removeFileIfExists("checksums.txt");
        }

        /// The file we are about to write is compressed with the *current* built-in default codec, so
        /// its frame reflects that codec, not the one the part was written with. Remember that it was
        /// regenerated so `detectDefaultCompressionCodecFromChecksums` does not mistake it for
        /// write-time provenance (it runs later in `loadColumnsChecksumsIndexes`, after `loadChecksums`).
        checksums_were_regenerated = true;

        bool noop = false;
        checksums = checkDataPart(shared_from_this(), false, noop, /* is_cancelled */[]{ return false; }, /* throw_on_broken_projection */false);
        /// The recomputed `checksums` is used in memory below. Under `leader_election` it is not
        /// persisted, see above.
        if (may_repair_files)
            writeChecksums(checksums, {});

        bytes_on_disk = checksums.getTotalSizeOnDisk();
        bytes_uncompressed_on_disk = checksums.getTotalSizeUncompressedOnDisk();
    }
}

void IMergeTreeDataPart::loadRowsCountFileForUnexpectedPart()
{
    if (storage.format_version >= MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING || part_type == Type::Compact || parent_part)
    {
        if (auto buf = readFileIfExists("count.txt"))
        {
            readIntText(rows_count, *buf);
            assertEOF(*buf);
            return;
        }
    }
    else
    {
        if (getDataPartStorage().existsFile("count.txt"))
        {
            auto buf = readFile("count.txt");
            readIntText(rows_count, *buf);
            assertEOF(*buf);
            return;
        }
    }
    throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART, "No count.txt in part {}", name);
}

void IMergeTreeDataPart::loadRowsCount()
{
    auto read_rows_count = [&](auto & buf)
    {
        readIntText(rows_count, *buf);
        assertEOF(*buf);
    };

    if (index_granularity->empty())
    {
        rows_count = 0;
    }
    else if (storage.format_version >= MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING || part_type == Type::Compact || parent_part)
    {
        if (auto buf = readFileIfExists("count.txt"))
            read_rows_count(buf);
        else
            throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART, "No count.txt in part {}", name);

#ifndef NDEBUG
        /// The sizes of columns are taken from the checksums, and a `Dynamic` column is even read to
        /// compute them. Missing or regenerated checksums cannot vouch for the files, so leave a broken
        /// part to `checkConsistency`, which tells what is wrong with it.
        /// columns have to be loaded
        for (const auto & column : getColumns())
        {
            if (!hasTrustworthyChecksums())
                break;
            /// Most trivial types
            if (column.type->isValueRepresentedByNumber()
                && !column.type->haveSubtypes()
                && getSerialization(column.name)->getKindStack() == ISerialization::KindStack{ISerialization::Kind::DEFAULT})
            {
                auto size = getColumnSize(column.name);

                if (size.data_uncompressed == 0)
                    continue;

                size_t rows_in_column = size.data_uncompressed / column.type->getSizeOfValueInMemory();
                if (rows_in_column != rows_count)
                {
                    throw Exception(
                                    ErrorCodes::LOGICAL_ERROR,
                                    "Column {} has rows count {} according to size in memory "
                                    "and size of single value, but data part {} has {} rows",
                                    backQuote(column.name), rows_in_column, name, rows_count);
                }

                size_t last_possibly_incomplete_mark_rows = index_granularity->getLastNonFinalMarkRows();
                /// All this rows have to be written in column
                size_t index_granularity_without_last_mark = index_granularity->getTotalRows() - last_possibly_incomplete_mark_rows;
                /// We have more rows in column than in index granularity without last possibly incomplete mark
                if (rows_in_column < index_granularity_without_last_mark)
                {
                    throw Exception(
                                    ErrorCodes::LOGICAL_ERROR,
                                    "Column {} has rows count {} according to size in memory "
                                    "and size of single value, "
                                    "but index granularity in part {} without last mark has {} rows, which "
                                    "is more than in column",
                                    backQuote(column.name), rows_in_column, name, index_granularity->getTotalRows());
                }

                /// In last mark we actually written less or equal rows than stored in last mark of index granularity
                if (rows_in_column - index_granularity_without_last_mark > last_possibly_incomplete_mark_rows)
                {
                     throw Exception(
                                     ErrorCodes::LOGICAL_ERROR,
                                     "Column {} has rows count {} in last mark according to size in memory "
                                     "and size of single value, "
                                     "but index granularity in part {} "
                                     "in last mark has {} rows which is less than in column",
                                     backQuote(column.name), rows_in_column - index_granularity_without_last_mark,
                                     name, last_possibly_incomplete_mark_rows);
                }
            }
        }
#endif
    }
    else
    {
        if (getDataPartStorage().existsFile("count.txt"))
        {
            auto buf = readFile("count.txt");
            read_rows_count(buf);
            return;
        }

        for (const NameAndTypePair & column : getColumns())
        {
            ColumnPtr column_col = column.type->createColumn(*getSerialization(column.name));
            if (!column_col->isFixedAndContiguous() || column_col->lowCardinality())
                continue;

            size_t column_size = getColumnSize(column.name).data_uncompressed;
            if (!column_size)
                continue;

            size_t sizeof_field = column_col->sizeOfValueIfFixed();
            rows_count = column_size / sizeof_field;

            if (column_size % sizeof_field != 0)
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Uncompressed size of column {}({}) is not divisible by the size of value ({})",
                                column.name, column_size, sizeof_field);
            }

            size_t last_mark_index_granularity = index_granularity->getLastNonFinalMarkRows();
            size_t rows_approx = index_granularity->getTotalRows();
            if (!(rows_count <= rows_approx && rows_approx < rows_count + last_mark_index_granularity))
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of column {}: "
                    "{} rows, expected {}+-{} rows according to the index",
                    column.name, rows_count, rows_approx, toString(last_mark_index_granularity));

            return;
        }

        throw Exception(ErrorCodes::LOGICAL_ERROR, "Data part doesn't contain fixed size column (even Date column)");
    }
}

void IMergeTreeDataPart::loadExistingRowsCount()
{
    if (existing_rows_count.has_value())
        return;

    if (!rows_count || !supportLightweightDeleteMutate() || !hasLightweightDelete()
        || !(*storage.getSettings())[MergeTreeSetting::exclude_deleted_rows_for_part_size_in_merge]
        || !(*storage.getSettings())[MergeTreeSetting::load_existing_rows_count_for_old_parts])
        existing_rows_count = rows_count;
    else
        existing_rows_count = readExistingRowsCount();
}

UInt64 IMergeTreeDataPart::readExistingRowsCount() const
{
    const size_t total_mark = getMarksCount();
    if (!total_mark)
        return rows_count;

    NamesAndTypesList cols;
    cols.emplace_back(RowExistsColumn::name, RowExistsColumn::type);

    const auto metadata_ptr = storage.getInMemoryMetadataPtr(storage.getContext(), false);
    StorageSnapshotPtr storage_snapshot_ptr = std::make_shared<StorageSnapshot>(storage, metadata_ptr);

    auto alter_conversions = std::make_shared<AlterConversions>();
    auto part_info = std::make_shared<LoadedMergeTreeDataPartInfoForReader>(shared_from_this(), alter_conversions);

    MergeTreeReaderPtr reader = createMergeTreeReader(
        part_info,
        cols,
        storage_snapshot_ptr,
        storage.getSettings(),
        MarkRanges{MarkRange(0, total_mark)},
        /*virtual_fields=*/ {},
        /*uncompressed_cache=*/{},
        /*columns_cache=*/ nullptr,
        storage.getContext()->getMarkCache().get(),
        nullptr,
        MergeTreeReaderSettings::createFromSettings(),
        ValueSizeMap{},
        ReadBufferFromFileBase::ProfileCallback{});

    size_t current_mark = 0;
    bool continue_reading = false;
    size_t current_row = 0;
    size_t existing_count = 0;

    while (current_row < rows_count)
    {
        size_t rows_to_read = index_granularity->getMarkRows(current_mark);
        continue_reading = (current_mark != 0);

        MutableColumns result(1);
        Columns shared_result(1);

        size_t rows_read = reader->readRows(current_mark, total_mark, continue_reading, rows_to_read, result, shared_result);
        if (!rows_read)
        {
            LOG_WARNING(storage.log, "Part {} has lightweight delete, but _row_exists column not found", name);
            return rows_count;
        }

        current_row += rows_read;
        current_mark += (rows_to_read == rows_read);

        const ColumnUInt8 * row_exists_col = typeid_cast<const ColumnUInt8 *>(result[0].get());
        if (!row_exists_col)
        {
            LOG_WARNING(storage.log, "Part {} _row_exists column type is not UInt8", name);
            return rows_count;
        }

        for (UInt8 row_exists : row_exists_col->getData())
            if (row_exists)
                existing_count++;
    }

    LOG_DEBUG(storage.log, "Part {} existing_rows_count = {}", name, existing_count);
    return existing_count;
}

void IMergeTreeDataPart::loadTTLInfos()
{
    auto metadata_snapshot = getMetadataSnapshot();
    if (metadata_snapshot->hasAnyTTL())
    {
        if (auto in = readFileIfExists("ttl.txt"))
        {
            assertString("ttl format version: ", *in);
            size_t format_version = 0;
            readText(format_version, *in);
            assertChar('\n', *in);

            if (format_version == 1)
            {
                try
                {
                    ttl_infos.read(*in);
                }
                catch (const JSONException &)
                {
                    throw Exception(ErrorCodes::BAD_TTL_FILE, "Error while parsing file ttl.txt in part: {}", name);
                }
            }
            else
                throw Exception(ErrorCodes::BAD_TTL_FILE, "Unknown ttl format version: {}", toString(format_version));
        }
    }
}


void IMergeTreeDataPart::loadUUID()
{
    if (auto in = readFileIfExists(UUID_FILE_NAME))
    {
        readText(uuid, *in);
        if (uuid == UUIDHelpers::Nil)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected empty {} in part: {}", String(UUID_FILE_NAME), name);
    }
}

void IMergeTreeDataPart::loadColumns(bool require, bool load_metadata_version)
{
    String path = pathToGenericString(fs::path(getDataPartStorage().getRelativePath()) / "columns.txt");

    NamesAndTypesList loaded_columns;
    bool is_readonly_storage = getDataPartStorage().isReadonly();

    /** A power loss can leave a file that was never `fsync`ed at length zero while the rest of the part
      * survives - the file's inode is persisted, its data block is not - and neither `columns.txt` nor
      * `metadata_version.txt` is covered by the part checksums, so nothing else notices that one of them
      * is gone. Both have a safe path for being absent: the column list is regenerated from the table
      * metadata, the version falls back to the table's. An empty file carries exactly as much as an
      * absent one, so take the same path for it instead of failing to parse it and detaching the whole
      * part - with all of its rows - as broken.
      */
    auto read_non_empty_file_if_exists = [this](const String & file_name)
    {
        auto in = readFileIfExists(file_name);
        if (in && in->eof())
            return std::unique_ptr<ReadBuffer>{};
        return in;
    };

    auto columns_file = readFileIfExists("columns.txt");
    bool columns_file_is_empty = columns_file && columns_file->eof();

    if (columns_file && !columns_file_is_empty)
    {
        String columns_text;
        readStringUntilEOF(columns_text, *columns_file);
        {
            ReadBufferFromString columns_buf(columns_text);
            loaded_columns.readText(columns_buf);
        }

        /// The file stays as it is, and so does its hash published in ZooKeeper, see `ReplicatedMergeTreePartHeader::fromPart`.
        legacy_columns_hash.reset();
        if (columns_text.contains("SimpleAggregateFunction"))
        {
            ReadBufferFromString columns_buf(columns_text);
            if (NamesAndTypesList::hasRewrittenStoredDataTypes(columns_buf))
                legacy_columns_hash = ReplicatedMergeTreePartHeader::getColumnsHash(columns_text);
        }

        for (auto & column : loaded_columns)
            setVersionToAggregateFunctions(column.type, true);

        if (!info.isPatch())
            attachQuantizeSerializations(loaded_columns, getMetadataSnapshot()->getColumns());
    }
    /// If there is no column.txt or it's empty, try to recover it from the metadata.
    else
    {
        /// We can get list of columns only from columns.txt in compact parts.
        if (part_type == Type::Compact || info.isPatch())
            throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART, "No columns.txt in part {}, expected path {} on disk {}",
                name, path, getDataPartStorage().getDiskName());

        auto metadata_snapshot = getMetadataSnapshot();

        /// No (or empty) columns.txt: rebuild it.

        /// Load columns substreams, so we can check if specific column exists in the data part via getFirstFileNameForColumn correctly.
        loadColumnsSubstreams(/*validate_against_loaded_columns=*/false);

        /// The file is only ever written non-empty, so present-but-empty means its content was
        /// discarded as corrupted or the file itself is empty. Presence would then be inferred from
        /// the default serialization, dropping every column stored in another layout.
        if (getColumnsSubstreams().empty() && getDataPartStorage().existsFile(COLUMNS_SUBSTREAMS_FILE_NAME))
            throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART,
                "Cannot rebuild columns.txt of part {}: {} was discarded as corrupted",
                name, COLUMNS_SUBSTREAMS_FILE_NAME);

        /** `require` (`require_part_metadata`, set by `StorageReplicatedMergeTree`) means a part with
          * missing metadata must not be guessed at: it is detached and re-fetched from a healthy replica.
          * The exception is the power-loss case above - `columns.txt` is present but empty - and only
          * when `columns_substreams.txt` recorded the part's own column list, which verifies the rebuilt
          * list exactly - the check below rejects it unless the two agree, so nothing is guessed. Without
          * that record there is nothing to verify against - a column whose files were lost along with
          * `columns.txt` would silently drop out of the list - so keep failing and let the replica
          * re-fetch the part. A completely absent `columns.txt` is not the power-loss case and keeps
          * failing as well.
          */
        if (require && !columns_file_is_empty)
            throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART, "No columns.txt in part {}, expected path {} on disk {}",
                name, path, getDataPartStorage().getDiskName());

        if (require && getColumnsSubstreams().empty())
            throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART,
                "Empty columns.txt in part {}, expected path {} on disk {}, and no {} to rebuild it from",
                name, path, getDataPartStorage().getDiskName(), COLUMNS_SUBSTREAMS_FILE_NAME);

        NameSet loaded_column_names;
        for (const auto & column : metadata_snapshot->getColumns().getAllPhysical())
        {
            if (getFirstFileNameForColumn(column).has_value())
            {
                loaded_columns.push_back(column);
                loaded_column_names.insert(column.name);
            }
        }

        /// Persistent virtual columns the part carries (getAllPhysical omits them), in the order
        /// writeColumns wrote them: after the physical columns. A projection lists the parent
        /// virtuals it stores among its own physical columns, so skip what is already present.
        for (const auto & column : metadata_snapshot->virtuals.getNamesAndTypes(VirtualsKind::Persistent, VirtualsMaterializationPlace::Reader))
        {
            if (!loaded_column_names.contains(column.name) && getFirstFileNameForColumn(column).has_value())
                loaded_columns.push_back(column);
        }

        if (loaded_columns.empty())
            throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART, "No columns in part {}", name);

        /// loadColumnsSubstreams() requires exactly this list once loadColumns() returns; checking it
        /// here keeps the incomplete list off disk.
        auto recorded_columns = getColumnsSubstreams().getColumnNames();
        if (!recorded_columns.empty() && recorded_columns != loaded_columns.getNames())
            throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART,
                "Cannot rebuild columns.txt of part {}: it stores columns [{}], the list rebuilt from the table metadata is [{}]",
                name, fmt::join(recorded_columns, ", "), fmt::join(loaded_columns.getNames(), ", "));

        /// Same as for `checksums.txt` in `loadChecksums`: under `leader_election` a part does not repair
        /// its files while it is loaded, and the rebuilt list is used in memory only.
        if (!is_readonly_storage && !storage.hasLeaderElection())
            writeColumns(loaded_columns, {});
    }

    SerializationInfoByName infos({});
    if (auto serialization_file = readFileIfExists(SERIALIZATION_FILE_NAME))
    {
        try
        {
            infos = SerializationInfoByName::readJSON(loaded_columns, *serialization_file);
        }
        catch (Exception & e)
        {
            e.addMessage("While reading {} of part {}", SERIALIZATION_FILE_NAME, name);
            throw;
        }
    }

    if (auto index_types_file = readFileIfExists(SECONDARY_INDEX_COLUMN_TYPES_FILE_NAME))
        secondary_index_column_types = SecondaryIndexColumnTypes::readJSON(*index_types_file);

    std::optional<int32_t> loaded_metadata_version;
    if (load_metadata_version)
    {
        if (auto metadata_version_file = read_non_empty_file_if_exists(METADATA_VERSION_FILE_NAME))
            readIntText(loaded_metadata_version.emplace(), *metadata_version_file);
    }

    if (!loaded_metadata_version)
    {
        auto storage_metdata_snapshot = storage.getInMemoryMetadataPtr(storage.getContext(), false);
        loaded_metadata_version = storage_metdata_snapshot->getMetadataVersion();
        old_part_with_no_metadata_version_on_disk = true;
    }

    LOG_DEBUG(storage.log, "Loaded metadata version {}", *loaded_metadata_version);
    setColumns(loaded_columns, infos, *loaded_metadata_version);
}

void IMergeTreeDataPart::setColumnsSubstreams(const ColumnsSubstreams & columns_substreams_, bool validate_against_loaded_columns)
{
    /// The interned list is shared between parts and outlives the query, so it is not charged to it;
    /// see `setColumns`.
    ServerOwnedMemoryScope not_charged_to_the_query;

    if (validate_against_loaded_columns)
        columns_substreams_.validateColumns(getColumns().getNames());
    /// Drop the interned list first, as in `setColumns`. Callers always pass a list of their own.
    chassert(&columns_substreams_ != columns_substreams.get());
    columns_substreams = SharedPartColumns::getEmptyColumnsSubstreams();
    /// `internColumnsSubstreams` routes everything that survives in the cache to the parts arena.
    columns_substreams = shared_part_columns->internColumnsSubstreams(columns_substreams_);
}

void IMergeTreeDataPart::moveMetadataToDedicatedArena()
{
    /// Every member below is already stored; the copies exist only to move them between arenas. When the
    /// feature is off `ScopedJemallocThreadArena` is a no-op, so skip the copies entirely to avoid the cost.
    if (!JemallocMergeTreeArena::isEnabled())
        return;

    /// Part-lifetime metadata, so the copies are not charged to the query; see `setColumns`.
    ServerOwnedMemoryScope not_charged_to_the_query;
    ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());

    /// Re-home the members built outside the arena into it (copy under the scope, then adopt).
    reallocateByCopy(partition);
    reallocateByCopy(ttl_infos);
    reallocateByCopy(expired_columns);
    /// The minmax index is re-homed at its population sites instead (`setMinMaxIndex`, the lazy
    /// `getMinMaxIndex` build, and the in-place merge/update sites in MergeTask): here it is either not
    /// yet populated (merge/mutation) or would be reset again later (zero-level virtual columns).
    if (info.isPatch())
        reallocateByCopy(patch_part_index);
}

void IMergeTreeDataPart::loadColumnsSubstreams(bool validate_against_loaded_columns)
{
    auto in = readFileIfExists(COLUMNS_SUBSTREAMS_FILE_NAME);

    /** Like `columns.txt` and `metadata_version.txt` (see `loadColumns`), this file is not covered by the
      * part checksums, so a power loss can leave it at length zero while the rest of the part survives.
      * It is only ever written non-empty, and an empty one carries exactly as much as an absent one, so
      * take the same path for it instead of failing to parse it and detaching the whole part as broken.
      * Where the file is mandatory (a compact part with substream marks), that path still fails.
      */
    if (in && in->eof())
    {
        LOG_WARNING(storage.log, "Ignoring empty {} in part {}, treating it as absent",
            COLUMNS_SUBSTREAMS_FILE_NAME, name);
        in.reset();
    }

    if (in)
    {
        ColumnsSubstreams loaded_columns_substreams;
        loaded_columns_substreams.readText(*in);

        /// Validate that all substream names have valid prefixes matching their column names.
        /// This detects a specific corruption caused by a bug in getFileNameForRenamedColumnStream
        /// (fixed in https://github.com/ClickHouse/ClickHouse/pull/102689) where renaming a column
        /// produced wrong substream names in columns_substreams.txt.
        /// For Wide parts this file is not mandatory, so we can safely discard it and proceed
        /// as if it didn't exist.
        if (part_type == MergeTreeDataPartType::Wide)
        {
            auto [invalid_substream, invalid_column] = loaded_columns_substreams.findInvalidSubstreamName();
            if (!invalid_substream.empty())
            {
                LOG_WARNING(
                    storage.log,
                    "Ignoring corrupted {} in part {}: substream '{}' has invalid prefix for column '{}' "
                    "(expected prefix '{}' or '{}' followed by '.' or '%2E'). "
                    "The file was likely corrupted by a bug in column rename. "
                    "The part will work correctly without this file.",
                    COLUMNS_SUBSTREAMS_FILE_NAME,
                    name,
                    invalid_substream,
                    invalid_column,
                    escapeForFileName(invalid_column),
                    escapeForFileName(Nested::extractTableName(invalid_column)));

                return;
            }
        }

        if (validate_against_loaded_columns)
            loaded_columns_substreams.validateColumns(getColumns().getNames(), ErrorCodes::CORRUPTED_DATA);
        setColumnsSubstreams(loaded_columns_substreams, /*validate_against_loaded_columns=*/false);
    }
    /// In Compact part with marks for substreams we must have substreams file. For other cases it's not mandatory.
    else if (part_type == MergeTreeDataPartType::Compact && index_granularity_info.mark_type.with_substreams)
    {
        throw Exception(
            ErrorCodes::NO_FILE_IN_DATA_PART,
            "No columns_substreams.txt in part {}, expected path {} on drive {}",
            name,
            fs::path(getDataPartStorage().getRelativePath()) / COLUMNS_SUBSTREAMS_FILE_NAME,
            getDataPartStorage().getDiskName());
    }
}

bool IMergeTreeDataPart::supportLightweightDeleteMutate() const
{
    return (part_type == MergeTreeDataPartType::Wide || part_type == MergeTreeDataPartType::Compact);
}

bool IMergeTreeDataPart::hasLightweightDelete() const
{
    return getColumns().contains(RowExistsColumn::name);
}

void IMergeTreeDataPart::assertHasVersionMetadata(MergeTreeTransaction * txn) const
{
    chassert(!txn || storage.supportsTransactions());

    /// A part of a shared storage can come from another replica with any `creation_tid`.
    if (!txn && storage.isSharedStorage())
        return;

    TransactionID expected_tid = txn ? txn->tid : Tx::NonTransactionalTID;
    auto creation_tid = version->getInfo().creation_tid;
    if (creation_tid != expected_tid)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "CreationTID of part {} (table {}) is set to unexpected value {}, it's a bug. Current transaction: {}",
            name,
            storage.getStorageID().getNameForLogs(),
            creation_tid,
            txn ? txn->dumpDescription() : "<none>");
}

bool IMergeTreeDataPart::wasInvolvedInTransaction() const
{
    auto current_version_info = version->getInfo();
    chassert(
        !storage.data_parts_loading_finished || !current_version_info.creation_tid.isEmpty()
        || (state == MergeTreeDataPartState::Temporary /* && std::uncaught_exceptions() */));
    return current_version_info.wasInvolvedInTransaction();
}

bool IMergeTreeDataPart::assertHasValidVersionMetadata() const
{
    /// We don't have many tests with server restarts and it's really inconvenient to write such tests.
    /// So we use debug assertions to ensure that part version is written correctly.
    /// This method is not supposed to be called in release builds.

    if (isProjectionPart())
        return true;

    if (!wasInvolvedInTransaction())
        return true;

    if (part_is_probably_removed_from_disk)
        return true;

    if (state == MergeTreeDataPartState::Temporary)
        return true;

    return version->hasValidMetadata();
}


bool IMergeTreeDataPart::shallParticipateInMerges(const StoragePolicyPtr & storage_policy) const
{
    /// Volume merge flags can change during selection; check them for each part.
    if (!storage_policy->hasAnyVolumeWithDisabledMerges())
        return true;

    auto disk_name = getDataPartStorage().getDiskName();
    return !storage_policy->getVolumeByDiskName(disk_name)->areMergesAvoided();
}

void IMergeTreeDataPart::renameTo(const String & new_relative_path, bool remove_new_dir_if_exists)
{
    std::string relative_path = storage.relative_data_path;
    bool fsync_dir = sync_before_commit || (*storage.getSettings())[MergeTreeSetting::fsync_part_directory];

    if (parent_part)
    {
        /// For projections, move is only possible inside parent part dir.
        relative_path = parent_part->getDataPartStorage().getRelativePath();
    }

    auto old_projection_root_path = getDataPartStorage().getRelativePath();
    auto to = pathFromString(relative_path) / pathFromString(new_relative_path);

    getDataPartStorage().rename(pathToGenericString(to.parent_path()), pathToGenericString(to.filename()), storage.log.load(), remove_new_dir_if_exists, fsync_dir);

    auto new_projection_root_path = pathToGenericString(to);

    for (const auto & [_, part] : projection_parts)
        part->getDataPartStorage().changeRootPath(old_projection_root_path, new_projection_root_path);
}

std::pair<bool, NameSet> IMergeTreeDataPart::canRemovePart() const
{
    /// NOTE: It's needed for zero-copy replication
    if (force_keep_shared_data)
    {
        LOG_DEBUG(storage.log, "Blobs for part {} cannot be removed because it's forced to be keeped", name);
        return std::make_pair(false, NameSet{});
    }

    return storage.unlockSharedData(*this);
}

void IMergeTreeDataPart::remove()
{
    auto component_guard = Coordination::setCurrentComponent("IMergeTreeDataPart::remove");
    chassert(assertHasValidVersionMetadata());
    part_is_probably_removed_from_disk = true;

    auto can_remove_callback = [this] ()
    {
        /// Temporary projections are "subparts" which are generated during projections materialization
        /// We can always remove them without any additional checks.
        if (isProjectionPart() && is_temp)
        {
            LOG_TRACE(storage.log, "Temporary projection part {} can be removed", name);
            return CanRemoveDescription{.can_remove_anything = true, .files_not_to_remove = {} };
        }

        auto [can_remove, files_not_to_remove] = canRemovePart();
        if (!can_remove)
            LOG_TRACE(storage.log, "Blobs of part {} cannot be removed", name);

        if (!files_not_to_remove.empty())
            LOG_TRACE(storage.log, "Some blobs ({}) of part {} cannot be removed", fmt::join(files_not_to_remove, ", "), name);

        return CanRemoveDescription{.can_remove_anything = can_remove, .files_not_to_remove = files_not_to_remove };
    };

    /// Projections should be never removed by themselves, they will be removed
    /// with by parent part.
    if (isProjectionPart() && !is_temp)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Projection part {} should be removed by its parent {}", name, parent_part_name);

    std::list<IDataPartStorage::ProjectionChecksums> projection_checksums;

    for (const auto & [p_name, projection_part] : projection_parts)
    {
        projection_checksums.emplace_back(IDataPartStorage::ProjectionChecksums{.name = p_name, .checksums = projection_part->checksums});
    }

    bool is_temporary_part = is_temp || state == MergeTreeDataPartState::Temporary;
    getDataPartStorage().remove(std::move(can_remove_callback), checksums, projection_checksums, is_temporary_part, storage.log.load());
}

std::optional<String> IMergeTreeDataPart::getRelativePathForPrefix(const String & prefix, bool detached, bool broken) const
{
    chassert(!broken || detached);

    /** If you need to detach a part, and directory into which we want to rename it already exists,
        *  we will rename to the directory with the name to which the suffix is added in the form of "_tryN".
        * This is done only in the case of `to_detached`, because it is assumed that in this case the exact name does not matter.
        * No more than 10 attempts are made so that there are not too many junk directories left.
        */

    if (detached && parent_part)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot detach projection");

    /// detached/ is a table-wide namespace: it is enumerated across the disks of the storage policy,
    /// so the name must be free on those too, not just on the disk this part happens to live on.
    IDataPartStorage::NameTakenChecker name_taken_anywhere;
    if (detached)
        name_taken_anywhere = [this](const String & dir_name) { return storage.isDetachedNameTakenOnEnumerableDisk(dir_name); };

    return getDataPartStorage().getRelativePathForPrefix(storage.log.load(), prefix, detached, broken, name_taken_anywhere);
}

std::optional<String> IMergeTreeDataPart::getRelativePathForDetachedPart(const String & prefix, bool broken) const
{
    /// Do not allow underscores in the prefix because they are used as separators.
    chassert(prefix.find_first_of('_') == String::npos);
    chassert(prefix.empty() || std::find(DetachedPartInfo::DETACH_REASONS.begin(),
                                       DetachedPartInfo::DETACH_REASONS.end(),
                                       prefix) != DetachedPartInfo::DETACH_REASONS.end());
    if (auto path = getRelativePathForPrefix(prefix, /* detached */ true, broken))
        return pathToGenericString(fs::path(MergeTreeData::DETACHED_DIR_NAME) / *path);
    return {};
}

String IMergeTreeDataPart::getRelativePathOfActivePart() const
{
    return pathToGenericString(fs::path(getDataPartStorage().getFullRootPath()) / name / "");
}

/// The directory of a part can be gone: the disk was lost, or the directory was removed manually.
/// Then there is nothing to keep in the `detached` directory, and it is pointless to attempt to move or to clone
/// the part there. Such an attempt either fails (if the disk is lost, the `detached` directory cannot be created),
/// and the part can be neither forgotten nor fetched again from another replica, or leaves an empty directory behind.
/// A part storage with an uncommitted transaction is not checked: its directory may exist only inside that transaction.
static bool isPartDirectoryMissing(const IDataPartStorage & part_storage)
{
    return !part_storage.hasActiveTransaction() && !part_storage.exists();
}

void IMergeTreeDataPart::renameToDetached(const String & prefix, bool ignore_error)
{
    /// Only if the caller tolerates a part that was not moved (see below). Otherwise, let the move fail.
    if (ignore_error && isPartDirectoryMissing(getDataPartStorage()))
    {
        LOG_WARNING(storage.log, "Directory {} of the part {} does not exist, there is nothing to move to the detached directory",
            getDataPartStorage().getFullPath(), name);
        part_is_probably_removed_from_disk = true;
        return;
    }

    try
    {
        /// Picking the name is inside the try on purpose: it can fail to find a free one, and a
        /// caller that opted into ignore_error must be able to skip such a detach too.
        auto path_to_detach = getRelativePathForDetachedPart(prefix, /* broken */ false);
        chassert(path_to_detach);
        renameTo(path_to_detach.value(), true);
    }
    /// This exceptions majority of cases:
    /// - fsync
    /// - mtime adjustment
    catch (const ErrnoException &)
    {
        if (ignore_error)
        {
            // Don't throw when the destination is to the detached folder. It might be able to
            // recover in some cases, such as fetching parts into multi-disks while some of the
            // disks are broken.
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
        else
            throw;
    }
    /// - rename
    catch (const fs::filesystem_error &)
    {
        if (ignore_error)
        {
            // Don't throw when the destination is to the detached folder. It might be able to
            // recover in some cases, such as fetching parts into multi-disks while some of the
            // disks are broken.
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
        else
            throw;
    }
    /// - no free directory name left in detached/ (all the '_tryN' candidates are taken)
    catch (const Exception & e)
    {
        if (ignore_error && e.code() == ErrorCodes::DIRECTORY_ALREADY_EXISTS)
        {
            // A background or startup detach that cannot pick a usable name must be logged and
            // skipped, not escalated: some of these callers terminate the server on an exception.
            // Only that one code is tolerated: the block also covers the rename itself, and
            // swallowing a storage failure there would forget the part while it is still in place.
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
        else
            throw;
    }
    part_is_probably_removed_from_disk = true;
}

DataPartStoragePtr IMergeTreeDataPart::makeCloneInDetached(const String & prefix, const StorageMetadataPtr & /*metadata_snapshot*/,
                                                           const DiskTransactionPtr & disk_transaction) const
{
    if (!disk_transaction && isPartDirectoryMissing(getDataPartStorage()))
    {
        LOG_WARNING(storage.log, "Directory {} of the part {} does not exist, there is nothing to clone to the detached directory",
            getDataPartStorage().getFullPath(), name);
        return nullptr;
    }

    /// Avoid unneeded duplicates of broken parts if we try to detach the same broken part multiple times.
    /// Otherwise it may pollute detached/ with dirs with _tryN suffix and we will fail to remove broken part after 10 attempts.
    bool broken = !prefix.empty();
    auto maybe_path_in_detached = getRelativePathForDetachedPart(prefix, broken);
    if (!maybe_path_in_detached)
        return nullptr;

    return makeCloneAt(*maybe_path_in_detached, disk_transaction);
}

DataPartStoragePtr IMergeTreeDataPart::makeCloneAt(const String & relative_dir_name, const DiskTransactionPtr & disk_transaction) const
{
    /// In case of zero-copy replication we copy directory instead of hardlinks
    /// because hardlinks tracking doesn't work for detached parts.
    auto storage_settings = storage.getSettings();
    IDataPartStorage::ClonePartParams params
    {
        .copy_instead_of_hardlink = isStoredOnRemoteDiskWithZeroCopySupport() && storage.supportsReplication() && (*storage_settings)[MergeTreeSetting::allow_remote_fs_zero_copy_replication],
        .keep_metadata_version = true,
        .make_source_readonly = true,
        .external_transaction = disk_transaction,
        /// Make the detached/ clone durable so an acknowledged DETACH is not lost on power loss (#111382).
        .fsync_part_directory = (*storage_settings)[MergeTreeSetting::fsync_part_directory],
        .may_remove_after_failure = storage.getRemovalGuardOfFailedCopy(),
    };
    return getDataPartStorage().freeze(
        storage.relative_data_path,
        relative_dir_name,
        Context::getGlobalContextInstance()->getReadSettings(),
        Context::getGlobalContextInstance()->getWriteSettings(),
        /* save_metadata_callback= */ {},
        params);
}

MutableDataPartStoragePtr IMergeTreeDataPart::makeCloneOnDisk(
    const DiskPtr & disk,
    const String & directory_name,
    const ReadSettings & read_settings,
    const WriteSettings & write_settings,
    const std::function<void()> & cancellation_hook,
    const std::function<bool()> & may_remove_after_failure) const
{
    if (disk->getName() == getDataPartStorage().getDiskName())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can not clone data part {} to same disk {}", name, getDataPartStorage().getDiskName());
    if (directory_name.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can not clone data part {} to empty directory.", name);

    String path_to_clone = pathToGenericString(fs::path(storage.relative_data_path) / directory_name / "");
    return getDataPartStorage().clonePart(path_to_clone, getDataPartStorage().getPartDirectory(), disk, read_settings, write_settings, storage.log.load(), cancellation_hook, may_remove_after_failure);
}

IndexSize IMergeTreeDataPart::getIndexSizeFromFile() const
{
    auto metadata_snapshot = getMetadataSnapshot();
    const auto & pk = metadata_snapshot->getPrimaryKey();

    if (!pk.column_names.empty())
    {
        bool is_compressed = true;
        auto bin_checksum = checksums.files.find("primary" + getIndexExtension(true));
        if (bin_checksum == checksums.files.end())
        {
            is_compressed = false;
            bin_checksum = checksums.files.find("primary" + getIndexExtension(false));
        }

        if (bin_checksum != checksums.files.end())
        {
            return IndexSize{
                .marks = index_granularity->getMarksCount(),
                .data_compressed = bin_checksum->second.file_size,
                .data_uncompressed = is_compressed ? bin_checksum->second.uncompressed_size : bin_checksum->second.file_size,
            };
        }
    }

    return {};
}

/// The partition key columns that `MergeTreePartMinMaxIndex::store` writes a file for: it writes the index as a prefix,
/// which ends at the first column whose range is never known.
static NamesAndTypesList getPartitionKeyMinMaxColumnsWithFiles(const StorageInMemoryMetadata & metadata, const MergeTreeSettingsPtr & settings)
{
    auto columns = MergeTreeData::getMinMaxColumns(metadata, settings, MergeTreePartMinMaxIndexColumns::PARTITION_KEY_ONLY);
    auto it = std::ranges::find_if(columns, [](const auto & column) { return !hasMeaningfulFieldExtremes(*column.type); });
    columns.erase(it, columns.end());
    return columns;
}

void IMergeTreeDataPart::checkConsistencyBase() const
{
    auto metadata_snapshot = getMetadataSnapshot();

    const auto & pk = metadata_snapshot->getPrimaryKey();

    if (!checksums.empty())
    {
        if (!pk.column_names.empty()
            && (!checksums.files.contains("primary" + getIndexExtension(false))
                && !checksums.files.contains("primary" + getIndexExtension(true))))
            throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART, "No checksum for {} or {}",
                            toString("primary" + getIndexExtension(false)), toString("primary" + getIndexExtension(true)));

        if (storage.format_version >= MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
        {
            if (!checksums.files.contains("count.txt"))
                throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART, "No checksum for count.txt");

            if (metadata_snapshot->hasPartitionKey() && !checksums.files.contains("partition.dat"))
                throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART, "No checksum for partition.dat");

            if (!isEmpty() && !parent_part)
            {
                for (const auto & [col_name, _] : getPartitionKeyMinMaxColumnsWithFiles(*metadata_snapshot, storage.getSettings()))
                {
                    if (!checksums.files.contains("minmax_" + escapeForFileName(col_name) + ".idx"))
                        /// check hash one more time
                        if (!checksums.files.contains("minmax_" + sipHash128String(escapeForFileName(col_name)) + ".idx"))
                        {
                            throw Exception(ErrorCodes::NO_FILE_IN_DATA_PART, "No minmax idx file checksum for column {}", col_name);
                        }
                }
            }
        }

        const auto & data_part_storage = getDataPartStorage();
        for (const auto & [filename, checksum] : checksums.files)
        {
            try
            {
                checksum.checkSize(data_part_storage, filename);
            }
            catch (const Exception & ex)
            {
                /// For projection parts check will mark them broken in loadProjections
                if (!parent_part && filename.ends_with(".proj"))
                {
                    std::string projection_name = pathToGenericString(fs::path(filename).stem());
                    LOG_INFO(storage.log, "Projection {} doesn't exist on start for part {}, marking it as broken", projection_name, name);
                    if (hasProjection(projection_name))
                        markProjectionPartAsBroken(projection_name, ex.message(), ex.code());
                }
                else
                    throw;
            }
        }
    }
    else
    {
        auto check_file_not_empty = [this](const String & file_path)
        {
            UInt64 file_size = 0;
            if (getDataPartStorage().existsFile(file_path))
                file_size = getDataPartStorage().getFileSize(file_path);
            if (file_size == 0)
                throw Exception(
                    ErrorCodes::BAD_SIZE_OF_FILE_IN_DATA_PART,
                    "Part {} is broken: {} is empty",
                    getDataPartStorage().getFullPath(),
                    pathToGenericString(fs::path(getDataPartStorage().getFullPath()) / file_path));
            return file_size;
        };

        /// Check that the primary key index is not empty.
        if (!pk.column_names.empty())
        {
            check_file_not_empty(getPrimaryIndexFileName(getDataPartStorage()));
        }

        if (storage.format_version >= MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
        {
            check_file_not_empty("count.txt");

            if (metadata_snapshot->hasPartitionKey())
                check_file_not_empty("partition.dat");

            if (!parent_part)
            {
                for (const auto & [col_name, _] : getPartitionKeyMinMaxColumnsWithFiles(*metadata_snapshot, storage.getSettings()))
                    try
                    {
                        check_file_not_empty("minmax_" + escapeForFileName(col_name) + ".idx");
                    }
                    catch (Exception&)
                    {
                        /// check hash one more time
                        check_file_not_empty("minmax_" + sipHash128String(escapeForFileName(col_name)) + ".idx");
                    }
            }
        }
    }
}

void IMergeTreeDataPart::checkConsistency(bool require_part_metadata) const
{
    try
    {
        checkConsistencyBase();
        doCheckConsistency(require_part_metadata);
    }
    catch (Exception & e)
    {
        const auto part_state = fmt::format(
            "state: {}, is_unexpected_local_part: {}, is_frozen: {}, is_duplicate: {}",
            stateString(),
            is_unexpected_local_part,
            is_frozen.load(),
            is_duplicate,
            is_temp);

        const auto debug_info = fmt::format(
            "columns: {}, getMarkSizeInBytes: {}, getMarksCount: {}, index_granularity_info: [{}], index_granularity: [{}], "
            "part_state: [{}]",
            getColumns().toString(),
            index_granularity_info.getMarkSizeInBytes(getColumns().size()),
            index_granularity->getMarksCount(),
            index_granularity_info.describe(),
            index_granularity->describe(),
            part_state);

        e.addMessage(debug_info);
        e.rethrow();
    }
}

void IMergeTreeDataPart::doCheckConsistency(bool /* require_part_metadata */) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method 'checkConsistency' is not implemented for part with type {}", getType().toString());
}

void IMergeTreeDataPart::checkDataFileCoversMarks(
    const String & data_file_name, const String & marks_file_name, size_t num_columns_in_mark, size_t min_bytes_per_row) const
{
    size_t marks_count = index_granularity->getMarksCount();
    if (marks_count == 0)
        return;

    auto info_for_read = std::make_shared<LoadedMergeTreeDataPartInfoForReader>(shared_from_this(), std::make_shared<AlterConversions>());
    MergeTreeMarksLoader marks_loader(
        info_for_read,
        /*mark_cache=*/ nullptr,
        marks_file_name,
        marks_count,
        index_granularity_info,
        /*save_marks_in_cache=*/ false,
        storage.getContext()->getReadSettings(),
        /*load_marks_threadpool=*/ nullptr,
        num_columns_in_mark,
        storage.getContext()->getSettingsRef()[Setting::use_streaming_marks_compression]);
    auto marks = marks_loader.loadMarks();

    /// The marks of all columns of a compact part point into the same file, so take the farthest one.
    MarkInCompressedFile farthest_mark{0, 0};
    for (size_t mark = 0; mark < marks_count; ++mark)
        for (size_t column = 0; column < num_columns_in_mark; ++column)
            farthest_mark = std::max(farthest_mark, marks->getMark(mark, column));

    /// A mark into a compressed block needs that block in the file. A mark right at the end of the file
    /// with nothing to decompress is the final mark of a stream whose last block was already flushed.
    UInt64 data_file_size = getDataPartStorage().getFileSize(data_file_name);
    if (farthest_mark.offset_in_compressed_file > data_file_size
        || (farthest_mark.offset_in_compressed_file == data_file_size && farthest_mark.offset_in_decompressed_block > 0))
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Part {} is broken: data file {} has {} bytes, but its marks in {} point to {}",
            getDataPartStorage().getFullPath(),
            data_file_name,
            data_file_size,
            marks_file_name,
            farthest_mark.toString());

    /// Without a final mark the farthest mark is only the start of the last granule, so a data file cut after
    /// it at a compressed block boundary passes the check above. Check that the last granule is complete.
    if (min_bytes_per_row == 0 || index_granularity->hasFinalMark())
        return;

    chassert(num_columns_in_mark == 1);
    size_t last_granule_rows = index_granularity->getMarkRows(marks_count - 1);
    size_t expected_bytes = last_granule_rows * min_bytes_per_row;
    if (expected_bytes == 0)
        return;

    MarkInCompressedFile last_mark = marks->getMark(marks_count - 1, 0);
    size_t available_bytes = 0;
    if (last_mark.offset_in_compressed_file < data_file_size)
    {
        CompressedReadBufferFromFile data_in(getDataPartStorage().readFile(data_file_name, getReadSettings(), data_file_size), true);
        data_in.seek(last_mark.offset_in_compressed_file, last_mark.offset_in_decompressed_block);
        available_bytes = data_in.tryIgnore(expected_bytes);
    }

    if (available_bytes < expected_bytes)
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Part {} is broken: the last granule of {} rows in data file {} needs at least {} bytes from {}, but it has {}",
            getDataPartStorage().getFullPath(),
            last_granule_rows,
            data_file_name,
            expected_bytes,
            last_mark.toString(),
            available_bytes);
}

void IMergeTreeDataPart::checkConsistencyWithProjections(bool require_part_metadata) const
{
    checkConsistency(require_part_metadata);
    for (const auto & [_, proj_part] : projection_parts)
        proj_part->checkConsistency(require_part_metadata);
}

void IMergeTreeDataPart::calculateColumnsAndSecondaryIndicesSizesOnDisk() const
{
    UniqueLock lock(columns_and_secondary_indices_sizes_mutex);
    calculateColumnsAndSecondaryIndicesSizesOnDiskUnlocked();
}

void IMergeTreeDataPart::calculateColumnsAndSecondaryIndicesSizesOnDiskUnlocked() const
{
    /// The resulting size maps are cached on the part, so they are not charged to whichever query
    /// happens to compute them; see `setColumns`. Unlike the arena scope below this covers the whole
    /// computation, because the short-lived churn it allocates is freed on this same thread and so
    /// nets out either way.
    ServerOwnedMemoryScope not_charged_to_the_query;

    /// The computation must run outside the dedicated arena: `calculateEachColumnSizes` resolves a
    /// stream name and builds a sample column for every column and substream, which is heavy
    /// short-lived churn that must stay out of the shared arena. All callers (the eager load path
    /// and every lazy getter) reach this from the default arenas.
    calculateColumnsSizesOnDisk();
    calculateSecondaryIndicesSizesOnDisk();
    are_columns_and_secondary_indices_sizes_calculated = true;

    /// The size maps are cached on the part for its whole lifetime, so re-home the finished maps into
    /// the dedicated arena. Done here (not in the public wrapper) so the lazy getters, which call this
    /// directly, re-home too.
    if (JemallocMergeTreeArena::isEnabled())
    {
        ScopedJemallocThreadArena mergetree_arena_scope(JemallocMergeTreeArena::getArenaIndex());
        if (columns_sizes)
            columns_sizes = std::make_shared<const ColumnSizeByName>(*columns_sizes);
        if (secondary_index_sizes)
            secondary_index_sizes = std::make_shared<const IndexSizeByName>(*secondary_index_sizes);
    }
}

void IMergeTreeDataPart::calculateColumnsSizesOnDisk() const
{
    if (getColumns().empty() || checksums.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot calculate columns sizes when columns or checksums are not initialized");

    auto new_column_sizes_ptr = std::make_unique<ColumnSizeByName>();
    calculateEachColumnSizes(*new_column_sizes_ptr, total_columns_size);
    columns_sizes = std::move(new_column_sizes_ptr);
}

void IMergeTreeDataPart::calculateSecondaryIndicesSizesOnDisk() const
{
    if (checksums.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot calculate secondary indexes sizes when columns or checksums are not initialized");

    /// The packed-substream fallback below issues existsFile / getFileSize through the storage
    /// overlay, which reaches Keeper in the metadata-in-Keeper configuration; set the component
    /// for those requests like the other Keeper-touching paths in this class.
    auto component_guard = Coordination::setCurrentComponent("IMergeTreeDataPart::calculateSecondaryIndicesSizesOnDisk");

    auto storage_metadata_snapshot = storage.getInMemoryMetadataPtr(storage.getContext(), false);
    auto secondary_indices_descriptions = storage_metadata_snapshot->secondary_indices;
    IndexSizeByName new_secondary_index_sizes;

    /// A substream with no standalone checksums entry (e.g. bundled in skp_idx.packed) is sized
    /// via getFileSizeOrZeroResolved below, so `secondary_indices_compressed_bytes` reflects it too.
    for (auto & index_description : secondary_indices_descriptions)
    {
        auto index_ptr = MergeTreeIndexFactory::instance().get(storage_metadata_snapshot, index_description, *storage.getSettings());
        auto index_name = index_ptr->getFileName();
        /// Union of all on-disk versions (`getAllSubstreamsInPart`) so the size counts every payload
        /// present, including a stale legacy file a part may still carry alongside the current one.
        auto index_substreams = index_ptr->getAllSubstreamsInPart(checksums, index_name, &getDataPartStorage());

        /// A shared mark file (substreams resolving to the same stream name) is counted once.
        std::unordered_set<std::string> counted_mark_streams;

        for (const auto & index_substream : index_substreams)
        {
            ColumnSize substream_size;

            auto index_stream_name = index_name + index_substream.suffix;

            /// Check for both original and hashed filenames (hashed if the name is too long)
            auto actual_index_file_name = getStreamNameOrHash(index_stream_name, index_substream.extension, checksums);
            if (actual_index_file_name)
            {
                auto full_index_file_name = *actual_index_file_name + index_substream.extension;
                auto bin_checksum = checksums.files.find(full_index_file_name);
                if (bin_checksum != checksums.files.end())
                {
                    substream_size.data_compressed = bin_checksum->second.file_size;

                    /// For uncompressed files, the size of the uncompressed data is the same as the file size.
                    if (MergeTreeIndexSubstream::isCompressed(index_substream.type))
                        substream_size.data_uncompressed = bin_checksum->second.uncompressed_size;
                    else
                        substream_size.data_uncompressed = bin_checksum->second.file_size;
                }
            }
            else if (size_t size = getFileSizeOrZeroResolved(index_stream_name, index_substream.extension))
            {
                /// Substreams bundled in skp_idx.packed have no standalone checksums entry. The
                /// uncompressed size is recorded in the archive index (v1+); fall back to the
                /// compressed size for uncompressed substreams and for v0 archives.
                substream_size.data_compressed = size;
                if (MergeTreeIndexSubstream::isCompressed(index_substream.type))
                    substream_size.data_uncompressed
                        = getDataPartStorage().getPackedFileUncompressedSize(index_stream_name + index_substream.extension).value_or(size);
                else
                    substream_size.data_uncompressed = size;
            }

            if (counted_mark_streams.emplace(index_stream_name).second)
                substream_size.marks = getFileSizeOrZeroResolved(index_stream_name, getMarksFileExtension());

            total_secondary_indices_size.add(substream_size);
            new_secondary_index_sizes[index_description.name].add(substream_size);
        }
    }

    secondary_index_sizes = std::make_shared<IndexSizeByName>(std::move(new_secondary_index_sizes));
}

ColumnSize IMergeTreeDataPart::getColumnSize(const String & column_name) const
{
    UniqueLock lock(columns_and_secondary_indices_sizes_mutex);
    if (!are_columns_and_secondary_indices_sizes_calculated && areChecksumsLoaded())
        calculateColumnsAndSecondaryIndicesSizesOnDiskUnlocked();

    /// For some types of parts columns_size maybe not calculated
    auto it = columns_sizes->find(column_name);
    if (it != columns_sizes->end())
        return it->second;

    return ColumnSize{};
}

IMergeTreeDataPart::ColumnSizeByNameConstPtr IMergeTreeDataPart::getColumnSizes() const
{
    UniqueLock lock(columns_and_secondary_indices_sizes_mutex);
    if (!are_columns_and_secondary_indices_sizes_calculated && areChecksumsLoaded())
        calculateColumnsAndSecondaryIndicesSizesOnDiskUnlocked();
    return columns_sizes;
}

ColumnSize IMergeTreeDataPart::getSubcolumnSize(const String & subcolumn_name) const
{
    /// First, check if we already listed the streams of this subcolumn and have them in cache.
    if (auto streams = tryGetCachedSubcolumnStreams(subcolumn_name))
        return streams->size;

    /// If not, list the streams of the subcolumn on disk and put them to cache.
    auto streams = calculateSubcolumnStreams(NamesAndTypesList{getColumn(subcolumn_name)}).front();
    subcolumns_streams_cache.set(subcolumn_name, std::make_shared<SubcolumnStreamsPtr>(streams));
    return streams->size;
}

std::vector<ColumnSize> IMergeTreeDataPart::getSubcolumnSizes(const NamesAndTypesList & subcolumns) const
{
    auto streams = calculateSubcolumnStreams(subcolumns);
    std::vector<ColumnSize> sizes;
    sizes.reserve(streams.size());
    size_t i = 0;
    for (const auto & subcolumn : subcolumns)
    {
        sizes.push_back(streams[i]->size);
        subcolumns_streams_cache.set(subcolumn.name, std::make_shared<SubcolumnStreamsPtr>(streams[i]));
        ++i;
    }
    return sizes;
}

SubcolumnStreamsPtr IMergeTreeDataPart::tryGetCachedSubcolumnStreams(const String & subcolumn_name) const
{
    if (auto streams = subcolumns_streams_cache.get(subcolumn_name))
        return *streams;
    return nullptr;
}

std::vector<SubcolumnStreamsPtr> IMergeTreeDataPart::calculateSubcolumnStreams(const NamesAndTypesList & subcolumns) const
{
    return std::vector<SubcolumnStreamsPtr>(subcolumns.size(), std::make_shared<SubcolumnStreams>());
}

std::optional<std::vector<std::pair<String, ColumnSize>>> IMergeTreeDataPart::getColumnAndSubcolumnSizes(
    const Names & column_names, const ColumnsDescription & table_columns, bool with_columns, bool only_from_memory) const
{
    std::vector<std::pair<String, ColumnSize>> sizes;
    /// A compact part publishes no sizes of its columns, so every size here would be zero.
    if (part_type == MergeTreeDataPartType::Compact)
        return sizes;
    sizes.reserve(column_names.size());
    /// One reader per column: a reader reads the prefixes of all its columns as soon as one of them needs its prefix.
    std::vector<NamesAndTypesList> subcolumns_to_calculate;
    std::unordered_map<String, size_t> column_positions;
    for (const auto & column_name : column_names)
    {
        /// Resolved before the cache lookup: a column may have the name of a subcolumn of another column.
        /// Such a column of the table is not taken for that subcolumn in a part that does not hold it.
        auto column = tryGetColumnForTable(column_name, table_columns);
        if (!column)
            continue;

        if (!column->isSubcolumn())
        {
            if (with_columns)
                sizes.emplace_back(column_name, getColumnSize(column_name));
            continue;
        }

        if (auto streams = tryGetCachedSubcolumnStreams(column_name))
        {
            sizes.emplace_back(column_name, streams->size);
            continue;
        }

        if (only_from_memory && !canCalculateSubcolumnSizeFromMemory(*column))
            return std::nullopt;

        auto [it, inserted] = column_positions.emplace(column->getNameInStorage(), subcolumns_to_calculate.size());
        if (inserted)
            subcolumns_to_calculate.emplace_back();
        subcolumns_to_calculate[it->second].push_back(std::move(*column));
    }

    for (const auto & subcolumns : subcolumns_to_calculate)
    {
        auto calculated = getSubcolumnSizes(subcolumns);
        size_t i = 0;
        for (const auto & subcolumn : subcolumns)
        {
            sizes.emplace_back(subcolumn.name, calculated[i]);
            ++i;
        }
    }
    return sizes;
}

ColumnSize IMergeTreeDataPart::getTotalColumnsSize() const
{
    UniqueLock lock(columns_and_secondary_indices_sizes_mutex);
    if (!are_columns_and_secondary_indices_sizes_calculated && areChecksumsLoaded())
        calculateColumnsAndSecondaryIndicesSizesOnDiskUnlocked();

    return total_columns_size;
}

IndexSize IMergeTreeDataPart::getSecondaryIndexSize(const String & secondary_index_name) const
{
    UniqueLock lock(columns_and_secondary_indices_sizes_mutex);
    if (!are_columns_and_secondary_indices_sizes_calculated)
        calculateColumnsAndSecondaryIndicesSizesOnDiskUnlocked();

    auto it = secondary_index_sizes->find(secondary_index_name);
    if (it != secondary_index_sizes->end())
        return it->second;

    return ColumnSize{};
}

IMergeTreeDataPart::IndexSizeByNameConstPtr IMergeTreeDataPart::getSecondaryIndexSizes() const
{
    UniqueLock lock(columns_and_secondary_indices_sizes_mutex);
    if (!are_columns_and_secondary_indices_sizes_calculated && areChecksumsLoaded())
        calculateColumnsAndSecondaryIndicesSizesOnDiskUnlocked();
    return secondary_index_sizes;
}

IndexSize IMergeTreeDataPart::getTotalSecondaryIndicesSize() const
{
    UniqueLock lock(columns_and_secondary_indices_sizes_mutex);
    if (!are_columns_and_secondary_indices_sizes_calculated)
        calculateColumnsAndSecondaryIndicesSizesOnDiskUnlocked();

    return total_secondary_indices_size;
}

bool IMergeTreeDataPart::hasSecondaryIndex(const String & index_name, const StorageMetadataPtr & metadata) const
{
    auto component_guard = Coordination::setCurrentComponent("IMergeTreeDataPart::hasSecondaryIndex");

    auto file_name = getIndexFileName(index_name, metadata->escape_index_filenames);
    return getStreamNameOrHashResolved(file_name, ".idx").has_value()
        || getStreamNameOrHashResolved(file_name, ".idx2").has_value();
}

bool IMergeTreeDataPart::isSkipIndexInPackedArchive(const IMergeTreeIndex & skip_index) const
{
    const auto * disk_storage = dynamic_cast<const DataPartStorageOnDiskBase *>(&getDataPartStorage());
    if (!disk_storage)
        return false;
    const String file_name = skip_index.getFileName();
    /// Probe what the part actually holds, not the writer's current `getSubstreams`, so a legacy
    /// member inside `skp_idx.packed` on an upgraded part is found.
    for (const auto & substream : skip_index.getAllSubstreamsInPart(checksums, file_name, &getDataPartStorage()))
        if (disk_storage->isFileInPackedSkipIndicesArchive(file_name + substream.suffix + substream.extension))
            return true;
    return false;
}

void IMergeTreeDataPart::accumulateColumnSizes(ColumnToSize & column_to_size) const
{
    UniqueLock lock(columns_and_secondary_indices_sizes_mutex);
    if (!are_columns_and_secondary_indices_sizes_calculated && areChecksumsLoaded())
        calculateColumnsAndSecondaryIndicesSizesOnDiskUnlocked();

    for (const auto & [column_name, size] : *columns_sizes)
        column_to_size[column_name] = size.data_compressed;
}


bool IMergeTreeDataPart::checkAllTTLCalculated(const StorageMetadataPtr & metadata_snapshot) const
{
    if (!metadata_snapshot->hasAnyTTL())
        return false;

    if (metadata_snapshot->hasRowsTTL())
    {
        if (isEmpty()) /// All rows were finally deleted and we don't store TTL
            return true;
        if (ttl_infos.table_ttl.min == 0)
            return false;
    }

    for (const auto & [column, desc] : metadata_snapshot->getColumnTTLs())
    {
        /// Part has this column, but we don't calculated TTL for it
        if (!ttl_infos.columns_ttl.contains(column) && getColumns().contains(column))
            return false;
    }

    for (const auto & move_desc : metadata_snapshot->getMoveTTLs())
    {
        /// Move TTL is not calculated
        if (!ttl_infos.moves_ttl.contains(move_desc.result_column))
            return false;
    }

    for (const auto & group_by_desc : metadata_snapshot->getGroupByTTLs())
    {
        if (!ttl_infos.group_by_ttl.contains(group_by_desc.result_column))
            return false;
    }

    for (const auto & rows_where_desc : metadata_snapshot->getRowsWhereTTLs())
    {
        if (!ttl_infos.rows_where_ttl.contains(rows_where_desc.result_column))
            return false;
    }

    return true;
}

String IMergeTreeDataPart::getUniqueId() const
{
    return getDataPartStorage().getUniqueId();
}

std::optional<String> IMergeTreeDataPart::getStreamNameOrHash(
    const String & stream_name,
    const String & extension,
    const Checksums & checksums_)
{
    if (checksums_.files.contains(stream_name + extension))
        return stream_name;

    auto hash = sipHash128String(stream_name);
    if (checksums_.files.contains(hash + extension))
        return hash;

    return {};
}

std::optional<String> IMergeTreeDataPart::getStreamNameOrHash(
    const String & stream_name,
    const String & extension,
    const IDataPartStorage & storage_)
{
    if (storage_.existsFile(stream_name + extension))
        return stream_name;

    auto hash = sipHash128String(stream_name);
    if (storage_.existsFile(hash + extension))
        return hash;

    return {};
}

std::optional<String> IMergeTreeDataPart::getStreamNameOrHashResolved(const String & stream_name, const String & extension) const
{
    /// Fast path: resolve against checksums (no I/O). A stream with no checksums entry -- e.g. a
    /// substream bundled in skp_idx.packed -- is resolved against the storage, which knows the
    /// archive's members. Mirrors getFileSizeOrZeroResolved.
    if (auto result = getStreamNameOrHash(stream_name, extension, checksums))
        return result;
    return getStreamNameOrHash(stream_name, extension, getDataPartStorage());
}

std::optional<String> IMergeTreeDataPart::getStreamNameForColumn(
    const String & column_name,
    const ISerialization::SubstreamPath & substream_path,
    const String & extension,
    const Checksums & checksums_,
    const MergeTreeSettingsPtr & settings)
{
    ISerialization::StreamFileNameSettings stream_file_name_settings(*settings);
    auto stream_name = ISerialization::getFileNameForStream(column_name, substream_path, stream_file_name_settings);
    if (auto result_stream_name = getStreamNameOrHash(stream_name, extension, checksums_))
        return result_stream_name;

    /// To be able to read old parts after changes in stream file name settings, try to change settings and try to find it again.
    if (ISerialization::tryToChangeStreamFileNameSettingsForNotFoundStream(substream_path, stream_file_name_settings))
    {
        stream_name = ISerialization::getFileNameForStream(column_name, substream_path, stream_file_name_settings);
        return getStreamNameOrHash(stream_name, extension, checksums_);
    }

    return std::nullopt;
}

std::optional<String> IMergeTreeDataPart::getStreamNameForColumn(
    const NameAndTypePair & column,
    const ISerialization::SubstreamPath & substream_path,
    const String & extension,
    const Checksums & checksums_,
    const MergeTreeSettingsPtr & settings)
{
    ISerialization::StreamFileNameSettings stream_file_name_settings(*settings);
    auto stream_name = ISerialization::getFileNameForStream(column, substream_path, stream_file_name_settings);
    if (auto result_stream_name = getStreamNameOrHash(stream_name, extension, checksums_))
        return result_stream_name;

    /// To be able to read old parts after changes in stream file name settings, try to change settings and try to find it again.
    if (ISerialization::tryToChangeStreamFileNameSettingsForNotFoundStream(substream_path, stream_file_name_settings))
    {
        stream_name = ISerialization::getFileNameForStream(column, substream_path, stream_file_name_settings);
        return getStreamNameOrHash(stream_name, extension, checksums_);
    }

    return std::nullopt;
}

std::optional<String> IMergeTreeDataPart::getStreamNameForColumn(
    const String & column_name,
    const ISerialization::SubstreamPath & substream_path,
    const String & extension,
    const IDataPartStorage & storage_,
    const MergeTreeSettingsPtr & settings)
{
    ISerialization::StreamFileNameSettings stream_file_name_settings(*settings);
    auto stream_name = ISerialization::getFileNameForStream(column_name, substream_path, stream_file_name_settings);
    if (auto result_stream_name = getStreamNameOrHash(stream_name, extension, storage_))
        return result_stream_name;

    /// To be able to read old parts after changes in stream file name settings, try to change settings and try to find it again.
    if (ISerialization::tryToChangeStreamFileNameSettingsForNotFoundStream(substream_path, stream_file_name_settings))
    {
        stream_name = ISerialization::getFileNameForStream(column_name, substream_path, stream_file_name_settings);
        return getStreamNameOrHash(stream_name, extension, storage_);
    }

    return std::nullopt;
}

std::optional<String> IMergeTreeDataPart::getStreamNameForColumn(
    const NameAndTypePair & column,
    const ISerialization::SubstreamPath & substream_path,
    const String & extension,
    const IDataPartStorage & storage_,
    const MergeTreeSettingsPtr & settings)
{
    ISerialization::StreamFileNameSettings stream_file_name_settings(*settings);
    auto stream_name = ISerialization::getFileNameForStream(column, substream_path, stream_file_name_settings);
    if (auto result_stream_name = getStreamNameOrHash(stream_name, extension, storage_))
        return result_stream_name;

    /// To be able to read old parts after changes in stream file name settings, try to change settings and try to find it again.
    if (ISerialization::tryToChangeStreamFileNameSettingsForNotFoundStream(substream_path, stream_file_name_settings))
    {
        stream_name = ISerialization::getFileNameForStream(column, substream_path, stream_file_name_settings);
        return getStreamNameOrHash(stream_name, extension, storage_);
    }

    return std::nullopt;
}

void IMergeTreeDataPart::markProjectionPartAsBroken(const String & projection_name, const String & message, int code) const
{
    auto it = projection_parts.find(projection_name);
    if (it == projection_parts.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no projection part '{}'", projection_name);
    it->second->setBrokenReason(message, code);
}

bool IMergeTreeDataPart::hasBrokenProjection(const String & projection_name) const
{
    auto it = projection_parts.find(projection_name);
    if (it == projection_parts.end())
        return false;
    return it->second->is_broken;
}

bool IMergeTreeDataPart::hasStaleProjection(const ProjectionDescription & projection, const ColumnsDescription & table_columns) const
{
    auto it = projection_parts.find(projection.name);
    if (it == projection_parts.end())
        return false;

    /// A table column that this part lacks too was added later, and the default fill is correct for it.
    return std::ranges::any_of(projection.metadata->getColumns().getAllPhysical(), [&](const auto & column)
    {
        if (it->second->tryGetColumnForTable(column.name, table_columns))
            return false;   /// the projection part has it
        if (tryGetColumnForTable(column.name, table_columns))
            return true;    /// the parent part has it, the projection part does not
        if (table_columns.hasColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column.name))
            return false;   /// late `ADD COLUMN`: both parts lack it, the table default fills it
        return true;        /// not a table column, e.g. `sum(plus(d, 1))`
    });
}

bool IMergeTreeDataPart::projectionPartMayHaveDeletedRows(const IMergeTreeDataPart & projection_part) const
{
    /// A normal projection part without `WHERE` has one row per visible row of its parent, so one not smaller than a parent
    /// with `_row_exists` may hold deleted rows.
    if (projection_part.rows_count < rows_count || !hasLightweightDelete())
        return false;

    const auto metadata_snapshot = storage.getInMemoryMetadataPtr(storage.getContext(), false);
    const auto & projections = metadata_snapshot->getProjections();
    if (!projections.has(projection_part.name))
        return false;
    const auto & projection = projections.get(projection_part.name);
    return projection.type == ProjectionDescription::Type::Normal && !projection.where_clause_ast;
}

String IMergeTreeDataPart::getProjectionPartDeletedRowsReason(const IMergeTreeDataPart & projection_part) const
{
    if (!projectionPartMayHaveDeletedRows(projection_part))
        return {};

    /// The mask may have no zero, e.g. after a lightweight `DELETE` that matched no row was applied together with another mutation.
    /// `existing_rows_count` cannot tell: it equals `rows_count` unless the mask was read, so read it here.
    const UInt64 existing_rows = readExistingRowsCount();
    if (projection_part.rows_count <= existing_rows)
        return {};

    return fmt::format(
        "Projection {} of part {} may contain lightweight-deleted rows written by an older version: it has {} rows, "
        "but the part has only {} rows that are not deleted",
        projection_part.name, name, projection_part.rows_count, existing_rows);
}

bool IMergeTreeDataPart::hasUnloadedProjection(const String & projection_name) const
{
    return !hasProjection(projection_name) && checksums.has(projection_name + ".proj");
}

void IMergeTreeDataPart::setBrokenReason(const String & message, int code) const
{
    std::lock_guard lock(broken_reason_mutex);
    if (is_broken)
        return;
    is_broken = true;
    exception = message;
    exception_code = code;
}

int IMergeTreeDataPart::getBrokenExceptionCode() const
{
    std::lock_guard lock(broken_reason_mutex);
    return exception_code;
}

String IMergeTreeDataPart::getBrokenReason() const
{
    std::lock_guard lock(broken_reason_mutex);
    return exception;
}

ColumnPtr IMergeTreeDataPart::getColumnSample(const NameAndTypePair & column) const
{
    const size_t total_mark = getMarksCount();
    /// If column doesn't have dynamic subcolumns or part has no data, just create column using it's type.
    if (!column.type->hasDynamicSubcolumns() || !total_mark)
        return column.type->createColumn();

    /// Otherwise, read sample column with 0 rows from the part, so it will load dynamic structure.
    NamesAndTypesList cols;
    cols.emplace_back(column);

    const auto metadata_ptr = storage.getInMemoryMetadataPtr(storage.getContext(), false);
    StorageSnapshotPtr storage_snapshot_ptr = std::make_shared<StorageSnapshot>(storage, metadata_ptr);

    /// We need to read only prefixes, so no data will be read.
    /// Use read settings without prefetches/filesystem cache/etc.
    MergeTreeReaderSettings settings = MergeTreeReaderSettings::createFromSettings(getReadSettingsForMetadata());
    settings.can_read_part_without_marks = true;
    /// Use prefixes deserialization thread pool to read prefixes faster.
    /// In JSON type there might be hundreds of small files that needs to be read.
    /// Set this to value from storage settings rather than true by default as this could cause starvation on huge JSON.
    settings.use_prefixes_deserialization_thread_pool = storage.getContext()->getSettingsRef()[Setting::merge_tree_use_prefixes_deserialization_thread_pool];
    settings.read_only_column_sample = true;

    auto alter_conversions = std::make_shared<AlterConversions>();
    auto part_info = std::make_shared<LoadedMergeTreeDataPartInfoForReader>(shared_from_this(), alter_conversions);

    MergeTreeReaderPtr reader = createMergeTreeReader(
        part_info,
        cols,
        storage_snapshot_ptr,
        storage.getSettings(),
        MarkRanges{MarkRange(0, total_mark)},
        /*virtual_fields=*/ {},
        /*uncompressed_cache=*/{},
        /*columns_cache=*/ nullptr,
        storage.getContext()->getMarkCache().get(),
        nullptr,
        settings,
        ValueSizeMap{},
        ReadBufferFromFileBase::ProfileCallback{});

    MutableColumns result(1);
    Columns shared_result(1);
    reader->readRows(0, total_mark, false, 0, result, shared_result);
    return std::move(result[0]);
}

bool isCompactPart(const MergeTreeDataPartPtr & data_part)
{
    return (data_part && data_part->getType() == MergeTreeDataPartType::Compact);
}

bool isWidePart(const MergeTreeDataPartPtr & data_part)
{
    return (data_part && data_part->getType() == MergeTreeDataPartType::Wide);
}

bool isCompressedFromIndexExtension(const String & index_extension)
{
    return index_extension == getIndexExtension(true);
}

Strings getPartsNames(const MergeTreeDataPartsVector & parts)
{
    Strings part_names;
    for (const auto & p : parts)
        part_names.push_back(p->name);
    return part_names;
}

namespace
{

bool isCompressedFromFileName(const String & file_name)
{
    std::string extension = pathToGenericString(fs::path(file_name).extension());
    return (MarkType::isMarkFileExtension(extension) && MarkType(extension).compressed)
        || isCompressedFromIndexExtension(extension);
}

constexpr size_t part_file_size_hint = 4096; /// These files are small.

ReadSettings getPartFileReadSettings(const IDataPartStorage & data_part_storage, const ReadSettings & read_settings)
{
    auto res = read_settings.adjustBufferSize(part_file_size_hint);

    /// Default read method is pread_threadpool, but there is not much point in it here.
    res.local_fs_settings.method = LocalFSReadMethod::pread;

    if (isPackedPartStorage(data_part_storage)
        && !res.filesystem_cache_settings.allow_background_download_for_metadata_files_in_packed_storage)
    {
        /// We do not want background download to read too much extra data during parts load/fetch.
        res.filesystem_cache_settings.allow_background_download = false;
    }

    return res;
}

}

std::unique_ptr<ReadBuffer> readPartFile(const IDataPartStorage & data_part_storage, const ReadSettings & read_settings, const String & file_name)
{
    auto res = data_part_storage.readFile(
        file_name, getPartFileReadSettings(data_part_storage, read_settings), part_file_size_hint);

    if (isCompressedFromFileName(file_name))
        return std::make_unique<CompressedReadBufferFromFile>(std::move(res));

    return res;
}

std::unique_ptr<ReadBuffer> readPartFileIfExists(const IDataPartStorage & data_part_storage, const ReadSettings & read_settings, const String & file_name)
{
    if (auto res = data_part_storage.readFileIfExists(
            file_name, getPartFileReadSettings(data_part_storage, read_settings), part_file_size_hint))
    {
        if (isCompressedFromFileName(file_name))
            return std::make_unique<CompressedReadBufferFromFile>(std::move(res));

        return res;
    }
    return {};
}

std::unique_ptr<ReadBuffer> IMergeTreeDataPart::readFile(const String & file_name) const
{
    return readPartFile(getDataPartStorage(), getReadSettings(), file_name);
}

std::unique_ptr<ReadBuffer> IMergeTreeDataPart::readFileIfExists(const String & file_name) const
{
    return readPartFileIfExists(getDataPartStorage(), getReadSettings(), file_name);
}

String IMergeTreeDataPart::stateToString() const
{
    return String(magic_enum::enum_name<MergeTreeDataPartState>(state.load(std::memory_order_relaxed)));
}

}
