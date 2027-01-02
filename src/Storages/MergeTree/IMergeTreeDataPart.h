#pragma once

#include "config.h"

#include <array>
#include <optional>
#include <string_view>

#include <Common/CacheBase.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/UniqueLock.h>

#include <atomic>
#include <filesystem>
#include <functional>
#include <mutex>
#include <unordered_set>
#include <Common/HashTable/Hash.h>
#include <Core/NamesAndTypes.h>
#include <Core/UUID.h>
#include <DataTypes/Serializations/SerializationInfo.h>
#include <IO/WriteSettings.h>
#include <Storages/ColumnSize.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/MergeTree/AlterConversions.h>
#include <Storages/MergeTree/ColumnsSubstreams.h>
#include <Storages/MergeTree/SecondaryIndexColumnTypes.h>
#include <Storages/MergeTree/SharedPartColumns.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Storages/MergeTree/MergeTreeDataPartBuilder.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Storages/MergeTree/MergeTreeDataPartState.h>
#include <Storages/MergeTree/MergeTreeDataPartTTLInfo.h>
#include <Storages/MergeTree/MergeTreeIOSettings.h>
#include <Storages/MergeTree/MergeTreeIndexGranularity.h>
#include <Storages/MergeTree/MergeTreeIndexGranularityInfo.h>
#include <Storages/MergeTree/MergeTreePartInfo.h>
#include <Storages/MergeTree/StreamWithSizeHint.h>
#include <Storages/MergeTree/MergeTreePartMinMaxIndex.h>
#include <Storages/MergeTree/MergeTreePartition.h>
#include <Storages/MergeTree/PatchParts/PatchPartIndex.h>
#include <Storages/MergeTree/PartDirIntent.h>
#include <Storages/MergeTree/VectorSimilarityIndexCache.h>
#include <Storages/Statistics/Statistics.h>
#include <base/defines.h>
#include <base/types.h>


namespace zkutil
{
    class ZooKeeper;
    using ZooKeeperPtr = std::shared_ptr<ZooKeeper>;
}

namespace DB
{

class Block;
struct ColumnSize;
class DeserializationPrefixesCache;
class MergeTreeData;
struct FutureMergedMutatedPart;
class IReservation;
using ReservationPtr = std::unique_ptr<IReservation>;

/// Move-only owner of a reference to an interned `SharedPartColumns` bundle.
///
/// A reference can be obtained only from `MergeTreeData::getSharedPartColumnsForColumns` (this
/// holder's constructor is private) and is returned to the per-table cache only by this holder's
/// destructor or move-assignment (the sole caller of `MergeTreeData::releaseSharedPartColumns`).
/// That makes the cache's reference accounting - and therefore the eviction of entries no part
/// uses anymore - impossible to bypass from part code: a reference cannot be duplicated (the holder
/// is non-copyable and the part is non-copyable), leaked, or hand-released. A default/moved-from
/// holder owns the shared empty sentinel bundle and releases nothing.
class SharedPartColumnsHolder
{
public:
    SharedPartColumnsHolder() = default;
    SharedPartColumnsHolder(SharedPartColumnsHolder && other) noexcept { *this = std::move(other); }
    SharedPartColumnsHolder & operator=(SharedPartColumnsHolder && other) noexcept;
    ~SharedPartColumnsHolder();

    const SharedPartColumns & operator*() const { return *bundle; }
    const SharedPartColumns * operator->() const { return bundle.get(); }
    [[nodiscard]] const SharedPartColumns * get() const { return bundle.get(); }

private:
    friend class MergeTreeData;
    SharedPartColumnsHolder(const MergeTreeData & storage_, SharedPartColumnsPtr bundle_)
        : storage(&storage_), bundle(std::move(bundle_))
    {
        bundle->onPartAcquire();
    }

    void release() noexcept;

    const MergeTreeData * storage = nullptr;
    SharedPartColumnsPtr bundle = SharedPartColumns::getEmpty();
};

static_assert(!std::is_copy_constructible_v<SharedPartColumnsHolder>, "a bundle reference must not be duplicable");

class IMergeTreeReader;
class MarkCache;
class UncompressedCache;
class MergeTreeTransaction;
class PackedFilesReader;
struct IMergeTreeIndex;

struct MergeTreeReadTaskInfo;
using MergeTreeReadTaskInfoPtr = std::shared_ptr<const MergeTreeReadTaskInfo>;

class PrimaryIndexCache;
using PrimaryIndexCachePtr = std::shared_ptr<PrimaryIndexCache>;

class StatisticsCache;
using StatisticsCachePtr = std::shared_ptr<StatisticsCache>;
struct StatisticsCacheCell;

class DeleteBitmapCache;
using DeleteBitmapCachePtr = std::shared_ptr<DeleteBitmapCache>;

#if USE_ROCKSDB
class SSTFileReader;
using SSTFileReaderPtr = std::shared_ptr<const SSTFileReader>;
#endif

class VersionMetadata;
class WriteBuffer;
class ReadBuffer;
enum class DataPartRemovalState : uint8_t
{
    NOT_ATTEMPTED,
    VISIBLE_TO_TRANSACTIONS,
    NON_UNIQUE_OWNERSHIP,
    MAY_BE_USED_BY_OTHER_SERVERS,
    NOT_REACHED_REMOVAL_TIME,
    HAS_SKIPPED_MUTATION_PARENT,
    EMPTY_PART_COVERS_OTHER_PARTS,
    PINNED_BY_DELETE_BITMAP,
    REMOVE,
    REMOVE_ROLLED_BACK,
    REMOVE_RETRY,
};

/// Description of the data part.
/// Warning: `IStorage` must outlive all its `IMergeTreeDataPart`s. Whenever you hold a
///          MergeTreeDataPartPtr you must also hold the corresponding StoragePtr.
class IMergeTreeDataPart : public std::enable_shared_from_this<IMergeTreeDataPart>, public DataPartStorageHolder
{
public:
    static constexpr auto DATA_FILE_EXTENSION = ".bin";

    using Checksums = MergeTreeDataPartChecksums;
    using Checksum = MergeTreeDataPartChecksums::Checksum;

    using ColumnSizeByName = std::unordered_map<std::string, ColumnSize>;
    using ColumnSizeByNameConstPtr = std::shared_ptr<const ColumnSizeByName>;
    using NameToNumber = SharedPartColumns::NameToNumber;

    using Index = Columns;
    using IndexPtr = std::shared_ptr<const Index>;
    using IndexSizeByName = std::unordered_map<std::string, ColumnSize>;
    using IndexSizeByNameConstPtr = std::shared_ptr<const IndexSizeByName>;

    using Type = MergeTreeDataPartType;

    IMergeTreeDataPart(
        const MergeTreeData & storage_,
        const MergeTreeSettings & storage_settings,
        const String & name_,
        const MergeTreePartInfo & info_,
        const MutableDataPartStoragePtr & data_part_storage_,
        Type part_type_,
        const IMergeTreeDataPart * parent_part_,
        PartDirIntent intent,
        bool persist_version_metadata = true);

    virtual bool isStoredOnReadonlyDisk() const = 0;
    virtual bool isStoredOnRemoteDisk() const = 0;
    virtual bool isStoredOnRemoteDiskWithZeroCopySupport() const = 0;

    /// NOTE: Returns zeros if column files are not found in checksums.
    /// Otherwise return information about column size on disk.
    ColumnSize getColumnSize(const String & column_name) const;
    ColumnSizeByNameConstPtr getColumnSizes() const;
    /// Return the size of all files required to read the specified subcolumn.
    ColumnSize getSubcolumnSize(const String & /*subcolumn_name*/) const;
    /// The same for several subcolumns at once, listed by one reader; the results go to the cache as well.
    std::vector<ColumnSize> getSubcolumnSizes(const NamesAndTypesList & subcolumns) const;
    /// The streams of a subcolumn if they are in the cache already; never lists them.
    SubcolumnStreamsPtr tryGetCachedSubcolumnStreams(const String & subcolumn_name) const;
    /// The sizes of the subcolumns, and, if `with_columns`, of the columns among `column_names` that the part has. The uncached
    /// subcolumn sizes are calculated with one reader per column, or nullopt is returned if `only_from_memory` and that reads files.
    /// A name that `table_columns` declares as a column is not taken for a subcolumn of another column, see `tryGetColumnForTable`.
    std::optional<std::vector<std::pair<String, ColumnSize>>> getColumnAndSubcolumnSizes(
        const Names & column_names, const ColumnsDescription & table_columns, bool with_columns, bool only_from_memory) const;

    virtual std::optional<time_t> getColumnModificationTime(const String & column_name) const = 0;

    /// NOTE: Returns zeros if secondary indexes are not found in checksums.
    /// Otherwise return information about secondary index size on disk.
    IndexSize getSecondaryIndexSize(const String & secondary_index_name) const;
    IndexSizeByNameConstPtr getSecondaryIndexSizes() const;

    /// Returns true if there is materialized index with specified name in part.
    bool hasSecondaryIndex(const String & index_name, const StorageMetadataPtr & metadata) const;

    /// True iff any of @index's substreams (base plus side streams like .dct/.pst for text indices)
    /// is stored inside this part's skp_idx.packed archive. Probing every substream, not just
    /// .idx/.idx2, keeps a mixed-layout index from looking absent and losing its packed side
    /// streams. Returns false on storages without a packed archive.
    bool isSkipIndexInPackedArchive(const IMergeTreeIndex & skip_index) const;

    /// Return information about column size on disk for all columns in part
    ColumnSize getTotalColumnsSize() const;

    /// The size of the streams a read of all columns touches, so a second representation of the same data, such as
    /// the copy of the shared data of Object, is not counted; the constant granularity of merges and mutations is
    /// sized by it.
    ColumnSize getTotalColumnsReadSize() const { return calculateTotalColumnsReadSize(); }

    /// Return information about secondary indexes size on disk for all indexes in part
    IndexSize getTotalSecondaryIndicesSize() const;

    /// First stream file name (no extension) in the column's serialization, or nullopt if the
    /// column has no files here. A column may have several stream files; this returns only one.
    virtual std::optional<String> getFirstFileNameForColumn(const NameAndTypePair & column) const = 0;

    virtual ~IMergeTreeDataPart();

    using ColumnToSize = std::map<std::string, UInt64>;
    /// Populates columns_to_size map (compressed size).
    void accumulateColumnSizes(ColumnToSize & /* column_to_size */) const;

    Type getType() const { return part_type; }
    MergeTreeDataPartFormat getFormat() const { return {part_type, getDataPartStorage().getType()}; }

    String getTypeName() const { return getType().toString(); }

    /// We could have separate method like setMetadata, but it's much more convenient to set it up with columns
    void setColumns(const NamesAndTypesList & new_columns, const SerializationInfoByName & new_infos, int32_t new_metadata_version);

    void setColumnsSubstreams(const ColumnsSubstreams & columns_substreams_, bool validate_against_loaded_columns = true);

    /// Re-home the small, part-lifetime metadata that build paths may populate outside the
    /// dedicated MergeTree arena (`partition`, `ttl_infos`, `expired_columns`, and for patch parts
    /// `patch_part_index`) into that arena. A cheap copy of small objects; call once these members
    /// are final. `columns` / `serializations` are handled by `setColumns`, the minmax index by
    /// `setMinMaxIndex` / the population sites.
    void moveMetadataToDedicatedArena();

    /// Version of metadata for part (columns, pk and so on)
    int32_t getMetadataVersion() const { return metadata_version; }
    void setMetadataVersion(int32_t metadata_version_) noexcept { metadata_version = metadata_version_; }
    void writeMetadataVersion(ContextPtr local_context, int32_t metadata_version, bool sync);

    const NamesAndTypesList & getColumns() const { return shared_part_columns->columns; }

    /// The hash (see `ReplicatedMergeTreePartHeader`) of the `columns.txt` of the part as stored, set only when the
    /// part was loaded from a `columns.txt` with a type that `getStoredDataType` reads under another name, so that
    /// `getColumns` no longer gives the text of the file.
    const std::optional<std::array<char, 16>> & getLegacyColumnsHash() const { return legacy_columns_hash; }
    const ColumnsDescription & getColumnsDescription() const { return *shared_part_columns->columns_description; }
    const ColumnsDescription & getColumnsDescriptionWithCollectedNested() const { return *shared_part_columns->columns_description_with_collected_nested; }
    const ColumnsSubstreams & getColumnsSubstreams() const { return *columns_substreams; }
    StorageMetadataPtr getMetadataSnapshot() const;

    NameAndTypePair getColumn(const String & name) const;
    std::optional<NameAndTypePair> tryGetColumn(const String & column_name) const;

    /// Like `tryGetColumn`, but for a name that `table_columns` declares as a column in its own right:
    /// such a name is answered only by a column that the part stores under that name, never by a
    /// same-named subcolumn of another column. A column `a.size0` next to an `Array` column `a` that a
    /// part does not hold is read from its default there rather than from the sizes of `a`.
    std::optional<NameAndTypePair> tryGetColumnForTable(const String & column_name, const ColumnsDescription & table_columns) const;

    /// Get sample column from part. For ordinary columns it just creates column using it's type.
    /// For columns with dynamic structure it reads sample column with 0 rows from the part.
    ColumnPtr getColumnSample(const NameAndTypePair & column) const;

    const SerializationInfoByName & getSerializationInfos() const { return serialization_infos; }

    const SecondaryIndexColumnTypes & getSecondaryIndexColumnTypes() const { return secondary_index_column_types; }
    void setSecondaryIndexColumnTypes(SecondaryIndexColumnTypes value) { secondary_index_column_types = std::move(value); }

    const PartSerializations & getSerializations() const { return *serializations; }

    SerializationPtr getSerialization(const String & column_name) const;
    SerializationPtr tryGetSerialization(const String & column_name) const;

    /// A static subcolumn's serialization from the part's shared serializations;
    /// see `PartSerializations::tryGetSubcolumnSerialization` for when it returns nothing.
    SerializationPtr tryGetSubcolumnSerialization(const String & column_name, const String & subcolumn_name) const;

    void remove();

    /// The statistics of the part's columns; an empty `required_columns` means all columns.
    /// Without a cache, the statistics are read from disk and are private to the caller.
    /// With a cache, the statistics of a column are read from disk only when they are not cached, and the
    /// returned objects are shared with other callers, so they must not be modified.
    ColumnsStatistics loadStatistics(const NameSet & required_columns = {}, StatisticsCache * cache = nullptr) const;
    /// Loads the statistics of all columns into the cache (prewarming), unless the cache is already filled up to
    /// `statistics_cache_prewarm_ratio`. Best-effort: an error is logged, not thrown.
    void loadStatisticsToCache(StatisticsCache & cache) const;
    /// Removes the statistics of all columns of the part from the cache.
    void removeStatisticsFromCache(StatisticsCache * cache) const;
    /// The estimates of the statistics of `required_columns`; an empty `required_columns` means all columns.
    /// The estimates are memoized per column, so only the statistics of the columns that were not requested
    /// before are read. The result may contain the estimates of other columns as well.
    Estimates getEstimates(const NameSet & required_columns = {}) const;
    void setEstimates(const Estimates & new_estimates);
    /// Whether `loadStatistics(required_columns, cache)` would not read anything from disk,
    /// because the statistics of these columns are cached or the part has none for them.
    bool areStatisticsCached(const NameSet & required_columns, const StatisticsCache * cache) const;
    /// Whether the part may have statistics of one of `columns`. Nothing is read from disk: if the index of the packed
    /// archive is not loaded yet, the part is assumed to have them.
    bool mayHaveStatistics(const NameSet & columns) const;
    /// Whether the part has files with statistics. Nothing is read from disk, and the cost does not depend on the number of columns.
    bool hasAnyStatistics() const;
    /// The result of `loadStatistics(required_columns, cache)` if every statistics file it would read is in the cache,
    /// otherwise `std::nullopt`. It never reads from disk.
    std::optional<ColumnsStatistics> tryLoadStatisticsFromCache(const NameSet & required_columns, StatisticsCache * cache) const;
    /// The result of `getEstimates(required_columns)` if it needs nothing read from disk, otherwise `std::nullopt`.
    std::optional<Estimates> tryGetEstimatesFromMemory(const NameSet & required_columns) const;

    /// Initialize columns (from columns.txt if exists, or create from column files if not).
    /// Load various metadata into memory: checksums from checksums.txt, index if required, etc.
    void loadColumnsChecksumsIndexes(bool require_columns_checksums, bool check_consistency, bool load_metadata_version = true);

    void loadRowsCountFileForUnexpectedPart();

    /// Loads marks and saves them into mark cache for specified columns.
    virtual void loadMarksToCache(const Names & column_names, MarkCache * mark_cache) const = 0;

    /// Removes marks from cache for all columns in part.
    virtual void removeMarksFromCache(MarkCache * mark_cache) const = 0;

    /// Records the key of marks cached under a key that cannot be computed from the part's files (a slice of a file),
    /// so that removeMarksFromCache removes them too.
    void registerMarkCacheKey(UInt128 key) const;

    /// Loads index marks for secondary indices and saves them into the index mark cache.
    void loadIndexMarksToCache(MarkCache * index_mark_cache) const;

    /// Removes index marks for secondary indices from the index mark cache.
    void removeIndexMarksFromCache(MarkCache * index_mark_cache) const;

    /// Removes data related to data part from mark and primary index caches.
    void clearCaches();

    /// Returns true if data related to data part may be stored in mark and primary index caches.
    bool mayStoreDataInCaches() const;

    /// Whether the columns cache can hold entries of this part at all, by its type and its table.
    bool mayStoreColumnsInColumnsCache() const;

    String getMarksFileExtension() const { return index_granularity_info.mark_type.getFileExtension(); }

    /// Generate the new name for this part according to `new_part_info` and min/max dates from the old name.
    /// This is useful when you want to change e.g. block numbers or the mutation version of the part.
    String getNewName(const MergeTreePartInfo & new_part_info) const;

    /// Returns column position in part structure or std::nullopt if it's missing in part.
    ///
    /// NOTE: Doesn't take column renames into account, if some column renames
    /// take place, you must take original name of column for this part from
    /// storage and pass it to this method.
    std::optional<size_t> getColumnPosition(const String & column_name) const;
    const NameToNumber & getColumnPositions() const { return shared_part_columns->column_name_to_position; }

    /// Returns the name of a column with minimum compressed size (as returned by getColumnSize()).
    /// If no checksums are present returns the name of the first physically existing column.
    /// We pass a list of available columns since the ones available in the current storage snapshot might be smaller
    /// than the one the table has (e.g a DROP COLUMN happened) and we don't want to get a column not in the snapshot
    String getColumnNameWithMinimumCompressedSize(const NamesAndTypesList & available_columns) const;

    bool contains(const IMergeTreeDataPart & other) const { return info.contains(other.info); }

    /// If the partition key includes date column (a common case), this function will return min and max values for that column.
    std::pair<DayNum, DayNum> getMinMaxDate() const;

    /// otherwise, if the partition key includes dateTime column (also a common case), this function will return min and max values for that column.
    std::pair<time_t, time_t> getMinMaxTime() const;

    bool isEmpty() const { return rows_count == 0; }

    /// Returns true if it's a zero level part.
    bool isZeroLevel() const { return info.min_block == info.max_block; }

    void setName(const String & new_name);

    const MergeTreeData & storage;

    const String & name;    // const ref to private mutable_name
    MergeTreePartInfo info;

    /// Part unique identifier.
    /// The intention is to use it for identifying cases where the same part is
    /// processed by multiple shards.
    UUID uuid = UUIDHelpers::Nil;

    MergeTreeIndexGranularityInfo index_granularity_info;

    size_t rows_count = 0;

    /// Existing rows count (excluding lightweight deleted rows)
    std::optional<size_t> existing_rows_count;

    time_t modification_time = 0;

    /// When the part is removed from the working set. Changes once.
    mutable std::atomic<time_t> remove_time { std::numeric_limits<time_t>::max() };

    /// If true, the destructor will delete the directory with the part.
    /// FIXME Why do we need this flag? What's difference from Temporary and DeleteOnDestroy state? Can we get rid of this?
    bool is_temp = false;
    std::atomic<bool> is_removed = false;

    /// Under `leader_election`, the leadership epoch of the move that made this part a temporary
    /// moving clone or put it into the `DeleteOnDestroy` state (see `currentLeadershipEpoch`). Such
    /// a part is removed by its destructor, possibly long after the move; it is removed only if
    /// this node still holds the lease in the same epoch. After a lose-and-reacquire cycle the
    /// directory may be the active copy adopted by the intermediate leader (and then by this node
    /// again on its takeover), or the moving clone of the intermediate leader, so it is kept and
    /// reconciled like any other duplicate or stale moving directory. Written under the parts lock
    /// before the part can reach its destructor.
    mutable std::optional<UInt64> move_leadership_epoch;

    /// Under `leader_election`, set by the leader when its cleanup first sees the part outdated: the number of the
    /// latest write of the lease that the leader had started by then (see `MergeTreeLeaderElection::currentLeaseSequence`),
    /// zero until then. The part is removed only after every other server that reads the table has refreshed its
    /// set of parts from the shared storage after a later write of the lease, so that the part is not active for
    /// any of them (see `MergeTreeLeaderElection::ReadersSnapshot::allowsRemoval`).
    mutable std::atomic<UInt64> removal_lease_sequence{0};

    /// Under `leader_election`, the identity of the part directory on shared storage at the time this
    /// replica loaded or committed the part (see `MergeTreeData::getPartSharedStorageIncarnation`).
    /// Block numbers are reconstructed from the remaining parts when a table restarts empty, so a part
    /// name can be reused by another leader for different data; the name alone does not tell a replica
    /// that its cached part was replaced. Written before the part becomes active, with
    /// `setSharedStorageIncarnation`. A projection part holds a copy of the value of its parent.
    std::optional<String> shared_storage_incarnation;

    /// Sets `shared_storage_incarnation` of this part and of its projection parts. A projection part
    /// keeps its own copy, because it may outlive its parent (and then must not dereference it), e.g.
    /// when a temporary part is destroyed and its projection part is still referenced by a writer.
    ///
    /// Also binds the storage of the part, and the storage of every projection part, to its directory
    /// (see `IDataPartStorage::pinSharedStorageIdentity`): a query that still holds the part after another
    /// leader replaced the directory gets `DATA_PART_CHANGED_ON_SHARED_STORAGE` when it opens a file, instead
    /// of the file of the replacement. Throws that exception itself if the directory was replaced meanwhile.
    void setSharedStorageIncarnation(const std::optional<String> & incarnation);

    /// The commit records the removal of the parts this one replaces, so it syncs this part first, under the parts lock.
    /// The merge or mutation that sets it syncs the files it writes itself, so that the commit finds them clean.
    bool sync_before_commit = false;

    /// This type and the field remove_tmp_policy is used as a hint
    /// to help avoid communication with keeper when temporary part is deleting.
    /// The common procedure is to ask the keeper with unlock request to release a references to the blobs.
    /// And then follow the keeper answer decide remove or preserve the blobs in that part from s3.
    /// However in some special cases ClickHouse can make a decision without asking keeper.
    enum class BlobsRemovalPolicyForTemporaryParts : uint8_t
    {
        /// decision about removing blobs is determined by keeper, the common case
        ASK_KEEPER,
        /// is set when ClickHouse is sure that the blobs in the part are belong only to it, other replicas have not seen them yet
        REMOVE_BLOBS,
        /// is set when ClickHouse is sure that the blobs belong to other replica and current replica has not locked them on s3 yet
        PRESERVE_BLOBS,
        /// remove blobs even if the part is not temporary
        REMOVE_BLOBS_OF_NOT_TEMPORARY,
    };
    BlobsRemovalPolicyForTemporaryParts remove_tmp_policy = BlobsRemovalPolicyForTemporaryParts::ASK_KEEPER;

    /// If true it means that there are no ZooKeeper node for this part, so it should be deleted only from filesystem
    bool is_duplicate = false;

    /// Frozen by ALTER TABLE ... FREEZE ... It is used for information purposes in system.parts table.
    mutable std::atomic<bool> is_frozen {false};

    /// If it is a projection part, it can be broken sometimes.
    mutable std::atomic<bool> is_broken {false};

    /// Set on a server that follows a `leader_election` leader, once the server has found the outdated part held by
    /// nothing and is about to tell the leader that it can remove the files of the part. It is set under the exclusive
    /// lock of the parts and never cleared. Whatever acquires outdated parts afterwards (`CHECK TABLE ... PART`, the
    /// tables `system.parts` and alike) skips the part: its files may be gone at any time. See
    /// `MergeTreeData::collectPartsToKeepOnSharedStorage`.
    mutable std::atomic<bool> released_to_leader_cleanup {false};
    mutable std::string exception;
    mutable int exception_code = 0;
    mutable std::mutex broken_reason_mutex;

    /// Indicates that the part was marked Outdated by PartCheckThread because the part was not committed to ZooKeeper
    mutable bool is_unexpected_local_part = false;

    /// Indicates that the part was detached and marked Outdated because it's broken
    mutable std::atomic_bool was_removed_as_broken = false;

    /// Flag for keep S3 data when zero-copy replication over S3 turned on.
    mutable bool force_keep_shared_data = false;

    /// Some old parts don't have metadata version, so we set it to the current table's version when loading the part
    bool old_part_with_no_metadata_version_on_disk = false;

    bool new_part_was_committed_to_zookeeper_after_rename_on_disk = false;

    using TTLInfo = MergeTreeDataPartTTLInfo;
    using TTLInfos = MergeTreeDataPartTTLInfos;

    mutable TTLInfos ttl_infos;

    /// Current state of the part. If the part is in working set already, it should be accessed via data_parts mutex
    void setState(MergeTreeDataPartState new_state) const;
    ALWAYS_INLINE MergeTreeDataPartState getState() const { return state.load(std::memory_order_relaxed); }

    static std::string_view stateString(MergeTreeDataPartState state);
    std::string_view stateString() const { return stateString(state.load(std::memory_order_relaxed)); }

    String getNameWithState() const { return fmt::format("{} (state {})", name, stateString()); }

    /// Returns true if state of part is one of affordable_states
    bool checkState(const std::initializer_list<MergeTreeDataPartState> & affordable_states) const
    {
        auto current_state = state.load(std::memory_order_relaxed);
        for (auto affordable_state : affordable_states)
        {
            if (current_state == affordable_state)
                return true;
        }
        return false;
    }

    /// Throws an exception if state of the part is not in affordable_states
    void assertState(const std::initializer_list<MergeTreeDataPartState> & affordable_states) const;

    MergeTreePartition partition;

    /// Amount of rows between marks
    /// As index always loaded into memory
    MergeTreeIndexGranularityPtr index_granularity;

    using MinMaxIndex = MergeTreePartMinMaxIndex;
    using MinMaxIndexPtr = MergeTreePartMinMaxIndexPtr;

private:
    mutable std::mutex minmax_idx_mutex;
    mutable MinMaxIndexPtr minmax_idx TSA_GUARDED_BY(minmax_idx_mutex);

public:
    /// Returns the per-part MinMaxIndex. Lazy-creates an empty one for temporary parts and lazy-loads from disk for committed parts.
    MinMaxIndexPtr getMinMaxIndex() const;

    /// Replace the in-memory MinMaxIndex pointer; pass nullptr to drop and force reload on next access.
    void setMinMaxIndex(MinMaxIndexPtr minmax_index) const;

    Checksums checksums;

    /// Columns with no values to store: every value zeroed by a column TTL, or no source part stores the column
    /// (e.g. added by `ADD COLUMN` without a default and never written).
    NameSet expired_columns;

    NameSet invalidated_system_columns;
    bool isSystemColumnInvalidated(const String & column_name) const;
    static NameSet getSystemColumnsToInvalidate(const MergeTreePartInfo & part_info);
    static void writeInvalidatedSystemColumns(WriteBuffer & out, const NameSet & columns);
    static NameSet readInvalidatedSystemColumns(ReadBuffer & in);
    static void writeInvalidatedSystemColumnsFile(IDataPartStorage & storage, const std::filesystem::path & part_dir, const NameSet & columns, const WriteSettings & settings);
    static void writeInvalidatedSystemColumnsFile(IDisk & disk, const std::filesystem::path & part_dir, const NameSet & columns, const WriteSettings & settings);
    /// `disk` is the disk the transaction writes to; only its capabilities are consulted.
    static void writeInvalidatedSystemColumnsFile(IDiskTransaction & transaction, const IDisk & disk, const std::filesystem::path & part_dir, const NameSet & columns, const WriteSettings & settings);

    CompressionCodecPtr default_codec;

    /// Set when `default_codec` is not known exactly: `default_compression_codec.txt` was missing or
    /// malformed and the codec had to be recovered. This covers two cases: either no column's on-disk
    /// data proved the codec, so `default_codec` is only a best-effort guess from `checksums.txt`
    /// (see `detectDefaultCompressionCodecFromChecksums`), or a column's data proved the codec, but a
    /// compressed frame's method byte encodes neither the codec's numeric parameters (a `ZSTD(3)`
    /// default reads back as `ZSTD(1)`) nor always the exact family (`LZ4` and `LZ4HC` share a method
    /// byte, so an `LZ4HC(N)` default reads back as `LZ4`; see `detectDefaultCompressionCodec`). In
    /// both cases the recovered value may not match the part's actual codec family or level.
    /// Consumers that use `default_codec` to decide whether work can be skipped (e.g.
    /// `TTLRecompressMergeSelector`) must treat this as "unknown" rather than trust the guess, so a
    /// wrong guess cannot suppress a merge that is still needed.
    mutable bool default_codec_is_approximate = false;

    /// Whether `default_codec` was chosen by an explicit `RECOMPRESS` TTL rather than by the
    /// `<compression>` config or the built-in default. It travels with `default_codec` so that the
    /// projections written under this part - merged by `MergeProjectionPartsTask` or rebuilt by
    /// `writeTempProjectionPart` - inherit the codec *and* the reason for it, and adaptive codec
    /// selection does not replace a codec the user asked for. It is in-memory provenance of the write
    /// that is producing the part: nothing on disk records it, so it stays `false` for a loaded part.
    bool default_codec_is_explicit_recompression = false;

    /// Shared data serialization version of the `JSON` columns written into this part, chosen by
    /// `MergeTreeData::chooseObjectSharedDataSerializationVersion` by the code that creates the part.
    /// In-memory state of the write: each written column stores its version in its serialization prefix.
    std::optional<MergeTreeObjectSharedDataSerializationVersion> object_shared_data_serialization_version;

    /// Set by `loadChecksums` when `checksums.txt` was missing on disk and had to be regenerated
    /// during the current load. The regenerated file is compressed with the *current* built-in
    /// default codec (`CompressionCodecFactory::getDefaultCodec`), not the codec the part was written
    /// with, so its frame carries no write-time provenance. `detectDefaultCompressionCodecFromChecksums`
    /// must not read the codec family from a regenerated `checksums.txt` and treats this case the same
    /// as a part with no `checksums.txt` at all.
    bool checksums_were_regenerated = false;

    /// Whether `checksums` can vouch for the files of the part. They cannot when there are none (parts
    /// of very old formats) or when `loadChecksums` regenerated them from the files as they are on disk:
    /// then a marks file torn or lost in a crash has to be detected from the shape of the files instead.
    bool hasTrustworthyChecksums() const { return !checksums.empty() && !checksums_were_regenerated; }

    mutable std::unique_ptr<VersionMetadata> version;

    /// Version of part metadata (columns, pk and so on). Managed properly only for replicated merge tree.
    int32_t metadata_version{};

    /// The number of temporary projection block.
    /// It is set while rebuilding projections in merges or mutations.
    std::optional<UInt64> temp_projection_block_number;

    IndexPtr getIndex() const;
    IndexPtr loadIndexToCache(PrimaryIndexCache & index_cache) const;
    void moveIndexToCache(PrimaryIndexCache & index_cache);
    void removeIndexFromCache(PrimaryIndexCache * index_cache) const;

    /// Returns nullptr if pk isn't loaded
    /// It doesn't check cache
    IndexPtr tryGetIndex() const;

    void removeFromVectorIndexCache(VectorSimilarityIndexCache * vector_similarity_index_cache) const;

    /// The path that identifies the part in the caches shared between tables.
    String getPathForCacheKey() const;

    /// Not `server_owned` for a synthetic part whose index columns are the query's (`EXPLAIN WHATIF`).
    void setIndex(Columns index_columns, bool server_owned);
    void unloadIndex();
    bool isIndexLoaded() const;
    /// Whether `getIndex` returns the index without reading it from disk: it is loaded, or in the primary index cache.
    bool isIndexInMemory() const;

    /// For data in RAM ('index')
    UInt64 getIndexSizeInBytes() const;
    UInt64 getIndexSizeInAllocatedBytes() const;
    UInt64 getIndexGranularityBytes() const;
    UInt64 getIndexGranularityAllocatedBytes() const;
    UInt64 getMarksCount() const;
    IndexSize getIndexSizeFromFile() const;

    UInt64 getBytesOnDisk() const { return bytes_on_disk; }
    UInt64 getBytesUncompressedOnDisk() const { return bytes_uncompressed_on_disk; }
    void setBytesOnDisk(UInt64 bytes_on_disk_) { bytes_on_disk = bytes_on_disk_; }
    void setBytesUncompressedOnDisk(UInt64 bytes_uncompressed_on_disk_) { bytes_uncompressed_on_disk = bytes_uncompressed_on_disk_; }

    /// Returns estimated size of existing rows if setting exclude_deleted_rows_for_part_size_in_merge is true
    /// Otherwise returns bytes_on_disk
    UInt64 getExistingBytesOnDisk() const;

    size_t getFileSizeOrZero(const String & file_name) const;

    /// Size of a stream's file (data or marks), resolving its on-disk name (original or hashed)
    /// from checksums; a stream with no checksums entry falls back to the storage (which serves
    /// e.g. members of skp_idx.packed). Callers get a size without knowing the on-disk name or
    /// whether the stream is standalone or bundled in an archive.
    size_t getFileSizeOrZeroResolved(const String & stream_name, const String & extension) const;

    auto getFilesChecksums() const { return checksums.files; }

    /// Moves a part to detached/ directory and adds prefix to its name.
    /// With `ignore_error`, a failure to move the part is logged instead of being thrown (a replicated table can fetch
    /// the part again), and if the directory of the part does not exist (the disk was lost, or the directory
    /// was removed manually), there is nothing to move, so moving is not attempted.
    void renameToDetached(const String & prefix, bool ignore_error = false);

    /// Makes checks and move part to new directory
    /// Changes only relative_dir_name, you need to update other metadata (name, is_temp) explicitly
    virtual void renameTo(const String & new_relative_path, bool remove_new_dir_if_exists);

    /// Makes clone of a part in detached/ directory via hard links.
    /// Returns nullptr if nothing was cloned: the directory of the part does not exist,
    /// or the same broken part was already cloned to detached/.
    virtual DataPartStoragePtr makeCloneInDetached(const String & prefix, const StorageMetadataPtr & metadata_snapshot,
                                                   const DiskTransactionPtr & disk_transaction) const;

    /// Makes the same clone as `makeCloneInDetached`, but in `relative_dir_name` (relative to the
    /// storage data directory) instead of a directory in `detached/`.
    DataPartStoragePtr makeCloneAt(const String & relative_dir_name, const DiskTransactionPtr & disk_transaction) const;

    /// The directory in `detached/` a clone with this prefix would be put into, `_tryN` suffix and
    /// all. Empty when the part looks like it has already been cloned there (only for `broken`).
    std::optional<String> getRelativePathForDetachedPart(const String & prefix, bool broken) const;

    /// Throws `DIRECTORY_ALREADY_EXISTS` if `renameToDetached`, or `makeCloneInDetached` without a prefix, could
    /// not pick a free directory name in `detached/` right now. Lets a caller fail before an irreversible step.
    void checkCanPickNameInDetached(const String & prefix) const { (void)getRelativePathForDetachedPart(prefix, /* broken */ false); }

    /// Makes full clone of part in specified subdirectory (relative to storage data directory, e.g. "detached") on another disk
    MutableDataPartStoragePtr makeCloneOnDisk(
        const DiskPtr & disk,
        const String & directory_name,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        const std::function<void()> & cancellation_hook,
        const std::function<bool()> & may_remove_after_failure) const;

    /// Checks that .bin and .mrk files exist.
    ///
    /// NOTE: Doesn't take column renames into account, if some column renames
    /// take place, you must take original name of column for this part from
    /// storage and pass it to this method.
    virtual bool hasColumnFiles(const NameAndTypePair & /* column */) const { return false; }

    /// Returns true if this part shall participate in merges according to
    /// settings of given storage policy.
    bool shallParticipateInMerges(const StoragePolicyPtr & storage_policy) const;

    /// Calculate column and secondary indices sizes on disk.
    void calculateColumnsAndSecondaryIndicesSizesOnDisk() const;

    /// Returns the list of part files in the order they should be written to disk. This list is used to optimize
    /// the layout of files in packed storage.
    /// The list can be incomplete, in that case the remaining files should be written in any order.
    virtual Strings getPreferredFileOrder() const { return getCommonMetadataFiles(); }

    std::optional<String> getRelativePathForPrefix(const String & prefix, bool detached = false, bool broken = false) const;

    /// This method ignores current tmp prefix of part and returns
    /// the name of part when it was or will be in Active state.
    String getRelativePathOfActivePart() const;

    /// Appended to the keys under which the caches shared between tables store the data of the part:
    /// the identity of the part directory on shared storage under `leader_election` (see
    /// `shared_storage_incarnation`, a copy of the parent's for a projection), empty otherwise.
    /// A part name and path can be reused by another leader for different data, and a reader that
    /// still holds the replaced part object must not serve its data to the replacement, or the other
    /// way around.
    String getCacheKeySuffix() const;
    /// The part name under which `QueryConditionCache` stores the entries of the part.
    String getNameForQueryConditionCache() const;

    bool isProjectionPart() const { return parent_part != nullptr; }

    void setPatchPartIndex(PatchPartIndex patch_part_index_);
    const PatchPartIndex & getPatchPartIndex() const;

    /// Check if the part is in the `/moving` directory
    bool isMovingPart() const;

    const IMergeTreeDataPart * getParentPart() const { return parent_part; }
    String getParentPartName() const { return parent_part_name; }

    const std::map<String, std::shared_ptr<IMergeTreeDataPart>> & getProjectionParts() const { return projection_parts; }

    MergeTreeDataPartBuilder getProjectionPartBuilder(
        const String & projection_name, ProjectionDescriptionRawPtr projection, PartDirIntent intent, bool is_temp_projection = false);

    void addProjectionPart(const String & projection_name, std::shared_ptr<IMergeTreeDataPart> && projection_part);

    void markProjectionPartAsBroken(const String & projection_name, const String & message, int code) const;

    bool hasProjection(const String & projection_name) const { return projection_parts.contains(projection_name); }

    bool hasProjection() const { return !projection_parts.empty(); }

    bool hasBrokenProjection(const String & projection_name) const;

    /// The projection part lacks a column that the projection has now: its description changed after the part was written.
    bool hasStaleProjection(const ProjectionDescription & projection, const ColumnsDescription & table_columns) const;

    /// True if the row counts allow the projection part `projection_part` of this part to hold lightweight-deleted rows.
    /// Does not read the `_row_exists` mask.
    bool projectionPartMayHaveDeletedRows(const IMergeTreeDataPart & projection_part) const;

    /// Returns why the projection part `projection_part` of this part holds lightweight-deleted rows, or an empty string.
    /// Reads the `_row_exists` mask of this part when the row counts are not enough to decide.
    String getProjectionPartDeletedRowsReason(const IMergeTreeDataPart & projection_part) const;

    /// Listed in checksums but not loaded by loadProjections, e.g. because the part was loaded with table metadata that did not have it yet.
    bool hasUnloadedProjection(const String & projection_name) const;

    /// Return true, if all projections were loaded successfully and none was marked as broken.
    void loadProjections(
        bool require_columns_checksums,
        bool check_consistency,
        bool & has_broken_projection,
        bool if_not_loaded = false,
        bool only_metadata = false);

    /// If checksums.txt exists, reads file's checksums (and sizes) from it
    void loadChecksums(bool require);
    bool areChecksumsLoaded() const { return !checksums.empty(); }

    /// Whether this part's column and secondary index sizes are already computed.
    /// Never triggers the lazy computation: that reads from the part storage, and callers
    /// use this to decide whether reading is safe here.
    bool areColumnAndSecondaryIndexSizesCalculated() const
    {
        UniqueLock lock(columns_and_secondary_indices_sizes_mutex);
        return are_columns_and_secondary_indices_sizes_calculated;
    }

    void setBrokenReason(const String & message, int code) const;
    /// The code passed to `setBrokenReason`, 0 if the part is not broken.
    int getBrokenExceptionCode() const;
    /// The message passed to `setBrokenReason`, empty if the part is not broken.
    String getBrokenReason() const;

    /// Return set of metadata file names without checksums. For example,
    /// columns.txt or checksums.txt itself.
    NameSet getFileNamesWithoutChecksums() const;

    /// UNIQUE KEY — real filesystem path of the part's dense-index backing
    /// file, or `std::nullopt` if absent (legacy part, not-yet-written, or
    /// non-UK table). Treat as an opaque "is there an on-disk dense index
    /// for this part?" probe; the backend code owns the format.
    std::optional<String> getDenseIndexBackingPath() const;

#if USE_ROCKSDB
    /// `UNIQUE KEY` SST reader: shared through the reader cache, or a reader of its own when the cache is
    /// disabled or the part is not cacheable.
    SSTFileReaderPtr getOrOpenSSTReader() const;
#endif

    /// The index of the part's `delete_bitmaps.packed`, read on first use; nullptr if the part has none.
    const PackedFilesReader * getDeleteBitmapsPackReader() const;

    /// UNIQUE KEY — cache-key identity for this part. Prefers the part's
    /// UUID when set (stable across ATTACH / rename); falls back to
    /// disk:path otherwise (unique within the process, sufficient for an
    /// in-process cache). Every cache-aware reader of this part's
    /// bitmaps must use the same identity when composing cache keys via
    /// `DeleteBitmapCache::makeKey`.
    std::string getDeleteBitmapCacheIdentity() const;

    /// File with compression codec name which was used to compress part columns
    /// by default. Some columns may have their own compression codecs, but
    /// default will be stored in this file.
    static constexpr auto DEFAULT_COMPRESSION_CODEC_FILE_NAME = "default_compression_codec.txt";
    /// Stored in `default_compression_codec.txt` when the part has no authoritative default codec.
    /// It is deliberately not a `CODEC` expression, so it cannot be mistaken for a concrete codec.
    static constexpr auto UNKNOWN_DEFAULT_COMPRESSION_CODEC = "UNKNOWN";

    /// "delete-on-destroy.txt" is deprecated. It is no longer being created, only is removed.
    static constexpr auto DELETE_ON_DESTROY_MARKER_FILE_NAME_DEPRECATED = "delete-on-destroy.txt";

    static constexpr auto UUID_FILE_NAME = "uuid.txt";

    /// File that contains information about kinds of serialization of columns
    /// and information that helps to choose kind of serialization later during merging
    /// (number of rows, number of rows with default values, etc).
    static constexpr auto SERIALIZATION_FILE_NAME = "serialization.json";

    /// See SecondaryIndexColumnTypes. Present only when a skip index was materialized over a column
    /// type the part has not materialized itself (a JSON type hint applied lazily).
    static constexpr auto SECONDARY_INDEX_COLUMN_TYPES_FILE_NAME = "secondary_index_column_types.json";

    static constexpr auto METADATA_VERSION_FILE_NAME = "metadata_version.txt";

    /// File that lists persisted system columns whose stored values became stale.
    static constexpr auto INVALIDATED_SYSTEM_COLUMNS_FILE_NAME = "invalidated_system_columns.txt";

    /// One of part files which is used to check how many references (I'd like
    /// to say hardlinks, but it will confuse even more) we have for the part
    /// for zero copy replication. Sadly it's very complex.
    ///
    /// NOTE: it's not a random "metadata" file for part like 'columns.txt'. If
    /// two relative parts (for example all_1_1_0 and all_1_1_0_100) has equal
    /// checksums.txt it means that one part was obtained by FREEZE operation or
    /// it was mutation without any change for source part. In this case we
    /// really don't need to remove data from remote FS and need only decrement
    /// reference counter locally.
    static constexpr auto FILE_FOR_REFERENCES_CHECK = "checksums.txt";

    /// File that contains list of substreams in order of serialization/deserialization for each column.
    static constexpr auto COLUMNS_SUBSTREAMS_FILE_NAME = "columns_substreams.txt";

    /// Checks that all TTLs (table min/max, column ttls, so on) for part
    /// calculated. Part without calculated TTL may exist if TTL was added after
    /// part creation (using alter query with materialize_ttl setting).
    bool checkAllTTLCalculated(const StorageMetadataPtr & metadata_snapshot) const;

    /// Return some uniq string for file.
    /// Required for distinguish different copies of the same part on remote FS.
    String getUniqueId() const;

    /// Ensures that creation_tid was correctly set after part creation.
    void assertHasVersionMetadata(MergeTreeTransaction * txn) const;

    /// Appends removal TID to file on disk (with fsync)
    void appendRemovalTIDToVersionMetadata(bool clear = false) const;

    /// Loads transactional metadata from disk
    void loadVersionMetadata() const;

    /// Returns true if part was created or removed by a transaction
    bool wasInvolvedInTransaction() const;

    /// Moar hardening: this method is supposed to be used for debug assertions
    bool assertHasValidVersionMetadata() const;

    /// True if the part supports lightweight delete mutate.
    bool supportLightweightDeleteMutate() const;

    /// True if here is lightweight deleted mask file in part.
    bool hasLightweightDelete() const;

    /// Read existing rows count from _row_exists column
    UInt64 readExistingRowsCount() const;

    void writeChecksums(const MergeTreeDataPartChecksums & checksums_, const WriteSettings & settings);

    /// Checks the consistency of this data part.
    void checkConsistency(bool require_part_metadata) const;

    /// Checks the consistency of this data part, and check the consistency of its projections (if any) as well.
    void checkConsistencyWithProjections(bool require_part_metadata) const;

    /// "delete-on-destroy.txt" is deprecated. It is no longer being created, only is removed.
    /// TODO: remove this method after some time.
    void removeDeleteOnDestroyMarker();

    /// It may look like a stupid joke. but these two methods are absolutely unrelated.
    /// This one is about removing file with metadata about part version (for transactions)
    void removeVersionMetadata();
    /// This one is about removing file with version of part's metadata (columns, pk and so on)
    void removeMetadataVersion();

    /// Read a file associated to a part
    std::unique_ptr<ReadBuffer> readFile(const String & file_name) const;
    std::unique_ptr<ReadBuffer> readFileIfExists(const String & file_name) const;

    static std::optional<String> getStreamNameOrHash(
        const String & name,
        const String & extension,
        const IMergeTreeDataPart::Checksums & checksums);

    static std::optional<String> getStreamNameOrHash(
        const String & name,
        const String & extension,
        const IDataPartStorage & storage_);

    /// Resolve a stream's on-disk name (original or hashed) against this part: checksums first
    /// (no I/O), then the storage, which also resolves streams with no checksums entry (e.g. a
    /// substream bundled in skp_idx.packed). Mirrors getFileSizeOrZeroResolved.
    std::optional<String> getStreamNameOrHashResolved(const String & name, const String & extension) const;

    static std::optional<String> getStreamNameForColumn(
        const String & column_name,
        const ISerialization::SubstreamPath & substream_path,
        const String & extension,
        const Checksums & checksums_,
        const MergeTreeSettingsPtr & settings);

    static std::optional<String> getStreamNameForColumn(
        const NameAndTypePair & column,
        const ISerialization::SubstreamPath & substream_path,
        const String & extension,
        const Checksums & checksums_,
        const MergeTreeSettingsPtr & settings);

    static std::optional<String> getStreamNameForColumn(
        const String & column_name,
        const ISerialization::SubstreamPath & substream_path,
        const String & extension,
        const IDataPartStorage & storage_,
        const MergeTreeSettingsPtr & settings);

    static std::optional<String> getStreamNameForColumn(
        const NameAndTypePair & column,
        const ISerialization::SubstreamPath & substream_path,
        const String & extension,
        const IDataPartStorage & storage_,
        const MergeTreeSettingsPtr & settings);

    mutable std::atomic<DataPartRemovalState> removal_state = DataPartRemovalState::NOT_ATTEMPTED;

    mutable std::atomic<time_t> last_removal_attempt_time = 0;

    void removeIfNeeded();

protected:
    /// `constexpr` so that including this header costs no static initializer; `getCommonMetadataFiles` materializes it.
    static constexpr std::array<std::string_view, 10> COMMON_METADATA_FILES =
    {
        "uuid.txt",
        "checksums.txt",
        "columns.txt",
        "columns_substreams.txt",
        "count.txt",
        "metadata_version.txt",
        "default_compression_codec.txt",
        "serialization.json",
        "partition.dat",
        "ttl.txt",
    };

    static Strings getCommonMetadataFiles() { return Strings(COMMON_METADATA_FILES.begin(), COMMON_METADATA_FILES.end()); }

    /// Primary key (correspond to primary.idx file).
    /// Lazily loaded in RAM. Contains each index_granularity-th value of primary key tuple.
    /// Note that marks (also correspond to primary key) are not always in RAM, but cached. See MarkCache.h.
    mutable std::mutex index_mutex;
    mutable IndexPtr index;

    /// Removes the marks registered with registerMarkCacheKey.
    void removeRegisteredMarksFromCache(MarkCache * mark_cache) const;

private:
    void calculateColumnsAndSecondaryIndicesSizesOnDiskUnlocked() const TSA_REQUIRES(columns_and_secondary_indices_sizes_mutex);

    /// Columns and secondary indices sizes can be calculated lazily on first request.
    mutable std::mutex columns_and_secondary_indices_sizes_mutex;
    mutable bool are_columns_and_secondary_indices_sizes_calculated TSA_GUARDED_BY(columns_and_secondary_indices_sizes_mutex) = false;

    /// Total size of all columns, calculated once in calcuateColumnSizesOnDisk
    mutable ColumnSize total_columns_size TSA_GUARDED_BY(columns_and_secondary_indices_sizes_mutex);
    /// Size for each column, calculated once in calcuateColumnSizesOnDisk
    mutable ColumnSizeByNameConstPtr columns_sizes TSA_GUARDED_BY(columns_and_secondary_indices_sizes_mutex);
    mutable ColumnSize total_secondary_indices_size TSA_GUARDED_BY(columns_and_secondary_indices_sizes_mutex);

    mutable IndexSizeByNameConstPtr secondary_index_sizes TSA_GUARDED_BY(columns_and_secondary_indices_sizes_mutex);

    /// Sometimes we need the streams required to read a specific subcolumn and their size: listing them reads the
    /// prefixes, so we do it on the first request and save them in the subcolumns_streams_cache.
    /// The number of subcolumns can be infinite due to dynamic subcolumns in JSON, so we use LRU cache here.
    mutable CacheBase<String, SubcolumnStreamsPtr> subcolumns_streams_cache{std::make_unique<LRUCachePolicy<String, SubcolumnStreamsPtr>>(
        CurrentMetrics::end(), CurrentMetrics::end(), /*max_size_in_bytes*/ 1024, /*max_count*/ 0, /*on_remove_entry_function*/ nullptr)};

    /// PackedFilesReader for statistics archive.
    /// Lazily loaded on first access to loadStatistics when packed format is used.
    mutable std::mutex statistics_reader_mutex;
    mutable std::unique_ptr<PackedFilesReader> statistics_reader TSA_GUARDED_BY(statistics_reader_mutex);

    mutable std::mutex delete_bitmaps_pack_mutex;
    /// TODO(unique-key): reduce its memory, 80 bytes or more per bitmap: `DeleteBitmapStore` could keep each bitmap's offset
    /// and size in the link it already has.
    mutable std::unique_ptr<PackedFilesReader> delete_bitmaps_pack_reader TSA_GUARDED_BY(delete_bitmaps_pack_mutex);

protected:
    /// Total size on disk, not only columns. May not contain size of
    /// checksums.txt and columns.txt. 0 - if not counted;
    UInt64 bytes_on_disk{0};
    UInt64 bytes_uncompressed_on_disk{0};

    const Type part_type;

    /// Not null when it's a projection part.
    const IMergeTreeDataPart * parent_part;
    String parent_part_name;

    mutable std::map<String, std::shared_ptr<IMergeTreeDataPart>> projection_parts;

    /// Index of source parts covered by a patch part. Non-empty only for patch parts.
    std::optional<PatchPartIndex> patch_part_index;

    /// Fill each_columns_size and total_size with sizes from columns files on
    /// disk using columns and checksums.
    virtual void calculateEachColumnSizes(ColumnSizeByName & each_columns_size, ColumnSize & total_size) const = 0;

    /// List the streams required to read the specified subcolumns with their sizes, one entry per subcolumn.
    virtual std::vector<SubcolumnStreamsPtr> calculateSubcolumnStreams(const NamesAndTypesList & subcolumns) const;
    virtual bool canCalculateSubcolumnSizeFromMemory(const NameAndTypePair & /*subcolumn*/) const { return true; }

    /// Calculate the size of the streams a read of all columns touches; the size on disk where columns are not stored
    /// in streams of their own.
    virtual ColumnSize calculateTotalColumnsReadSize() const { return getTotalColumnsSize(); }

    /// Checks that part can be actually removed from disk.
    /// In ordinary scenario always returns true, but in case of
    /// zero-copy replication part can be hold by some other replicas.
    ///
    /// If method return false than only metadata of part from
    /// local storage can be removed, leaving data in remove FS untouched.
    ///
    /// If method return true, than files can be actually removed from remote
    /// storage storage, excluding files in the second returned argument.
    /// They can be hardlinks to some newer parts.
    std::pair<bool, NameSet> canRemovePart() const;

    virtual void doCheckConsistency(bool require_part_metadata) const;

    /// Checks that no mark of `marks_file_name` points past the end of `data_file_name`. Missing or
    /// regenerated checksums cannot vouch for a data file torn by a crash: if it was cut at a compressed
    /// block boundary, it still decompresses, only to fewer rows, and the marks of the rest point beyond it.
    /// Without a final mark (non-adaptive granularity) the last mark is only the start of the last granule;
    /// if `min_bytes_per_row` is known for a stream of a `Wide` part, the last granule is checked to have
    /// at least that many bytes for each of its rows.
    void checkDataFileCoversMarks(
        const String & data_file_name, const String & marks_file_name, size_t num_columns_in_mark, size_t min_bytes_per_row = 0) const;

private:
    String mutable_name;
    mutable std::atomic<MergeTreeDataPartState> state{MergeTreeDataPartState::Temporary};

    /// Schema-derived metadata shared with all other parts of the table that store the same
    /// columns: the column list, the name-to-position map (in compact parts order of columns
    /// is necessary) and the columns descriptions (for more convenient access to columns by
    /// name and getting subcolumns; the collected-nested variant is used while reading from
    /// wide parts). Cannot be changed after part initialization. Obtained from (and returned
    /// to) the per-table cache in `MergeTreeData`, see `SharedPartColumns.h`. The holder makes the
    /// reference accounting impossible to bypass (see `SharedPartColumnsHolder`).
    SharedPartColumnsHolder shared_part_columns;

    /// See `getLegacyColumnsHash`.
    std::optional<std::array<char, 16>> legacy_columns_hash;

    /// List of substreams in order of serialization/deserialization for each column.
    /// Shared across parts of the table with the same substreams. Never null.
    std::shared_ptr<const ColumnsSubstreams> columns_substreams = SharedPartColumns::getEmptyColumnsSubstreams();

    /// Map from name of column to its serialization info.
    /// Kept per-part: it holds the row/default counters of this part's data.
    SerializationInfoByName serialization_infos{{}};

    /// See SecondaryIndexColumnTypes. Empty for almost every part.
    SecondaryIndexColumnTypes secondary_index_column_types;

    /// Serializations for every columns and subcolumns by their names.
    /// Shared across parts of the table with the same serialization kinds; the per-column pieces
    /// inside are shared even when only some columns have the same kinds. Never null.
    PartSerializationsPtr serializations = SharedPartColumns::getEmptySerializations();

    /// Small state of finalized statistics for suitable statistics types.
    /// Lazily initialized per column on a first access.
    mutable std::mutex estimates_mutex;
    mutable Estimates estimates TSA_GUARDED_BY(estimates_mutex);
    /// The columns whose statistics were already looked up, including the columns without statistics.
    mutable NameSet estimates_loaded_columns TSA_GUARDED_BY(estimates_mutex);
    /// The estimates of all columns are known.
    mutable bool estimates_complete TSA_GUARDED_BY(estimates_mutex) = false;

    /// Reads part unique identifier (if exists) from uuid.txt
    void loadUUID();

    /// Reads columns names and types from columns.txt
    void loadColumns(bool require, bool load_metadata_version);

    /// Reads columns substreams from columns_substreams.txt.
    void loadColumnsSubstreams(bool validate_against_loaded_columns = true);

    /// Reads invalidated_system_columns.txt if present.
    void loadInvalidatedSystemColumns();

    /// Loads marks index granularity into memory
    virtual void loadIndexGranularity();

    /// Loads the index file.
    std::shared_ptr<Index> loadIndex() const;

    /// Optimize index. Drop useless columns from suffix of primary key.
    template <typename Columns>
    void optimizeIndexColumns(size_t marks_count, Columns & index_columns) const;

    /// Load rows count for this part from disk (for the newer storage format version).
    /// For the older format version calculates rows count from the size of a column with a fixed size.
    void loadRowsCount();

    /// Load existing rows count from _row_exists column
    /// if load_existing_rows_count_for_old_parts and exclude_deleted_rows_for_part_size_in_merge are both enabled.
    void loadExistingRowsCount();

    /// Loads ttl infos in json format from file ttl.txt. If file doesn't exists assigns ttl infos with all zeros
    void loadTTLInfos();

    void loadPartitionAndMinMaxIndex();

    void calculateColumnsSizesOnDisk() const TSA_REQUIRES(columns_and_secondary_indices_sizes_mutex);
    void calculateSecondaryIndicesSizesOnDisk() const TSA_REQUIRES(columns_and_secondary_indices_sizes_mutex);

    /// Load default compression codec from file default_compression_codec.txt
    /// if it not exists tries to deduce codec from compressed column without
    /// any specifial compression.
    void loadDefaultCompressionCodec();
    void loadPatchPartIndex();

    /// The statistics files that `loadStatistics(required_columns)` reads, with the columns they belong to.
    std::vector<std::pair<String, const ColumnDescription *>> getStatisticsFilesToLoad(
        const NameSet & required_columns, const PackedFilesReader * packed_reader) const;

    /// `getEstimates`, or `tryGetEstimatesFromMemory` if `only_from_memory`.
    std::optional<Estimates> getEstimatesImpl(const NameSet & required_columns, bool only_from_memory) const;

    /// Reads one statistics file of the part. `packed_reader` is nullptr if the part stores every
    /// statistics file separately instead of in the packed archive. A cell for the cache is `server_owned`.
    std::shared_ptr<StatisticsCacheCell> loadStatisticsFile(
        const PackedFilesReader * packed_reader, const String & filename, const ColumnDescription & column_desc, bool server_owned) const;
    PackedFilesReader * getStatisticsPackedReader() const;

    void writeColumns(const NamesAndTypesList & columns_, const WriteSettings & settings);

    template <typename Writer>
    void writeMetadata(const String & filename, const WriteSettings & settings, Writer && writer);

    /// Find a column that was compressed with the default codec and return that codec.
    /// If no such column exists (every column has an explicit `CODEC`), invokes `get_fallback_codec`.
    CompressionCodecPtr detectDefaultCompressionCodec(const std::function<CompressionCodecPtr()> & get_fallback_codec) const;

    /// Recover the default codec of a part whose `default_compression_codec.txt` file is unusable
    /// (missing or malformed) and no column proves the codec, by reading the codec of `checksums.txt`
    /// (its modern format is compressed with the default codec effective when the part was written).
    /// Returns `LZ4` for a genuinely legacy part whose `checksums.txt` predates that compressed format
    /// (or is absent).
    CompressionCodecPtr detectDefaultCompressionCodecFromChecksums() const;

    void incrementStateMetric(MergeTreeDataPartState state) const;
    void decrementStateMetric(MergeTreeDataPartState state) const;

    void checkConsistencyBase() const;

    /// Returns the name of projection for projection part, empty string for regular part.
    String getProjectionName() const;

    /// Returns the name of the part state as a string.
    String stateToString() const;

    /// This ugly flag is needed for debug assertions only
    mutable bool part_is_probably_removed_from_disk = false;

    /// If it's true then data related to this part is cleared from mark and index caches.
    mutable std::atomic_bool cleared_data_in_caches = false;

    mutable std::mutex registered_mark_cache_keys_mutex;
    /// Only a region read of a JSON column registers keys here, so it stays unallocated on other parts. Server-owned: it
    /// lives as long as the part, not as the query that registers first.
    using MarkCacheKeys = std::unordered_set<UInt128, UInt128TrivialHash, std::equal_to<>, ServerOwnedAllocator<UInt128>>;
    mutable std::shared_ptr<MarkCacheKeys> registered_mark_cache_keys TSA_GUARDED_BY(registered_mark_cache_keys_mutex);

    /// If it's true then the statistics of this part may have been put into the statistics cache.
    mutable std::atomic_bool may_store_data_in_statistics_cache = false;
};

using MergeTreeDataPartPtr = std::shared_ptr<const IMergeTreeDataPart>;
using MergeTreeMutableDataPartPtr = std::shared_ptr<IMergeTreeDataPart>;

bool isCompactPart(const MergeTreeDataPartPtr & data_part);
bool isWidePart(const MergeTreeDataPartPtr & data_part);

inline String getIndexExtension(bool is_compressed_primary_key) { return is_compressed_primary_key ? ".cidx" : ".idx"; }
bool isCompressedFromIndexExtension(const String & index_extension);

/// Reads a small file of a part, as `IMergeTreeDataPart::readFile` does, so it works without an `IMergeTreeDataPart`.
std::unique_ptr<ReadBuffer> readPartFile(const IDataPartStorage & data_part_storage, const ReadSettings & read_settings, const String & file_name);
/// Same as `readPartFile`, or nullptr if the file does not exist.
std::unique_ptr<ReadBuffer> readPartFileIfExists(const IDataPartStorage & data_part_storage, const ReadSettings & read_settings, const String & file_name);

using MergeTreeDataPartsVector = std::vector<MergeTreeDataPartPtr>;

Strings getPartsNames(const MergeTreeDataPartsVector & parts);

}
