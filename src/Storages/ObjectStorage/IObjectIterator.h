#pragma once
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Storages/ObjectStorage/StorageObjectStorageConfiguration.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Parsers/StorageID.h>
#include <Formats/FormatFilterInfo.h>
#include <IO/Progress.h>
#include <Common/Logger.h>
#include <Common/Macros.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Formats/FormatSettings.h>
#include <condition_variable>
#include <limits>
#include <mutex>
#include <queue>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

struct FileBucketInfo;
using FileBucketInfoPtr = std::shared_ptr<FileBucketInfo>;
struct SplitObjectReadState;
class RuntimeFilterPruningPredicate;

struct ObjectInfo
{
    RelativePathWithMetadata relative_path_with_metadata;
    std::optional<DataLakeObjectMetadata> data_lake_metadata;

    ObjectInfo() = default;

    explicit ObjectInfo(const String & relative_path_)
        : relative_path_with_metadata(RelativePathWithMetadata(relative_path_))
    {
    }
    explicit ObjectInfo(const RelativePathWithMetadata & relative_path_with_metadata_)
        : relative_path_with_metadata(relative_path_with_metadata_)
    {
    }

    ObjectInfo(const ObjectInfo & other) = default;

    virtual ~ObjectInfo() = default;

    [[nodiscard]] virtual std::shared_ptr<ObjectInfo> clone() const { return std::make_shared<ObjectInfo>(*this); }

    [[nodiscard]] virtual std::string getFileName() const { return relative_path_with_metadata.getFileName(); }
    [[nodiscard]] virtual std::string getPath() const { return relative_path_with_metadata.relative_path; }
    [[nodiscard]] virtual bool isArchive() const { return false; }
    [[nodiscard]] virtual std::string getPathToArchive() const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not an archive"); }
    [[nodiscard]] virtual size_t fileSizeInArchive() const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not an archive"); }
    [[nodiscard]] virtual std::string getPathOrPathToArchiveIfArchive() const;
    [[nodiscard]] virtual std::optional<std::string> getFileFormat() const { return std::nullopt; }

    /// The exact size of the object as the table metadata records it, if it records a positive one.
    [[nodiscard]] virtual std::optional<size_t> getFileSizeHint() const { return std::nullopt; }

    [[nodiscard]] virtual VectorWithMemoryTracking<UInt64> getSplitOffsetsHint() const { return {}; }

    [[nodiscard]] virtual ObjectStoragePtr getResolvedStorage(const ObjectStoragePtr & default_storage) const { return default_storage; }

    /// Manifest spelling used by `_path` and cross-storage cache keys; storage keys alone are not unique.
    [[nodiscard]] virtual std::optional<String> getPathInDataLakeMetadata() const { return std::nullopt; }

    /// Returns a local dependency that cannot be handed to another replica, including attached delete files.
    [[nodiscard]] virtual std::optional<String> getExternalLocalPath() const { return std::nullopt; }

    /// The number of rows of the object as the table metadata records it, before applying deletes, if known.
    /// It is only an estimate used to report the progress of a query, not to compute any result.
    [[nodiscard]] virtual std::optional<size_t> getNumRowsHint() const
    {
        if (data_lake_metadata)
            return data_lake_metadata->num_rows;
        return std::nullopt;
    }

    [[nodiscard]] std::optional<ObjectMetadata> getObjectMetadata() const { return relative_path_with_metadata.metadata; }
    void setObjectMetadata(const ObjectMetadata & metadata) { relative_path_with_metadata.metadata = metadata; }

    FileBucketInfoPtr file_bucket_info;
    /// Whether `file_bucket_info` only leaves out row groups the query condition cache proved to have no
    /// match, rather than splitting the file between readers: only then does reading the buckets tell
    /// which row groups of the whole file match.
    bool file_bucket_info_from_query_condition_cache = false;
    /// Shared by the buckets of an object split between the sources of one query (see `DeferredObjectSplit`).
    std::shared_ptr<SplitObjectReadState> split_object_read_state;

    /// Lazy materialization: if set, read only these rows of the file.
    /// Sorted absolute row indexes within the file, see FormatFilterInfo::rows_to_read.
    std::shared_ptr<const PaddedPODArray<UInt64>> rows_to_read;

    /// Set for an archive entry whose name an earlier entry of the archive has, see `ArchiveEntryPositions`.
    std::optional<size_t> archive_entry_index;

    /// The object is read only up to the size it had when it was listed (or stat-ed), as `sftp` and `sftpCluster` read
    /// a file. If the file grows after that, the rows read are not the rows of the file as it is now, and the count
    /// cache cannot tell: it is validated by the modification time against the time of the entry, and the growth may
    /// come before the entry is written. So their number must not be cached, and a cached number must not be used.
    bool read_bounded_by_listed_size = false;

    [[nodiscard]] String getIdentifier(bool include_file_bucket_info = true) const;
    [[nodiscard]] String getIdentifierForPath(const String & path, bool include_file_bucket_info = true) const;

    /// The identifier of the object in the query condition cache. A data lake file is identified by its metadata path
    /// with the userinfo and query replaced by a hash of the complete identifier, plus its storage if outside `base_storage`.
    [[nodiscard]] String getQueryConditionCacheIdentifier(const ObjectStoragePtr & base_storage) const;
};

using ObjectInfoPtr = std::shared_ptr<ObjectInfo>;

/// The size of the object if it is known without a request: from the table metadata or the listing.
[[nodiscard]] std::optional<size_t> getKnownObjectSize(const ObjectInfo & object_info);

/// An object whose size the table metadata records.
struct ObjectInfoWithFileSizeHint : public ObjectInfo
{
    ObjectInfoWithFileSizeHint(const RelativePathWithMetadata & relative_path_with_metadata_, size_t file_size_hint_)
        : ObjectInfo(relative_path_with_metadata_)
        , file_size_hint(file_size_hint_)
    {
    }

    [[nodiscard]] std::shared_ptr<ObjectInfo> clone() const override { return std::make_shared<ObjectInfoWithFileSizeHint>(*this); }

    [[nodiscard]] std::optional<size_t> getFileSizeHint() const override { return file_size_hint; }

    const size_t file_size_hint;
};
using ObjectInfos = std::vector<ObjectInfoPtr>;
class ExpressionActions;

/// How much all the objects of an iterator hold, for the progress of the query that reads them.
struct ObjectIteratorScanTotals
{
    /// The number of rows of all the objects, as the table metadata records it, before applying deletes.
    /// Not set when the metadata lacks the number of rows of at least one object: a sum over the rest
    /// would look like the total while being less than it.
    std::optional<UInt64> rows;
    /// The size of all the objects.
    UInt64 bytes = 0;
};

struct IObjectIterator
{
    virtual ~IObjectIterator() = default;
    virtual ObjectInfoPtr next(size_t) = 0;
    virtual size_t estimatedKeysCount() = 0;
    [[nodiscard]] virtual std::optional<UInt64> getSnapshotVersion() const { return std::nullopt; }

    /// Asks the iterator to find out the totals of the whole scan (the objects left after its own pruning)
    /// from the table metadata ahead of handing the objects out, so that the query knows how much it has
    /// to read soon after it starts, not only when it gets to the last object.
    ///
    /// Returns false if the iterator cannot do it. Otherwise the totals come from `takeScanTotals`, and the
    /// iterator no longer reports them per object: the objects it hands out have no `getNumRowsHint`, and
    /// the file progress callback is not called for them.
    ///
    /// Must be called before the first `next`, by a caller that polls `takeScanTotals`.
    virtual bool requestScanTotals() { return false; }

    /// The totals of the scan, once: when they become known after `requestScanTotals`, at the latest when
    /// `next` has returned the last object. Not set otherwise.
    [[nodiscard]] virtual std::optional<ObjectIteratorScanTotals> takeScanTotals() { return std::nullopt; }

    /// When false, the iterator should not emit ProfileEvents.
    /// Used when the iterator is created for metadata purposes (e.g. `getPathSample`)
    /// rather than for actual data reading.
    bool emit_profile_events = true;

    /// Set `emit_profile_events` flag, propagating to nested iterators if any.
    virtual void setEmitProfileEvents(bool value) { emit_profile_events = value; }

    bool tasks_go_to_other_replicas = false;

    /// Call before the first `next`; propagates to nested iterators.
    virtual void setTasksGoToOtherReplicas(bool value) { tasks_go_to_other_replicas = value; }

    /// The predicate of the JOIN runtime filters every row of the read passes, set before the first `next`.
    /// An iterator may skip the objects that cannot contain any of their keys once it is built.
    virtual void setJoinRuntimeFilters(std::shared_ptr<const RuntimeFilterPruningPredicate> /*predicate*/) {}

    /// The TopN dynamic filter of the read. An iterator may hand out the objects it has not handed out yet in the order
    /// of their bounds of the sort column and skip those beyond the threshold.
    virtual void setTopKFilter(std::shared_ptr<const FormatTopKFilterInfo> /*top_k_filter*/) {}
};

using ObjectIterator = std::shared_ptr<IObjectIterator>;

class ObjectIteratorWithPathAndFileFilter : public IObjectIterator, private WithContext
{
public:
    ObjectIteratorWithPathAndFileFilter(
        ObjectIterator iterator_,
        const DB::ActionsDAG & filter_,
        const NamesAndTypesList & virtual_columns_,
        const NamesAndTypesList & hive_partition_columns_,
        StorageObjectStorageConfigurationPtr configuration_,
        const ContextPtr & context_,
        std::function<void(FileProgress)> file_progress_callback_ = {});

    ObjectInfoPtr next(size_t) override;
    size_t estimatedKeysCount() override { return iterator->estimatedKeysCount(); }
    [[nodiscard]] std::optional<UInt64> getSnapshotVersion() const override { return iterator->getSnapshotVersion(); }

    void setEmitProfileEvents(bool value) override
    {
        emit_profile_events = value;
        iterator->setEmitProfileEvents(value);
    }

    void setTasksGoToOtherReplicas(bool value) override
    {
        tasks_go_to_other_replicas = value;
        iterator->setTasksGoToOtherReplicas(value);
    }

    void setJoinRuntimeFilters(std::shared_ptr<const RuntimeFilterPruningPredicate> predicate) override
    {
        iterator->setJoinRuntimeFilters(std::move(predicate));
    }

    bool requestScanTotals() override;
    [[nodiscard]] std::optional<ObjectIteratorScanTotals> takeScanTotals() override
    {
        /// Not the totals of `iterator` if this iterator has refused to report them: it drops objects.
        return scan_totals_requested ? iterator->takeScanTotals() : std::nullopt;
    }

    void setTopKFilter(std::shared_ptr<const FormatTopKFilterInfo> top_k_filter) override
    {
        iterator->setTopKFilter(std::move(top_k_filter));
    }

private:
    const ObjectIterator iterator;
    const StorageObjectStorageConfigurationPtr configuration;
    const NamesAndTypesList virtual_columns;
    const NamesAndTypesList hive_partition_columns;
    const std::shared_ptr<ExpressionActions> filter_actions;
    const std::function<void(FileProgress)> file_progress_callback;
    /// The size of the objects is in the totals of `iterator`, see `requestScanTotals`.
    bool scan_totals_requested = false;
    LoggerPtr log = getLogger("ObjectIteratorWithPathAndFileFilter");
};

/// Hands out objects already taken from `iterator` before continuing with it, so a caller can look ahead
/// without losing what it took.
class ObjectIteratorWithPeekedObjects : public IObjectIterator
{
public:
    ObjectIteratorWithPeekedObjects(ObjectInfos peeked_objects_, ObjectIterator iterator_)
        : peeked_objects(std::move(peeked_objects_)), iterator(std::move(iterator_))
    {
    }

    ObjectInfoPtr next(size_t id) override
    {
        {
            std::lock_guard lock(mutex);
            if (next_peeked_object < peeked_objects.size())
            {
                ObjectInfoPtr res = peeked_objects[next_peeked_object];
                ++next_peeked_object;
                return res;
            }
        }
        return iterator->next(id);
    }

    /// The peeked objects not handed out yet count too: a drained `iterator` can report 0, and a consumer
    /// seeing <= 1 key collapses to a single stream.
    size_t estimatedKeysCount() override
    {
        const size_t delegate_count = iterator->estimatedKeysCount();
        if (delegate_count == std::numeric_limits<size_t>::max())
            return delegate_count;

        std::lock_guard lock(mutex);
        return (peeked_objects.size() - next_peeked_object) + delegate_count;
    }

    [[nodiscard]] std::optional<UInt64> getSnapshotVersion() const override { return iterator->getSnapshotVersion(); }

    void setEmitProfileEvents(bool value) override
    {
        emit_profile_events = value;
        iterator->setEmitProfileEvents(value);
    }

    /// No `requestScanTotals`: the peeked objects were already taken from `iterator`, so it is too late to ask.
    [[nodiscard]] std::optional<ObjectIteratorScanTotals> takeScanTotals() override { return iterator->takeScanTotals(); }

    void setTopKFilter(std::shared_ptr<const FormatTopKFilterInfo> top_k_filter) override
    {
        iterator->setTopKFilter(std::move(top_k_filter));
    }

private:
    std::mutex mutex;
    const ObjectInfos peeked_objects;
    size_t next_peeked_object = 0;
    const ObjectIterator iterator;
};

/// Hands out exactly one object, then reports exhaustion. Gives a source a private file so
/// file-to-stream assignment is deterministic rather than a pull race.
class SingleObjectIterator : public IObjectIterator
{
public:
    SingleObjectIterator(ObjectInfoPtr object_, ObjectIterator snapshot_source_)
        : object(std::move(object_)), snapshot_source(std::move(snapshot_source_))
    {
    }

    ObjectInfoPtr next(size_t) override
    {
        if (consumed.exchange(true))
            return nullptr;
        return object;
    }

    size_t estimatedKeysCount() override { return 1; }
    [[nodiscard]] std::optional<UInt64> getSnapshotVersion() const override { return snapshot_source->getSnapshotVersion(); }

    /// The object comes from `snapshot_source`, which knows the totals of the scan it belongs to.
    [[nodiscard]] std::optional<ObjectIteratorScanTotals> takeScanTotals() override { return snapshot_source->takeScanTotals(); }

private:
    const ObjectInfoPtr object;
    const ObjectIterator snapshot_source;
    std::atomic_bool consumed = false;
};

class ObjectIteratorSplitByBuckets : public IObjectIterator, private WithContext
{
public:
    ObjectIteratorSplitByBuckets(
        ObjectIterator iterator_,
        StorageObjectStorageConfigurationPtr configuration_,
        ObjectStoragePtr object_storage_,
        const ContextPtr & context_,
        std::shared_ptr<const std::atomic<UInt64>> min_worker_protocol_version_,
        const StorageID & storage_id_ = StorageID::createEmpty(),
        FormatFilterInfoPtr format_filter_info_ = nullptr);

    ObjectInfoPtr next(size_t) override;
    size_t estimatedKeysCount() override { return iterator->estimatedKeysCount(); }
    [[nodiscard]] std::optional<UInt64> getSnapshotVersion() const override { return iterator->getSnapshotVersion(); }

    void setTasksGoToOtherReplicas(bool value) override
    {
        tasks_go_to_other_replicas = value;
        iterator->setTasksGoToOtherReplicas(value);
    }

private:
    [[nodiscard]] ObjectInfos splitToBuckets(const ObjectInfoPtr & object_info) const;

    const ObjectIterator iterator;
    StorageObjectStorageConfigurationPtr configuration;
    ObjectStoragePtr object_storage;
    FormatSettings format_settings;
    StorageID storage_id;
    FormatFilterInfoPtr format_filter_info;
    QueryConditionCachePtr query_condition_cache;
    const std::shared_ptr<const std::atomic<UInt64>> min_worker_protocol_version;

    std::mutex mutex;
    std::condition_variable objects_split_cv;
    std::queue<ObjectInfoPtr> pending_objects_info;
    size_t objects_being_split = 0;
    bool iterator_exhausted = false;
    const LoggerPtr log = getLogger("GlobIterator");
};


}
