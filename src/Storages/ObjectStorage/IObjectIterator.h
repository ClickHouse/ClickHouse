#pragma once
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Storages/ObjectStorage/StorageObjectStorageConfiguration.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <Interpreters/StorageID.h>
#include <Formats/FormatFilterInfo.h>
#include <IO/Progress.h>
#include <Common/Logger.h>
#include <Common/Macros.h>
#include <Formats/FormatSettings.h>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

struct FileBucketInfo;
using FileBucketInfoPtr = std::shared_ptr<FileBucketInfo>;

struct ObjectInfo
{
    RelativePathWithMetadata relative_path_with_metadata;
    std::optional<DataLakeObjectMetadata> data_lake_metadata;

    ObjectInfo() = default;

    explicit ObjectInfo(const String & relative_path_)
        : relative_path_with_metadata(RelativePathWithMetadata(relative_path_))
    {
    }
    explicit ObjectInfo(RelativePathWithMetadata relative_path_with_metadata_)
        : relative_path_with_metadata(relative_path_with_metadata_)
    {
    }

    ObjectInfo(const ObjectInfo & other) = default;

    virtual ~ObjectInfo() = default;

    virtual std::string getFileName() const { return relative_path_with_metadata.getFileName(); }
    virtual std::string getPath() const { return relative_path_with_metadata.relative_path; }
    virtual bool isArchive() const { return false; }
    virtual std::string getPathToArchive() const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not an archive"); }
    virtual size_t fileSizeInArchive() const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Not an archive"); }
    virtual std::string getPathOrPathToArchiveIfArchive() const;
    virtual std::optional<std::string> getFileFormat() const { return std::nullopt; }

    virtual std::optional<size_t> getFileSizeHint() const { return std::nullopt; }

    std::optional<ObjectMetadata> getObjectMetadata() const { return relative_path_with_metadata.metadata; }
    void setObjectMetadata(const ObjectMetadata & metadata) { relative_path_with_metadata.metadata = metadata; }

    FileBucketInfoPtr file_bucket_info;
    /// `file_bucket_info` only leaves out the row groups that the query condition cache proved to have
    /// no match, so the object is still read by a single reader.
    bool file_bucket_info_from_query_condition_cache = false;

    /// Lazy materialization: if set, read only these rows of the file.
    /// Sorted absolute row indexes within the file, see FormatFilterInfo::rows_to_read.
    std::shared_ptr<const PaddedPODArray<UInt64>> rows_to_read;

    String getIdentifier(bool include_file_bucket_info = true) const;
    String getIdentifierForPath(const String & path, bool include_file_bucket_info = true) const;
};

using ObjectInfoPtr = std::shared_ptr<ObjectInfo>;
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
    virtual std::optional<UInt64> getSnapshotVersion() const { return std::nullopt; }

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
        const std::string & object_namespace_,
        const ContextPtr & context_,
        std::function<void(FileProgress)> file_progress_callback_ = {});

    ObjectInfoPtr next(size_t) override;
    size_t estimatedKeysCount() override { return iterator->estimatedKeysCount(); }
    std::optional<UInt64> getSnapshotVersion() const override { return iterator->getSnapshotVersion(); }

    void setEmitProfileEvents(bool value) override
    {
        emit_profile_events = value;
        iterator->setEmitProfileEvents(value);
    }

    bool requestScanTotals() override;
    [[nodiscard]] std::optional<ObjectIteratorScanTotals> takeScanTotals() override
    {
        /// Not the totals of `iterator` if this iterator has refused to report them: it drops objects.
        return scan_totals_requested ? iterator->takeScanTotals() : std::nullopt;
    }

private:
    const ObjectIterator iterator;
    const std::string object_namespace;
    const NamesAndTypesList virtual_columns;
    const NamesAndTypesList hive_partition_columns;
    const std::shared_ptr<ExpressionActions> filter_actions;
    const std::function<void(FileProgress)> file_progress_callback;
    /// The size of the objects is in the totals of `iterator`, see `requestScanTotals`.
    bool scan_totals_requested = false;
    LoggerPtr log = getLogger("ObjectIteratorWithPathAndFileFilter");
};

class ObjectIteratorSplitByBuckets : public IObjectIterator, private WithContext
{
public:
    ObjectIteratorSplitByBuckets(
        ObjectIterator iterator_,
        const String & format_,
        ObjectStoragePtr object_storage_,
        const ContextPtr & context_,
        const StorageID & storage_id_ = StorageID::createEmpty(),
        FormatFilterInfoPtr format_filter_info_ = nullptr);

    ObjectInfoPtr next(size_t) override;
    size_t estimatedKeysCount() override { return iterator->estimatedKeysCount(); }
    std::optional<UInt64> getSnapshotVersion() const override { return iterator->getSnapshotVersion(); }

private:
    const ObjectIterator iterator;
    String format;
    ObjectStoragePtr object_storage;
    FormatSettings format_settings;
    StorageID storage_id;
    FormatFilterInfoPtr format_filter_info;
    QueryConditionCachePtr query_condition_cache;

    std::queue<ObjectInfoPtr> pending_objects_info;
    const LoggerPtr log = getLogger("GlobIterator");
};


}
