#pragma once

#include "config.h"

#if USE_AVRO

#include <Columns/IColumn_fwd.h>
#include <Core/Block_fwd.h>
#include <DataTypes/IDataType_fwd.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/Formats/Impl/Puffin/PuffinThetaSketch.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>

#include <future>
#include <map>
#include <unordered_set>

namespace DataLake
{
class ICatalog;
}

namespace DB
{

class FileNamesGenerator;
class ReadBufferFromFileBase;
struct IcebergStatisticsNdvPendingWrite;

/// Theta sketches of the distinct values of the written columns, published per snapshot as the
/// `apache-datasketches-theta-v1` blobs of an Iceberg Puffin statistics file.
class IcebergColumnSketches
{
public:
    /// Sketches the columns of `header` whose type has an Iceberg single-value serialization.
    IcebergColumnSketches(const Block & header, const Poco::JSON::Array::Ptr & schema_fields);
    ~IcebergColumnSketches();

    /// The field id of the column `name` in `schema_fields`, nothing if its type `type` has no theta sketch.
    static std::optional<Int32>
    sketchedFieldId(const String & name, const DataTypePtr & type, const Poco::JSON::Array::Ptr & schema_fields);

    /// `columns` start with the columns of the header, in its order.
    void update(const Columns & columns);

    /// The serialized compact sketch of each column by field id, or nothing if an update failed.
    using Finished = std::optional<std::map<Int32, String>>;
    Finished finish();

private:
    struct ColumnSketch;

    std::vector<ColumnSketch> sketches;
    bool failed = false;
    /// Declared after `sketches`, so its destructor waits for the tasks updating them first.
    ThreadPoolCallbackRunnerLocal<void> runner;
};

using SketchByFieldId = std::map<Int32, PuffinColumnThetaSketch::Serialized>;

/// The NDV statistics file of a snapshot in the table metadata.
class SnapshotStatisticsNdv
{
public:
    struct ParentSketches;

    SnapshotStatisticsNdv(
        const Poco::JSON::Object::Ptr & metadata_,
        const Poco::JSON::Object::Ptr & snapshot_,
        const Iceberg::IcebergPathResolver & resolver_,
        ObjectStoragePtr object_storage_,
        ContextPtr context_);

    [[nodiscard]] static bool canReadParentSketches(const Poco::JSON::Object::Ptr & metadata, Int64 parent_snapshot_id);
    [[nodiscard]] std::optional<ParentSketches> readParentSketches() const;
    void write(
        const SketchByFieldId & sketches,
        const Iceberg::IcebergPathFromMetadata & path,
        Int64 replaced_snapshot_id,
        const std::vector<Int32> & exact_field_ids = {},
        IcebergStatisticsNdvPendingWrite * pending_write = nullptr);
    [[nodiscard]] bool hasExactSketches(const std::vector<Int32> & field_ids) const;
    [[nodiscard]] std::map<Int32, String> readExactSketches(const std::vector<Int32> & field_ids) const;

private:
    [[nodiscard]] std::unique_ptr<ReadBufferFromFileBase> openStatisticsFile(const Poco::JSON::Object::Ptr & entry) const;
    [[nodiscard]] std::unordered_set<Int32>
    entrySketchFields(const Poco::JSON::Object::Ptr & entry, Int64 snapshot_id, bool exact_only = false) const;

    Poco::JSON::Object::Ptr metadata;
    Poco::JSON::Object::Ptr snapshot;
    const Iceberg::IcebergPathResolver & resolver;
    ObjectStoragePtr object_storage;
    ContextPtr context;
};

/// Whether a commit writes statistics: `iceberg_write_table_statistics_ndv` is on. Throws if a transactional catalog commits it.
bool shouldWriteIcebergTableStatisticsNdv(const ContextPtr & context, const std::shared_ptr<DataLake::ICatalog> & catalog);

/// Whether a commit on the current snapshot of `metadata` can write statistics: the snapshot has no rows or has a statistics
/// entry. If not, the commit writes none, and its writer skips sketching its rows. Never throws.
bool canWriteIcebergTableStatisticsNdvOnCurrentSnapshot(const Poco::JSON::Object::Ptr & metadata);

/// The write of a statistics file running while the commit writes its manifests. Its entry is in the metadata already.
struct IcebergStatisticsNdvPendingWrite
{
    std::future<void> future;
    String path_in_storage;
    ObjectStoragePtr object_storage;
    Poco::JSON::Object::Ptr metadata;
    /// The `statistics` of the metadata before the entry was registered, restored if the write fails.
    Poco::JSON::Array::Ptr statistics_before;

    /// Waits for the file. If it failed, restores the `statistics` of the metadata and removes the file. Never throws.
    void wait();
};

/// Writes the Puffin statistics file of `snapshot` and registers it in `metadata`: `column_sketches`, unioned with the
/// parent snapshot's sketches if `union_with_parent`, or the parent's sketches without `column_sketches` (a commit that
/// writes no rows). With `union_with_parent`, the new entry replaces the parent snapshot's. Writes nothing if the parent
/// is used and has rows but no usable sketches (none, or of an unknown schema). Never throws. Returns the storage path
/// of the written file, to remove if the commit fails.
std::optional<String> writeIcebergTableStatisticsNdv(
    IcebergColumnSketches * column_sketches,
    bool union_with_parent,
    Poco::JSON::Object::Ptr metadata,
    const Poco::JSON::Object::Ptr & snapshot,
    FileNamesGenerator & generator,
    const Iceberg::IcebergPathResolver & resolver,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context);

/// The same for a commit of several writers with the sketches `column_sketches` each, unioned.
/// Writes nothing if one of them is nothing. With `pending_write`, writes the file on the IO pool, and the caller waits for it
/// before committing the metadata.
std::optional<String> writeIcebergTableStatisticsNdv(
    const VectorWithMemoryTracking<IcebergColumnSketches::Finished> & column_sketches,
    bool union_with_parent,
    Poco::JSON::Object::Ptr metadata,
    const Poco::JSON::Object::Ptr & snapshot,
    FileNamesGenerator & generator,
    const Iceberg::IcebergPathResolver & resolver,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context,
    IcebergStatisticsNdvPendingWrite * pending_write);

/// The union of the sketches of each field, nothing if one of `column_sketches` is nothing.
IcebergColumnSketches::Finished unionSketchesByField(const VectorWithMemoryTracking<IcebergColumnSketches::Finished> & column_sketches);

}

#endif
