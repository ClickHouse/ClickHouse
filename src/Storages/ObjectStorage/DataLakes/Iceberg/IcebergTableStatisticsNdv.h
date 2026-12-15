#pragma once

#include "config.h"

#if USE_AVRO

#include <Columns/IColumn_fwd.h>
#include <Core/Block_fwd.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/Context_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergPath.h>

#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>

#include <map>

namespace DataLake
{
class ICatalog;
}

namespace DB
{

class FileNamesGenerator;

/// Theta sketches of the distinct values of the written columns, published per snapshot as the
/// `apache-datasketches-theta-v1` blobs of an Iceberg Puffin statistics file.
class IcebergColumnSketches
{
public:
    /// Sketches the columns of `header` whose type has an Iceberg single-value serialization.
    IcebergColumnSketches(const Block & header, const Poco::JSON::Array::Ptr & schema_fields);
    ~IcebergColumnSketches();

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

/// Whether a commit writes statistics: `iceberg_write_table_statistics_ndv` is on. Throws if a transactional catalog commits it.
bool shouldWriteIcebergTableStatisticsNdv(const ContextPtr & context, const std::shared_ptr<DataLake::ICatalog> & catalog);

/// The storage paths of the statistics files of a commit.
struct IcebergStatisticsNdvFiles
{
    /// The written file, to remove if the commit fails.
    std::optional<String> written;
    /// The file of the parent snapshot's entry that the new entry replaced, to remove once the commit succeeds: set only if
    /// ClickHouse wrote it and no other entry references it.
    std::optional<String> replaced;
};

/// Writes the Puffin statistics file of `snapshot` and registers it in `metadata`: `column_sketches`, unioned with the
/// parent snapshot's sketches if `union_with_parent`, or the parent's sketches without `column_sketches` (a commit that
/// writes no rows). With `union_with_parent`, the new entry replaces the parent's if ClickHouse wrote the parent's file.
/// Writes nothing if the parent is used and has rows but no sketches. Never throws.
IcebergStatisticsNdvFiles writeIcebergTableStatisticsNdv(
    IcebergColumnSketches * column_sketches,
    bool union_with_parent,
    Poco::JSON::Object::Ptr metadata,
    const Poco::JSON::Object::Ptr & snapshot,
    FileNamesGenerator & generator,
    const Iceberg::IcebergPathResolver & resolver,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context);

/// The same for a commit of several writers with the sketches `column_sketches` each, unioned.
/// Writes nothing if one of them is nothing.
IcebergStatisticsNdvFiles writeIcebergTableStatisticsNdv(
    const VectorWithMemoryTracking<IcebergColumnSketches::Finished> & column_sketches,
    bool union_with_parent,
    Poco::JSON::Object::Ptr metadata,
    const Poco::JSON::Object::Ptr & snapshot,
    FileNamesGenerator & generator,
    const Iceberg::IcebergPathResolver & resolver,
    const ObjectStoragePtr & object_storage,
    const ContextPtr & context);

/// Removes the replaced file of `files` after the commit succeeded. Never throws.
void removeReplacedIcebergStatisticsNdvFile(const IcebergStatisticsNdvFiles & files, const ObjectStoragePtr & object_storage);

}

#endif
