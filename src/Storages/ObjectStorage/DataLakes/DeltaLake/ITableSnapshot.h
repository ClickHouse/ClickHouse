#pragma once

#include <Core/Names.h>
#include <Core/NamesAndTypes.h>
#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ObjectStorage/DataLakes/IDataLakeMetadata.h>
#include <Storages/ObjectStorage/IObjectIterator.h>
#include <Poco/JSON/Array.h>

#include <map>
#include <memory>
#include <optional>
#include <unordered_set>

namespace DB
{
class ActionsDAG;
}

namespace DeltaLake
{

struct TableStatisticsNdv
{
    struct Column
    {
        Int32 field_id = 0;
        UInt64 ndv = 0;
    };

    size_t snapshot_version = 0;
    String statistics_file;
    std::map<String, Column> columns;
};

/// A snapshot of a Delta Lake table at one version: its schema and its data files.
///
/// There are two implementations: `TableSnapshot` reads the transaction log with delta-kernel-rs,
/// and `NativeTableSnapshot` reads it with the formats and the object storages of ClickHouse.
class ITableSnapshot
{
public:
    virtual ~ITableSnapshot() = default;

    [[nodiscard]] virtual size_t getVersion() const = 0;

    /// The number of rows and bytes in the data files, if the log records them. `context` is for reading the log.
    [[nodiscard]] virtual std::optional<size_t> getTotalRows(DB::ContextPtr context) const = 0;
    [[nodiscard]] virtual std::optional<size_t> getTotalBytes(DB::ContextPtr context) const = 0;

    /// Iterates over the data files, skipping the files which cannot have rows that pass `filter_dag`.
    [[nodiscard]] virtual DB::ObjectIterator iterate(
        const DB::ActionsDAG * filter_dag,
        DB::IDataLakeMetadata::FileProgressCallback callback,
        size_t list_batch_size,
        DB::ContextPtr context) = 0;

    /// The logical schema of the table, with partition columns.
    [[nodiscard]] virtual const DB::NamesAndTypesList & getTableSchema() const = 0;
    /// Raw Delta `StructType.fields` JSON of this snapshot, preserving exact Delta types (`binary`,
    /// `timestamp_ntz`, ...) that `getTableSchema` collapses. Used for catalog registration.
    [[nodiscard]] virtual Poco::JSON::Array::Ptr getRawDeltaSchemaFields() const = 0;
    /// The columns of the data files: without partition columns, and with physical names under column mapping.
    [[nodiscard]] virtual const DB::NamesAndTypesList & getReadSchema() const = 0;
    [[nodiscard]] virtual const DB::Names & getPartitionColumns() const = 0;
    /// Logical paths of the fields to their physical paths, empty without column mapping.
    [[nodiscard]] virtual const DB::NameToNameMap & getPhysicalNamesMap() const = 0;
    [[nodiscard]] virtual const std::unordered_set<String> & getTimestampNtzPaths() const = 0;

    [[nodiscard]] virtual TableStatisticsNdv getColumnsNdv() const = 0;
};

using ITableSnapshotPtr = std::shared_ptr<ITableSnapshot>;

}
