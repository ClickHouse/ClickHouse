#pragma once

#include "config.h"

#if USE_PARQUET && USE_DELTA_KERNEL_RS

#include <Columns/IColumn.h>
#include <Core/Block.h>
#include <Core/Types.h>
#include <Common/Logger.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/DeletionVector.h>
#include <Storages/ObjectStorage/DataLakes/DeltaLake/LogSegment.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>

#include <memory>
#include <optional>
#include <string_view>
#include <vector>

namespace DB
{
class PullingPipelineExecutor;
class QueryPipeline;
class ReadBufferFromFileBase;
}

namespace DeltaLake
{

/// The kinds of the actions to read from a file of the transaction log
/// (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#actions).
struct ActionsToRead
{
    bool add = false;
    bool remove = false;
    bool cdc = false;
    bool metadata = false;
    bool protocol = false;
    bool commit_info = false;
    /// The references of a V2 checkpoint to the files with its `add` and `remove` actions.
    bool sidecar = false;
};

/// A block with a column of the type `Tuple` for every requested kind of actions. Every row of a file
/// of the log is one action: the columns of the other kinds have NULLs and empty values in it.
/// Only the fields which the reading of a table needs are in the tuples.
DB::Block getActionsHeader(const ActionsToRead & actions);

/// Reads the actions of a commit (newline-delimited JSON) or of a checkpoint (Parquet or newline-delimited JSON)
/// with the input formats of ClickHouse.
class ActionsReader
{
public:
    ActionsReader(
        const LogFile & file,
        const DB::Block & header,
        const DB::ObjectStoragePtr & object_storage,
        const DB::ContextPtr & context,
        const LoggerPtr & log);

    ~ActionsReader();

    /// Returns false when there are no more actions. The actions of a commit are read in their order in the file.
    bool pull(DB::Block & block);

private:
    std::unique_ptr<DB::ReadBufferFromFileBase> buf;
    std::unique_ptr<DB::QueryPipeline> pipeline;
    std::unique_ptr<DB::PullingPipelineExecutor> executor;
};

/// Views over the columns of a block of actions. They keep the columns alive.

class OptionalStringColumn
{
public:
    OptionalStringColumn() = default;
    explicit OptionalStringColumn(DB::ColumnPtr column_);

    [[nodiscard]] bool has(size_t row) const;
    [[nodiscard]] std::string_view get(size_t row) const;
    [[nodiscard]] std::optional<std::string> getOptional(size_t row) const;

private:
    DB::ColumnPtr column;
    const DB::IColumn * nested = nullptr;
};

class OptionalIntColumn
{
public:
    OptionalIntColumn() = default;
    explicit OptionalIntColumn(DB::ColumnPtr column_);

    [[nodiscard]] bool has(size_t row) const;
    [[nodiscard]] Int64 get(size_t row) const;
    [[nodiscard]] std::optional<Int64> getOptional(size_t row) const;

private:
    DB::ColumnPtr column;
    const DB::IColumn * nested = nullptr;
};

/// A column of the type `Map(String, Nullable(String))`.
class StringMapColumn
{
public:
    StringMapColumn() = default;
    explicit StringMapColumn(DB::ColumnPtr column_);

    /// The values of the keys, without the keys with NULL values.
    [[nodiscard]] std::vector<std::pair<std::string, std::string>> get(size_t row) const;
    [[nodiscard]] bool isEmpty(size_t row) const;

private:
    DB::ColumnPtr column;
    const DB::IColumn * offsets = nullptr;
    const DB::IColumn * keys = nullptr;
    const DB::IColumn * values = nullptr;
};

/// A column of the type `Array(Nullable(String))`.
class StringArrayColumn
{
public:
    StringArrayColumn() = default;
    explicit StringArrayColumn(DB::ColumnPtr column_);

    /// Without NULLs.
    [[nodiscard]] std::vector<std::string> get(size_t row) const;
    [[nodiscard]] bool isEmpty(size_t row) const;

private:
    DB::ColumnPtr column;
    const DB::IColumn * offsets = nullptr;
    const DB::IColumn * values = nullptr;
};

struct DeletionVectorColumns
{
    DeletionVectorColumns() = default;
    DeletionVectorColumns(const DB::ColumnPtr & tuple, const DB::DataTypePtr & type);

    [[nodiscard]] std::optional<DeletionVectorDescriptor> get(size_t row) const;
    /// Whether the row has any field of a deletion vector.
    [[nodiscard]] bool hasAny(size_t row) const;

    OptionalStringColumn storage_type;
    OptionalStringColumn path_or_inline_dv;
    OptionalIntColumn offset;
    OptionalIntColumn size_in_bytes;
    OptionalIntColumn cardinality;
};

/// A row has an `add` action if its `path` is not NULL, and so on for the other kinds of actions.
/// The formats fill the fields which an action does not have with NULLs, so an action without its mandatory field
/// looks like no action. `has` throws for a row which has other fields of an action without the mandatory one:
/// a broken log must not be read as a log without this action.

struct AddColumns
{
    explicit AddColumns(const DB::Block & block);

    [[nodiscard]] bool has(size_t row) const;

    OptionalStringColumn path;
    StringMapColumn partition_values;
    OptionalIntColumn size;
    OptionalIntColumn data_change;
    /// The statistics of the data file in JSON.
    OptionalStringColumn stats;
    DeletionVectorColumns deletion_vector;
};

struct RemoveColumns
{
    explicit RemoveColumns(const DB::Block & block);

    [[nodiscard]] bool has(size_t row) const;

    OptionalStringColumn path;
    OptionalIntColumn data_change;
    StringMapColumn partition_values;
    OptionalIntColumn size;
    DeletionVectorColumns deletion_vector;
};

struct CDCColumns
{
    explicit CDCColumns(const DB::Block & block);

    [[nodiscard]] bool has(size_t row) const;

    OptionalStringColumn path;
    StringMapColumn partition_values;
    OptionalIntColumn size;
};

struct MetadataColumns
{
    explicit MetadataColumns(const DB::Block & block);

    /// The schema is checked when it is parsed.
    [[nodiscard]] bool has(size_t row) const
    {
        return id.has(row) || schema_string.has(row) || !partition_columns.isEmpty(row) || !configuration.isEmpty(row);
    }

    OptionalStringColumn id;
    OptionalStringColumn schema_string;
    StringArrayColumn partition_columns;
    StringMapColumn configuration;
};

struct ProtocolColumns
{
    explicit ProtocolColumns(const DB::Block & block);

    [[nodiscard]] bool has(size_t row) const;

    OptionalIntColumn min_reader_version;
    OptionalIntColumn min_writer_version;
    StringArrayColumn reader_features;
    StringArrayColumn writer_features;
};

struct CommitInfoColumns
{
    explicit CommitInfoColumns(const DB::Block & block);

    OptionalIntColumn in_commit_timestamp;
};

struct SidecarColumns
{
    explicit SidecarColumns(const DB::Block & block);

    [[nodiscard]] bool has(size_t row) const;

    OptionalStringColumn path;
    OptionalIntColumn size_in_bytes;
};

}

#endif
