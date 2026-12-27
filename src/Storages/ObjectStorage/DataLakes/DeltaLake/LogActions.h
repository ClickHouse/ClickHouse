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
class ColumnVariant;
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

/// The columns to read the requested kinds of actions: a column of the type `Tuple` for every kind. Every row of a file
/// of the log is one action: the columns of the other kinds have NULLs and empty values in it.
/// Only the fields which the reading of a table needs are in the tuples.
///
/// A column of lists or of maps has no NULLs, so an action without such a field is read as an action with an empty one.
/// To tell them apart, `partitionColumns` and `configuration` of the `metaData` action and `readerFeatures` and
/// `writerFeatures` of the `protocol` action of a file in JSON have the type `Variant` with the only alternative:
/// it is NULL for an action without the field. A file in Parquet is not read into a `Variant`: instead, the reader
/// checks that the schema of a checkpoint in Parquet has the fields of the `metaData` action.
///
/// `partitionValues` of a data file are not read this way: a `Variant` is read from JSON slower (the replay of a commit
/// takes about 10% more time), and a data file without `partitionValues` is read as a data file with empty
/// `partitionValues`, which is a correct action: all of its partition columns are NULL.
class ActionsHeader
{
public:
    explicit ActionsHeader(const ActionsToRead & actions);

    [[nodiscard]] const DB::Block & get(const LogFile & file) const { return file.is_json ? json : parquet; }

private:
    DB::Block json;
    DB::Block parquet;
};

/// Reads the actions of a commit (newline-delimited JSON) or of a checkpoint (Parquet or newline-delimited JSON)
/// with the input formats of ClickHouse.
class ActionsReader
{
public:
    ActionsReader(
        const LogFile & file,
        const ActionsHeader & header,
        const DB::ObjectStoragePtr & object_storage,
        const DB::ContextPtr & context,
        const LoggerPtr & log);

    ~ActionsReader();

    /// Returns false when there are no more actions. The actions of a commit are read in their order in the file.
    bool pull(DB::Block & block);

    /// Whether the file has the column of the list `readerFeatures` / `writerFeatures` of the `protocol` action.
    /// A checkpoint in Parquet is read with `allow_missing_columns`, so a missing list is read as an empty one, but
    /// a table with the reader version 3 or the writer version 7 must have it (see `Protocol::validate`).
    [[nodiscard]] bool hasProtocolReaderFeatures() const { return has_protocol_reader_features; }
    [[nodiscard]] bool hasProtocolWriterFeatures() const { return has_protocol_writer_features; }

private:
    bool has_protocol_reader_features = true;
    bool has_protocol_writer_features = true;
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

/// A column of the type `Map(String, Nullable(String))`, or of the type `Variant` of it (see `ActionsHeader`).
class StringMapColumn
{
public:
    StringMapColumn() = default;
    /// `action` and `field` are the names of the map for the messages of the exceptions.
    /// With `allow_null_values` = false, `get` throws if the map has a NULL value.
    StringMapColumn(DB::ColumnPtr column_, std::string_view action_, std::string_view field_, bool allow_null_values_);

    /// Whether the action has the map. Always true for a column which is not a `Variant`.
    [[nodiscard]] bool has(size_t row) const;
    /// The values of the keys, without the keys with NULL values (if they are allowed).
    [[nodiscard]] std::vector<std::pair<std::string, std::string>> get(size_t row) const;
    [[nodiscard]] bool isEmpty(size_t row) const;

private:
    DB::ColumnPtr column;
    const DB::ColumnVariant * variant = nullptr;
    const DB::IColumn * offsets = nullptr;
    const DB::IColumn * keys = nullptr;
    const DB::IColumn * values = nullptr;
    std::string_view action;
    std::string_view field;
    bool allow_null_values = true;
};

/// A column of the type `Array(Nullable(String))`, or of the type `Variant` of it (see `ActionsHeader`).
class StringArrayColumn
{
public:
    StringArrayColumn() = default;
    /// `action` and `field` are the names of the list for the messages of the exceptions.
    /// `in_file_` is false when the file has no column of the list: then no action has it.
    StringArrayColumn(DB::ColumnPtr column_, std::string_view action_, std::string_view field_, bool in_file_ = true);

    /// Whether the action has the list. Always true for a column which is not a `Variant` and is in the file.
    [[nodiscard]] bool has(size_t row) const;
    /// Throws if the list has a NULL element: none of the lists of the log may have them.
    [[nodiscard]] std::vector<std::string> get(size_t row) const;
    [[nodiscard]] bool isEmpty(size_t row) const;

private:
    DB::ColumnPtr column;
    std::string_view action;
    std::string_view field;
    bool in_file = true;
    const DB::ColumnVariant * variant = nullptr;
    const DB::IColumn * offsets = nullptr;
    const DB::IColumn * values = nullptr;
};

struct DeletionVectorColumns
{
    DeletionVectorColumns() = default;
    DeletionVectorColumns(const DB::ColumnPtr & tuple, const DB::DataTypePtr & type);

    /// Throws if the deletion vector does not have a mandatory field.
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
///
/// `has` also throws for an action without another mandatory field which the reader uses: a table whose metadata
/// has no `partitionColumns` must not be read as a table without partition columns, and a data file without `size`
/// must not be counted as a file without bytes. The mandatory fields which the reader does not use are not checked,
/// e.g. `dataChange` of the data files of a snapshot: only the change data feed needs it, and checks it.

struct AddColumns
{
    explicit AddColumns(const DB::Block & block);

    [[nodiscard]] bool has(size_t row) const;
    /// An action with `dataChange` = false only rearranges the data, e.g. when the data files are compacted.
    /// Throws if the action has no `dataChange`.
    [[nodiscard]] bool isDataChange(size_t row) const;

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
    /// Throws if the action has no `dataChange`.
    [[nodiscard]] bool isDataChange(size_t row) const;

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
    [[nodiscard]] bool has(size_t row) const;

    OptionalStringColumn id;
    OptionalStringColumn schema_string;
    StringArrayColumn partition_columns;
    StringMapColumn configuration;
};

struct ProtocolColumns
{
    ProtocolColumns(const DB::Block & block, const ActionsReader & reader);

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
