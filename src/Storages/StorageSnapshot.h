#pragma once
#include <Interpreters/Context_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/VirtualColumnsDescription.h>

namespace DB
{

class ICompressionCodec;
struct StorageID;

using CompressionCodecPtr = std::shared_ptr<ICompressionCodec>;

struct StorageInMemoryMetadata;
struct SerializationSubstreamPath;
using StorageMetadataPtr = std::shared_ptr<const StorageInMemoryMetadata>;

/// Snapshot of storage that fixes set columns that can be read in query.
/// There are 2 sources of columns: regular columns from metadata and virtual columns.
/// `EPHEMERAL` columns are excluded: they are insert-only.
struct StorageSnapshot
{
    const IStorage & storage;
    const StorageMetadataPtr metadata;

    /// Additional data, on which set of columns may depend.
    /// E.g. data parts in MergeTree, list of blocks in Memory, etc.
    struct Data
    {
        virtual ~Data() = default;
    };
    using DataPtr = std::shared_ptr<const Data>;
    const DataPtr data;

    StorageSnapshot(
        const IStorage & storage_,
        StorageMetadataPtr metadata_);

    StorageSnapshot(
        const IStorage & storage_,
        StorageMetadataPtr metadata_,
        DataPtr data_);

    [[nodiscard]] std::shared_ptr<StorageSnapshot> clone(DataPtr data_) const;
    [[nodiscard]] std::shared_ptr<StorageSnapshot> clone(StorageMetadataPtr metadata_, DataPtr data_) const;

    /// Returns an equivalent snapshot that additionally owns `holder`, whose referent must be `storage`.
    /// Ownership is what keeps that storage alive: DatabaseCatalog::getTablesToDrop treats a dropped
    /// table as unused as soon as its only remaining shared_ptr is the catalog's own.
    [[nodiscard]] std::shared_ptr<StorageSnapshot> withStorageHolder(ConstStoragePtr holder) const;

    /// Get columns description
    [[nodiscard]] ColumnsDescription getAllColumnsDescription() const;

    /// Get all available columns with types according to options.
    [[nodiscard]] NamesAndTypesList getColumns(const GetColumnsOptions & options) const;

    /// Get columns with types according to options only for requested names.
    [[nodiscard]] NamesAndTypesList getColumnsByNames(const GetColumnsOptions & options, const Names & names) const;

    /// Get column with type according to options for requested name.
    [[nodiscard]] std::optional<NameAndTypePair> tryGetColumn(const GetColumnsOptions & options, const String & column_name) const;
    [[nodiscard]] NameAndTypePair getColumn(const GetColumnsOptions & options, const String & column_name) const;

    /// See `ColumnsDescription::getColumnNamesForSelectAccessCheck`.
    [[nodiscard]] Names getColumnNamesForSelectAccessCheck(const Names & column_names, const ContextPtr & context, const StorageID & table_id) const;

    /// The same for a read of this table by the column names of another table, such as a `Buffer`, a view or an `Alias` over it.
    /// A stored subcolumn is read before an `ALIAS` column, or a subcolumn of one, of the same name, so its column is checked too. The name
    /// itself is still checked, because an old part can store a column of that name, and a `Merge` table returns the `ALIAS` column.
    [[nodiscard]] Names getColumnNamesForSelectAccessCheckOfForwardedRead(const Names & column_names, const ContextPtr & context, const StorageID & table_id) const;

    /// A column of the table, including a subcolumn, or a virtual column, as `getSampleBlockForColumns` looks it up.
    [[nodiscard]] std::optional<NameAndTypePair> tryGetSampleColumn(const String & column_name) const;

    /// Block with ordinary + materialized + aliases + virtuals + subcolumns.
    [[nodiscard]] Block getSampleBlockForColumns(const Names & column_names) const;

    [[nodiscard]] ColumnsDescription getDescriptionForColumns(const Names & column_names) const;

    /// Verify that all the requested names are in the table and are set correctly:
    /// list of names is not empty and the names do not repeat.
    /// The error lists the table's columns only with `list_columns_in_error`.
    void check(const Names & column_names, bool list_columns_in_error = true) const;

    /// Get default expression for a column.
    /// Takes into account physical and virtual columns.
    [[nodiscard]] std::optional<ColumnDefault> getDefault(const String & column_name) const;

private:
    /// Empty on almost every snapshot: one that is consumed inside the scope of an owning
    /// StoragePtr must not delay the drop of its table.
    ConstStoragePtr storage_holder;
};

using StorageSnapshotPtr = std::shared_ptr<StorageSnapshot>;

/// true if the target subcolumn sits inside the source column, judged by substream paths
bool subcolumnDescendsFromColumn(
    const StorageSnapshotPtr & storage_snapshot,
    const String & source_column_name,
    const NameAndTypePair & target,
    const SerializationSubstreamPath & target_path);

/// path of the subcolumn the name resolves to, if it has the expected type and belongs to the source column
std::optional<SerializationSubstreamPath> tryGetPathOfSubcolumnOfColumn(
    const StorageSnapshotPtr & storage_snapshot,
    const String & source_column_name,
    const String & subcolumn_name,
    const DataTypePtr & expected_type);

}
