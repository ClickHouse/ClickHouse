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

/// A rewrite descends into the column it started from, so that column's substream path must be a proper
/// prefix of the rewritten subcolumn's: inside ``Tuple(`j.m` Map(..), j JSON(m Map(..)))`` the element and
/// the JSON path both answer to `c.j.m` and only the paths differ. A non-subcolumn sits at the root.
bool subcolumnDescendsFromColumn(
    const StorageSnapshotPtr & storage_snapshot,
    const String & source_column_name,
    const NameAndTypePair & target,
    const SerializationSubstreamPath & target_path);

/// The substream path of the subcolumn that `subcolumn_name` resolves to, if that subcolumn has `expected_type` and
/// descends from `source_column_name`. The name and the type alone do not say that it is a subcolumn of that column.
std::optional<SerializationSubstreamPath> tryGetPathOfSubcolumnOfColumn(
    const StorageSnapshotPtr & storage_snapshot,
    const String & source_column_name,
    const String & subcolumn_name,
    const DataTypePtr & expected_type);

}
