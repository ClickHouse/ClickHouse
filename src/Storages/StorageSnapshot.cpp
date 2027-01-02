#include <Storages/StorageSnapshot.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/IStorage.h>

#include <Compression/CompressionFactory.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Compression/ICompressionCodec.h>

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/quoteString.h>

#include <Common/AbslFlatHashSet.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_FOUND_COLUMN_IN_BLOCK;
    extern const int EMPTY_LIST_OF_COLUMNS_QUERIED;
    extern const int NO_SUCH_COLUMN_IN_TABLE;
    extern const int COLUMN_QUERIED_MORE_THAN_ONCE;
}

StorageSnapshot::StorageSnapshot(
    const IStorage & storage_,
    StorageMetadataPtr metadata_)
    : storage(storage_)
    , metadata(std::move(metadata_))
{
}

StorageSnapshot::StorageSnapshot(
    const IStorage & storage_,
    StorageMetadataPtr metadata_,
    DataPtr data_)
    : storage(storage_)
    , metadata(std::move(metadata_))
    , data(std::move(data_))
{
}

std::shared_ptr<StorageSnapshot> StorageSnapshot::clone(DataPtr data_) const
{
    auto res = std::make_shared<StorageSnapshot>(storage, metadata, std::move(data_));
    res->storage_holder = storage_holder;
    return res;
}

std::shared_ptr<StorageSnapshot> StorageSnapshot::clone(StorageMetadataPtr metadata_, DataPtr data_) const
{
    auto res = std::make_shared<StorageSnapshot>(storage, std::move(metadata_), std::move(data_));
    res->storage_holder = storage_holder;
    return res;
}

std::shared_ptr<StorageSnapshot> StorageSnapshot::withStorageHolder(ConstStoragePtr holder) const
{
    /// Returning a new snapshot rather than installing the holder in place: a snapshot can be shared
    /// between call sites within one query (the query metadata cache and the pinned snapshot of
    /// `CREATE MATERIALIZED VIEW ... POPULATE` both hand the same object to several readers).
    auto res = std::make_shared<StorageSnapshot>(storage, metadata, data);
    if (storage_holder)
    {
        /// An alias chain resolves innermost-first, so an existing holder already owns the storage this
        /// snapshot references, while `holder` is only an intermediate alias on the way to it.
        res->storage_holder = storage_holder;
    }
    else
    {
        chassert(holder && holder.get() == &storage);
        res->storage_holder = std::move(holder);
    }
    return res;
}

ColumnsDescription StorageSnapshot::getAllColumnsDescription() const
{
    auto get_column_options = GetColumnsOptions(GetColumnsOptions::All).withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);
    auto column_names_and_types = getColumns(get_column_options);

    return ColumnsDescription{column_names_and_types};
}

static GetColumnsOptions withoutEphemeral(GetColumnsOptions options)
{
    options.kind = static_cast<GetColumnsOptions::Kind>(options.kind & ~GetColumnsOptions::Ephemeral);
    return options;
}

NamesAndTypesList StorageSnapshot::getColumns(const GetColumnsOptions & options) const
{
    auto all_columns = metadata->getColumns().get(withoutEphemeral(options));

    if (options.virtuals_kind == VirtualsKind::None || metadata->virtuals.empty())
        return all_columns;

    /// Iterate virtuals directly: skip the `Block` round-trip in `getSampleBlock` and
    /// the throwaway `NameSet` over every column of the table. There are typically a
    /// handful of virtuals and many regular columns, so a linear `find` per virtual is
    /// cheaper than hashing all regular columns up front.
    auto virtuals_list = metadata->virtuals.getNamesAndTypes(options.virtuals_kind, options.virtuals_place);
    for (const auto & virtual_column : virtuals_list)
    {
        bool already_present = false;
        for (const auto & existing : all_columns)
        {
            if (existing.name == virtual_column.name)
            {
                already_present = true;
                break;
            }
        }
        if (!already_present)
            all_columns.push_back(virtual_column);
    }

    return all_columns;
}

NamesAndTypesList StorageSnapshot::getColumnsByNames(const GetColumnsOptions & options, const Names & names) const
{
    NamesAndTypesList res;
    for (const auto & name : names)
        res.push_back(getColumn(options, name));
    return res;
}

std::optional<NameAndTypePair> StorageSnapshot::tryGetColumn(const GetColumnsOptions & options, const String & column_name) const
{
    const auto & columns = metadata->getColumns();
    if (auto column = columns.tryGetColumn(withoutEphemeral(options), column_name))
        return column;

    if (options.virtuals_kind != VirtualsKind::None)
    {
        auto virtual_column = metadata->virtuals.tryGet(column_name, options.virtuals_kind, options.virtuals_place);
        if (virtual_column)
            return NameAndTypePair{virtual_column->name, virtual_column->type};
    }

    return {};
}

NameAndTypePair StorageSnapshot::getColumn(const GetColumnsOptions & options, const String & column_name) const
{
    auto column = tryGetColumn(options, column_name);
    if (!column)
        throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE, "There is no column {} in table", column_name);

    return *column;
}

Names StorageSnapshot::getColumnNamesForSelectAccessCheck(const Names & column_names, const ContextPtr & context, const StorageID & table_id) const
{
    return metadata->getColumns().getColumnNamesForSelectAccessCheck(column_names, context, table_id);
}

Names StorageSnapshot::getColumnNamesForSelectAccessCheckOfForwardedRead(const Names & column_names, const ContextPtr & context, const StorageID & table_id) const
{
    const auto & columns = metadata->getColumns();
    Names names_to_check = column_names;
    for (const auto & name : column_names)
    {
        auto column_to_read = tryGetSampleColumn(name);
        if (!column_to_read || !column_to_read->isSubcolumn())
            continue;

        /// The column that the check of the name itself authorizes.
        auto named_column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndAliases, name);
        if (!named_column || named_column->getNameInStorage() != column_to_read->getNameInStorage())
            names_to_check.push_back(column_to_read->getNameInStorage());
    }
    return getColumnNamesForSelectAccessCheck(names_to_check, context, table_id);
}

std::optional<NameAndTypePair> StorageSnapshot::tryGetSampleColumn(const String & column_name) const
{
    /// A storage reads a stored subcolumn, not an `ALIAS` column of the same name.
    if (auto column = metadata->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name))
        return column;

    if (auto column = metadata->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysicalAndAliases, column_name))
        return column;

    /// Virtual columns are looked up after ordinary ones, because a user can override them.
    if (auto virtual_column = metadata->virtuals.tryGet(column_name, VirtualsKind::All, VirtualsMaterializationPlace::All))
        return NameAndTypePair{column_name, virtual_column->type};

    return {};
}

Block StorageSnapshot::getSampleBlockForColumns(const Names & column_names) const
{
    Block res;

    for (const auto & column_name : column_names)
    {
        auto column = tryGetSampleColumn(column_name);
        if (!column)
            throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK,
                "Column {} not found in table {}", backQuote(column_name), storage.getStorageID().getNameForLogs());

        res.insert({column->type->createColumn(), column->type, column_name});
    }
    return res;
}

ColumnsDescription StorageSnapshot::getDescriptionForColumns(const Names & column_names) const
{
    ColumnsDescription res;
    const auto & columns = metadata->getColumns();

    /// In the table's order: a default that names a Nested prefix is resolved in it.
    UnorderedSetWithMemoryTracking<String> requested(column_names.begin(), column_names.end());
    for (const auto & column : columns)
        if (requested.contains(column.name) && column.default_desc.kind != ColumnDefaultKind::Ephemeral)
            res.add(column, "", false, false);

    for (const auto & name : column_names)
    {
        if (res.has(name))
            continue;

        auto column = columns.tryGetColumnOrSubcolumnDescription(GetColumnsOptions::AllPhysicalAndAliases, name);
        if (column)
        {
            res.add(*column, "", false, false);
        }
        else if (auto virtual_column = metadata->virtuals.tryGet(name, VirtualsKind::All, VirtualsMaterializationPlace::All))
        {
            /// Virtual columns must be appended after ordinary, because user can
            /// override them.
            res.add({name, virtual_column->type});
        }
        else
        {
            throw Exception(ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK,
                            "Column {} not found in table {}", backQuote(name), storage.getStorageID().getNameForLogs());
        }
    }

    return res;
}

void StorageSnapshot::check(const Names & column_names, bool list_columns_in_error) const
{
    const auto & columns = metadata->getColumns();
    auto options = GetColumnsOptions(GetColumnsOptions::AllPhysical).withSubcolumns();
    auto list_of_columns = [&]
    {
        return list_columns_in_error ? fmt::format(". There are columns: {}", listOfColumns(columns.get(options))) : String{};
    };

    if (column_names.empty())
        throw Exception(ErrorCodes::EMPTY_LIST_OF_COLUMNS_QUERIED, "Empty list of columns queried{}", list_of_columns());

    AbslFlatHashSet<std::string_view> unique_names;
    unique_names.reserve(column_names.size());

    for (const auto & name : column_names)
    {
        /// `EPHEMERAL` columns are not readable, so a name of one means the subcolumn of the same name, if any.
        bool has_column = columns.hasColumnOrSubcolumn(GetColumnsOptions::AllPhysical, name) || metadata->virtuals.has(name);

        if (!has_column)
            throw Exception(ErrorCodes::NO_SUCH_COLUMN_IN_TABLE,
                "There is no column with name {} in table {}{}",
                backQuote(name), storage.getStorageID().getNameForLogs(), list_of_columns());

        if (!unique_names.insert(name).second)
            throw Exception(ErrorCodes::COLUMN_QUERIED_MORE_THAN_ONCE, "Column {} queried more than once", name);
    }
}

std::optional<ColumnDefault> StorageSnapshot::getDefault(const String & column_name) const
{
    /// The default of an `EPHEMERAL` column is not the default of a stored subcolumn of the same name, which is read instead.
    /// Without such a subcolumn the name means the `EPHEMERAL` column, which a stored `DEFAULT` may depend on: the default of
    /// a column missing in a part is evaluated from it, so its own dependencies must be read too.
    const auto & columns = metadata->getColumns();
    if (auto column_default = columns.getDefault(column_name))
    {
        if (column_default->kind != ColumnDefaultKind::Ephemeral || !columns.hasSubcolumn(GetColumnsOptions::AllPhysicalAndAliases, column_name))
            return column_default;
    }

    return metadata->virtuals.getDefault(column_name);
}

/// Two substreams are the same step only if they are the same kind AND name the same element: `type`
/// alone cannot tell ``TupleElement(j)`` from ``TupleElement(`j.m`)``, nor one JSON path from another.
static bool isSameSubstream(const ISerialization::Substream & lhs, const ISerialization::Substream & rhs)
{
    return lhs.type == rhs.type && lhs.name_of_substream == rhs.name_of_substream
        && lhs.variant_element_name == rhs.variant_element_name
        && lhs.object_path_name == rhs.object_path_name && lhs.bucket == rhs.bucket;
}

/// A rewrite descends into the column it started from, so that column's substream path must be a proper
/// prefix of the rewritten subcolumn's: inside ``Tuple(`j.m` Map(..), j JSON(m Map(..)))`` the element and
/// the JSON path both answer to `c.j.m` and only the paths differ. A non-subcolumn sits at the root.
bool subcolumnDescendsFromColumn(
    const StorageSnapshotPtr & storage_snapshot,
    const String & source_column_name,
    const NameAndTypePair & target,
    const ISerialization::SubstreamPath & target_path)
{
    auto source = storage_snapshot->tryGetColumn(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), source_column_name);
    if (!source || source->getNameInStorage() != target.getNameInStorage())
        return false;

    ISerialization::SubstreamPath source_path;
    if (source->isSubcolumn())
    {
        auto source_info = source->getTypeInStorage()->tryGetSubcolumnInfo(source->getSubcolumnName());
        if (!source_info)
            return false;
        source_path = source_info->substreams_path;
    }

    return target_path.size() > source_path.size()
        && std::equal(source_path.begin(), source_path.end(), target_path.begin(), isSameSubstream);
}

std::optional<ISerialization::SubstreamPath> tryGetPathOfSubcolumnOfColumn(
    const StorageSnapshotPtr & storage_snapshot,
    const String & source_column_name,
    const String & subcolumn_name,
    const DataTypePtr & expected_type)
{
    auto resolved = storage_snapshot->tryGetColumn(GetColumnsOptions(GetColumnsOptions::All).withSubcolumns(), subcolumn_name);
    if (!resolved || !resolved->isSubcolumn() || !resolved->type->equals(*expected_type))
        return {};

    /// A subcolumn of an `ALIAS` column can be hidden by a stored one of the same name, which the storage reads.
    auto column_to_read = storage_snapshot->tryGetSampleColumn(subcolumn_name);
    if (!column_to_read || column_to_read->getNameInStorage() != resolved->getNameInStorage())
        return {};

    auto info = resolved->getTypeInStorage()->tryGetSubcolumnInfo(resolved->getSubcolumnName());
    if (!info || !subcolumnDescendsFromColumn(storage_snapshot, source_column_name, *resolved, info->substreams_path))
        return {};

    return std::move(info->substreams_path);
}

}
