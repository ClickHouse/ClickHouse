#include <Storages/MergeTree/projectionPartCanFillDefault.h>

#include <Common/checkStackSize.h>
#include <Common/scope_guard_safe.h>
#include <Core/Names.h>
#include <DataTypes/NestedUtils.h>
#include <Interpreters/RequiredSourceColumnsVisitor.h>
#include <Parsers/IAST.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/ProjectionsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool share_nested_offsets;
}

namespace
{

/// A missing array of a Nested structure is read as arrays of defaults sized by the offsets of an array of that
/// structure the part stores, or as empty arrays if it stores none.
bool fillsNestedArrayAlike(
    const IMergeTreeDataPart & projection_part, const IMergeTreeDataPart & parent_part, const NameAndTypePair & column)
{
    const auto & name_in_storage = column.getNameInStorage();
    auto nested_name = Nested::extractTableName(name_in_storage);
    if (nested_name == name_in_storage || !isArray(column.getTypeInStorage())
        || !(*parent_part.storage.getSettings())[MergeTreeSetting::share_nested_offsets])
        return true;

    auto stores_nested_array = [&](const IMergeTreeDataPart & part)
    {
        for (const auto & part_column : Nested::convertToSubcolumns(part.getColumns()))
            if (isArray(part_column.type) && Nested::extractTableName(part_column.name) == nested_name)
                return true;
        return false;
    };
    return stores_nested_array(projection_part) == stores_nested_array(parent_part);
}

/// The arrays the reader builds the flattened Nested structure `nested_name` from. A scalar, `ALIAS` or `EPHEMERAL`
/// column can share its prefix without being one of them.
NamesAndTypesList getNestedArrays(const ColumnsDescription & columns, const String & nested_name)
{
    auto nested_arrays = columns.getNested(nested_name);
    nested_arrays.remove_if([&](const auto & column) { return !isArray(column.type) || !columns.hasPhysical(column.name); });
    return nested_arrays;
}

bool canFillDefault(
    const IMergeTreeDataPart & projection_part,
    const IMergeTreeDataPart & parent_part,
    const ProjectionDescription & projection,
    const ColumnsDescription & parent_table_columns,
    const String & column_name,
    NameSet & resolving,
    NameSet & known_fillable)
{
    /// Incremental ALTERs can chain defaults arbitrarily deep.
    checkStackSize();

    if (known_fillable.contains(column_name))
        return true;

    /// Only a name already on the current resolution path is a cycle, so it is erased on the way out:
    /// two branches sharing a dependency (`d DEFAULT e + f`, both reading `g`) are not a cycle.
    if (!resolving.emplace(column_name).second)
        return false;
    SCOPE_EXIT({ resolving.erase(column_name); });

    /// A subcolumn has no default of its own: it is extracted from the default of its column in storage.
    auto column_in_storage = parent_table_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name);
    auto column_default = parent_table_columns.getDefault(column_in_storage ? column_in_storage->getNameInStorage() : column_name);

    if (!column_default || !column_default->expression)
    {
        if (column_in_storage && !fillsNestedArrayAlike(projection_part, parent_part, *column_in_storage))
            return false;

        known_fillable.insert(column_name);
        return true;
    }

    const auto & projection_columns = projection.metadata->getColumns();

    RequiredSourceColumnsVisitor::Data columns_context;
    RequiredSourceColumnsVisitor(columns_context).visit(column_default->expression);

    const auto required_columns = columns_context.requiredColumns();
    Names identifiers(required_columns.begin(), required_columns.end());

    for (size_t i = 0; i < identifiers.size(); ++i)
    {
        const String identifier = identifiers[i];

        /// In a default, the name of an `ALIAS` or `EPHEMERAL` column means that column, not a stored subcolumn of the
        /// same name. The projection has no such columns.
        if (parent_table_columns.has(identifier) && !parent_table_columns.hasPhysical(identifier))
            return false;

        if (projection_part.tryGetColumnForTable(identifier, parent_table_columns)
            && projection_columns.hasColumnOrSubcolumn(GetColumnsOptions::AllPhysical, identifier))
            continue;

        /// Not a column: a flattened Nested structure `n`, which the reader builds from all its arrays `n.*`, or a
        /// dictionary or `Join` table named by a bare identifier (`dictGet(dict, ...)`), which the reader skips.
        if (!parent_table_columns.hasColumnOrSubcolumn(GetColumnsOptions::All, identifier))
        {
            const auto nested_arrays = getNestedArrays(parent_table_columns, identifier);
            if (nested_arrays != getNestedArrays(projection_columns, identifier))
                return false;

            for (const auto & nested_array : nested_arrays)
                identifiers.push_back(nested_array.name);
            continue;
        }

        /// Otherwise fillable only as a late-add: a stored table column the parent part lacks too, still
        /// required by the projection, whose own default is fillable. A column the parent part stores
        /// would be filled here with a value that differs from the parent read.
        if (partStoresColumn(parent_part, parent_table_columns, identifier)
            || !projection_columns.hasColumnOrSubcolumn(GetColumnsOptions::AllPhysical, identifier)
            || !canFillDefault(projection_part, parent_part, projection, parent_table_columns, identifier, resolving, known_fillable))
            return false;
    }

    known_fillable.insert(column_name);
    return true;
}

}

bool partStoresColumn(const IMergeTreeDataPart & part, const ColumnsDescription & table_columns, const String & column_name)
{
    if (part.tryGetColumnForTable(column_name, table_columns))
        return true;

    auto column = table_columns.tryGetColumnOrSubcolumn(GetColumnsOptions::AllPhysical, column_name);
    return column && part.getSerializationInfos().isMissingColumn(column->getNameInStorage());
}

bool projectionPartCanFillDefault(
    const IMergeTreeDataPart & projection_part,
    const IMergeTreeDataPart & parent_part,
    const ProjectionDescription & projection,
    const ColumnsDescription & parent_table_columns,
    const String & column_name)
{
    NameSet resolving;
    NameSet known_fillable;
    return canFillDefault(projection_part, parent_part, projection, parent_table_columns, column_name, resolving, known_fillable);
}

}
