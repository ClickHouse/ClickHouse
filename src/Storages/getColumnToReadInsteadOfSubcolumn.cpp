#include <Storages/getColumnToReadInsteadOfSubcolumn.h>

#include <DataTypes/NestedUtils.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageSnapshot.h>


namespace DB
{

std::optional<String> getColumnToReadInsteadOfSubcolumn(
    const String & column_name, const ColumnsDescription & child_columns, const ColumnsDescription & merge_columns)
{
    /// A column of that exact name wins over any subcolumn of the same name - `Merge` resolves the
    /// name that way itself - so such a name is genuinely missing from the child and gets a default.
    if (merge_columns.has(column_name))
        return {};

    for (auto [name_in_storage, subcolumn_name] : Nested::getAllColumnAndSubcolumnPairs(column_name))
    {
        auto merge_column = merge_columns.tryGetColumn(GetColumnsOptions::All, String(name_in_storage));
        if (merge_column && merge_column->type->tryGetSubcolumnType(subcolumn_name) && child_columns.has(String(name_in_storage)))
            return String(name_in_storage);
    }

    return {};
}

Names getColumnsToReadInsteadOfSubcolumns(
    const Names & column_names, const StorageSnapshot & child_snapshot, const ColumnsDescription & parent_columns)
{
    const auto options
        = GetColumnsOptions(GetColumnsOptions::All).withSubcolumns().withVirtuals(VirtualsKind::All, VirtualsMaterializationPlace::All);

    Names res;
    res.reserve(column_names.size());
    bool replaced = false;
    for (const auto & column_name : column_names)
    {
        std::optional<String> column_to_read;
        if (!child_snapshot.tryGetColumn(options, column_name))
            column_to_read = getColumnToReadInsteadOfSubcolumn(column_name, child_snapshot.metadata->getColumns(), parent_columns);

        replaced |= column_to_read.has_value();
        res.push_back(column_to_read.value_or(column_name));
    }

    /// two subcolumns of one column, or the column and its subcolumn
    if (replaced)
    {
        NameSet names;
        std::erase_if(res, [&](const String & name) { return !names.insert(name).second; });
    }
    return res;
}

}
