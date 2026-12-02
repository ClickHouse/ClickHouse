#pragma once

#include <Storages/ColumnsDescription.h>

#include <algorithm>

namespace DB
{

/// A table that reads from another table passes a requested subcolumn to that table. A column that has another
/// type there is converted after the read, and it does not have this subcolumn there.
inline bool hasSameTypesOfCommonColumns(const ColumnsDescription & columns, const ColumnsDescription & other_columns)
{
    return std::ranges::all_of(columns, [&](const ColumnDescription & column)
    {
        auto other_column = other_columns.tryGetColumn(GetColumnsOptions::All, column.name);
        return !other_column || other_column->type->equals(*column.type);
    });
}

}
