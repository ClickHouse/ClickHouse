#include <Columns/IColumn.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/DataTypeString.h>
#include <Core/NamesAndTypes.h>
#include <Access/ContextAccess.h>
#include <Common/Macros.h>
#include <Interpreters/Context.h>
#include <Storages/System/StorageSystemMacros.h>


namespace DB
{

bool StorageSystemMacros::canReadAllMacros(const ContextPtr & context, const Strings & columns)
{
    return context->getAccess()->isSelectGrantedWithoutPublicSystemTables("macros", columns);
}

ColumnsDescription StorageSystemMacros::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"macro", make_intrusive<DataTypeString>(), "The macro name."},
        {"substitution", make_intrusive<DataTypeString>(), "The substitution string."},
    };
}

void StorageSystemMacros::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8> columns_mask) const
{
    auto macros = context->getMacros();
    Strings columns;
    if (columns_mask[0])
        columns.push_back("macro");
    if (columns_mask[1] || columns.empty())
        columns.push_back("substitution");
    const bool can_read_all = canReadAllMacros(context, columns);

    for (const auto & macro : macros->getMacroMap())
    {
        if (!can_read_all && !macros->isPublic(macro.first))
            continue;

        size_t res_index = 0;
        if (columns_mask[0])
            res_columns[res_index++]->insert(macro.first);
        if (columns_mask[1])
            res_columns[res_index++]->insert(macro.second);
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemMacros) }
