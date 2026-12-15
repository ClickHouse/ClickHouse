#include <Columns/IColumn.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/DataTypeString.h>
#include <Core/NamesAndTypes.h>
#include <Common/Macros.h>
#include <Interpreters/Context.h>
#include <Storages/System/StorageSystemMacros.h>


namespace DB
{

ColumnsDescription StorageSystemMacros::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"macro", make_intrusive<DataTypeString>(), "The macro name."},
        {"substitution", make_intrusive<DataTypeString>(), "The substitution string."},
    };
}

void StorageSystemMacros::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto macros = context->getMacros();
    const bool can_read_all = context->canReadAllMacros();

    for (const auto & macro : macros->getMacroMap())
    {
        if (!can_read_all && !macros->isPublic(macro.first))
            continue;

        res_columns[0]->insert(macro.first);
        res_columns[1]->insert(macro.second);
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemMacros) }
