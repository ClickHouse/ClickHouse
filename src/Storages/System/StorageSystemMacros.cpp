#include <Columns/IColumn.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/DataTypeString.h>
#include <Core/NamesAndTypes.h>
#include <Access/ContextAccess.h>
#include <base/find_symbols.h>
#include <Common/Macros.h>
#include <Core/ServerSettings.h>
#include <Interpreters/Context.h>
#include <Storages/System/StorageSystemMacros.h>

#include <boost/algorithm/string/trim.hpp>


namespace DB
{

namespace ServerSetting
{
    extern const ServerSettingsString public_macros;
}

Strings StorageSystemMacros::getPublicMacros(const ContextPtr & context)
{
    Strings public_macros;
    splitInto<','>(public_macros, context->getServerSettings()[ServerSetting::public_macros].value);
    for (auto & macro : public_macros)
        boost::algorithm::trim(macro);
    return public_macros;
}

bool StorageSystemMacros::canReadAllMacros(const ContextPtr & context)
{
    return context->getAccess()->isSelectGrantedWithoutPublicSystemTables("macros", {"macro", "substitution"});
}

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
    const bool can_read_all = canReadAllMacros(context);
    const Strings public_macros = getPublicMacros(context);

    for (const auto & macro : macros->getMacroMap())
    {
        if (!can_read_all && std::ranges::find(public_macros, macro.first) == public_macros.end())
            continue;

        res_columns[0]->insert(macro.first);
        res_columns[1]->insert(macro.second);
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemMacros) }
