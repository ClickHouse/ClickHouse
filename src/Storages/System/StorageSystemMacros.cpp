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

Strings StorageSystemMacros::getPublicMacros(const ContextPtr & context)
{
    Strings public_macros;
    splitInto<','>(public_macros, ServerSettings::getPublicMacros(context->getConfigRef()));
    for (auto & macro : public_macros)
        boost::algorithm::trim(macro);
    return public_macros;
}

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

void StorageSystemMacros::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto macros = context->getMacros();
    /// A grant on either column shows all the rows, and the access check of the query applies to the columns it reads.
    const bool can_read_all = canReadAllMacros(context, {"macro"}) || canReadAllMacros(context, {"substitution"});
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
