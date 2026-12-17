#include <Storages/System/StorageSystemUserDefinedTypes.h>

#include <Access/Common/AccessFlags.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/Context.h>
#include <Interpreters/UserDefinedTypeCatalog.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Parsers/ASTCreateTypeQuery.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/extractTablesFilter.h>

namespace DB
{

ColumnsDescription StorageSystemUserDefinedTypes::getColumnsDescription()
{
    return {
        {"name", make_intrusive<DataTypeString>(), "Server-wide name of the column type."},
        {"base_type", make_intrusive<DataTypeString>(), "ClickHouse data type used for new columns."},
        {"create_query", make_intrusive<DataTypeString>(), "SQL that recreates the current type definition, including its checks."},
    };
}

Block StorageSystemUserDefinedTypes::getFilterSampleBlock() const
{
    return {{{}, make_intrusive<DataTypeString>(), "name"}};
}

void StorageSystemUserDefinedTypes::fillData(
    MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8> columns_mask) const
{
    context->checkAccess(AccessType::SHOW_TYPES);
    const auto filter = extractTablesFilter(predicate, "name", context);
    context->getUserDefinedTypeCatalog().forEachDefinition(filter.names.get(), context, [&](const ASTCreateTypeQuery & type)
    {
        size_t index = 0;
        if (columns_mask[0])
            res_columns[index++]->insert(type.name);
        if (columns_mask[1])
            res_columns[index++]->insert(type.base_type);
        if (columns_mask[2])
            res_columns[index]->insert(format({context, type}));
    });
}

}

namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemUserDefinedTypes) }
