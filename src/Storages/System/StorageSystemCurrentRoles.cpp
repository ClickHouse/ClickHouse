#include <Storages/System/StorageSystemCurrentRoles.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Access/ContextAccess.h>
#include <Access/EnabledRolesInfo.h>
#include <Access/User.h>
#include <Interpreters/Context.h>


namespace DB
{

ColumnsDescription StorageSystemCurrentRoles::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"role_name", make_intrusive<DataTypeString>(), "Role name."},
        {"with_admin_option", make_intrusive<DataTypeUInt8>(), "1 if the role has ADMIN OPTION privilege."},
        {"is_default", make_intrusive<DataTypeUInt8>(), "1 if role is set to be a default."},
    };
}


void StorageSystemCurrentRoles::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    auto access = context->getAccess();
    auto roles_info = access->getRolesInfo();
    /// `tryGetUser` can return nullptr if no user is attached.
    auto user = access->tryGetUser();

    size_t column_index = 0;
    auto & column_role_name = assert_cast<ColumnString &>(*res_columns[column_index]);
    ++column_index;
    auto & column_admin_option = assert_cast<ColumnUInt8 &>(*res_columns[column_index]).getData();
    ++column_index;
    auto & column_is_default = assert_cast<ColumnUInt8 &>(*res_columns[column_index]).getData();
    ++column_index;

    auto add_row = [&](const String & role_name, bool admin_option, bool is_default)
    {
        column_role_name.insertData(role_name.data(), role_name.length());
        column_admin_option.push_back(admin_option);
        column_is_default.push_back(is_default);
    };

    for (const auto & role_id : roles_info->current_roles)
    {
        const String & role_name = roles_info->names_of_roles.at(role_id);
        bool admin_option = roles_info->enabled_roles_with_admin_option.contains(role_id);
        bool is_default = user && user->default_roles.match(role_id);
        add_row(role_name, admin_option, is_default);
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemCurrentRoles) }
