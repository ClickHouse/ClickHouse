#include <Storages/System/StorageSystemGrants.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/StorageSystemPrivileges.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Access/AccessControl.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/Role.h>
#include <Access/User.h>
#include <Interpreters/Context.h>
#include <boost/range/algorithm_ext/push_back.hpp>
#include <IO/WriteBufferFromString.h>

namespace DB
{

ColumnsDescription StorageSystemGrants::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"user_name", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "User name."},
        {"role_name", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Role assigned to user account."},
        {"access_type", make_intrusive<DataTypeEnum16>(StorageSystemPrivileges::getAccessTypeEnumValues()), "Access parameters for ClickHouse user account."},
        {"access_object", make_intrusive<DataTypeString>(), "Parameter for access_type. Contains: "
            "1 - Name of the source type for READ/WRITE grants. "
            "2 - Name of the table engine for TABLE ENGINE grants. "
            "3 - Name of the user for grants like `SET DEFINER`."
        },
        {"database", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Name of a database."},
        {"table", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Name of a table."},
        {"column", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "Name of a column to which access is granted."},
        {"is_partial_revoke", make_intrusive<DataTypeUInt8>(),
            "Logical value. It shows whether some privileges have been revoked. Possible values: "
            "0 — The row describes a grant, "
            "1 — The row describes a partial revoke."
        },
        {"grant_option", make_intrusive<DataTypeUInt8>(), "Permission is granted WITH GRANT OPTION."},
        {"is_wildcard", make_intrusive<DataTypeUInt8>(),
            "Logical value. It shows whether the grant is a wildcard prefix grant. Possible values: "
            "0 — The row does not describe a wildcard prefix grant, "
            "1 — The row describes a wildcard prefix grant (e.g. db*.* or foo.bar*)."
        },
        {"is_obsolete", make_intrusive<DataTypeUInt8>(),
            "Whether the granted privilege is obsolete. Such grants have no effect anymore and can be revoked."
        },
    };
}


void StorageSystemGrants::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    /// If "select_from_system_db_requires_grant" is enabled the access rights were already checked in InterpreterSelectQuery.
    const auto & access_control = context->getAccessControl();
    if (!access_control.doesSelectFromSystemDatabaseRequireGrant())
        context->checkAccess(AccessType::SHOW_USERS | AccessType::SHOW_ROLES);

    bool is_enabled_read_write_grants = access_control.isEnabledReadWriteGrants();

    std::vector<UUID> ids = access_control.findAll<User>();
    boost::range::push_back(ids, access_control.findAll<Role>());

    size_t column_index = 0;
    auto & column_user_name = assert_cast<ColumnString &>(assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn());
    auto & column_user_name_null_map = assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
    ++column_index;
    auto & column_role_name = assert_cast<ColumnString &>(assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn());
    auto & column_role_name_null_map = assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
    ++column_index;
    auto & column_access_type = assert_cast<ColumnInt16 &>(*res_columns[column_index]).getData();
    ++column_index;
    auto & column_access_object = assert_cast<ColumnString &>(*res_columns[column_index]);
    ++column_index;
    auto & column_database = assert_cast<ColumnString &>(assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn());
    auto & column_database_null_map = assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
    ++column_index;
    auto & column_table = assert_cast<ColumnString &>(assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn());
    auto & column_table_null_map = assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
    ++column_index;
    auto & column_column = assert_cast<ColumnString &>(assert_cast<ColumnNullable &>(*res_columns[column_index]).getNestedColumn());
    auto & column_column_null_map = assert_cast<ColumnNullable &>(*res_columns[column_index]).getNullMapData();
    ++column_index;
    auto & column_is_partial_revoke = assert_cast<ColumnUInt8 &>(*res_columns[column_index]).getData();
    ++column_index;
    auto & column_grant_option = assert_cast<ColumnUInt8 &>(*res_columns[column_index]).getData();
    ++column_index;
    auto & column_is_wildcard = assert_cast<ColumnUInt8 &>(*res_columns[column_index]).getData();
    ++column_index;
    auto & column_is_obsolete = assert_cast<ColumnUInt8 &>(*res_columns[column_index]).getData();
    ++column_index;

    auto add_row = [&](const String & grantee_name,
                       AccessEntityType grantee_type,
                       AccessType access_type,
                       const String & access_object,
                       const String * database,
                       const String * table,
                       const String * column,
                       bool is_partial_revoke,
                       bool grant_option,
                       bool is_wildcard)
    {
        if (grantee_type == AccessEntityType::USER)
        {
            column_user_name.insertData(grantee_name.data(), grantee_name.length());
            column_user_name_null_map.push_back(false);
            column_role_name.insertDefault();
            column_role_name_null_map.push_back(true);
        }
        else if (grantee_type == AccessEntityType::ROLE)
        {
            column_user_name.insertDefault();
            column_user_name_null_map.push_back(true);
            column_role_name.insertData(grantee_name.data(), grantee_name.length());
            column_role_name_null_map.push_back(false);
        }
        else
            chassert(false);

        column_access_type.push_back(static_cast<Int16>(access_type));
        column_access_object.insertData(access_object.data(), access_object.length());

        if (database)
        {
            column_database.insertData(database->data(), database->length());
            column_database_null_map.push_back(false);
        }
        else
        {
            column_database.insertDefault();
            column_database_null_map.push_back(true);
        }

        if (table)
        {
            column_table.insertData(table->data(), table->length());
            column_table_null_map.push_back(false);
        }
        else
        {
            column_table.insertDefault();
            column_table_null_map.push_back(true);
        }

        if (column)
        {
            column_column.insertData(column->data(), column->length());
            column_column_null_map.push_back(false);
        }
        else
        {
            column_column.insertDefault();
            column_column_null_map.push_back(true);
        }

        column_is_partial_revoke.push_back(is_partial_revoke);
        column_grant_option.push_back(grant_option);
        column_is_wildcard.push_back(is_wildcard);
        column_is_obsolete.push_back(isObsolete(access_type));
    };

    auto add_rows = [&](const String & grantee_name,
                        AccessEntityType grantee_type,
                        const AccessRightsElements & elements)
    {
        for (const auto & element : elements)
        {
            auto access_types = element.access_flags.toAccessTypes();
            if (access_types.empty() || (!element.anyColumn() && element.columns.empty()))
                continue;

            const auto * database = element.anyDatabase() ? nullptr : &element.database;
            const auto * table = element.anyTable() ? nullptr : &element.table;

            String access_object = element.parameter;
            if (element.hasFilter() && is_enabled_read_write_grants)
            {
                WriteBufferFromOwnString buf;
                element.formatFilter(buf);
                access_object += buf.str();
            }

            const bool is_wildcard = element.wildcard;

            if (element.anyColumn())
            {
                for (const auto & access_type : access_types)
                    add_row(grantee_name, grantee_type, access_type, access_object, database, table, nullptr, element.is_partial_revoke, element.grant_option, is_wildcard);
            }
            else
            {
                for (const auto & access_type : access_types)
                    for (const auto & column : element.columns)
                        add_row(grantee_name, grantee_type, access_type, access_object, database, table, &column, element.is_partial_revoke, element.grant_option, is_wildcard);
            }
        }
    };

    for (const auto & id : ids)
    {
        auto entity = access_control.tryRead(id);
        if (!entity)
            continue;

        const AccessRights * access = nullptr;
        if (auto role = typeid_cast<RolePtr>(entity))
            access = &role->access;
        else if (auto user = typeid_cast<UserPtr>(entity))
            access = &user->access;
        else
            continue;

        const String & grantee_name = entity->getName();
        const auto grantee_type = entity->getType();
        auto elements = access->getElements();
        add_rows(grantee_name, grantee_type, elements);
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemGrants) }
