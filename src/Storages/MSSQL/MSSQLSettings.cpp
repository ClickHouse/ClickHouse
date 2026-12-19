#include <Storages/MSSQL/MSSQLSettings.h>
#include <Storages/enumerateSettingsFromImpl.h>

#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Common/Exception.h>
#include <Common/NamedCollections/NamedCollections.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_SETTING;
}

#define LIST_OF_MSSQL_SETTINGS(DECLARE, ALIAS) \
    DECLARE(UInt64, connection_pool_size, 16, "The maximum number of connections to SQL Server that a table keeps. If all of them are in use, a query waits for a free one.", 0) \
    DECLARE(UInt64, connection_wait_timeout, 5, "How long to wait for a free connection when all `connection_pool_size` connections are in use, in seconds. Zero means to wait without a limit.", 0) \
    DECLARE(UInt64, connect_timeout, 10, "The timeout of connecting and logging in to SQL Server, in seconds.", 0) \
    DECLARE(UInt64, read_write_timeout, 300, "The timeout of waiting for data from SQL Server and of sending data to it, in seconds. It limits how long SQL Server may take to return the first row of a result.", 0) \
    DECLARE(String, encrypt, "mandatory", "What to encrypt in a connection to SQL Server. `mandatory` - everything; a server that does not agree to that is refused. `optional` - only the login, unless the server requires to encrypt everything.", 0) \
    DECLARE(Bool, trust_server_certificate, false, "Do not verify the TLS certificate of SQL Server. Without it, the certificate has to be issued for the host name by a certificate authority that ClickHouse trusts.", 0) \
    DECLARE(Bool, keep_identity, false, "Insert the values of an identity column as they are. By default the values for an identity column are not sent, and SQL Server generates them.", 0) \

DECLARE_SETTINGS_TRAITS(MSSQLSettingsTraits, LIST_OF_MSSQL_SETTINGS, MSSQL_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(MSSQLSettingsTraits, LIST_OF_MSSQL_SETTINGS, MSSQLSettings, MSSQLSetting)

MSSQLSettings::MSSQLSettings() : impl(std::make_unique<MSSQLSettingsImpl>())
{
}

MSSQLSettings::MSSQLSettings(const MSSQLSettings & settings) : impl(std::make_unique<MSSQLSettingsImpl>(*settings.impl))
{
}

MSSQLSettings::MSSQLSettings(MSSQLSettings && settings) noexcept = default;

MSSQLSettings::~MSSQLSettings() = default;

MSSQL_SETTINGS_SUPPORTED_TYPES(MSSQLSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)


void MSSQLSettings::loadFromQuery(const ASTSetQuery & settings_def)
{
    impl->applyChanges(settings_def.changes);
}

void MSSQLSettings::loadFromQuery(ASTStorage & storage_def)
{
    if (!storage_def.settings)
        return;

    try
    {
        loadFromQuery(*storage_def.settings);
    }
    catch (Exception & e)
    {
        if (e.code() == ErrorCodes::UNKNOWN_SETTING)
            e.addMessage("for storage " + storage_def.engine->name);
        throw;
    }
}

void MSSQLSettings::loadFromNamedCollection(const NamedCollection & named_collection)
{
    for (const auto & setting : impl->all())
    {
        const auto & setting_name = setting.getName();
        if (named_collection.has(setting_name))
            impl->set(setting_name, named_collection.get<String>(setting_name));
    }
}

VectorWithMemoryTracking<std::string_view> MSSQLSettings::getAllRegisteredNames() const
{
    VectorWithMemoryTracking<std::string_view> all_settings;
    for (const auto & setting_field : impl->all())
        all_settings.push_back(setting_field.getName());
    return all_settings;
}

bool MSSQLSettings::hasBuiltin(std::string_view name)
{
    return MSSQLSettingsImpl::hasBuiltin(name);
}

IMPLEMENT_SETTINGS_ENUMERATION(MSSQLSettings)
}
