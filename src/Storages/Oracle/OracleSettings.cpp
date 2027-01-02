#include <Storages/Oracle/OracleSettings.h>
#include <Storages/enumerateSettingsFromImpl.h>

#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Core/Defines.h>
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

#define LIST_OF_ORACLE_SETTINGS(DECLARE, ALIAS) \
    DECLARE(UInt64, connection_pool_size, 16, "The maximum number of idle connections that are kept for reuse. The number of connections in use is not limited.", 0) \
    DECLARE(UInt64, connect_timeout, DBMS_DEFAULT_CONNECT_TIMEOUT_SEC, "The timeout in seconds of establishing a connection: of the TCP connection, and of every wait for a response during the handshake and the authentication.", 0) \
    DECLARE(UInt64, read_write_timeout, DBMS_DEFAULT_RECEIVE_TIMEOUT_SEC, "The timeout in seconds of a wait for a response of the server and of sending data to it.", 0) \
    DECLARE(UInt64, fetch_size, 8192, "The maximum number of rows that are requested from the server in one round trip.", 0) \
    DECLARE(UInt64, insert_batch_size, 8192, "The maximum number of rows that are sent to the server in one round trip on `INSERT`.", 0) \
    DECLARE(Bool, secure, false, "Connect with TLS (the `TCPS` protocol of Oracle Net). The address must be the one of a TCPS listener.", 0) \
    DECLARE(Bool, verify_certificate, true, "Verify the certificate of the server and that it is issued for the host name of the server. Applies to connections with TLS.", 0) \
    DECLARE(String, ssl_ca_pem, "", "The certificates of the certificate authorities in the PEM format to verify the certificate of the server with. If empty, the system certificates are used.", 0) \

DECLARE_SETTINGS_TRAITS(OracleSettingsTraits, LIST_OF_ORACLE_SETTINGS, ORACLE_SETTINGS_SUPPORTED_TYPES)
IMPLEMENT_SETTINGS_TRAITS(OracleSettingsTraits, LIST_OF_ORACLE_SETTINGS, OracleSettings, OracleSetting)

OracleSettings::OracleSettings() : impl(std::make_unique<OracleSettingsImpl>())
{
}

OracleSettings::OracleSettings(const OracleSettings & settings) : impl(std::make_unique<OracleSettingsImpl>(*settings.impl))
{
}

OracleSettings::OracleSettings(OracleSettings && settings) noexcept = default;

OracleSettings::~OracleSettings() = default;

ORACLE_SETTINGS_SUPPORTED_TYPES(OracleSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)


void OracleSettings::loadFromQuery(const ASTSetQuery & settings_def)
{
    impl->applyChanges(settings_def.changes);
}

void OracleSettings::loadFromQuery(ASTStorage & storage_def)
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

void OracleSettings::loadFromNamedCollection(const NamedCollection & named_collection)
{
    for (const auto & setting : impl->all())
    {
        const auto & setting_name = setting.getName();
        if (named_collection.has(setting_name))
            impl->set(setting_name, named_collection.get<String>(setting_name));
    }
}

VectorWithMemoryTracking<std::string_view> OracleSettings::getAllRegisteredNames() const
{
    VectorWithMemoryTracking<std::string_view> all_settings;
    for (const auto & setting_field : impl->all())
        all_settings.push_back(setting_field.getName());
    return all_settings;
}

bool OracleSettings::hasBuiltin(std::string_view name)
{
    return OracleSettingsImpl::hasBuiltin(name);
}

IMPLEMENT_SETTINGS_ENUMERATION(OracleSettings)
}
