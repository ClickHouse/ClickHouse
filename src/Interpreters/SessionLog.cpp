#include <Interpreters/SessionLog.h>

#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Access/ContextAccess.h>
#include <Access/User.h>
#include <Access/EnabledRolesInfo.h>
#include <Common/DateLUTImpl.h>
#include <Core/Settings.h>
#include <Core/SettingsSecrets.h>
#include <Core/Protocol.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeUUID.h>
#include <Common/IPv6ToBinary.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Access/SettingsProfilesInfo.h>
#include <Interpreters/Context.h>

#include <Poco/Net/SocketAddress.h>

namespace
{
using namespace DB;

auto eventTime()
{
    const auto finish_time = std::chrono::system_clock::now();

    return std::make_pair(timeInSeconds(finish_time), timeInMicroseconds(finish_time));
}

using AuthType = AuthenticationType;

void fillColumnArray(const Strings & data, IColumn & column)
{
    auto & array = typeid_cast<ColumnArray &>(column);
    size_t size = 0;
    auto & data_col = array.getData();
    for (const auto & name : data)
    {
        data_col.insertData(name.data(), name.size());
        ++size;
    }
    auto & offsets = array.getOffsets();
    offsets.push_back(offsets.back() + size);
}

void fillCertificateInfo(SessionLogElement & log_entry, const std::optional<ClientCertificateInfo> & certificate_info)
{
    if (!certificate_info)
        return;

    log_entry.has_certificate = true;
    log_entry.certificate_subjects = certificate_info->subjects;
    log_entry.certificate_serial = certificate_info->serial;
    log_entry.certificate_issuer = certificate_info->issuer;
    log_entry.certificate_not_before = certificate_info->not_before;
    log_entry.certificate_not_after = certificate_info->not_after;
}

/// Fills the user, and the roles, profiles and settings that the session starts with.
void fillUserAndSettings(
    SessionLogElement & log_entry,
    const Settings & settings,
    const ContextAccessPtr & access,
    const UserPtr & login_user,
    const AuthenticationData & user_authenticated_with)
{
    if (login_user)
    {
        log_entry.user = login_user->getName();
        log_entry.user_identified_with = user_authenticated_with.getType();
    }

    log_entry.external_auth_server = user_authenticated_with.getLDAPServerName();

    if (const auto roles_info = access->getRolesInfo())
        log_entry.roles = roles_info->getCurrentRolesNames();

    if (const auto profile_info = access->getDefaultProfileInfo())
        log_entry.profiles = profile_info->getProfileNames();

    SettingsChanges changes = settings.changes();
    for (const auto & change : changes)
    {
        String value = Settings::valueToStringUtil(change.name, change.value);
        CoreSettings::maskSettingValue(change.name, change.value, value);
        log_entry.settings.emplace_back(change.name, value);
    }
}

}

namespace DB
{

ColumnsDescription SessionLogElement::getColumnsDescription()
{
    auto event_type = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"LoginFailure",           static_cast<Int8>(SESSION_LOGIN_FAILURE)},
            {"LoginSuccess",           static_cast<Int8>(SESSION_LOGIN_SUCCESS)},
            {"Logout",                 static_cast<Int8>(SESSION_LOGOUT)},
            {"SessionReset",           static_cast<Int8>(SESSION_RESET)}
        });

#define AUTH_TYPE_NAME_AND_VALUE(v) std::make_pair(toString(v), static_cast<Int8>(v))
    auto identified_with_column = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            AUTH_TYPE_NAME_AND_VALUE(AuthType::NO_PASSWORD),
            AUTH_TYPE_NAME_AND_VALUE(AuthType::PLAINTEXT_PASSWORD),
            AUTH_TYPE_NAME_AND_VALUE(AuthType::SHA256_PASSWORD),
            AUTH_TYPE_NAME_AND_VALUE(AuthType::DOUBLE_SHA1_PASSWORD),
            AUTH_TYPE_NAME_AND_VALUE(AuthType::LDAP),
            AUTH_TYPE_NAME_AND_VALUE(AuthType::JWT),
            AUTH_TYPE_NAME_AND_VALUE(AuthType::KERBEROS),
            AUTH_TYPE_NAME_AND_VALUE(AuthType::SSH_KEY),
            AUTH_TYPE_NAME_AND_VALUE(AuthType::SSL_CERTIFICATE),
            AUTH_TYPE_NAME_AND_VALUE(AuthType::BCRYPT_PASSWORD),
            AUTH_TYPE_NAME_AND_VALUE(AuthType::HTTP),
            AUTH_TYPE_NAME_AND_VALUE(AuthType::SCRAM_SHA256_PASSWORD),
            AUTH_TYPE_NAME_AND_VALUE(AuthType::NO_AUTHENTICATION),
        });
#undef AUTH_TYPE_NAME_AND_VALUE
    static_assert(static_cast<int>(AuthenticationType::MAX) == 13);

    auto lc_string_datatype = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());

    auto settings_type_column = make_intrusive<DataTypeArray>(
        make_intrusive<DataTypeTuple>(
            DataTypes({
                // setting name
                lc_string_datatype,
                // value
                make_intrusive<DataTypeString>()
            })));

    return ColumnsDescription
    {
        {"hostname", lc_string_datatype, "Hostname of the server executing the query."},
        {"clickhouse_version", lc_string_datatype, "Version of the ClickHouse server that produced the row."},
        {"system_processor", lc_string_datatype, "CPU architecture of the ClickHouse server that produced the row."},
        {"type", std::move(event_type), "Login/logout result. Possible values: "
            "LoginFailure — Login error. "
            "LoginSuccess — Successful login. "
            "Logout — Logout from the system. "
            "SessionReset — The client returned the session to its state after the login with the `ResetSession` packet of the native protocol."},
        {"auth_id", make_intrusive<DataTypeUUID>(), "Authentication ID, which is a UUID that is automatically generated each time user logins."},
        {"session_id", make_intrusive<DataTypeString>(), "Session ID that is passed by client via HTTP interface."},
        {"event_date", make_intrusive<DataTypeDate>(), "Login/logout date."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Login/logout time."},
        {"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Login/logout starting time with microseconds precision."},

        {"user", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "User name."},
        {"auth_type", make_intrusive<DataTypeNullable>(std::move(identified_with_column)), "The authentication type."},

        {"profiles", make_intrusive<DataTypeArray>(lc_string_datatype), "The list of profiles set for all roles and/or users."},
        {"roles", make_intrusive<DataTypeArray>(lc_string_datatype), "The list of roles to which the profile is applied."},
        {"settings", std::move(settings_type_column), "Settings that were changed when the client logged in/out."},

        {"client_address", DataTypeFactory::instance().get("IPv6"), "The IP address that was used to log in/out."},
        {"client_port", make_intrusive<DataTypeUInt16>(), "The client port that was used to log in/out."},
        {"interface", getClientInterfaceEnum(), "The interface from which the login was initiated."},

        {"client_hostname", make_intrusive<DataTypeString>(), "The hostname of the client machine where the clickhouse-client or another TCP client is run."},
        {"client_name", make_intrusive<DataTypeString>(), "The clickhouse-client or another TCP client name."},
        {"client_revision", make_intrusive<DataTypeUInt32>(), "Revision of the clickhouse-client or another TCP client."},
        {"client_version_major", make_intrusive<DataTypeUInt32>(), "The major version of the clickhouse-client or another TCP client."},
        {"client_version_minor", make_intrusive<DataTypeUInt32>(), "The minor version of the clickhouse-client or another TCP client."},
        {"client_version_patch", make_intrusive<DataTypeUInt32>(), "Patch component of the clickhouse-client or another TCP client version."},

        {"failure_reason", make_intrusive<DataTypeString>(), "The exception message containing the reason for the login/logout failure."},

        {"certificate_subjects", make_intrusive<DataTypeArray>(lc_string_datatype),
            "The list of subjects (Common Name and Subject Alternative Names) of the TLS client certificate presented on the connection, in the form 'CN:...' / 'SAN:...'. Empty if no certificate was presented."},
        {"certificate_serial", lc_string_datatype, "Serial number of the TLS client certificate. Empty if no certificate was presented."},
        {"certificate_issuer", lc_string_datatype, "Issuer of the TLS client certificate. Empty if no certificate was presented."},
        /// DateTime64(0) (not DateTime) because X.509 validity times can fall outside the 1970..2106 range
        /// representable by DateTime (UInt32 epoch seconds), e.g. the "no expiration" value 99991231235959Z.
        {"certificate_not_before", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime64>(0, "UTC")),
            "Time from which the TLS client certificate is valid. NULL if no certificate was presented."},
        {"certificate_not_after", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime64>(0, "UTC")),
            "Time after which the TLS client certificate expires. NULL if no certificate was presented."},

        {"tls_sni", lc_string_datatype,
            "The server name that the client asked for in the Server Name Indication (SNI) extension of the TLS handshake. "
            "It shows which host name the client used to address the server. Empty if the connection was not secure or the client sent no SNI."},
        {"tls_version", lc_string_datatype,
            "The TLS protocol version negotiated on the connection that tried to log in, for example `TLSv1.3`. "
            "Empty if the connection was not secure or did not come through the native TCP or HTTP interface."},
        {"tls_cipher", lc_string_datatype,
            "The TLS cipher suite negotiated on the connection that tried to log in, in the notation of OpenSSL, "
            "for example `TLS_AES_128_GCM_SHA256` for TLS 1.3 or `ECDHE-RSA-AES128-GCM-SHA256` for TLS 1.2. "
            "Empty if the connection was not secure or did not come through the native TCP or HTTP interface."},
        {"tls_group", lc_string_datatype,
            "The group used for the key exchange of the TLS handshake on the connection that tried to log in, in the notation of OpenSSL, "
            "for example `X25519MLKEM768` or `secp384r1`. Empty if the connection was not secure, did not come through the native TCP "
            "or HTTP interface, or used a key exchange without a group, such as the RSA key exchange of TLS 1.2."},
        {"http_host", lc_string_datatype,
            "HTTP header `Host` of the HTTP request that logged in. It shows which host name (and, possibly, port) the client used to address the server. "
            "Empty if the login was not over HTTP."},
    };
}

void SessionLogElement::appendToBlock(MutableColumns & columns) const
{
    chassert(type >= SESSION_LOGIN_FAILURE && type <= SESSION_RESET);
    chassert(
        !user_identified_with
        || (*user_identified_with >= AuthenticationType::NO_PASSWORD && *user_identified_with < AuthenticationType::MAX));

    size_t i = 0;

    columns[i]->insert(getFQDNOrHostName());
    ++i;
    columns[i]->insert(VERSION_STRING);
    ++i;
    columns[i]->insert(SYSTEM_PROCESSOR);
    ++i;
    columns[i]->insert(type);
    ++i;
    columns[i]->insert(auth_id);
    ++i;
    columns[i]->insert(session_id);
    ++i;
    columns[i]->insert(static_cast<UInt16>(DateLUT::instance().toDayNum(event_time).toUnderType()));
    ++i;
    columns[i]->insert(event_time);
    ++i;
    columns[i]->insert(event_time_microseconds);
    ++i;

    chassert((user && user_identified_with) || client_info.interface == ClientInfo::Interface::TCP_INTERSERVER);
    columns[i]->insert(user ? Field(*user) : Field());
    ++i;
    columns[i]->insert(user_identified_with ? Field(*user_identified_with) : Field());
    ++i;

    fillColumnArray(profiles, *columns[i]);
    ++i;
    fillColumnArray(roles, *columns[i]);
    ++i;

    {
        auto & settings_array_col = assert_cast<ColumnArray &>(*columns[i]);
        ++i;
        auto & settings_tuple_col = assert_cast<ColumnTuple &>(settings_array_col.getData());
        auto & names_col = *settings_tuple_col.getColumnPtr(0)->assumeMutable();
        auto & values_col = assert_cast<ColumnString &>(*settings_tuple_col.getColumnPtr(1)->assumeMutable());

        for (const auto & kv : settings)
        {
            names_col.insert(kv.first);
            values_col.insert(kv.second);
        }

        auto & offsets = settings_array_col.getOffsets();
        offsets.push_back(settings_tuple_col.size());
    }

    columns[i]->insertData(IPv6ToBinary(client_info.current_address->host()).data(), 16);
    ++i;
    columns[i]->insert(client_info.current_address->port());
    ++i;

    columns[i]->insert(client_info.interface);
    ++i;

    columns[i]->insertData(client_info.getClientHostName().data(), client_info.getClientHostName().length());
    ++i;
    columns[i]->insertData(client_info.client_name.data(), client_info.client_name.length());
    ++i;
    columns[i]->insert(client_info.client_tcp_protocol_version);
    ++i;
    columns[i]->insert(client_info.client_version_major);
    ++i;
    columns[i]->insert(client_info.client_version_minor);
    ++i;
    columns[i]->insert(client_info.client_version_patch);
    ++i;

    columns[i]->insertData(auth_failure_reason.data(), auth_failure_reason.length());
    ++i;

    fillColumnArray(certificate_subjects, *columns[i]);
    ++i;
    columns[i]->insertData(certificate_serial.data(), certificate_serial.length());
    ++i;
    columns[i]->insertData(certificate_issuer.data(), certificate_issuer.length());
    ++i;
    if (has_certificate)
    {
        /// The DateTime64(0) columns store seconds since epoch as Int64, so the full X.509 validity
        /// range is preserved without the silent UInt32 narrowing that a DateTime column would do.
        columns[i]->insert(DecimalField<DateTime64>(certificate_not_before, 0));
        ++i;
        columns[i]->insert(DecimalField<DateTime64>(certificate_not_after, 0));
        ++i;
    }
    else
    {
        columns[i]->insertDefault();
        ++i;
        columns[i]->insertDefault();
        ++i;
    }

    columns[i]->insertData(client_info.tls_sni.data(), client_info.tls_sni.length());
    ++i;
    columns[i]->insertData(client_info.tls_version.data(), client_info.tls_version.length());
    ++i;
    columns[i]->insertData(client_info.tls_cipher.data(), client_info.tls_cipher.length());
    ++i;
    columns[i]->insertData(client_info.tls_group.data(), client_info.tls_group.length());
    ++i;
    columns[i]->insertData(client_info.http_host.data(), client_info.http_host.length());
    ++i;
}

void SessionLog::addLoginSuccess(const UUID & auth_id,
                                 const String & session_id,
                                 const Settings & settings,
                                 const ContextAccessPtr & access,
                                 const ClientInfo & client_info,
                                 const UserPtr & login_user,
                                 const AuthenticationData & user_authenticated_with,
                                 const std::optional<ClientCertificateInfo> & certificate_info)
{
    add([&](SessionLogElement & log_entry)
    {
        log_entry.auth_id = auth_id;
        log_entry.type = SESSION_LOGIN_SUCCESS;
        std::tie(log_entry.event_time, log_entry.event_time_microseconds) = eventTime();

        log_entry.client_info = client_info;
        fillCertificateInfo(log_entry, certificate_info);

        fillUserAndSettings(log_entry, settings, access, login_user, user_authenticated_with);

        log_entry.session_id = session_id;
    });
}

void SessionLog::addLoginFailure(
        const UUID & auth_id,
        const ClientInfo & info,
        const std::optional<String> & user,
        const Exception & reason,
        const std::optional<ClientCertificateInfo> & certificate_info)
{
    add([&](SessionLogElement & log_entry)
    {
        log_entry.auth_id = auth_id;
        log_entry.type = SESSION_LOGIN_FAILURE;
        std::tie(log_entry.event_time, log_entry.event_time_microseconds) = eventTime();

        log_entry.user = user;
        log_entry.auth_failure_reason = reason.message();
        log_entry.client_info = info;
        log_entry.user_identified_with = AuthenticationType::NO_PASSWORD;
        fillCertificateInfo(log_entry, certificate_info);
    });
}

void SessionLog::addLogOut(
    const UUID & auth_id,
    const UserPtr & login_user,
    const AuthenticationData & user_authenticated_with,
    const ClientInfo & client_info,
    const std::optional<ClientCertificateInfo> & certificate_info)
{
    add([&](SessionLogElement & log_entry)
    {
        log_entry.auth_id = auth_id;
        log_entry.type = SESSION_LOGOUT;
        std::tie(log_entry.event_time, log_entry.event_time_microseconds) = eventTime();

        if (login_user)
        {
            log_entry.user = login_user->getName();
            log_entry.user_identified_with = user_authenticated_with.getType();
        }
        log_entry.external_auth_server = user_authenticated_with.getLDAPServerName();
        log_entry.client_info = client_info;
        fillCertificateInfo(log_entry, certificate_info);
    });
}

void SessionLog::addReset(
    const UUID & auth_id,
    const Settings & settings,
    const ContextAccessPtr & access,
    const ClientInfo & client_info,
    const UserPtr & login_user,
    const AuthenticationData & user_authenticated_with,
    const std::optional<ClientCertificateInfo> & certificate_info)
{
    add([&](SessionLogElement & log_entry)
    {
        log_entry.auth_id = auth_id;
        log_entry.type = SESSION_RESET;
        std::tie(log_entry.event_time, log_entry.event_time_microseconds) = eventTime();

        log_entry.client_info = client_info;
        fillCertificateInfo(log_entry, certificate_info);
        fillUserAndSettings(log_entry, settings, access, login_user, user_authenticated_with);
    });
}

}
