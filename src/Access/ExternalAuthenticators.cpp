#include <Common/StringUtils.h>
#include <Access/ExternalAuthenticators.h>
#include <Access/LDAPClient.h>
#include <Access/SettingsAuthResponseParser.h>
#include <Access/resolveSetting.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/SettingsChanges.h>
#include <Common/SipHash.h>
#include <Common/quoteString.h>
#include <Common/typeid_cast.h>
#include <Interpreters/ClientInfo.h>

#include <Poco/Util/AbstractConfiguration.h>

#include <limits>
#include <optional>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LDAP_ERROR;
}

namespace FailPoints
{
    extern const char external_authenticators_pause_after_ldap_check[];
}

namespace
{

void parseLDAPSearchParams(LDAPClient::SearchParams & params, const Poco::Util::AbstractConfiguration & config, const String & prefix)
{
    const bool has_base_dn = config.has(prefix + ".base_dn");
    const bool has_search_filter = config.has(prefix + ".search_filter");
    const bool has_attribute = config.has(prefix + ".attribute");
    const bool has_scope = config.has(prefix + ".scope");

    if (has_base_dn)
        params.base_dn = config.getString(prefix + ".base_dn");

    if (has_search_filter)
        params.search_filter = config.getString(prefix + ".search_filter");

    if (has_attribute)
        params.attribute = config.getString(prefix + ".attribute");

    if (has_scope)
    {
        auto scope = config.getString(prefix + ".scope");
        toLowerASCII(scope);

        if (scope == "base")           params.scope = LDAPClient::SearchParams::Scope::BASE;
        else if (scope == "one_level") params.scope = LDAPClient::SearchParams::Scope::ONE_LEVEL;
        else if (scope == "subtree")   params.scope = LDAPClient::SearchParams::Scope::SUBTREE;
        else if (scope == "children")  params.scope = LDAPClient::SearchParams::Scope::CHILDREN;
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Invalid value for 'scope' field of LDAP search parameters "
                            "in '{}' section, must be one of 'base', 'one_level', 'subtree', or 'children'", prefix);
    }
}

std::chrono::seconds parseLDAPTimeout(const Poco::Util::AbstractConfiguration & config, const String & server_config, const String & entry_name)
{
    const UInt64 seconds = config.getUInt64(server_config + "." + entry_name);

    /// A zero timeout makes the corresponding LDAP operation fail immediately, and for `network_timeout`
    /// it also disables the per-address failover in libldap (a zero `timeval` is treated as a successful
    /// non-blocking connect), so it must not be accepted. The upper bound keeps the value within the
    /// types used by the LDAP client library.
    if (seconds == 0 || seconds > static_cast<UInt64>(std::numeric_limits<Int32>::max()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Bad value for '{}' entry, must be between 1 and {}",
                        entry_name, std::numeric_limits<Int32>::max());

    return std::chrono::seconds{seconds};
}

std::chrono::seconds parseLDAPCooldown(const Poco::Util::AbstractConfiguration & config, const String & server_config, const String & entry_name)
{
    const UInt64 seconds = config.getUInt64(server_config + "." + entry_name);

    /// Zero disables the cooldown. The upper bound keeps the value representable by the types used
    /// for the deadline arithmetic; a huge value would effectively lock the server out forever.
    if (seconds > static_cast<UInt64>(std::numeric_limits<Int32>::max()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Bad value for '{}' entry, must be between 0 and {}",
                        entry_name, std::numeric_limits<Int32>::max());

    return std::chrono::seconds{seconds};
}

String ldapResultCodeToString(int ldap_result_code)
{
#if USE_LDAP
    /// Only the client library's own description of the code, not the diagnostic message that the
    /// server sent: that message is attacker-controlled and must not be replayed to other clients.
    const char * text = ldap_err2string(ldap_result_code);
    return text ? text : String{};
#else
    return fmt::format("LDAP result code {}", ldap_result_code);
#endif
}

bool isLDAPConnectionError([[maybe_unused]] int ldap_result_code)
{
#if USE_LDAP
    /// Only a connection-level failure means that the server itself is unreachable. Codes such as
    /// `LDAP_LOCAL_ERROR` (also returned for bad options) or `LDAP_TIMEOUT` (also returned for a slow
    /// search response) would otherwise open the breaker on a healthy server or a local misconfiguration.
    /// A TLS handshake failure, for example an untrusted CA, is reported as `LDAP_CONNECT_ERROR` and
    /// does trip the breaker, which is acceptable because such a server cannot authenticate anyone.
    return ldap_result_code == LDAP_SERVER_DOWN || ldap_result_code == LDAP_CONNECT_ERROR;
#else
    return false;
#endif
}

void parseLDAPServer(LDAPClient::Params & params, const Poco::Util::AbstractConfiguration & config, const String & name)
{
    if (name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "LDAP server name cannot be empty");

    const String ldap_server_config = "ldap_servers." + name;

    const bool has_host = config.has(ldap_server_config + ".host");
    const bool has_port = config.has(ldap_server_config + ".port");
    const bool has_bind_dn = config.has(ldap_server_config + ".bind_dn");
    const bool has_auth_dn_prefix = config.has(ldap_server_config + ".auth_dn_prefix");
    const bool has_auth_dn_suffix = config.has(ldap_server_config + ".auth_dn_suffix");
    const bool has_user_dn_detection = config.has(ldap_server_config + ".user_dn_detection");
    const bool has_verification_cooldown = config.has(ldap_server_config + ".verification_cooldown");
    const bool has_enable_tls = config.has(ldap_server_config + ".enable_tls");
    const bool has_tls_minimum_protocol_version = config.has(ldap_server_config + ".tls_minimum_protocol_version");
    const bool has_tls_require_cert = config.has(ldap_server_config + ".tls_require_cert");
    const bool has_tls_cert_file = config.has(ldap_server_config + ".tls_cert_file");
    const bool has_tls_key_file = config.has(ldap_server_config + ".tls_key_file");
    const bool has_tls_ca_cert_file = config.has(ldap_server_config + ".tls_ca_cert_file");
    const bool has_tls_ca_cert_dir = config.has(ldap_server_config + ".tls_ca_cert_dir");
    const bool has_tls_cipher_suite = config.has(ldap_server_config + ".tls_cipher_suite");
    const bool has_search_limit = config.has(ldap_server_config + ".search_limit");
    const bool has_follow_referrals = config.has(ldap_server_config + ".follow_referrals");
    const bool has_unreachable_cooldown = config.has(ldap_server_config + ".unreachable_cooldown");
    const bool has_operation_timeout = config.has(ldap_server_config + ".operation_timeout");
    const bool has_network_timeout = config.has(ldap_server_config + ".network_timeout");
    const bool has_search_timeout = config.has(ldap_server_config + ".search_timeout");

    if (!has_host)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'host' entry");

    params.host = config.getString(ldap_server_config + ".host");

    if (params.host.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty 'host' entry");

    if (has_bind_dn)
    {
        if (has_auth_dn_prefix || has_auth_dn_suffix)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Deprecated 'auth_dn_prefix' and 'auth_dn_suffix' entries cannot be used with 'bind_dn' entry");

        params.bind_dn = config.getString(ldap_server_config + ".bind_dn");
    }
    else if (has_auth_dn_prefix || has_auth_dn_suffix)
    {
        std::string auth_dn_prefix = config.getString(ldap_server_config + ".auth_dn_prefix");
        std::string auth_dn_suffix = config.getString(ldap_server_config + ".auth_dn_suffix");
        params.bind_dn = auth_dn_prefix + "{user_name}" + auth_dn_suffix;
    }

    if (has_user_dn_detection)
    {
        if (!params.user_dn_detection)
        {
            params.user_dn_detection.emplace();
            params.user_dn_detection->attribute = "dn";
        }

        parseLDAPSearchParams(*params.user_dn_detection, config, ldap_server_config + ".user_dn_detection");
    }

    if (has_verification_cooldown)
        params.verification_cooldown = std::chrono::seconds{config.getUInt64(ldap_server_config + ".verification_cooldown")};

    if (has_unreachable_cooldown)
        params.unreachable_cooldown = parseLDAPCooldown(config, ldap_server_config, "unreachable_cooldown");

    if (has_operation_timeout)
        params.operation_timeout = parseLDAPTimeout(config, ldap_server_config, "operation_timeout");

    if (has_network_timeout)
        params.network_timeout = parseLDAPTimeout(config, ldap_server_config, "network_timeout");

    if (has_search_timeout)
        params.search_timeout = parseLDAPTimeout(config, ldap_server_config, "search_timeout");

    if (has_enable_tls)
    {
        String enable_tls_lc_str = config.getString(ldap_server_config + ".enable_tls");
        toLowerASCII(enable_tls_lc_str);

        if (enable_tls_lc_str == "starttls")
            params.enable_tls = LDAPClient::Params::TLSEnable::YES_STARTTLS;
        else if (config.getBool(ldap_server_config + ".enable_tls"))
            params.enable_tls = LDAPClient::Params::TLSEnable::YES;
        else
            params.enable_tls = LDAPClient::Params::TLSEnable::NO;
    }

    if (has_tls_minimum_protocol_version)
    {
        String tls_minimum_protocol_version_lc_str = config.getString(ldap_server_config + ".tls_minimum_protocol_version");
        toLowerASCII(tls_minimum_protocol_version_lc_str);

        if (tls_minimum_protocol_version_lc_str == "ssl2")
            params.tls_minimum_protocol_version = LDAPClient::Params::TLSProtocolVersion::SSL2;
        else if (tls_minimum_protocol_version_lc_str == "ssl3")
            params.tls_minimum_protocol_version = LDAPClient::Params::TLSProtocolVersion::SSL3;
        else if (tls_minimum_protocol_version_lc_str == "tls1.0")
            params.tls_minimum_protocol_version = LDAPClient::Params::TLSProtocolVersion::TLS1_0;
        else if (tls_minimum_protocol_version_lc_str == "tls1.1")
            params.tls_minimum_protocol_version = LDAPClient::Params::TLSProtocolVersion::TLS1_1;
        else if (tls_minimum_protocol_version_lc_str == "tls1.2")
            params.tls_minimum_protocol_version = LDAPClient::Params::TLSProtocolVersion::TLS1_2;
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Bad value for 'tls_minimum_protocol_version' entry, allowed values are: "
                            "'ssl2', 'ssl3', 'tls1.0', 'tls1.1', 'tls1.2'");
    }

    if (has_tls_require_cert)
    {
        String tls_require_cert_lc_str = config.getString(ldap_server_config + ".tls_require_cert");
        toLowerASCII(tls_require_cert_lc_str);

        if (tls_require_cert_lc_str == "never")
            params.tls_require_cert = LDAPClient::Params::TLSRequireCert::NEVER;
        else if (tls_require_cert_lc_str == "allow")
            params.tls_require_cert = LDAPClient::Params::TLSRequireCert::ALLOW;
        else if (tls_require_cert_lc_str == "try")
            params.tls_require_cert = LDAPClient::Params::TLSRequireCert::TRY;
        else if (tls_require_cert_lc_str == "demand")
            params.tls_require_cert = LDAPClient::Params::TLSRequireCert::DEMAND;
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Bad value for 'tls_require_cert' entry, allowed values are: "
                            "'never', 'allow', 'try', 'demand'");
    }

    if (has_tls_cert_file)
        params.tls_cert_file = config.getString(ldap_server_config + ".tls_cert_file");

    if (has_tls_key_file)
        params.tls_key_file = config.getString(ldap_server_config + ".tls_key_file");

    if (has_tls_ca_cert_file)
        params.tls_ca_cert_file = config.getString(ldap_server_config + ".tls_ca_cert_file");

    if (has_tls_ca_cert_dir)
        params.tls_ca_cert_dir = config.getString(ldap_server_config + ".tls_ca_cert_dir");

    if (has_tls_cipher_suite)
        params.tls_cipher_suite = config.getString(ldap_server_config + ".tls_cipher_suite");

    if (has_port)
    {
        UInt32 port = config.getUInt(ldap_server_config + ".port");
        if (port > 65535)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Bad value for 'port' entry");

        params.port = static_cast<UInt16>(port);
    }
    else
        params.port = (params.enable_tls == LDAPClient::Params::TLSEnable::YES ? 636 : 389);

    if (has_search_limit)
        params.search_limit = static_cast<UInt32>(config.getUInt64(ldap_server_config + ".search_limit"));

    if (has_follow_referrals)
        params.follow_referrals = config.getBool(ldap_server_config + ".follow_referrals");
}

void parseKerberosParams(GSSAcceptorContext::Params & params, const Poco::Util::AbstractConfiguration & config)
{
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys("kerberos", keys);

    std::size_t reealm_key_count = 0;
    std::size_t principal_keys_count = 0;

    for (auto key : keys)
    {
        const auto bracket_pos = key.find('[');
        if (bracket_pos != std::string::npos)
            key.resize(bracket_pos);

        toLowerASCII(key);

        reealm_key_count += (key == "realm");
        principal_keys_count += (key == "principal");
    }

    if (reealm_key_count > 0 && principal_keys_count > 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Realm and principal name cannot be specified simultaneously");

    if (reealm_key_count > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Multiple realm sections are not allowed");

    if (principal_keys_count > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Multiple principal sections are not allowed");

    params.realm = config.getString("kerberos.realm", "");
    params.principal = config.getString("kerberos.principal", "");
    params.keytab = config.getString("kerberos.keytab", "");
}

HTTPAuthClientParams parseHTTPAuthParams(const Poco::Util::AbstractConfiguration & config, const String & prefix)
{
    HTTPAuthClientParams http_auth_params;

    http_auth_params.uri = config.getString(prefix + ".uri");

    size_t connection_timeout_ms = config.getInt(prefix + ".connection_timeout_ms", 1000);
    size_t receive_timeout_ms = config.getInt(prefix + ".receive_timeout_ms", 1000);
    size_t send_timeout_ms = config.getInt(prefix + ".send_timeout_ms", 1000);
    http_auth_params.timeouts = ConnectionTimeouts()
        .withConnectionTimeout(Poco::Timespan(connection_timeout_ms * 1000))
        .withReceiveTimeout(Poco::Timespan(receive_timeout_ms * 1000))
        .withSendTimeout(Poco::Timespan(send_timeout_ms * 1000));

    http_auth_params.max_tries = config.getInt(prefix + ".max_tries", 3);
    http_auth_params.retry_initial_backoff_ms = config.getInt(prefix + ".retry_initial_backoff_ms", 50);
    http_auth_params.retry_max_backoff_ms = config.getInt(prefix + ".retry_max_backoff_ms", 1000);

    Strings forward_headers;
    config.keys(prefix + ".forward_headers", forward_headers);
    for (const auto & header : forward_headers)
    {
        String name = config.getString(prefix + ".forward_headers." + header);
        http_auth_params.forward_headers.push_back(name);
    }

    return http_auth_params;
}

}

void parseLDAPRoleSearchParams(LDAPClient::RoleSearchParams & params, const Poco::Util::AbstractConfiguration & config, const String & prefix)
{
    parseLDAPSearchParams(params, config, prefix);

    const bool has_prefix = config.has(prefix + ".prefix");

    if (has_prefix)
        params.prefix = config.getString(prefix + ".prefix");
}

void ExternalAuthenticators::resetImpl()
{
    ldap_client_params_blueprint.clear();
    ldap_caches.clear();
    ldap_reachability.clear();
    kerberos_params.reset();
}

void ExternalAuthenticators::reset()
{
    std::lock_guard lock(mutex);
    resetImpl();
}

void ExternalAuthenticators::setConfiguration(const Poco::Util::AbstractConfiguration & config, LoggerPtr log)
{
    std::lock_guard lock(mutex);

    Poco::Util::AbstractConfiguration::Keys all_keys;
    config.keys("", all_keys);

    std::size_t ldap_servers_key_count = 0;
    std::size_t kerberos_keys_count = 0;
    std::size_t http_auth_server_keys_count = 0;

    const String http_auth_servers_config = "http_authentication_servers";

    for (auto key : all_keys)
    {
        const auto bracket_pos = key.find('[');
        if (bracket_pos != std::string::npos)
            key.resize(bracket_pos);

        toLowerASCII(key);

        ldap_servers_key_count += (key == "ldap_servers");
        kerberos_keys_count += (key == "kerberos");
        http_auth_server_keys_count += (key == http_auth_servers_config);
    }

    if (ldap_servers_key_count > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Multiple ldap_servers sections are not allowed");

    if (kerberos_keys_count > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Multiple kerberos sections are not allowed");

    if (http_auth_server_keys_count > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Multiple http_authentication_servers sections are not allowed");

    std::unordered_map<String, HTTPAuthClientParams> new_http_auth_servers;
    Poco::Util::AbstractConfiguration::Keys http_auth_server_names;
    config.keys(http_auth_servers_config, http_auth_server_names);
    for (const auto & http_auth_server_name : http_auth_server_names)
    {
        String prefix = fmt::format("{}.{}", http_auth_servers_config, http_auth_server_name);
        try
        {
            new_http_auth_servers[http_auth_server_name] = parseHTTPAuthParams(config, prefix);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Could not parse HTTP auth server" + backQuote(http_auth_server_name));
        }
    }

    LDAPParams new_ldap_client_params_blueprint;
    Poco::Util::AbstractConfiguration::Keys ldap_server_names;
    config.keys("ldap_servers", ldap_server_names);
    for (auto ldap_server_name : ldap_server_names)
    {
        try
        {
            const auto bracket_pos = ldap_server_name.find('[');
            if (bracket_pos != std::string::npos)
                ldap_server_name.resize(bracket_pos);

            if (new_ldap_client_params_blueprint.contains(ldap_server_name))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Multiple LDAP servers with the same name are not allowed");

            LDAPClient::Params ldap_client_params_tmp;
            parseLDAPServer(ldap_client_params_tmp, config, ldap_server_name);
            new_ldap_client_params_blueprint.emplace(std::move(ldap_server_name), std::move(ldap_client_params_tmp));
        }
        catch (...)
        {
            tryLogCurrentException(log, "Could not parse LDAP server " + backQuote(ldap_server_name));
        }
    }

    std::optional<GSSAcceptorContext::Params> new_kerberos_params;
    try
    {
        if (kerberos_keys_count > 0)
        {
            GSSAcceptorContext::Params kerberos_params_tmp;
            parseKerberosParams(kerberos_params_tmp, config);
            new_kerberos_params = std::move(kerberos_params_tmp);
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Could not parse Kerberos section");
    }

    /// Keep the results of successful LDAP password verifications for the servers that are still present
    /// in the new configuration. The entries are revalidated on lookup by the parameters hash and by
    /// `verification_cooldown`, so a kept entry cannot be wrongly reused after a relevant configuration
    /// change. Dropping the entries on every reload would force the users to re-enter their passwords
    /// even when an unrelated part of the configuration changed (see issue #66698).
    /// `merge` splices the nodes out of `ldap_caches`, so a failure in the middle of the reload cannot
    /// leave the live cache partially destroyed.
    LDAPCaches new_ldap_caches;
    new_ldap_caches.merge(ldap_caches);
    for (auto it = new_ldap_caches.begin(); it != new_ldap_caches.end();)
    {
        const auto pit = new_ldap_client_params_blueprint.find(it->first);
        /// The cache of a server whose `verification_cooldown` has been disabled is never consulted,
        /// so keeping its entries would only retain them until the next restart.
        if (pit != new_ldap_client_params_blueprint.end() && pit->second.verification_cooldown > std::chrono::seconds{0})
            ++it;
        else
            it = new_ldap_caches.erase(it);
    }

    /// Commit the new configuration only after every part of it has been parsed, so that a rejected
    /// reload leaves the previous configuration intact.
    http_auth_servers = std::move(new_http_auth_servers);
    ldap_client_params_blueprint = std::move(new_ldap_client_params_blueprint);
    ldap_caches = std::move(new_ldap_caches);

    /// A reload may change the connection identity of a server (host, port, TLS settings), so the
    /// breaker state from before the reload must not reject logins against the new target.
    ldap_reachability.clear();

    kerberos_params = std::move(new_kerberos_params);
}

static UInt128 computeParamsHash(const LDAPClient::Params & params, const LDAPClient::RoleSearchParamsList * role_search_params)
{
    SipHash hash;
    params.updateHash(hash);
    if (role_search_params)
    {
        for (const auto & params_instance : *role_search_params)
        {
            params_instance.updateHash(hash);
        }
    }

    return hash.get128();
}

void ExternalAuthenticators::recordLDAPSuccessfulContact(
    const String & server,
    const BasicCredentials & credentials,
    const LDAPClient::RoleSearchParamsList * role_search_params,
    UInt128 params_hash,
    std::chrono::steady_clock::time_point contact_timestamp) const
{
    try
    {
        std::lock_guard lock(mutex);

        /// An attempt that was already in flight during a reload must not clear a breaker that a
        /// failure against the new configuration has armed.
        const auto pit = ldap_client_params_blueprint.find(server);
        if (pit == ldap_client_params_blueprint.end())
            return;

        auto current_params = pit->second;
        current_params.user = credentials.getUserName();
        current_params.password = credentials.getPassword();

        if (current_params.unreachable_cooldown > std::chrono::seconds{0}
            && params_hash == computeParamsHash(current_params, role_search_params))
        {
            auto & entry = ldap_reachability[server];
            if (entry.last_success < contact_timestamp)
                entry.last_success = contact_timestamp;

            if (entry.last_failure < contact_timestamp)
            {
                /// The successful contact is newer than the failure that armed the breaker.
                entry.until = std::chrono::steady_clock::time_point{};
                entry.last_error.clear();
            }
        }
    }
    catch (...)
    {
        /// Recording the successful contact allocates, and a failure there must not replace
        /// the authentication result.
        tryLogCurrentException("ExternalAuthenticators", "Failed to record a successful LDAP contact");
    }
}

bool ExternalAuthenticators::checkLDAPCredentials(const String & server, const BasicCredentials & credentials,
    const LDAPClient::RoleSearchParamsList * role_search_params, LDAPClient::SearchResultsList * role_search_results,
    std::chrono::steady_clock::time_point * check_timestamp) const
{
    std::optional<LDAPClient::Params> params;
    UInt128 params_hash = 0;

    {
        std::lock_guard lock(mutex);

        // Retrieve the server parameters.
        const auto pit = ldap_client_params_blueprint.find(server);
        if (pit == ldap_client_params_blueprint.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "LDAP server '{}' is not configured", server);

        params = pit->second;
        params->user = credentials.getUserName();
        params->password = credentials.getPassword();

        params_hash = computeParamsHash(*params, role_search_params);

        // Check the cache, but only if the caching is enabled at all.
        if (params->verification_cooldown > std::chrono::seconds{0})
        {
            const auto cit = ldap_caches.find(server);
            if (cit != ldap_caches.end())
            {
                auto & cache = cit->second;

                const auto eit = cache.find(credentials.getUserName());
                if (eit != cache.end())
                {
                    const auto & entry = eit->second;
                    const auto last_check_period = std::chrono::steady_clock::now() - entry.last_successful_authentication_timestamp;

                    if (
                        // Forbid the initial values explicitly.
                        entry.last_successful_params_hash != 0 &&
                        entry.last_successful_authentication_timestamp != std::chrono::steady_clock::time_point{} &&

                        // Check if we can safely "reuse" the result of the previous successful password verification.
                        entry.last_successful_params_hash == params_hash &&
                        last_check_period >= std::chrono::seconds{0} &&
                        last_check_period <= params->verification_cooldown &&

                        // Ensure that search_params are compatible.
                        (
                            role_search_params == nullptr ?
                            entry.last_successful_role_search_results.empty() :
                            role_search_params->size() == entry.last_successful_role_search_results.size()
                        )
                    )
                    {
                        if (role_search_results)
                            *role_search_results = entry.last_successful_role_search_results;
                        if (check_timestamp)
                            *check_timestamp = entry.last_successful_authentication_timestamp;

                        return true;
                    }

                    // Erase the entry, if expired.
                    if (last_check_period > params->verification_cooldown)
                        cache.erase(eit);
                }

                // Erase the cache, if empty.
                if (cache.empty())
                    ldap_caches.erase(cit);
            }
        }

        /// Fail fast only if the LDAP server would actually be contacted. This must stay after the
        /// cache check above: a user with a valid cached verification must not be rejected because the
        /// server has become unreachable during the cooldown period. An empty or oversized password is
        /// rejected by `LDAPSimpleAuthClient::authenticate` without contacting the server, so it must
        /// not be stopped by the breaker either: a later authentication method may still accept the user.
        if (params->unreachable_cooldown > std::chrono::seconds{0}
            && !params->password.empty()
            && !LDAPClient::isSimpleBindRequestTooLarge(*params))
        {
            const auto rit = ldap_reachability.find(server);
            if (rit != ldap_reachability.end())
            {
                const auto now = std::chrono::steady_clock::now();
                if (now < rit->second.until)
                {
                    /// Round up: while the breaker is open the reported number must never be zero.
                    const auto remaining_seconds = std::chrono::ceil<std::chrono::seconds>(rit->second.until - now).count();
                    throw Exception(ErrorCodes::LDAP_ERROR,
                                    "LDAP server '{}' is unreachable (last error: {}), authentication attempts are "
                                    "skipped for {} more second(s) because of 'unreachable_cooldown'",
                                    server, rit->second.last_error, remaining_seconds);
                }

                /// The entry is kept after the breaker expires: `last_success` and `last_failure`
                /// are needed to order later contacts by their timestamps.
            }
        }
    }

    LDAPSimpleAuthClient client(params.value());

    bool result = false;
    try
    {
        result = client.authenticate(role_search_params, role_search_results);
    }
    catch (const Exception &)
    {
        /// The timestamp is taken before any other work, so a failure whose LDAP call returned before
        /// a concurrent successful contact is still treated as the older evidence.
        const auto failure_timestamp = std::chrono::steady_clock::now();

        /// A successful bind is a response from the configured server even when a later search in
        /// this attempt fails. Record it with the time the bind completed, so a concurrent failure
        /// that is newer than the bind still arms the breaker.
        if (const auto contact_timestamp = client.getPrimaryServerContactTimestamp();
            contact_timestamp != std::chrono::steady_clock::time_point{})
        {
            recordLDAPSuccessfulContact(server, credentials, role_search_params, params_hash, contact_timestamp);
        }

        if (isLDAPConnectionError(client.getLastErrorCode()))
        {
            try
            {
                const String error_text = ldapResultCodeToString(client.getLastErrorCode());

                std::lock_guard lock(mutex);

                /// An attempt that was already in flight during a reload must not mark the server
                /// unreachable if the parameters of the server have changed since the attempt started.
                const auto pit = ldap_client_params_blueprint.find(server);
                if (pit != ldap_client_params_blueprint.end())
                {
                    auto current_params = pit->second;
                    current_params.user = credentials.getUserName();
                    current_params.password = credentials.getPassword();

                    /// The current configuration decides whether the breaker is enabled and for how
                    /// long: a reload may have changed `unreachable_cooldown` while the attempt was
                    /// in flight, and the captured parameters would still hold the old value.
                    if (current_params.unreachable_cooldown > std::chrono::seconds{0}
                        && params_hash == computeParamsHash(current_params, role_search_params))
                    {
                        auto & entry = ldap_reachability[server];
                        /// Only a failure newer than both the last successful contact and the last
                        /// recorded failure may arm the breaker. Otherwise a delayed failure from
                        /// before a successful contact would reopen the breaker on a reachable server.
                        if (entry.last_success < failure_timestamp && entry.last_failure < failure_timestamp)
                        {
                            entry.last_failure = failure_timestamp;
                            entry.until = failure_timestamp + current_params.unreachable_cooldown;
                            entry.last_error = error_text;
                        }
                    }
                }
            }
            catch (...)
            {
                /// Recording the failure allocates, and a failure there must not replace the
                /// authentication error that is being propagated.
                tryLogCurrentException("ExternalAuthenticators", "Failed to record an unreachable LDAP server");
            }
        }

        throw;
    }

    /// The configured server answered the bind request, possibly with invalid credentials, so it is
    /// reachable. A concurrent failure that completed before this response is overridden by newer
    /// evidence. An attempt rejected locally, for example for an empty or oversized password, has no
    /// contact timestamp and must not clear the breaker.
    if (const auto contact_timestamp = client.getPrimaryServerContactTimestamp();
        contact_timestamp != std::chrono::steady_clock::time_point{})
    {
        recordLDAPSuccessfulContact(server, credentials, role_search_params, params_hash, contact_timestamp);
    }

    const auto current_check_timestamp = std::chrono::steady_clock::now();
    if (check_timestamp)
        *check_timestamp = current_check_timestamp;
    FailPointInjection::pauseFailPoint(FailPoints::external_authenticators_pause_after_ldap_check);

    // Update the cache, but only if this is the latest check and the server is still configured in a compatible way.
    if (result)
    {
        std::lock_guard lock(mutex);

        // If the server was removed from the config while we were checking the password, we discard the current result.
        const auto pit = ldap_client_params_blueprint.find(server);
        if (pit == ldap_client_params_blueprint.end())
            return false;

        auto new_params = pit->second;
        new_params.user = credentials.getUserName();
        new_params.password = credentials.getPassword();

        const UInt128 new_params_hash = computeParamsHash(new_params, role_search_params);

        // If the critical server params have changed while we were checking the password, we discard the current result.
        if (params_hash != new_params_hash)
            return false;

        auto & entry = ldap_caches[server][credentials.getUserName()];
        if (entry.last_successful_authentication_timestamp < current_check_timestamp)
        {
            entry.last_successful_params_hash = params_hash;
            entry.last_successful_authentication_timestamp = current_check_timestamp;

            if (role_search_results)
                entry.last_successful_role_search_results = *role_search_results;
            else
                entry.last_successful_role_search_results.clear();
        }
        else if (
            entry.last_successful_params_hash != params_hash ||
            (
                role_search_params == nullptr ?
                !entry.last_successful_role_search_results.empty() :
                role_search_params->size() != entry.last_successful_role_search_results.size()
            )
        )
        {
            // Somehow a newer check with different params/password succeeded, so the current result is obsolete and we discard it.
            return false;
        }
    }

    return result;
}

bool ExternalAuthenticators::checkKerberosCredentials(const String & realm, const GSSAcceptorContext & credentials) const
{
    std::lock_guard lock(mutex);

    if (!kerberos_params.has_value())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Kerberos is not enabled");

    if (!credentials.isReady())
        return false;

    if (credentials.isFailed())
        return false;

    if (!realm.empty() && realm != credentials.getRealm())
        return false;

    return true;
}

GSSAcceptorContext::Params ExternalAuthenticators::getKerberosParams() const
{
    std::lock_guard lock(mutex);

    if (!kerberos_params.has_value())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Kerberos is not enabled");

    return kerberos_params.value();
}

HTTPAuthClientParams ExternalAuthenticators::getHTTPAuthenticationParams(const String& server) const
{
    std::lock_guard lock{mutex};

    const auto it = http_auth_servers.find(server);
    if (it == http_auth_servers.end())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "HTTP server '{}' is not configured", server);
    return it->second;
}

bool ExternalAuthenticators::checkHTTPBasicCredentials(
    const String & server, const BasicCredentials & credentials, const ClientInfo & client_info, SettingsChanges & settings) const
{
    /// The server splits Basic credentials at the first colon (RFC 7617), so it would check a user name
    /// with a colon as another user.
    if (credentials.getUserName().contains(':'))
        return false;

    auto params = getHTTPAuthenticationParams(server);
    HTTPBasicAuthClient<SettingsAuthResponseParser> client(params);

    auto [is_ok, settings_from_auth_server, settings_error]
        = client.authenticate(credentials.getUserName(), credentials.getPassword(), client_info.http_headers);

    if (settings_error)
        std::rethrow_exception(settings_error);

    if (is_ok)
        std::ranges::move(settings_from_auth_server, std::back_inserter(settings));

    return is_ok;
}
}
