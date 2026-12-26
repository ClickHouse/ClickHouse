#include <Access/UsersConfigParser.h>
#include <Access/AccessEntityIO.h>
#include <Access/Quota.h>
#include <Access/RowPolicy.h>
#include <Access/User.h>
#include <Access/Role.h>
#include <Access/SettingsProfile.h>
#include <Access/AccessControl.h>
#include <Access/resolveSetting.h>
#include <Access/Common/AuthenticationType.h>
#include <Access/Common/OneTimePassword.h>
#include <Access/AccessChangesNotifier.h>
#include <Dictionaries/IDictionary.h>
#include <Common/Config/ConfigReloader.h>
#include <Common/Logger.h>
#include <Common/MD5.h>
#include <Common/logger_useful.h>
#include <Common/SSHWrapper.h>
#include <Common/ProfileEvents.h>
#include <Common/StringUtils.h>
#include <Common/quoteString.h>
#include <Common/transformEndianness.h>
#include <IO/ReadHelpers.h>
#include <Core/Settings.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/Access/ASTGrantQuery.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <Parsers/Access/ParserGrantQuery.h>
#include <Parsers/parseQuery.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Poco/Util/XMLConfiguration.h>
#include <Poco/String.h>
#include <Poco/JSON/JSON.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Stringifier.h>
#include <algorithm>
#include <cstring>
#include <base/FnTraits.h>
#include <base/range.h>
#include <optional>
#include <string_view>
#include <unordered_set>
#include <boost/container/flat_set.hpp>


namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_ADDRESS_PATTERN_TYPE;
    extern const int THERE_IS_NO_PROFILE;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{
    /// The name of an access entity (and of a database or a table in a row policy) comes from a config key.
    /// The keys returned by `Poco::Util::AbstractConfiguration::keys` are escaped, because a dot, an opening square bracket,
    /// and a backslash have a special meaning in a key (see `Poco::Util::XMLConfiguration::escapeKey`).
    /// This function removes the escaping to get the name.
    String getNameFromConfigKey(const String & key)
    {
        return Poco::Util::XMLConfiguration::unescapeKey(key);
    }

    /// The key of a repeated element ends with its index (`name[1]`), which is not a part of the name of the element.
    /// Returns the key without the index. An escaped square bracket is a part of the name.
    String removeIndexFromConfigKey(const String & key)
    {
        for (size_t pos = 0; pos < key.size(); ++pos)
        {
            if (key[pos] == '\\')
                ++pos;
            else if (key[pos] == '[')
                return key.substr(0, pos);
        }
        return key;
    }

    /// Resolves a reference to an entity defined in `users.xml` against the set of IDs of such entities.
    /// Entities are now stored under their names, but a config written for an older server may
    /// reference them by the old name (e.g. `<profile>my\.profile</profile>`, see `UsersConfigParser::getLegacyName`)
    /// as a work-around for the previously-stored escaped name. To stay backward compatible we accept both spellings:
    /// the name first, then the old name. Returns `std::nullopt` when neither spelling is present in `allowed_ids`.
    std::optional<UUID> resolveIDFromUsersConfig(
        AccessEntityType type, const String & name, const std::unordered_set<UUID> & allowed_ids)
    {
        auto id = UsersConfigParser::generateID(type, name);
        if (allowed_ids.contains(id))
            return id;

        if (auto actual_name = UsersConfigParser::tryGetNameFromLegacyName(name))
        {
            id = UsersConfigParser::generateID(type, *actual_name);
            if (allowed_ids.contains(id))
                return id;
        }

        return std::nullopt;
    }

    template <typename T>
    void parseGrant(T & entity, const String & string_query, const std::unordered_set<UUID> & role_ids_from_users_config, const AccessControl & access_control, LoggerPtr log)
    {
        ParserGrantQuery parser;
        parser.setParseWithoutGrantees();

        String error_message;
        const char * pos = string_query.data();
        auto ast = tryParseQuery(parser, pos, pos + string_query.size(), error_message, false, "", false, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS, true);

        if (!ast)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Failed to parse grant query. Error: {}", error_message);

        checkAccessEntityHasNoQueryParameters(ast);

        auto & query = ast->as<ASTGrantQuery &>();

        if (query.roles && query.is_revoke)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Roles can't be revoked in config file");

        if (!query.cluster.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Can't grant on cluster using config file");

        if (query.grantees)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "You can't specify grantees in query using config file");

        query.access_rights_elements.throwIfFilterIsNotCompilable();

        for (auto & element : query.access_rights_elements)
        {
            if (query.is_revoke)
            {
                try
                {
                    entity.access.revoke(element);
                }
                catch (const Exception & e)
                {
                    /// Such a filter can't be revoked separately: revoke without it, as before, so existing configs keep their meaning.
                    if (!element.hasFilter() || e.code() != ErrorCodes::BAD_ARGUMENTS)
                        throw;
                    LOG_WARNING(
                        log,
                        "Grant query '{}' of {}: {}. Revoking without the filter",
                        string_query,
                        entity.formatTypeWithName(),
                        e.message());
                    element.filter.clear();
                    entity.access.revoke(element);
                }
            }
            else
                entity.access.grant(element);
        }

        if (query.roles)
        {
            const auto role_names = query.roles->names ? query.roles->names->toStrings() : Strings{};
            std::vector<UUID> roles_to_grant;
            roles_to_grant.reserve(role_names.size());

            for (const auto & role_name : role_names)
            {
                UUID role_id;
                if (auto resolved_id = resolveIDFromUsersConfig(AccessEntityType::ROLE, role_name, role_ids_from_users_config))
                {
                    role_id = *resolved_id;
                }
                else if (const auto role = access_control.find<Role>(role_name))
                {
                    role_id = *role;
                }
                else
                {
                    role_id = UsersConfigParser::generateID(AccessEntityType::ROLE, role_name);
                    LOG_WARNING(log, "Role {} is not defined and will be ignored for grant query '{}'.", role_name, string_query);
                }

                roles_to_grant.push_back(role_id);
            }

            if (query.admin_option)
                entity.granted_roles.grantWithAdminOption(roles_to_grant);
            else
                entity.granted_roles.grant(roles_to_grant);
        }
    }

    /// Throws if any user-level/flat authentication fields (password, ldap, etc.) coexist
    /// with <auth_methods> at the given config path.
    void validateNoFlatAuthFields(
        const Poco::Util::AbstractConfiguration & config,
        const String & config_path,
        const String & user_name)
    {
        static const std::unordered_set<std::string_view> auth_type_keys = {
            "no_password", "password", "password_sha256_hex", "password_sha256_salt", "password_scram_sha256_hex",
            "password_scram_sha256_salt", "password_double_sha1_hex", "password_bcrypt_hash", "ldap", "kerberos", "ssl_certificates",
            "ssh_keys", "http_authentication"
        };
        Poco::Util::AbstractConfiguration::Keys user_keys;
        config.keys(config_path, user_keys);
        for (const auto & key : user_keys)
        {
            if (auth_type_keys.contains(key))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Cannot specify both 'auth_methods' and '{}' for user {}. "
                    "Use either 'auth_methods' or individual fields, not both.", key, user_name);
        }
    }

    AuthenticationData createPasswordAuthData(
        AuthenticationType type,
        const String & password,
        const std::optional<OneTimePasswordSecret> & otp_secret,
        bool validate,
        bool is_hash)
    {
        AuthenticationData auth_data(type);
        if (is_hash)
            auth_data.setPasswordHashHex(password, otp_secret, validate);
        else
            auth_data.setPassword(password, otp_secret, validate);
        return auth_data;
    }

    /// The salt of `password_sha256_hex` is used as the string written in the config, so whitespace around it,
    /// e.g. from an XML formatter, would become a part of the salt and no password would match.
    String getSHA256Salt(const Poco::Util::AbstractConfiguration & config, const String & salt_path, const String & user_name)
    {
        String salt = config.getString(salt_path);
        if (!salt.empty() && (isWhitespaceASCII(salt.front()) || isWhitespaceASCII(salt.back())))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'password_sha256_salt' for user {} in path {} must not have leading or trailing whitespace.",
                user_name, salt_path);
        return salt;
    }

    /// The salt of `password_scram_sha256_hex` is decoded from base64 at each login and sent as is to PostgreSQL clients,
    /// so a value which is not base64 with padding would only show up as a failed login.
    String getScramSHA256Salt(const Poco::Util::AbstractConfiguration & config, const String & salt_path, const String & user_name)
    {
        String salt = config.getString(salt_path);

        size_t padding = 0;
        while (padding < 2 && padding < salt.size() && salt[salt.size() - 1 - padding] == '=')
            ++padding;

        const bool is_base64 = salt.size() % 4 == 0
            && std::all_of(salt.begin(), salt.end() - padding, [](char c) { return isAlphaNumericASCII(c) || c == '+' || c == '/'; });

        if (!is_base64)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'password_scram_sha256_salt' for user {} in path {} must be a base64 string with padding and without whitespace.",
                user_name, salt_path);
        return salt;
    }

    AuthenticationData parseUserAuthMethod(
        const Poco::Util::AbstractConfiguration & config,
        const String & user_name,
        const String & auth_method_path,
        const std::optional<OneTimePasswordSecret> & otp_secret)
    {
        const bool validate = true;

        bool has_no_password = config.has(auth_method_path + ".no_password");

        const auto password_plaintext_config = auth_method_path + ".password";
        bool has_password_plaintext = config.has(password_plaintext_config);

        const auto password_sha256_hex_config = auth_method_path + ".password_sha256_hex";
        bool has_password_sha256_hex = config.has(password_sha256_hex_config);

        /// A salt is not an authentication type by itself: it belongs to the hash element of the same type.
        const auto password_sha256_salt_config = auth_method_path + ".password_sha256_salt";
        bool has_password_sha256_salt = config.has(password_sha256_salt_config);

        const auto scram_password_config = auth_method_path + ".password_scram_sha256_hex";
        bool has_scram_password_sha256_hex = config.has(scram_password_config);

        const auto scram_password_salt_config = auth_method_path + ".password_scram_sha256_salt";
        bool has_scram_password_sha256_salt = config.has(scram_password_salt_config);

        const auto password_double_sha1_hex_config = auth_method_path + ".password_double_sha1_hex";
        bool has_password_double_sha1_hex = config.has(password_double_sha1_hex_config);

        const auto password_bcrypt_hash_config = auth_method_path + ".password_bcrypt_hash";
        bool has_password_bcrypt_hash = config.has(password_bcrypt_hash_config);

        const auto ldap_config = auth_method_path + ".ldap";
        bool has_ldap = config.has(ldap_config);

        const auto kerberos_config = auth_method_path + ".kerberos";
        bool has_kerberos = config.has(kerberos_config);

        const auto certificates_config = auth_method_path + ".ssl_certificates";
        bool has_certificates = config.has(certificates_config);

        const auto ssh_keys_config = auth_method_path + ".ssh_keys";
        bool has_ssh_keys = config.has(ssh_keys_config);

        const auto http_auth_config = auth_method_path + ".http_authentication";
        bool has_http_auth = config.has(http_auth_config);

        size_t num_authentication_types = has_no_password + has_password_plaintext + has_password_sha256_hex + has_password_double_sha1_hex
            + has_password_bcrypt_hash + has_ldap + has_kerberos + has_certificates + has_ssh_keys + has_http_auth
            + has_scram_password_sha256_hex;

        if (num_authentication_types > 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Cannot specify multiple authentication methods for user {} at {}. "
                "Specify only one authentication method.", user_name, auth_method_path);

        if (num_authentication_types < 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "At least one authentication type (one of 'password', "
                "'password_sha256_hex', 'password_scram_sha256_hex', 'password_double_sha1_hex', 'password_bcrypt_hash', 'no_password', "
                "'ldap', 'kerberos', 'ssl_certificates', 'ssh_keys', 'http_authentication') must be specified for user {} in path {}.",
                user_name, auth_method_path);

        if (has_password_sha256_salt && !has_password_sha256_hex)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'password_sha256_salt' can be specified only together with 'password_sha256_hex' for user {} in path {}.",
                user_name, auth_method_path);

        if (has_scram_password_sha256_salt && !has_scram_password_sha256_hex)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "'password_scram_sha256_salt' can be specified only together with 'password_scram_sha256_hex' for user {} in path {}.",
                user_name, auth_method_path);

        AuthenticationData auth_data;

        if (has_no_password && otp_secret)
        {
            auth_data = createPasswordAuthData(AuthenticationType::NO_PASSWORD, "", otp_secret, validate, false);
        }
        else if (has_no_password)
        {
            auth_data = AuthenticationData(AuthenticationType::NO_PASSWORD);
        }
        else if (has_password_plaintext)
        {
            const auto password = config.getString(password_plaintext_config);
            auth_data = createPasswordAuthData(AuthenticationType::PLAINTEXT_PASSWORD, password, otp_secret, validate, false);
        }
        else if (has_password_sha256_hex)
        {
            const auto password = config.getString(password_sha256_hex_config);
            auth_data = createPasswordAuthData(AuthenticationType::SHA256_PASSWORD, password, otp_secret, validate, true);
            /// Same value as `SALT` in `CREATE USER ... IDENTIFIED WITH sha256_hash BY ... SALT ...`:
            /// the hash is `SHA256(password || salt)`, with the salt appended as the string written here.
            if (has_password_sha256_salt)
                auth_data.setSalt(getSHA256Salt(config, password_sha256_salt_config, user_name));
        }
        else if (has_scram_password_sha256_hex)
        {
            const auto password = config.getString(scram_password_config);
            auth_data = createPasswordAuthData(AuthenticationType::SCRAM_SHA256_PASSWORD, password, otp_secret, validate, true);
            /// Same value as `SALT` in `CREATE USER ... IDENTIFIED WITH scram_sha256_hash BY ... SALT ...`:
            /// the salt is base64-encoded, and the hash is PBKDF2-HMAC-SHA256 over the decoded salt with 4096 iterations.
            if (has_scram_password_sha256_salt)
                auth_data.setSalt(getScramSHA256Salt(config, scram_password_salt_config, user_name));
        }
        else if (has_password_double_sha1_hex)
        {
            const auto password = config.getString(password_double_sha1_hex_config);
            auth_data = createPasswordAuthData(AuthenticationType::DOUBLE_SHA1_PASSWORD, password, otp_secret, validate, true);
        }
        else if (has_password_bcrypt_hash)
        {
            const auto hash = config.getString(password_bcrypt_hash_config);
            auth_data = AuthenticationData(AuthenticationType::BCRYPT_PASSWORD);
            auth_data.setPasswordHashBinary(AuthenticationData::Util::stringToDigest(hash), otp_secret, validate);
        }
        else if (has_ldap)
        {
            if (!config.has(ldap_config + ".server"))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing mandatory 'server' in 'ldap', with LDAP server name, for user {}.", user_name);

            const auto server = config.getString(ldap_config + ".server");
            if (server.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "LDAP server name cannot be empty for user {}.", user_name);
            auth_data = AuthenticationData(AuthenticationType::LDAP);
            auth_data.setLDAPServerName(server);
        }
        else if (has_kerberos)
        {
            const auto realm = config.getString(kerberos_config + ".realm", "");
            auth_data = AuthenticationData(AuthenticationType::KERBEROS);
            auth_data.setKerberosRealm(realm);
        }
        else if (has_certificates)
        {
#if USE_SSL
            auth_data = AuthenticationData(AuthenticationType::SSL_CERTIFICATE);

            /// Fill list of allowed certificates.
            Poco::Util::AbstractConfiguration::Keys keys;
            config.keys(certificates_config, keys);
            for (const String & key : keys)
            {
                if (key.starts_with("common_name"))
                {
                    String value = config.getString(certificates_config + "." + key);
                    auth_data.addSSLCertificateSubject(X509Certificate::Subjects::Type::CN, std::move(value));
                }
                else if (key.starts_with("subject_alt_name"))
                {
                    String value = config.getString(certificates_config + "." + key);
                    if (value.empty())
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected ssl_certificates.subject_alt_name to not be empty");
                    auth_data.addSSLCertificateSubject(X509Certificate::Subjects::Type::SAN, std::move(value));
                }
                else
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown certificate pattern type: {}", key);
            }
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "SSL certificates support is disabled, because ClickHouse was built without SSL library");
#endif
        }
        else if (has_ssh_keys)
        {
#if USE_SSH
            auth_data = AuthenticationData(AuthenticationType::SSH_KEY);

            Poco::Util::AbstractConfiguration::Keys entries;
            config.keys(ssh_keys_config, entries);
            std::vector<SSHKey> keys;
            for (const String& entry : entries)
            {
                const auto conf_pref = ssh_keys_config + "." + entry + ".";
                if (entry.starts_with("ssh_key"))
                {
                    String type;
                    String base64_key;
                    if (config.has(conf_pref + "type"))
                    {
                        type = config.getString(conf_pref + "type");
                    }
                    else
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected type field in {} entry", entry);
                    if (config.has(conf_pref + "base64_key"))
                    {
                        base64_key = config.getString(conf_pref + "base64_key");
                    }
                    else
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Expected base64_key field in {} entry", entry);


                    try
                    {
                        keys.emplace_back(SSHKeyFactory::makePublicKeyFromBase64(base64_key, type));
                    }
                    catch (const std::invalid_argument &)
                    {
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Bad SSH key in entry: {}", entry);
                    }
                }
                else
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown ssh_key entry pattern type: {}", entry);
            }
            auth_data.setSSHKeys(std::move(keys));
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "SSH is disabled, because ClickHouse is built without libssh");
#endif
        }
        else if (has_http_auth)
        {
            bool has_server_elt = config.has(http_auth_config + ".server");
            bool has_scheme_elt = config.has(http_auth_config + ".scheme");

            if (has_server_elt && has_scheme_elt)
            {
                auto server = config.getString(http_auth_config + ".server");
                auto scheme = config.getString(http_auth_config + ".scheme");

                if (server.empty())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "HTTP authentication server name cannot be empty for user {}.", user_name);

                auth_data = AuthenticationData(AuthenticationType::HTTP);
                auth_data.setHTTPAuthenticationServerName(server);
                auth_data.setHTTPAuthenticationScheme(parseHTTPAuthenticationScheme(scheme));
            }
            else if (has_server_elt)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Missing mandatory 'scheme' in 'http_authentication' for user {}.", user_name);
            }
            else if (has_scheme_elt)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Missing mandatory 'server' in 'http_authentication' for user {}.", user_name);
            }
            else
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Missing mandatory 'server' and 'scheme' in 'http_authentication' for user {}.", user_name);
            }
        }

        return auth_data;
    }

    void validateUserAuthenticationMethods(
        const std::vector<AuthenticationData> & authentication_methods,
        const String & user_name,
        bool allow_no_password,
        bool allow_plaintext_password,
        const std::optional<OneTimePasswordSecret> & otp_secret)
    {
        bool has_no_password = false;
        bool has_password_method = false;
        for (const auto & authentication_method : authentication_methods)
        {
            auto auth_type = authentication_method.getType();

            if (auth_type == AuthenticationType::NO_PASSWORD)
            {
                has_no_password = true;
            }

            if (AuthenticationTypeInfo::get(auth_type).is_password || auth_type == AuthenticationType::NO_PASSWORD)
            {
                has_password_method = true;
            }

            if (((auth_type == AuthenticationType::NO_PASSWORD) && !allow_no_password) ||
                ((auth_type == AuthenticationType::PLAINTEXT_PASSWORD) && !allow_plaintext_password))
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Authentication type {} is not allowed, check the setting allow_{} in the server configuration",
                                toString(auth_type), AuthenticationTypeInfo::get(auth_type).name);
            }
        }

        if (has_no_password && authentication_methods.size() > 1)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "'no_password' cannot be combined with other authentication methods for user {}.", user_name);
        }

        if (otp_secret && !has_password_method)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "One-time password can be used only with password based authentication for user {}.", user_name);
        }
    }

    /// The authentication methods of the user at `user_config`: the one given by the fields of the user itself, or
    /// the ones under `auth_methods`, each with the one-time password of the user, if it has one.
    std::vector<AuthenticationData> parseUserAuthMethods(
        const Poco::Util::AbstractConfiguration & config,
        const String & user_name,
        const String & user_config,
        bool allow_no_password,
        bool allow_plaintext_password)
    {
        const auto auth_methods_config = user_config + ".auth_methods";
        bool has_auth_methods = config.has(auth_methods_config);

        std::optional<OneTimePasswordSecret> otp_secret;
        if (config.has(user_config + ".time_based_one_time_password"))
        {
            String otp_secret_key = config.getString(user_config + ".time_based_one_time_password.secret");

            std::optional<Int32> num_digits;
            if (config.has(user_config + ".time_based_one_time_password.digits"))
                num_digits = config.getInt(user_config + ".time_based_one_time_password.digits");

            std::optional<Int32> period;
            if (config.has(user_config + ".time_based_one_time_password.period"))
                period = config.getInt(user_config + ".time_based_one_time_password.period");

            std::optional<String> algorithm_name;
            if (config.has(user_config + ".time_based_one_time_password.algorithm"))
                algorithm_name = config.getString(user_config + ".time_based_one_time_password.algorithm");

            otp_secret.emplace(otp_secret_key, OneTimePasswordParams(num_digits, period, algorithm_name));
        }

        std::vector<AuthenticationData> authentication_methods;
        if (has_auth_methods)
        {
            validateNoFlatAuthFields(config, user_config, user_name);

            Poco::Util::AbstractConfiguration::Keys auth_methods;
            config.keys(auth_methods_config, auth_methods);
            for (const auto & auth_method : auth_methods)
            {
                const String auth_method_path = auth_methods_config + "." + auth_method;
                if (config.has(auth_method_path + ".time_based_one_time_password"))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "'time_based_one_time_password' cannot be specified inside an individual authentication method for user {}. "
                        "It must be configured at the user level, outside of 'auth_methods'.", user_name);
                authentication_methods.emplace_back(parseUserAuthMethod(config, user_name, auth_method_path, otp_secret));
            }

            if (authentication_methods.empty())
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "'auth_methods' must contain at least one authentication method for user {}.", user_name);
            }
        }
        else
        {
            authentication_methods.emplace_back(parseUserAuthMethod(config, user_name, user_config, otp_secret));
        }

        chassert(!authentication_methods.empty());

        validateUserAuthenticationMethods(authentication_methods, user_name, allow_no_password, allow_plaintext_password, otp_secret);
        return authentication_methods;
    }

    UserPtr parseUser(
        const Poco::Util::AbstractConfiguration & config,
        String user_name,
        const std::unordered_set<UUID> & allowed_profile_ids,
        const std::unordered_set<UUID> & role_ids_from_users_config,
        const AccessControl & access_control,
        bool allow_no_password,
        bool allow_plaintext_password,
        LoggerPtr log)
    {
        auto user = std::make_shared<User>();
        String user_config = "users." + user_name;

        user->setName(getNameFromConfigKey(user_name));

        user->authentication_methods = parseUserAuthMethods(config, user_name, user_config, allow_no_password, allow_plaintext_password);

        const auto profile_name_config = user_config + ".profile";
        if (config.has(profile_name_config))
        {
            auto profile_name = config.getString(profile_name_config);
            auto profile_id = resolveIDFromUsersConfig(AccessEntityType::SETTINGS_PROFILE, profile_name, allowed_profile_ids);
            if (!profile_id)
                throw Exception(ErrorCodes::THERE_IS_NO_PROFILE, "Profile {} was not found", profile_name);
            SettingsProfileElement profile_element;
            profile_element.parent_profile = *profile_id;
            user->settings.push_back(std::move(profile_element));
        }

        /// Fill list of allowed hosts.
        const auto networks_config = user_config + ".networks";
        if (config.has(networks_config))
        {
            Poco::Util::AbstractConfiguration::Keys keys;
            config.keys(networks_config, keys);
            user->allowed_client_hosts.clear();
            for (const String & key : keys)
            {
                String value = config.getString(networks_config + "." + key);
                if (key.starts_with("ip"))
                    user->allowed_client_hosts.addSubnet(value);
                else if (key.starts_with("host_regexp"))
                    user->allowed_client_hosts.addNameRegexp(value);
                else if (key.starts_with("host"))
                    user->allowed_client_hosts.addName(value);
                else
                    throw Exception(ErrorCodes::UNKNOWN_ADDRESS_PATTERN_TYPE, "Unknown address pattern type: {}", key);
            }
        }

        /// Fill list of allowed databases.
        const auto databases_config = user_config + ".allow_databases";
        std::optional<Strings> databases;
        if (config.has(databases_config))
        {
            Poco::Util::AbstractConfiguration::Keys keys;
            config.keys(databases_config, keys);
            databases.emplace();
            databases->reserve(keys.size());
            for (const auto & key : keys)
            {
                const auto database_name = config.getString(databases_config + "." + key);
                databases->push_back(database_name);
            }
        }

        /// Fill list of allowed dictionaries.
        const auto dictionaries_config = user_config + ".allow_dictionaries";
        std::optional<Strings> dictionaries;
        if (config.has(dictionaries_config))
        {
            Poco::Util::AbstractConfiguration::Keys keys;
            config.keys(dictionaries_config, keys);
            dictionaries.emplace();
            dictionaries->reserve(keys.size());
            for (const auto & key : keys)
            {
                const auto dictionary_name = config.getString(dictionaries_config + "." + key);
                dictionaries->push_back(dictionary_name);
            }
        }

        const auto grants_config = user_config + ".grants";
        std::optional<Strings> grant_queries;
        if (config.has(grants_config))
        {
            Poco::Util::AbstractConfiguration::Keys keys;
            config.keys(grants_config, keys);
            grant_queries.emplace();
            grant_queries->reserve(keys.size());
            for (const auto & key : keys)
            {
                const auto query = config.getString(grants_config + "." + key);
                grant_queries->push_back(query);
            }
        }

        bool access_management = config.getBool(user_config + ".access_management", false);
        bool named_collection_control = config.getBool(user_config + ".named_collection_control", false) || config.getBool(user_config + ".named_collection_admin", false);
        bool show_named_collections_secrets = config.getBool(user_config + ".show_named_collections_secrets", false);

        if (grant_queries)
            if (databases || dictionaries || access_management || named_collection_control || show_named_collections_secrets)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Any other access control settings can't be specified with `grants`");

        if (grant_queries)
        {
            for (const auto & string_query : *grant_queries)
                parseGrant(*user, string_query, role_ids_from_users_config, access_control, log);
        }
        else
        {
            /// By default all databases are accessible
            /// and the user can grant everything he has.
            user->access.grantWithGrantOption(AccessType::ALL);

            if (databases)
            {
                /// Flags with a parameter that the settings below decide on are kept.
                user->access.revoke(
                    AccessFlags::allFlags() - AccessFlags::allGlobalFlags() - AccessFlags::allNamedCollectionFlags()
                    - AccessFlags::allUserNameFlags());
                user->access.grantWithGrantOption(AccessType::TABLE_ENGINE);
                user->access.grantWithGrantOption(AccessFlags::allDictionaryFlags(), IDictionary::NO_DATABASE_TAG);
                for (const String & database : *databases)
                    user->access.grantWithGrantOption(AccessFlags::allFlagsGrantableOnDatabaseLevel(), database);
            }

            if (dictionaries)
            {
                user->access.revoke(AccessFlags::allDictionaryFlags(), IDictionary::NO_DATABASE_TAG);
                for (const String & dictionary : *dictionaries)
                    user->access.grantWithGrantOption(AccessFlags::allDictionaryFlags(), IDictionary::NO_DATABASE_TAG, dictionary);
            }

            if (!access_management)
            {
                user->access.revoke(AccessType::ACCESS_MANAGEMENT);
                /// `IMPERSONATE` is not a part of `ACCESS MANAGEMENT`, but a user who must not manage the access
                /// must not get around that by acting as a user who may.
                user->access.revoke(AccessType::IMPERSONATE);
                user->access.revokeGrantOption(AccessType::ALL);
            }

            if (!named_collection_control)
            {
                user->access.revoke(AccessType::NAMED_COLLECTION_ADMIN);
            }

            if (!show_named_collections_secrets)
            {
                user->access.revoke(AccessType::SHOW_NAMED_COLLECTIONS_SECRETS);
            }
        }

        String default_database = config.getString(user_config + ".default_database", "");
        user->default_database = default_database;

        return user;
    }

    RolePtr parseRole(
        const Poco::Util::AbstractConfiguration & config,
        const String & role_name,
        const std::unordered_set<UUID> & role_ids_from_users_config,
        const AccessControl & access_control,
        LoggerPtr log)
    {
        auto role = std::make_shared<Role>();
        String role_config = "roles." + role_name;

        role->setName(getNameFromConfigKey(role_name));

        const auto grants_config = role_config + ".grants";
        if (config.has(grants_config))
        {
            Poco::Util::AbstractConfiguration::Keys keys;
            config.keys(grants_config, keys);
            for (const auto & key : keys)
            {
                const auto query = config.getString(grants_config + "." + key);
                parseGrant(*role, query, role_ids_from_users_config, access_control, log);
            }
        }

        return role;
    }


    QuotaPtr parseQuota(const Poco::Util::AbstractConfiguration & config, const String & quota_name, const std::vector<UUID> & user_ids)
    {
        auto quota = std::make_shared<Quota>();

        auto parse_prefix_bits = [&](const String & path, UInt8 max_bits) -> std::optional<MaskBits>
        {
            if (!config.has(path))
                return std::nullopt;

            UInt64 raw_value = config.getUInt64(path);
            if (raw_value > max_bits)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Quota {}: {} must be between 0 and {}", quota_name, path, static_cast<unsigned>(max_bits));

            return MaskBits{static_cast<UInt8>(raw_value)};
        };

        String quota_config = "quotas." + quota_name;

        quota->setName(getNameFromConfigKey(quota_name));
        if (config.has(quota_config + ".keyed_by_ip"))
        {
            quota->key_type = QuotaKeyType::IP_ADDRESS;
            quota->ipv4_prefix_bits = parse_prefix_bits(quota_config + ".ipv4_prefix_bits", 32);
            quota->ipv6_prefix_bits = parse_prefix_bits(quota_config + ".ipv6_prefix_bits", 128);
        }
        else if (config.has(quota_config + ".keyed_by_forwarded_ip"))
        {
            quota->key_type = QuotaKeyType::FORWARDED_IP_ADDRESS;
            quota->ipv4_prefix_bits = parse_prefix_bits(quota_config + ".ipv4_prefix_bits", 32);
            quota->ipv6_prefix_bits = parse_prefix_bits(quota_config + ".ipv6_prefix_bits", 128);
        }
        else if (config.has(quota_config + ".keyed_by_normalized_query_hash"))
            quota->key_type = QuotaKeyType::NORMALIZED_QUERY_HASH;
        else if (config.has(quota_config + ".keyed"))
            quota->key_type = QuotaKeyType::CLIENT_KEY_OR_USER_NAME;
        else
            quota->key_type = QuotaKeyType::USER_NAME;

        /// Prefix bits are only meaningful for IP-based keys. Reject the config instead of
        /// silently ignoring them, mirroring the SQL path which rejects the same mismatch.
        if ((config.has(quota_config + ".ipv4_prefix_bits") || config.has(quota_config + ".ipv6_prefix_bits"))
            && quota->key_type != QuotaKeyType::IP_ADDRESS
            && quota->key_type != QuotaKeyType::FORWARDED_IP_ADDRESS)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Quota {}: ipv4_prefix_bits and ipv6_prefix_bits can only be used with keyed_by_ip or keyed_by_forwarded_ip",
                quota_name);

        Poco::Util::AbstractConfiguration::Keys interval_keys;
        config.keys(quota_config, interval_keys);

        for (const String & interval_key : interval_keys)
        {
            if (!startsWith(interval_key, "interval"))
                continue;

            String interval_config = quota_config + "." + interval_key;
            std::chrono::seconds duration{config.getInt(interval_config + ".duration", 0)};
            if (duration.count() <= 0) /// Skip quotas with non-positive duration.
                continue;

            quota->all_limits.emplace_back();
            auto & limits = quota->all_limits.back();
            limits.duration = duration;
            limits.randomize_interval = config.getBool(interval_config + ".randomize", false);

            for (auto quota_type : collections::range(QuotaType::MAX))
            {
                const auto & type_info = QuotaTypeInfo::get(quota_type);
                auto value = config.getString(interval_config + "." + type_info.name, "0");
                if (value != "0")
                    limits.max[static_cast<size_t>(quota_type)] = type_info.stringToValue(value);
            }

            /// Any other tag inside the interval defines a limit over the profile event with
            /// that name, e.g. <S3GetObject>1000</S3GetObject>. Like for the predefined
            /// resource types, 0 means "unlimited".
            Poco::Util::AbstractConfiguration::Keys limit_keys;
            config.keys(interval_config, limit_keys);
            for (const String & limit_key : limit_keys)
            {
                if (limit_key == "duration" || limit_key == "randomize" || limit_key.starts_with('@'))
                    continue;

                bool is_predefined = false;
                for (auto quota_type : collections::range(QuotaType::MAX))
                    is_predefined |= (QuotaTypeInfo::get(quota_type).name == limit_key);
                if (is_predefined)
                    continue;

                if (!ProfileEvents::tryGetByName(limit_key))
                {
                    /// Unknown tags inside the interval have always been ignored, so a typo can't
                    /// break the server startup; but it deserves a warning.
                    LOG_WARNING(getLogger("UsersConfigParser"),
                        "Quota {}: unknown limit {}: neither a predefined resource type nor a profile event (see the `system.events` table). This limit is ignored",
                        backQuote(quota_name), backQuote(limit_key));
                    continue;
                }

                /// Parse the value with the same rules as the DDL path, so that byte- and
                /// time-valued events accept the size suffixes (e.g. `100G`). An explicitly
                /// written tag always creates an entry, even with the value 0, which means
                /// "track this event but do not limit it".
                auto value = trim(config.getString(interval_config + "." + limit_key, "0"), isWhitespaceASCII);
                limits.profile_events_max[limit_key] = parseWithSizeSuffix<QuotaValue>(value);
            }
        }

        quota->to_roles.add(user_ids);
        return quota;
    }


    SettingsProfileElements parseSettingsConstraints(const Poco::Util::AbstractConfiguration & config,
                                                     const String & path_to_constraints,
                                                     const AccessControl & access_control)
    {
        SettingsProfileElements profile_elements;
        Poco::Util::AbstractConfiguration::Keys keys;
        config.keys(path_to_constraints, keys);

        for (const String & setting_name : keys)
        {
            access_control.checkSettingNameIsAllowed(setting_name);

            SettingsProfileElement profile_element;
            profile_element.setting_name = setting_name;
            Poco::Util::AbstractConfiguration::Keys constraint_types;
            String path_to_name = path_to_constraints + "." + setting_name;
            config.keys(path_to_name, constraint_types);

            size_t writability_count = 0;
            for (const String & constraint_type : constraint_types)
            {
                if (constraint_type == "min")
                    profile_element.min_value = settingStringToValueUtil(setting_name, config.getString(path_to_name + "." + constraint_type));
                else if (constraint_type == "max")
                    profile_element.max_value = settingStringToValueUtil(setting_name, config.getString(path_to_name + "." + constraint_type));
                /// When the xml config is parsed, the first constraint_type is parsed as `disallowed` and the subsequent ones are parsed as
                /// disallowed[1], disallowed[2] and so on. So, both `disallowed` and `disallowed[` should be considered as valid constraint types.
                /// Example:
                ///   <constraints>
                ///     <max_execution_time>
                ///         <max>50</max>
                ///         <disallowed>3</disallowed>
                ///         <disallowed>4</disallowed>
                ///         <disallowed>5</disallowed>
                ///     </max_execution_time>
                /// </constraints>
                else if (constraint_type == "disallowed" || constraint_type.starts_with("disallowed["))
                    profile_element.disallowed_values.push_back(settingStringToValueUtil(setting_name, config.getString(path_to_name + "." + constraint_type)));
                else if (constraint_type == "readonly" || constraint_type == "const")
                {
                    writability_count++;
                    profile_element.writability = SettingConstraintWritability::CONST;
                }
                else if (constraint_type == "changeable_in_readonly")
                {
                    writability_count++;
                    if (access_control.doesSettingsConstraintsReplacePrevious())
                        profile_element.writability = SettingConstraintWritability::CHANGEABLE_IN_READONLY;
                    else
                        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Setting changeable_in_readonly for {} is not allowed "
                                        "unless settings_constraints_replace_previous is enabled", setting_name);
                }
                else
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Setting {} value for {} isn't supported", constraint_type, setting_name);
            }
            if (writability_count > 1)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Not more than one constraint writability specifier "
                                "(const/readonly/changeable_in_readonly) is allowed for {}", setting_name);

            profile_elements.push_back(std::move(profile_element));
        }

        return profile_elements;
    }

    std::shared_ptr<SettingsProfile> parseSettingsProfile(
        const Poco::Util::AbstractConfiguration & config,
        const String & profile_name,
        const std::unordered_set<UUID> & allowed_parent_profile_ids,
        const AccessControl & access_control)
    {
        auto profile = std::make_shared<SettingsProfile>();
        String profile_config = "profiles." + profile_name;

        profile->setName(getNameFromConfigKey(profile_name));

        Poco::Util::AbstractConfiguration::Keys keys;
        config.keys(profile_config, keys);

        for (const std::string & key : keys)
        {
            if (key == "profile" || key.starts_with("profile["))
            {
                String parent_profile_name = config.getString(profile_config + "." + key);
                auto parent_profile_id = resolveIDFromUsersConfig(AccessEntityType::SETTINGS_PROFILE, parent_profile_name, allowed_parent_profile_ids);
                if (!parent_profile_id)
                    throw Exception(ErrorCodes::THERE_IS_NO_PROFILE, "Parent profile '{}' was not found", parent_profile_name);
                SettingsProfileElement profile_element;
                profile_element.parent_profile = *parent_profile_id;
                profile->elements.emplace_back(std::move(profile_element));
                continue;
            }

            if (key == "constraints" || key.starts_with("constraints["))
            {
                profile->elements.merge(parseSettingsConstraints(config, profile_config + "." + key, access_control));
                continue;
            }

            const auto & setting_name = key;
            access_control.checkSettingNameIsAllowed(setting_name);

            SettingsProfileElement profile_element;
            profile_element.setting_name = setting_name;
            profile_element.value = settingStringToValueUtil(setting_name, config.getString(profile_config + "." + key));
            profile->elements.emplace_back(std::move(profile_element));
        }

        return profile;
    }
}


UsersConfigParser::UsersConfigParser(AccessControl & access_control_)
    : access_control(access_control_)
    , log(getLogger("UsersConfigParser"))
{
}

UUID UsersConfigParser::generateID(AccessEntityType type, const String & name)
{
    MD5Hasher md5;
    if (type == AccessEntityType::ROLE || type == AccessEntityType::QUOTA || type == AccessEntityType::SETTINGS_PROFILE)
    {
        /// Roles, quotas, and settings profiles from `users.xml` used to be stored under their old names
        /// (e.g. `my\.role`, see `getLegacyName`), and their IDs were generated from these names. Keep generating
        /// the IDs from the very same strings, so that the references to these entities persisted in other access storages
        /// (by ID) still resolve. The names of users have been un-escaped earlier, and their IDs are generated from the names.
        md5.update(getLegacyName(name));
    }
    else
    {
        md5.update(name);
    }
    char type_storage_chars[] = " USRSXML";
    type_storage_chars[0] = AccessEntityTypeInfo::get(type).unique_char;
    md5.update(type_storage_chars, strlen(type_storage_chars));
    const auto digest = md5.finalize();
    UUID result;
    static_assert(sizeof(result) == MD5Hasher::DIGEST_SIZE);
    memcpy(&result, digest.data(), digest.size());
    transformEndianness<std::endian::native, std::endian::little>(result);
    return result;
}

UUID UsersConfigParser::generateID(const IAccessEntity & entity) { return generateID(entity.getType(), entity.getName()); }

String UsersConfigParser::getLegacyName(const String & name)
{
    return Poco::replace(name, ".", "\\.");
}

std::optional<String> UsersConfigParser::tryGetNameFromLegacyName(const String & legacy_name)
{
    /// The inverse of `getLegacyName`: an old name has a backslash before every dot.
    String name = Poco::replace(legacy_name, "\\.", ".");
    if (name == legacy_name || getLegacyName(name) != legacy_name)
        return {};
    return name;
}


std::vector<AuthenticationData> UsersConfigParser::parseUserAuthenticationMethods(
    const Poco::Util::AbstractConfiguration & config, const String & user_name)
{
    /// The name of an element is escaped in the key (see `getNameFromConfigKey`).
    const String user_config = "users." + Poco::Util::XMLConfiguration::escapeKey(user_name);
    if (!config.has(user_config))
        return {};
    return parseUserAuthMethods(config, user_name, user_config, /* allow_no_password = */ true, /* allow_plaintext_password = */ true);
}

std::vector<AccessEntityPtr> UsersConfigParser::parseUsers(
    const Poco::Util::AbstractConfiguration & config,
    const std::unordered_set<UUID> & allowed_profile_ids,
    const std::unordered_set<UUID> & role_ids_from_users_config) const
{
    Poco::Util::AbstractConfiguration::Keys user_names;
    config.keys("users", user_names);

    bool no_password_allowed = access_control.isNoPasswordAllowed();
    bool plaintext_password_allowed = access_control.isPlaintextPasswordAllowed();

    std::vector<AccessEntityPtr> users;
    users.reserve(user_names.size());
    for (const auto & user_name : user_names)
    {
        try
        {
            users.push_back(parseUser(config, user_name, allowed_profile_ids, role_ids_from_users_config, access_control, no_password_allowed, plaintext_password_allowed, log));
        }
        catch (Exception & e)
        {
            e.addMessage(fmt::format("while parsing user '{}' in users configuration file", user_name));
            throw;
        }
    }

    return users;
}

std::vector<AccessEntityPtr> UsersConfigParser::parseRoles(
    const Poco::Util::AbstractConfiguration & config,
    const std::unordered_set<UUID> & role_ids_from_users_config) const
{
    Poco::Util::AbstractConfiguration::Keys role_names;
    config.keys("roles", role_names);

    std::vector<AccessEntityPtr> roles;
    roles.reserve(role_names.size());
    for (const auto & role_name : role_names)
    {
        try
        {
            roles.push_back(parseRole(config, role_name, role_ids_from_users_config, access_control, log));
        }
        catch (Exception & e)
        {
            e.addMessage(fmt::format("while parsing roles '{}' in users configuration file", role_name));
            throw;
        }
    }

    return roles;
}


std::vector<AccessEntityPtr> UsersConfigParser::parseQuotas(const Poco::Util::AbstractConfiguration & config) const
{
    const auto quota_ids = getAllowedIDs(config, "quotas", AccessEntityType::QUOTA);

    Poco::Util::AbstractConfiguration::Keys user_names;
    config.keys("users", user_names);
    std::unordered_map<UUID, std::vector<UUID>> quota_to_user_ids;
    for (const auto & user_name : user_names)
    {
        if (config.has("users." + user_name + ".quota"))
        {
            /// The `<quota>` value is a plain text reference to a quota by its name. It is resolved the same way as
            /// a reference to a settings profile or a role: both the name and the old name used as a work-around
            /// (e.g. `<quota>my\.quota</quota>`) refer to the quota.
            String quota_name = config.getString("users." + user_name + ".quota");
            if (auto quota_id = resolveIDFromUsersConfig(AccessEntityType::QUOTA, quota_name, quota_ids))
                quota_to_user_ids[*quota_id].push_back(generateID(AccessEntityType::USER, getNameFromConfigKey(user_name)));
        }
    }

    Poco::Util::AbstractConfiguration::Keys quota_names;
    config.keys("quotas", quota_names);

    std::vector<AccessEntityPtr> quotas;
    quotas.reserve(quota_names.size());

    for (const auto & quota_name : quota_names)
    {
        try
        {
            /// `quota_name` is a config key, while `quota_to_user_ids` is keyed by the ID of the quota.
            auto it = quota_to_user_ids.find(generateID(AccessEntityType::QUOTA, getNameFromConfigKey(quota_name)));
            const std::vector<UUID> & quota_users = (it != quota_to_user_ids.end()) ? std::move(it->second) : std::vector<UUID>{};
            quotas.push_back(parseQuota(config, quota_name, quota_users));
        }
        catch (Exception & e)
        {
            e.addMessage(fmt::format("while parsing quota '{}' in users configuration file", quota_name));
            throw;
        }
    }

    return quotas;
}


std::vector<AccessEntityPtr> UsersConfigParser::parseRowPolicies(const Poco::Util::AbstractConfiguration & config) const
{
    bool users_without_row_policies_can_read_rows = access_control.isEnabledUsersWithoutRowPoliciesCanReadRows();
    std::map<std::pair<String /* database */, String /* table */>, std::unordered_map<String /* user */, String /* filter */>> all_filters_map;

    Poco::Util::AbstractConfiguration::Keys user_names;
    config.keys("users", user_names);

    for (const String & user_name : user_names)
    {
        const String databases_config = "users." + user_name + ".databases";
        if (config.has(databases_config))
        {
            Poco::Util::AbstractConfiguration::Keys database_keys;
            config.keys(databases_config, database_keys);

            /// Read tables within databases
            for (const String & database_key : database_keys)
            {
                const String database_config = databases_config + "." + database_key;

                String database_name;
                if (((database_key == "database") || (database_key.starts_with("database["))) && config.has(database_config + "[@name]"))
                    database_name = config.getString(database_config + "[@name]");
                else
                    database_name = getNameFromConfigKey(removeIndexFromConfigKey(database_key));

                Poco::Util::AbstractConfiguration::Keys table_keys;
                config.keys(database_config, table_keys);

                /// Read table properties
                for (const String & table_key : table_keys)
                {
                    String table_config = database_config + "." + table_key;
                    String table_name;
                    if (((table_key == "table") || (table_key.starts_with("table["))) && config.has(table_config + "[@name]"))
                        table_name = config.getString(table_config + "[@name]");
                    else
                        table_name = getNameFromConfigKey(removeIndexFromConfigKey(table_key));

                    String filter_config = table_config + ".filter";
                    all_filters_map[{database_name, table_name}][user_name] = config.getString(filter_config);
                }
            }
        }
    }

    std::vector<AccessEntityPtr> policies;
    for (auto & [database_and_table_name, user_to_filters] : all_filters_map)
    {
        const auto & [database, table_name] = database_and_table_name;
        for (const String & user_name : user_names)
        {
            String filter;
            auto it = user_to_filters.find(user_name);
            if (it != user_to_filters.end())
            {
                filter = it->second;
            }
            else
            {
                if (users_without_row_policies_can_read_rows)
                    continue;
                filter = "1";
            }

            /// The user name comes from a config key, so it is escaped.
            /// The user entity is stored under the un-escaped name, so we must use the un-escaped name here as well.
            String unescaped_user_name = getNameFromConfigKey(user_name);

            auto policy = std::make_shared<RowPolicy>();
            policy->setFullName(unescaped_user_name, database, table_name);
            policy->filters[static_cast<size_t>(RowPolicyFilterType::SELECT_FILTER)] = filter;
            policy->to_roles.add(generateID(AccessEntityType::USER, unescaped_user_name));
            policies.push_back(policy);
        }
    }
    return policies;
}


std::vector<AccessEntityPtr> UsersConfigParser::parseSettingsProfiles(
    const Poco::Util::AbstractConfiguration & config,
    const std::unordered_set<UUID> & allowed_parent_profile_ids) const
{
    Poco::Util::AbstractConfiguration::Keys profile_names;
    config.keys("profiles", profile_names);

    std::vector<AccessEntityPtr> profiles;
    profiles.reserve(profile_names.size());

    for (const auto & profile_name : profile_names)
    {
        try
        {
            profiles.push_back(parseSettingsProfile(config, profile_name, allowed_parent_profile_ids, access_control));
        }
        catch (Exception & e)
        {
            e.addMessage(fmt::format("while parsing profile '{}' in users configuration file", profile_name));
            throw;
        }
    }

    return profiles;
}

std::unordered_set<UUID> UsersConfigParser::getAllowedIDs(
    const Poco::Util::AbstractConfiguration & config,
    const String & configuration_key,
    AccessEntityType type)
{
    Poco::Util::AbstractConfiguration::Keys keys;
    config.keys(configuration_key, keys);
    std::unordered_set<UUID> ids;
    for (const auto & key : keys)
        ids.emplace(generateID(type, getNameFromConfigKey(key)));
    return ids;
}
}
