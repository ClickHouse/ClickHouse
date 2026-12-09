#include <Access/TokenAccessStorage.h>
#include <Access/AccessControl.h>
#include <Access/Credentials.h>
#include <Access/Role.h>
#include <Access/SettingsProfile.h>
#include <Access/User.h>
#include <Access/UsersConfigParser.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Stringifier.h>
#include <Poco/Util/AbstractConfiguration.h>

#include <chrono>
#include <sstream>


namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int UNKNOWN_ADDRESS_PATTERN_TYPE;
}

namespace
{

/// `Poco::JSON::Stringifier::stringify` writes into a `std::ostream` up to the 26.12 release line, and
/// appends to a `std::string` since upstream commit 09f19d6efbd. The JWT commit of this fork is replayed
/// onto both kinds of base, so pick whichever form exists. The template parameter makes the check
/// dependent, so the branch that is not taken is never instantiated.
template <typename Stringifier = Poco::JSON::Stringifier>
String stringifyJSON(const Poco::JSON::Object & json)
{
    if constexpr (requires (std::string & out) { Stringifier::stringify(json, out); })
    {
        std::string out;
        Stringifier::stringify(json, out);
        return out;
    }
    else
    {
        std::ostringstream oss;     // STYLE_CHECK_ALLOW_STD_STRING_STREAM
        oss.exceptions(std::ios::failbit);
        Stringifier::stringify(json, oss);
        return oss.str();
    }
}

}

TokenAccessStorage::TokenAccessStorage(const String & storage_name_, AccessControl & access_control_, const Poco::Util::AbstractConfiguration & config, const String & prefix)
    : IAccessStorage(storage_name_)
    , access_control(access_control_)
    , memory_storage(storage_name_, access_control.getChangesNotifier(), false)
{
    setConfiguration(config, prefix);
}


void TokenAccessStorage::setConfiguration(const Poco::Util::AbstractConfiguration & config, const String & prefix)
{
    std::lock_guard lock(mutex);

    const String prefix_str = (prefix.empty() ? "" : prefix + ".");

    if (!config.has(prefix_str + "processor"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Missing 'processor' field for token user directory");
    processor_name = config.getString(prefix_str + "processor");
    if (processor_name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty 'processor' field for token user directory");

    std::set<String> common_role_names_cfg;
    if (config.has(prefix_str + "common_roles"))
    {
        Poco::Util::AbstractConfiguration::Keys role_names;
        config.keys(prefix_str + "common_roles", role_names);
        common_role_names_cfg.insert(role_names.begin(), role_names.end());
    }

    std::map<String, String> roles_mapping_cfg;
    if (config.has(prefix_str + "roles_mapping"))
    {
        Poco::Util::AbstractConfiguration::Keys map_keys;
        config.keys(prefix_str + "roles_mapping", map_keys);
        for (const auto & map_key : map_keys)
        {
            if (map_key != "map" && !map_key.starts_with("map["))
                continue;
            const String map_prefix = prefix_str + "roles_mapping." + map_key;
            const auto from = config.getString(map_prefix + ".from", "");
            const auto to = config.getString(map_prefix + ".to", "");
            if (from.empty() || to.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Each 'roles_mapping.map' must have non-empty 'from' and 'to' fields");
            roles_mapping_cfg[from] = to;
        }
    }

    const auto default_profile_cfg = config.getString(prefix_str + "default_profile", "");

    AllowedClientHosts networks_cfg{AllowedClientHosts::AnyHostTag{}};
    if (config.has(prefix_str + "networks"))
    {
        networks_cfg.clear();
        Poco::Util::AbstractConfiguration::Keys keys;
        config.keys(prefix_str + "networks", keys);
        for (const String & key : keys)
        {
            const String value = config.getString(prefix_str + "networks." + key);
            if (key.starts_with("ip"))
                networks_cfg.addSubnet(value);
            else if (key.starts_with("host_regexp"))
                networks_cfg.addNameRegexp(value);
            else if (key.starts_with("host"))
                networks_cfg.addName(value);
            else
                throw Exception(ErrorCodes::UNKNOWN_ADDRESS_PATTERN_TYPE, "Unknown address pattern type: {}", key);
        }
    }

    common_role_names.swap(common_role_names_cfg);
    roles_mapping.swap(roles_mapping_cfg);
    default_profile = default_profile_cfg;
    networks = std::move(networks_cfg);
}


void TokenAccessStorage::provisionRolesAndProfileNoLock(User & user, const std::set<String> & token_role_names) const
{
    /// Rename names from the token's roles claim via `roles_mapping`
    std::set<String> effective_role_names;
    for (const auto & name : token_role_names)
    {
        const auto it = roles_mapping.find(name);
        effective_role_names.insert(it == roles_mapping.end() ? name : it->second);
    }
    effective_role_names.insert(common_role_names.begin(), common_role_names.end());

    /// Rebuild grants
    user.granted_roles = {};
    for (const auto & role_name : effective_role_names)
    {
        if (const auto role_id = access_control.find<Role>(role_name))
            user.granted_roles.grant(*role_id);
        else
            LOG_WARNING(getLogger(), "Token user '{}': role '{}' is not an existing ClickHouse role; not granted", user.getName(), role_name);
    }

    user.settings.clear();
    if (!default_profile.empty())
    {
        if (const auto profile_id = access_control.find<SettingsProfile>(default_profile))
        {
            SettingsProfileElement element;
            element.parent_profile = *profile_id;
            user.settings.push_back(std::move(element));
        }
        else
            LOG_WARNING(getLogger(), "Token user '{}': default_profile '{}' not found; not applied", user.getName(), default_profile);
    }
}


std::optional<AuthResult> TokenAccessStorage::authenticateImpl(
    const Credentials & credentials,
    const Poco::Net::IPAddress & address,
    const ExternalAuthenticators & /* external_authenticators */,
    const ClientInfo & /* client_info */,
    bool /* throw_if_user_not_exists */,
    bool /* allow_no_password */,
    bool /* allow_plaintext_password */) const
{
    /// Route: this directory only handles already-validated creds that match our name
    const auto * token_credentials = dynamic_cast<const TokenCredentials *>(&credentials);
    if (!token_credentials || !token_credentials->isReady())
        return {};
    if (token_credentials->getProcessorName() != processor_name)
        return {};

    std::lock_guard lock(mutex);

    const auto user_name = fmt::format("jwt:{}:{}", processor_name, token_credentials->getUserName());

    /// Deterministic UUID from the (stable) name
    const UUID id = UsersConfigParser::generateID(AccessEntityType::USER, user_name);

    auto new_user = std::make_shared<User>();
    new_user->setName(user_name);
    new_user->allowed_client_hosts = networks;

    time_t valid_until = 0;
    if (const auto expires_at = token_credentials->getExpiresAt())
        valid_until = std::chrono::system_clock::to_time_t(*expires_at);

    new_user->authentication_methods.emplace_back(AuthenticationType::JWT);
    new_user->authentication_methods.back().setValidUntil(valid_until);

    provisionRolesAndProfileNoLock(*new_user, token_credentials->getGroups());

    if (!isAddressAllowed(*new_user, address))
        throwAddressNotAllowed(address);

    /// Create on first sight, refresh in place otherwise
    memory_storage.insert(id, new_user, /* replace_if_exists= */ true, /* throw_if_exists= */ false);

    AuthenticationData auth_data(AuthenticationType::JWT);
    if (valid_until)
        auth_data.setValidUntil(valid_until);

    return AuthResult{ .user_id = id, .authentication_data = std::move(auth_data), .user_name = user_name };
}


String TokenAccessStorage::getStorageParamsJSON() const
{
    std::lock_guard lock(mutex);
    Poco::JSON::Object params_json;

    params_json.set("processor", processor_name);

    Poco::JSON::Array common_roles_json;
    for (const auto & role : common_role_names)
        common_roles_json.add(role);
    params_json.set("common_roles", common_roles_json);

    Poco::JSON::Object roles_mapping_json;
    for (const auto & [from, to] : roles_mapping)
        roles_mapping_json.set(from, to);
    params_json.set("roles_mapping", roles_mapping_json);

    if (!default_profile.empty())
        params_json.set("default_profile", default_profile);

    return stringifyJSON(params_json);
}


std::optional<UUID> TokenAccessStorage::findImpl(AccessEntityType type, const String & name) const
{
    std::lock_guard lock(mutex);
    return memory_storage.find(type, name);
}


std::vector<UUID> TokenAccessStorage::findAllImpl(AccessEntityType type) const
{
    std::lock_guard lock(mutex);
    return memory_storage.findAll(type);
}


bool TokenAccessStorage::exists(const UUID & id) const
{
    std::lock_guard lock(mutex);
    return memory_storage.exists(id);
}


AccessEntityPtr TokenAccessStorage::readImpl(const UUID & id, bool throw_if_not_exists) const
{
    std::lock_guard lock(mutex);
    return memory_storage.read(id, throw_if_not_exists);
}


std::optional<std::pair<String, AccessEntityType>> TokenAccessStorage::readNameWithTypeImpl(const UUID & id, bool throw_if_not_exists) const
{
    std::lock_guard lock(mutex);
    return memory_storage.readNameWithType(id, throw_if_not_exists);
}

}
