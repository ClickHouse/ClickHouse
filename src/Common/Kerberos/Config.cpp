#include <Common/Kerberos/Config.h>

#include <Common/Kerberos/Types.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>

#include <Poco/Util/AbstractConfiguration.h>

#include <arpa/inet.h>

#include <algorithm>
#include <initializer_list>
#include <limits>
#include <mutex>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

namespace Kerberos
{

namespace
{

constexpr Int64 max_int32 = std::numeric_limits<Int32>::max();

/// `realm[2]` -> `realm`: Poco names repeated elements with an index.
std::string_view stripIndex(std::string_view key)
{
    size_t bracket = key.find('[');
    if (bracket != std::string_view::npos && key.ends_with(']'))
        return key.substr(0, bracket);
    return key;
}

/// The index of a repeated element: `kdc` is 0, `kdc[2]` is 2. Layered configurations enumerate the keys of their
/// layers one after another, so the order of the keys is not the order of the elements.
size_t elementIndex(std::string_view key)
{
    const size_t bracket = key.find('[');
    if (bracket == std::string_view::npos || !key.ends_with(']'))
        return 0;
    size_t index = 0;
    for (char c : key.substr(bracket + 1, key.size() - bracket - 2))
    {
        if (!isNumericASCII(c) || index > std::numeric_limits<size_t>::max() / 10 - 1)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid index of the setting `{}`", key);
        index = index * 10 + static_cast<size_t>(c - '0');
    }
    return index;
}

/// A section with settings inside must not be given a text instead: it would be read as empty, without its settings.
void checkNoText(const Poco::Util::AbstractConfiguration & configuration, const String & path)
{
    if (!configuration.has(path))
        return;
    Poco::Util::AbstractConfiguration::Keys children;
    configuration.keys(path, children);
    if (!children.empty())
        return;
    const String text = configuration.getString(path, "");
    if (text.find_first_not_of(" \t\r\n") != String::npos)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The section `{}` must contain settings, not the text '{}'", path, text);
}

/// Throws for a key that is not in `allowed`. A key of `repeatable` may appear several times, others only once.
void checkKeys(
    const Poco::Util::AbstractConfiguration & configuration,
    const String & path,
    std::initializer_list<std::string_view> allowed,
    std::initializer_list<std::string_view> repeatable = {})
{
    Poco::Util::AbstractConfiguration::Keys keys;
    configuration.keys(path, keys);
    for (const auto & key : keys)
    {
        const std::string_view name = stripIndex(key);
        const bool is_repeatable = std::find(repeatable.begin(), repeatable.end(), name) != repeatable.end();
        if (is_repeatable)
            continue;
        if (std::find(allowed.begin(), allowed.end(), std::string_view(key)) == allowed.end())
        {
            if (std::find(allowed.begin(), allowed.end(), name) != allowed.end())
                throw Exception(ErrorCodes::KERBEROS_ERROR, "The setting `{}.{}` is given more than once", path, name);
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Unknown setting `{}.{}` in the Kerberos settings", path, key);
        }
    }
}

/// The text of a scalar setting. An element with child elements is an error: Poco would read the text of its descendants.
String readScalar(const Poco::Util::AbstractConfiguration & configuration, const String & key)
{
    Poco::Util::AbstractConfiguration::Keys children;
    configuration.keys(key, children);
    if (!children.empty())
        throw Exception(
            ErrorCodes::KERBEROS_ERROR, "The setting `{}` must be a value, but it has the element `{}` inside", key, children.front());
    return configuration.getString(key);
}

/// Throws if the last element of `path` is given more than once in its parent, for example two `kerberos_settings`.
void checkSingleSection(const Poco::Util::AbstractConfiguration & configuration, const String & path)
{
    const size_t dot = path.rfind('.');
    const String parent = dot == String::npos ? String{} : path.substr(0, dot);
    const std::string_view name = std::string_view(path).substr(dot == String::npos ? 0 : dot + 1);
    Poco::Util::AbstractConfiguration::Keys keys;
    configuration.keys(parent, keys);
    for (const auto & key : keys)
    {
        if (key != name && stripIndex(key) == name)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "The section `{}` is given more than once", path);
    }
}

/// A non-negative number of seconds that fits in 32 bits.
std::optional<Int64> readSeconds(const Poco::Util::AbstractConfiguration & configuration, const String & key, bool allow_zero)
{
    if (!configuration.has(key))
        return std::nullopt;
    const String text = readScalar(configuration, key);
    UInt64 value = 0;
    if (text.empty() || text.size() > 10 || !std::all_of(text.begin(), text.end(), isNumericASCII))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The setting `{}` must be a number of seconds, got '{}'", key, text);
    for (char c : text)
        value = value * 10 + static_cast<UInt64>(c - '0');
    if (value > static_cast<UInt64>(max_int32) || (!allow_zero && 0 == value))
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The setting `{}` must be {} and at most {} seconds, got {}",
            key, allow_zero ? "non-negative" : "positive", max_int32, text);
    return static_cast<Int64>(value);
}

/// The spellings of `AbstractConfiguration::getBool`, but an invalid value is an error that names the setting.
bool readBoolean(const Poco::Util::AbstractConfiguration & configuration, const String & key)
{
    if (!configuration.has(key))
        return false;
    const String text = readScalar(configuration, key);
    for (std::string_view yes : {"true", "yes", "on", "1"})
    {
        if (equalsCaseInsensitive(text, yes))
            return true;
    }
    for (std::string_view no : {"false", "no", "off", "0"})
    {
        if (equalsCaseInsensitive(text, no))
            return false;
    }
    throw Exception(ErrorCodes::KERBEROS_ERROR, "The setting `{}` must be a boolean (`true` or `false`), got '{}'", key, text);
}

/// `host`, `host:port`, `[ipv6]`, `[ipv6]:port`. Nothing else: no prefix, no blanks, no trailing text.
HostAndPort parseKDCAddress(const String & key, std::string_view address)
{
    auto fail = [&](std::string_view reason)
    {
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid KDC address '{}' in `{}`: {}", address, key, reason);
    };
    auto parse_port = [&](std::string_view text) -> UInt16
    {
        if (text.empty() || text.size() > 5 || !std::all_of(text.begin(), text.end(), isNumericASCII))
            fail("the port must be a number from 1 to 65535");
        UInt32 port = 0;
        for (char c : text)
            port = port * 10 + static_cast<UInt32>(c - '0');
        if (0 == port || port > 65535)
            fail("the port must be a number from 1 to 65535");
        return static_cast<UInt16>(port);
    };

    HostAndPort result;
    if (address.starts_with('['))
    {
        const size_t closing = address.find(']');
        if (closing == std::string_view::npos || 1 == closing)
            fail("`]` expected after the IPv6 address");
        const std::string_view host = address.substr(1, closing - 1);
        if (!std::all_of(host.begin(), host.end(), [](char c) { return isHexDigit(c) || ':' == c || '.' == c; }))
            fail("an IPv6 address in square brackets is expected");
        in6_addr parsed_address{};
        if (1 != inet_pton(AF_INET6, String(host).c_str(), &parsed_address))
            fail("an IPv6 address in square brackets is expected");
        result.host = host;
        const std::string_view rest = address.substr(closing + 1);
        if (!rest.empty())
        {
            if (':' != rest.front())
                fail("`:` and a port expected after `]`");
            result.port = parse_port(rest.substr(1));
        }
        return result;
    }

    const size_t colon = address.find(':');
    const std::string_view host = address.substr(0, colon);
    if (host.empty() || std::all_of(host.begin(), host.end(), isNumericASCII))
        fail("a host name is expected");
    if (!std::all_of(host.begin(), host.end(), [](char c) { return isAlphaNumericASCII(c) || '-' == c || '.' == c || '_' == c; }))
        fail("a host name has only letters, digits, `-`, `_` and `.`; enclose an IPv6 address in square brackets");
    result.host = host;
    if (colon != std::string_view::npos)
        result.port = parse_port(address.substr(colon + 1));
    return result;
}

/// A comma or blank separated list of encryption type names. Unknown or unsupported names are errors.
/// `aes` stands for the four supported types in the order of `DEFAULT` of MIT krb5.
VectorWithMemoryTracking<Int32> parseEncryptionTypes(const String & key, std::string_view text)
{
    VectorWithMemoryTracking<Int32> result;
    auto add = [&](Int32 type)
    {
        if (std::find(result.begin(), result.end(), type) == result.end())
            result.push_back(type);
    };

    constexpr std::string_view delimiters = " \t\r\n,";
    size_t position = 0;
    while (position < text.size())
    {
        const size_t begin = text.find_first_not_of(delimiters, position);
        if (begin == std::string_view::npos)
            break;
        size_t end = text.find_first_of(delimiters, begin);
        if (end == std::string_view::npos)
            end = text.size();
        const std::string_view name = text.substr(begin, end - begin);
        position = end;

        if (equalsCaseInsensitive(name, "aes"))
        {
            for (Int32 type : supportedEncryptionTypes())
                add(type);
            continue;
        }
        const Int32 type = encryptionTypeFromName(name);
        if (0 == type)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Unknown encryption type '{}' in `{}`", name, key);
        if (!isSupportedEncryptionType(type))
            throw Exception(
                ErrorCodes::KERBEROS_ERROR,
                "The encryption type '{}' in `{}` is not supported, supported are aes256-cts-hmac-sha1-96, aes128-cts-hmac-sha1-96, "
                "aes256-cts-hmac-sha384-192, aes128-cts-hmac-sha256-128",
                name, key);
        add(type);
    }

    if (result.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The setting `{}` is empty: it needs at least one encryption type", key);
    return result;
}

/// Lowercases, and removes one trailing dot, as `clean_hostname` of MIT krb5 does.
String cleanHostname(std::string_view host)
{
    String result(host);
    for (char & c : result)
        c = toLowerASCII(c);
    if (!result.empty() && '.' == result.back())
        result.pop_back();
    return result;
}

/// The test of MIT krb5: an IPv4 address (digits and exactly three dots), or anything with a colon.
bool isNumericAddress(std::string_view name)
{
    if (name.contains(':'))
        return true;
    size_t dots = 0;
    for (char c : name)
    {
        if ('.' == c)
            ++dots;
        else if (!isNumericASCII(c))
            return false;
    }
    return 3 == dots;
}

std::mutex current_mutex;
std::shared_ptr<const Config> current_config;

}

std::shared_ptr<const Config> Config::fromConfiguration(const Poco::Util::AbstractConfiguration & configuration, const String & prefix)
{
    std::shared_ptr<Config> config(new Config);
    config->prefix = prefix;

    if (configuration.has(prefix))
    {
        checkSingleSection(configuration, prefix);
        checkNoText(configuration, prefix);
        checkKeys(
            configuration,
            prefix,
            {"default_realm", "clock_skew_seconds", "request_timeout_seconds", "ticket_lifetime_seconds", "renew_lifetime_seconds",
             "permitted_encryption_types", "default_ticket_encryption_types", "default_tgs_encryption_types",
             "disable_encrypted_timestamp", "realms", "domain_realm"});

        const String key_prefix = prefix + ".";
        if (configuration.has(key_prefix + "default_realm"))
        {
            config->default_realm = readScalar(configuration, key_prefix + "default_realm");
            if (config->default_realm.empty())
                throw Exception(ErrorCodes::KERBEROS_ERROR, "The setting `{}default_realm` is empty", key_prefix);
        }
        if (auto value = readSeconds(configuration, key_prefix + "clock_skew_seconds", true))
            config->clock_skew = *value;
        if (auto value = readSeconds(configuration, key_prefix + "request_timeout_seconds", true))
            config->request_timeout = std::chrono::seconds(*value);
        if (auto value = readSeconds(configuration, key_prefix + "ticket_lifetime_seconds", false))
            config->ticket_lifetime = *value;
        if (auto value = readSeconds(configuration, key_prefix + "renew_lifetime_seconds", true))
            config->renew_lifetime = *value;
        config->disable_encrypted_timestamp = readBoolean(configuration, key_prefix + "disable_encrypted_timestamp");

        auto read_encryption_types = [&](const String & name, const VectorWithMemoryTracking<Int32> & default_types)
        {
            const String key = key_prefix + name;
            if (!configuration.has(key))
                return default_types;
            return parseEncryptionTypes(key, readScalar(configuration, key));
        };
        config->permitted_encryption_types = read_encryption_types("permitted_encryption_types", supportedEncryptionTypes());
        config->default_ticket_encryption_types = read_encryption_types("default_ticket_encryption_types", config->permitted_encryption_types);
        config->default_tgs_encryption_types = read_encryption_types("default_tgs_encryption_types", config->permitted_encryption_types);

        const String realms_key = key_prefix + "realms";
        checkNoText(configuration, realms_key);
        checkKeys(configuration, realms_key, {}, {"realm"});
        Poco::Util::AbstractConfiguration::Keys realm_keys;
        configuration.keys(realms_key, realm_keys);
        for (const auto & realm_key : realm_keys)
        {
            const String path = realms_key + "." + realm_key;
            checkKeys(configuration, path, {"name", "ticket_lifetime_seconds", "renew_lifetime_seconds", "disable_encrypted_timestamp"}, {"kdc"});
            Realm realm;
            if (configuration.has(path + ".name"))
                realm.name = readScalar(configuration, path + ".name");
            if (realm.name.empty())
                throw Exception(ErrorCodes::KERBEROS_ERROR, "The realm `{}` needs a non-empty `name`", path);
            if (realm.name.find_first_of(" \t\r\n") != String::npos)
                throw Exception(ErrorCodes::KERBEROS_ERROR, "The realm name '{}' of `{}` has blanks", realm.name, path);
            if (config->findRealm(realm.name))
                throw Exception(ErrorCodes::KERBEROS_ERROR, "The realm {} is configured more than once in `{}`", realm.name, realms_key);

            Poco::Util::AbstractConfiguration::Keys keys;
            configuration.keys(path, keys);
            /// The KDCs are tried in the order of the configuration, so they are sorted by their index.
            VectorWithMemoryTracking<std::pair<size_t, String>> kdc_keys;
            for (const auto & key : keys)
            {
                if ("kdc" == stripIndex(key))
                    kdc_keys.emplace_back(elementIndex(key), key);
            }
            std::sort(kdc_keys.begin(), kdc_keys.end());
            for (const auto & [index, key] : kdc_keys)
                realm.kdcs.push_back(parseKDCAddress(path + "." + key, readScalar(configuration, path + "." + key)));
            if (realm.kdcs.empty())
                throw Exception(ErrorCodes::KERBEROS_ERROR, "The realm {} in `{}` needs at least one `kdc`", realm.name, path);

            realm.ticket_lifetime = readSeconds(configuration, path + ".ticket_lifetime_seconds", false);
            realm.renew_lifetime = readSeconds(configuration, path + ".renew_lifetime_seconds", true);
            realm.disable_encrypted_timestamp = readBoolean(configuration, path + ".disable_encrypted_timestamp");
            config->realms.push_back(std::move(realm));
        }

        const String domain_realm_key = key_prefix + "domain_realm";
        checkNoText(configuration, domain_realm_key);
        checkKeys(configuration, domain_realm_key, {}, {"mapping"});
        Poco::Util::AbstractConfiguration::Keys mapping_keys;
        configuration.keys(domain_realm_key, mapping_keys);
        for (const auto & mapping_key : mapping_keys)
        {
            const String path = domain_realm_key + "." + mapping_key;
            checkKeys(configuration, path, {"domain", "realm"});
            DomainMapping mapping;
            if (configuration.has(path + ".domain"))
                mapping.domain = readScalar(configuration, path + ".domain");
            if (configuration.has(path + ".realm"))
                mapping.realm = readScalar(configuration, path + ".realm");
            if (mapping.domain.empty() || mapping.realm.empty())
                throw Exception(ErrorCodes::KERBEROS_ERROR, "The mapping `{}` needs a non-empty `domain` and `realm`", path);
            for (const auto & existing : config->domain_realm)
            {
                if (existing.domain == mapping.domain)
                    throw Exception(
                        ErrorCodes::KERBEROS_ERROR, "The domain {} is mapped more than once in `{}`", mapping.domain, domain_realm_key);
            }
            config->domain_realm.push_back(std::move(mapping));
        }
    }
    else
    {
        config->permitted_encryption_types = supportedEncryptionTypes();
        config->default_ticket_encryption_types = config->permitted_encryption_types;
        config->default_tgs_encryption_types = config->permitted_encryption_types;
    }
    return config;
}

std::shared_ptr<const Config> Config::getCurrent()
{
    std::lock_guard lock(current_mutex);
    if (!current_config)
    {
        std::shared_ptr<Config> empty(new Config);
        empty->permitted_encryption_types = supportedEncryptionTypes();
        empty->default_ticket_encryption_types = empty->permitted_encryption_types;
        empty->default_tgs_encryption_types = empty->permitted_encryption_types;
        current_config = std::move(empty);
    }
    return current_config;
}

void Config::setCurrent(std::shared_ptr<const Config> config)
{
    std::lock_guard lock(current_mutex);
    current_config = std::move(config);
}

const Config::Realm * Config::findRealm(std::string_view name) const
{
    for (const auto & realm : realms)
    {
        if (realm.name == name)
            return &realm;
    }
    return nullptr;
}

String Config::getDefaultRealm() const
{
    if (default_realm.empty())
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The default Kerberos realm is not configured: set `{}.default_realm` in the server configuration",
            prefix);
    return default_realm;
}

VectorWithMemoryTracking<HostAndPort> Config::getKDCs(std::string_view realm) const
{
    if (const Realm * found = findRealm(realm))
        return found->kdcs;
    return {};
}

String Config::getRealmForHost(std::string_view host) const
{
    const String clean = cleanHostname(host);
    if (isNumericAddress(clean))
        return {};

    auto lookup = [&](std::string_view domain) -> const String *
    {
        for (const auto & mapping : domain_realm)
        {
            if (mapping.domain == domain)
                return &mapping.realm;
        }
        return nullptr;
    };

    /// Each step goes to the next dot: `a.b.c`, `.b.c`, `b.c`, `.c`, `c`.
    size_t position = 0;
    while (true)
    {
        if (const String * realm = lookup(std::string_view(clean).substr(position)))
            return *realm;
        if (position < clean.size() && '.' == clean[position])
        {
            ++position;
            continue;
        }
        position = clean.find('.', position);
        if (position == String::npos)
            return {};
    }
}

String Config::getFallbackRealmForHost(std::string_view host) const
{
    const String clean = cleanHostname(host);
    const size_t dot = clean.find('.');
    if (isNumericAddress(clean) || dot == String::npos)
        return getDefaultRealm();
    String realm = clean.substr(dot + 1);
    for (char & c : realm)
        c = toUpperASCII(c);
    return realm;
}

Int64 Config::getClockSkew() const
{
    return clock_skew;
}

std::chrono::milliseconds Config::getRequestTimeout() const
{
    return request_timeout;
}

Int64 Config::getTicketLifetime(std::string_view realm) const
{
    if (const Realm * found = findRealm(realm); found && found->ticket_lifetime)
        return *found->ticket_lifetime;
    return ticket_lifetime;
}

Int64 Config::getRenewLifetime(std::string_view realm) const
{
    if (const Realm * found = findRealm(realm); found && found->renew_lifetime)
        return *found->renew_lifetime;
    return renew_lifetime;
}

String Config::getEncryptedTimestampDisabledBy(std::string_view realm) const
{
    if (const Realm * found = findRealm(realm); found && found->disable_encrypted_timestamp)
        return fmt::format("`disable_encrypted_timestamp` of the realm {} in `{}.realms` (remove it or set it to false)", realm, prefix);
    if (disable_encrypted_timestamp)
        return fmt::format("`{}.disable_encrypted_timestamp` (remove it or set it to false)", prefix);
    return {};
}

}

}
