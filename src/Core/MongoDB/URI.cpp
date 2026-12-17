#include <Core/MongoDB/URI.h>

#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/StringUtils.h>
#include <Common/isValidUTF8.h>
#include <Common/logger_useful.h>

#include <Poco/String.h>

#include <algorithm>
#include <limits>
#include <map>
#include <type_traits>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

}

namespace DB::MongoDB
{

namespace
{

constexpr size_t max_host_name_size = 255;
constexpr size_t max_app_name_size = 128;
constexpr Int32 min_heartbeat_frequency_ms = 500;

/// The messages never include parts of the connection string: it can hold a password,
/// and a malformed string can have it in an unexpected place.
template <typename... Args>
[[noreturn]] void throwInvalid(fmt::format_string<std::type_identity_t<Args>...> format, Args &&... args)
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid MongoDB connection string: {}", fmt::format(format, std::forward<Args>(args)...));
}

[[noreturn]] void throwInvalidHost(std::string_view reason)
{
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid MongoDB host specifier: {}", reason);
}

constexpr std::string_view escape_instructions = "Percent-encode username and password according to RFC 3986";

String percentDecode(std::string_view encoded)
{
    String res;
    res.reserve(encoded.size());

    for (size_t i = 0; i < encoded.size(); ++i)
    {
        if (encoded[i] != '%')
        {
            res += encoded[i];
            continue;
        }

        if (encoded.size() - i < 3)
            throwInvalid("truncated percent-encoded sequence, expected two hexadecimal digits");
        if (!isHexDigit(encoded[i + 1]) || !isHexDigit(encoded[i + 2]))
            throwInvalid("invalid percent-encoded sequence, expected two hexadecimal digits");

        res += static_cast<char>(unhex(encoded[i + 1]) * 16 + unhex(encoded[i + 2]));
        i += 2;
    }

    if (res.contains('\0') || !UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(res.data()), res.size()))
        throwInvalid("the percent-decoded value is not valid UTF-8 or contains zero bytes");

    return res;
}

/// Splits around the first occurrence of the delimiter. Returns false if there is no delimiter: then `left` is the whole string.
bool splitAround(std::string_view text, char delimiter, std::string_view & left, std::string_view & right)
{
    const size_t pos = text.find(delimiter);
    if (pos == std::string_view::npos)
    {
        left = text;
        right = {};
        return false;
    }
    left = text.substr(0, pos);
    right = text.substr(pos + 1);
    return true;
}

/// A signed integer in the notation that the official drivers accept: decimal, or with the prefix
/// `0x`, `0o`, `0b`, or with a leading zero for octal.
bool tryParseInteger(std::string_view text, Int64 & result)
{
    if (text.empty())
        return false;

    bool is_negative = false;
    if (text.front() == '+' || text.front() == '-')
    {
        is_negative = text.front() == '-';
        text.remove_prefix(1);
    }

    UInt64 base = 10;
    if (!text.empty() && text.front() == '0')
    {
        base = 8;
        if (text.size() > 1)
        {
            const char prefix = toLowerIfAlphaASCII(text[1]);
            if (prefix == 'x')
                base = 16;
            else if (prefix == 'o')
                base = 8;
            else if (prefix == 'b')
                base = 2;
            if (prefix == 'x' || prefix == 'o' || prefix == 'b')
                text.remove_prefix(2);
        }
    }

    if (text.empty())
        return false;

    UInt64 value = 0;
    for (char c : text)
    {
        UInt64 digit = 0;
        if (isNumericASCII(c))
            digit = c - '0';
        else if (isAlphaASCII(c))
            digit = toLowerIfAlphaASCII(c) - 'a' + 10;
        else
            return false;
        if (digit >= base)
            return false;
        if (value > (std::numeric_limits<UInt64>::max() - digit) / base)
            return false;
        value = value * base + digit;
    }

    /// The magnitude of the smallest number is larger by one than the largest number.
    const UInt64 max_magnitude = static_cast<UInt64>(std::numeric_limits<Int64>::max());
    if (is_negative && value == max_magnitude + 1)
    {
        result = std::numeric_limits<Int64>::min();
        return true;
    }
    if (value > max_magnitude)
        return false;

    result = is_negative ? -static_cast<Int64>(value) : static_cast<Int64>(value);
    return true;
}

bool tryParseInt32(std::string_view text, Int32 & result)
{
    Int64 value = 0;
    if (!tryParseInteger(text, value) || value < std::numeric_limits<Int32>::min() || value > std::numeric_limits<Int32>::max())
        return false;
    result = static_cast<Int32>(value);
    return true;
}

UInt16 parsePort(std::string_view text)
{
    if (text.empty() || !std::all_of(text.begin(), text.end(), isNumericASCII))
        throwInvalidHost("the port is not a valid integer");

    UInt64 port = 0;
    for (char c : text)
    {
        port = port * 10 + (c - '0');
        if (port > std::numeric_limits<UInt16>::max())
            throwInvalidHost("the port is out of range for a 16-bit integer");
    }
    if (port == 0)
        throwInvalidHost("the port cannot be zero");
    return static_cast<UInt16>(port);
}

/// The names of the deprecated options and of their replacements.
std::string_view canonicalOptionName(std::string_view name)
{
    if (name == "ssl")
        return "tls";
    if (name == "sslclientcertificatekeyfile")
        return "tlscertificatekeyfile";
    if (name == "sslclientcertificatekeypassword")
        return "tlscertificatekeyfilepassword";
    if (name == "sslcertificateauthorityfile")
        return "tlscafile";
    if (name == "sslallowinvalidcertificates")
        return "tlsallowinvalidcertificates";
    if (name == "sslallowinvalidhostnames")
        return "tlsallowinvalidhostnames";
    return name;
}

enum class OptionType : UInt8
{
    Int32,
    Int64,
    Bool,
    String,
};

/// The options of the connection string specification, in lowercase, with the type of the value.
const std::map<std::string_view, OptionType> & knownOptions()
{
    static const std::map<std::string_view, OptionType> options =
    {
        {"appname", OptionType::String},
        {"authmechanism", OptionType::String},
        {"authmechanismproperties", OptionType::String},
        {"authsource", OptionType::String},
        {"canonicalizehostname", OptionType::Bool},
        {"compressors", OptionType::String},
        {"connecttimeoutms", OptionType::Int32},
        {"directconnection", OptionType::Bool},
        {"enableoverloadretargeting", OptionType::Bool},
        {"gssapiservicename", OptionType::String},
        {"heartbeatfrequencyms", OptionType::Int32},
        {"journal", OptionType::Bool},
        {"loadbalanced", OptionType::Bool},
        {"localthresholdms", OptionType::Int32},
        {"maxadaptiveretries", OptionType::Int32},
        {"maxpoolsize", OptionType::Int32},
        {"maxstalenessseconds", OptionType::Int32},
        {"readconcernlevel", OptionType::String},
        {"readpreference", OptionType::String},
        {"readpreferencetags", OptionType::String},
        {"replicaset", OptionType::String},
        {"retryreads", OptionType::Bool},
        {"retrywrites", OptionType::Bool},
        {"safe", OptionType::Bool},
        {"servermonitoringmode", OptionType::String},
        {"serverselectiontimeoutms", OptionType::Int32},
        {"serverselectiontryonce", OptionType::Bool},
        {"socketcheckintervalms", OptionType::Int32},
        {"sockettimeoutms", OptionType::Int32},
        {"srvmaxhosts", OptionType::Int32},
        {"srvservicename", OptionType::String},
        {"tls", OptionType::Bool},
        {"tlsallowinvalidcertificates", OptionType::Bool},
        {"tlsallowinvalidhostnames", OptionType::Bool},
        {"tlscafile", OptionType::String},
        {"tlscertificatekeyfile", OptionType::String},
        {"tlscertificatekeyfilepassword", OptionType::String},
        {"tlsdisablecertificaterevocationcheck", OptionType::Bool},
        {"tlsdisableocspendpointcheck", OptionType::Bool},
        {"tlsinsecure", OptionType::Bool},
        {"w", OptionType::String},
        {"waitqueuetimeoutms", OptionType::Int32},
        {"wtimeoutms", OptionType::Int64},
        {"zlibcompressionlevel", OptionType::Int32},
    };
    return options;
}

constexpr std::string_view known_auth_mechanisms[] = {
    "SCRAM-SHA-1",
    "SCRAM-SHA-256",
    "PLAIN",
    "MONGODB-X509",
    "GSSAPI",
    "MONGODB-AWS",
    "MONGODB-OIDC",
};

std::optional<ReadMode> tryParseReadMode(std::string_view name)
{
    for (auto mode : {ReadMode::Primary, ReadMode::PrimaryPreferred, ReadMode::Secondary, ReadMode::SecondaryPreferred, ReadMode::Nearest})
        if (equalsCaseInsensitive(name, toString(mode)))
            return mode;
    return {};
}

}


std::string_view toString(ReadMode mode)
{
    switch (mode)
    {
        case ReadMode::Primary:
            return "primary";
        case ReadMode::PrimaryPreferred:
            return "primaryPreferred";
        case ReadMode::Secondary:
            return "secondary";
        case ReadMode::SecondaryPreferred:
            return "secondaryPreferred";
        case ReadMode::Nearest:
            return "nearest";
    }
}


HostAndPort HostAndPort::parse(std::string_view text)
{
    HostAndPort res;
    std::string_view host;

    if (text.contains(']'))
    {
        /// An IPv6 address must be in brackets.
        if (!text.starts_with('['))
            throwInvalidHost("an IPv6 address must start with a bracket '['");

        const size_t closing_bracket = text.find(']');
        host = text.substr(1, closing_bracket - 1);

        const std::string_view rest = text.substr(closing_bracket + 1);
        if (rest.starts_with(':'))
            res.port = parsePort(rest.substr(1));
        else if (!rest.empty())
            throwInvalidHost("invalid trailing content following the closing bracket ']' of an IPv6 address");
    }
    else
    {
        std::string_view port;
        if (splitAround(text, ':', host, port))
            res.port = parsePort(port);
    }

    if (host.empty())
        throwInvalidHost("empty host name");
    if (host.size() > max_host_name_size)
        throwInvalidHost("the host name is too long");

    res.host = host;
    /// The path of a Unix domain socket is case-sensitive.
    if (!res.isUnixSocket())
        Poco::toLowerInPlace(res.host);
    return res;
}

String HostAndPort::toString() const
{
    if (isUnixSocket())
        return host;
    if (host.contains(':'))
        return fmt::format("[{}]:{}", host, port);
    return fmt::format("{}:{}", host, port);
}

bool HostAndPort::isUnixSocket() const
{
    return host.contains('/') && host.contains(".sock");
}


URI::URI(const String & connection_string_) : connection_string(connection_string_)
{
    LoggerPtr log = getLogger("MongoDB");

    if (connection_string.contains('\0')
        || !UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(connection_string.data()), connection_string.size()))
        throwInvalid("invalid UTF-8");

    std::string_view rest = connection_string;

    /// The scheme.
    {
        const size_t scheme_end = rest.find("://");
        if (scheme_end == std::string_view::npos)
            throwInvalid("no scheme part specified");

        const std::string_view scheme = rest.substr(0, scheme_end);
        if (scheme == "mongodb")
            is_srv = false;
        else if (scheme == "mongodb+srv")
            is_srv = true;
        else
            throwInvalid(R"(invalid scheme, expected one of "mongodb://" or "mongodb+srv://")");

        rest.remove_prefix(scheme_end + 3);
    }

    /// The authority ends at the first '/' or '?' after the user information: for compatibility,
    /// reserved characters other than '@' and ':' are tolerated in the user information.
    std::string_view authority;
    {
        size_t userinfo_end = rest.find('@');
        if (userinfo_end == std::string_view::npos)
            userinfo_end = 0;
        const size_t authority_end = std::min(rest.find_first_of("/?", userinfo_end), rest.size());
        authority = rest.substr(0, authority_end);
        rest.remove_prefix(authority_end);
    }

    std::string_view path;
    std::string_view query;
    {
        const size_t path_end = std::min(rest.find('?'), rest.size());
        path = rest.substr(0, path_end);
        query = rest.substr(path_end);
        if (!query.empty())
            query.remove_prefix(1);
    }

    /// The user information.
    std::string_view host_list;
    {
        std::string_view user_info;
        if (splitAround(authority, '@', user_info, host_list))
        {
            std::string_view encoded_username;
            std::string_view encoded_password;
            const bool has_password = splitAround(user_info, ':', encoded_username, encoded_password);

            if (encoded_username.find_first_of("@:/") != std::string_view::npos)
                throwInvalid("the username must not have unescaped characters. {}", escape_instructions);
            if (encoded_password.find_first_of("@:/") != std::string_view::npos)
                throwInvalid("the password must not have unescaped characters. {}", escape_instructions);

            username = percentDecode(encoded_username);
            if (has_password)
                password = percentDecode(encoded_password);
        }
        else
        {
            host_list = authority;
        }

        if (host_list.starts_with('@'))
            throwInvalid("invalid username or password. {}", escape_instructions);
    }

    /// The hosts.
    if (is_srv)
    {
        if (host_list.empty())
            throwInvalid("missing service name in an SRV connection string");

        const String service = percentDecode(host_list);
        if (service.contains(','))
            throwInvalid("multiple service names are prohibited in an SRV connection string");
        if (service.contains(':'))
            throwInvalid("port numbers are prohibited in an SRV connection string");
        if (std::count(service.begin(), service.end(), '.') < 2 || service.starts_with('.') || service.ends_with('.') || service.contains(".."))
            throwInvalid("invalid SRV service name: expected a host name with at least three components");

        hosts.push_back(HostAndPort::parse(service));
    }
    else
    {
        if (host_list.contains('?'))
            throwInvalid("a '/' is required between the host list and any options");
        if (host_list.empty())
            throwInvalid("the host list cannot be empty");

        while (!host_list.empty())
        {
            std::string_view encoded_host;
            splitAround(host_list, ',', encoded_host, host_list);

            if (encoded_host.contains('/'))
                throwInvalid(R"(the path to a Unix domain socket must be percent-encoded ("/" as "%2F"))");

            auto host = HostAndPort::parse(percentDecode(encoded_host));
            if (std::find(hosts.begin(), hosts.end(), host) == hosts.end())
                hosts.push_back(std::move(host));
        }
    }

    /// The database.
    if (path.size() > 1)
    {
        database = percentDecode(path.substr(1));
        if (database.find_first_of("/\\. \"$") != String::npos)
            throwInvalid("invalid database specifier: contains disallowed characters");
    }

    /// The options, in the order of appearance. The names are case-insensitive.
    std::vector<std::pair<String, String>> options;
    auto find_option = [&](std::string_view name)
    {
        return std::find_if(options.begin(), options.end(), [&](const auto & option) { return option.first == name; });
    };
    auto has_option = [&](std::string_view name) { return find_option(name) != options.end(); };

    {
        /// Messages refer to an option by its position: an unknown name can be a misplaced secret.
        size_t position = 0;
        while (!query.empty())
        {
            std::string_view entry;
            splitAround(query, '&', entry, query);
            const size_t entry_position = position;
            position += entry.size() + 1;

            std::string_view raw_name;
            std::string_view encoded_value;
            if (!splitAround(entry, '=', raw_name, encoded_value))
                throwInvalid(R"(the option at query position {} contains no "=" sign)", entry_position);

            const String name = Poco::toLower(String(raw_name));
            String value = percentDecode(encoded_value);

            /// The only option that can be repeated: every occurrence is one more set of tags, in the order of preference.
            if (name == "readpreferencetags")
            {
                TagSet tag_set;
                std::string_view tags = value;
                while (!tags.empty())
                {
                    std::string_view tag;
                    splitAround(tags, ',', tag, tags);
                    std::string_view tag_name;
                    std::string_view tag_value;
                    if (!splitAround(tag, ':', tag_name, tag_value))
                        throwInvalid(R"(unsupported value for "readpreferencetags": expected key:value pairs)");
                    tag_set.emplace_back(tag_name, tag_value);
                }
                read_tag_sets.push_back(std::move(tag_set));
                continue;
            }

            if (auto existing = find_option(name); existing != options.end())
            {
                /// A named write concern is not replaced by a later value.
                Int64 ignored = 0;
                if (name == "w" && !tryParseInteger(existing->second, ignored))
                    continue;

                if (knownOptions().contains(canonicalOptionName(name)))
                    LOG_WARNING(log, "Overwriting the previously provided value for the connection string option '{}'", canonicalOptionName(name));
                else
                    LOG_WARNING(log, "Overwriting the previously provided connection string option at query position {}", entry_position);
                options.erase(existing);
            }

            if (name == "replicaset" && value.empty())
                throwInvalid(R"(the value for the option "replicaset" cannot be an empty string)");

            if (!knownOptions().contains(canonicalOptionName(name)))
                LOG_WARNING(log, "Unsupported connection string option at query position {}", entry_position);

            options.emplace_back(name, std::move(value));
        }
    }

    /// A deprecated name together with its replacement is an error, unless the values are the same.
    for (const auto & [name, value] : options)
    {
        const std::string_view canonical_name = canonicalOptionName(name);
        if (canonical_name == name)
            continue;
        if (auto canonical = find_option(canonical_name); canonical != options.end() && canonical->second != value)
            throwInvalid("a deprecated option conflicts with the canonical name '{}'", canonical_name);
    }

    String read_preference;
    bool tls_insecure = false;

    for (const auto & [raw_name, value] : options)
    {
        const std::string_view name = canonicalOptionName(raw_name);
        const auto known = knownOptions().find(name);
        if (known == knownOptions().end())
            continue;

        switch (known->second)
        {
            case OptionType::Int64:
            {
                Int64 parsed = 0;
                if (value.empty())
                    LOG_WARNING(log, "Empty value provided for the connection string option '{}'", name);
                else if (!tryParseInteger(value, parsed))
                    throwInvalid(R"(unsupported value for "{}")", name);
                break;
            }
            case OptionType::Int32:
            {
                if (value.empty())
                {
                    LOG_WARNING(log, "Empty value provided for the connection string option '{}'", name);
                    break;
                }

                Int32 parsed = 0;
                if (!tryParseInt32(value, parsed))
                {
                    if (name == "maxadaptiveretries")
                    {
                        LOG_WARNING(log, "Unsupported value for the connection string option '{}': expected an integer", name);
                        break;
                    }
                    throwInvalid(R"(unsupported value for "{}")", name);
                }

                if (name == "heartbeatfrequencyms")
                {
                    if (parsed < min_heartbeat_frequency_ms)
                        throwInvalid(R"(invalid "{}" of {}: must be at least {})", name, parsed, min_heartbeat_frequency_ms);
                    heartbeat_frequency_ms = parsed;
                }
                if (name == "zlibcompressionlevel" && (parsed < -1 || parsed > 9))
                    throwInvalid(R"(invalid "{}" of {}: must be between -1 and 9)", name, parsed);

                /// Zero stands for the default value.
                if (name == "connecttimeoutms" && parsed > 0)
                    connect_timeout_ms = parsed;
                else if (name == "sockettimeoutms" && parsed > 0)
                    socket_timeout_ms = parsed;
                else if (name == "serverselectiontimeoutms" && parsed > 0)
                    server_selection_timeout_ms = parsed;
                else if (name == "localthresholdms")
                {
                    if (parsed < 0)
                        LOG_WARNING(log, "Invalid value {} for the connection string option '{}'", parsed, name);
                    else
                        local_threshold_ms = parsed;
                }
                else if (name == "maxstalenessseconds")
                {
                    if (parsed == 0 || parsed < -1)
                        LOG_WARNING(log, "Unsupported value {} for the connection string option '{}'", parsed, name);
                    else
                        max_staleness_seconds = parsed;
                }
                break;
            }
            case OptionType::Bool:
            {
                if (value.empty())
                {
                    LOG_WARNING(log, "Empty value provided for the connection string option '{}'", name);
                    break;
                }

                bool parsed = false;
                if (equalsCaseInsensitive(value, "true"))
                    parsed = true;
                else if (equalsCaseInsensitive(value, "false"))
                    parsed = false;
                else if (value == "1" || equalsCaseInsensitive(value, "yes") || equalsCaseInsensitive(value, "y") || equalsCaseInsensitive(value, "t"))
                {
                    LOG_WARNING(log, "Deprecated boolean value for the connection string option '{}', please update to '{}=true'", name, name);
                    parsed = true;
                }
                else if (value == "0" || value == "-1" || value == "no" || value == "n" || value == "f")
                {
                    LOG_WARNING(log, "Deprecated boolean value for the connection string option '{}', please update to '{}=false'", name, name);
                    parsed = false;
                }
                else if (name == "enableoverloadretargeting")
                {
                    LOG_WARNING(log, "Unsupported value for the connection string option '{}': expected a boolean", name);
                    break;
                }
                else
                    throwInvalid(R"(unsupported value for "{}")", name);

                if (name == "tls")
                    tls = parsed;
                else if (name == "tlsinsecure")
                    tls_insecure = parsed;
                else if (name == "tlsallowinvalidcertificates")
                    tls_allow_invalid_certificates = parsed;
                else if (name == "tlsallowinvalidhostnames")
                    tls_allow_invalid_hostnames = parsed;
                else if (name == "tlsdisablecertificaterevocationcheck")
                    tls_disable_certificate_revocation_check = parsed;
                else if (name == "directconnection")
                    direct_connection = parsed;
                else if (name == "loadbalanced")
                    load_balanced = parsed;
                else if (name == "serverselectiontryonce")
                    server_selection_try_once = parsed;
                break;
            }
            case OptionType::String:
            {
                if (name == "authmechanism")
                {
                    auth_mechanism = value;
                }
                else if (name == "authsource")
                {
                    auth_source = value;
                }
                else if (name == "readconcernlevel")
                {
                    read_concern_level = value;
                }
                else if (name == "appname")
                {
                    if (value.size() > max_app_name_size)
                        throwInvalid(R"(unsupported value for "{}")", name);
                    app_name = value;
                }
                else if (name == "compressors")
                {
                    compressors.clear();
                    std::string_view remaining = value;
                    while (!remaining.empty())
                    {
                        std::string_view compressor;
                        splitAround(remaining, ',', compressor, remaining);
                        if (compressor == "zstd")
                        {
                            if (std::find(compressors.begin(), compressors.end(), compressor) == compressors.end())
                                compressors.emplace_back(compressor);
                        }
                        else
                            LOG_WARNING(log, "Unsupported compressor in the connection string option 'compressors'");
                    }
                }
                else if (name == "servermonitoringmode")
                {
                    if (value != "stream" && value != "poll" && value != "auto")
                        throwInvalid(R"(unsupported value for "{}")", name);
                }
                else if (name == "readpreference")
                {
                    read_preference = value;
                }
                else if (name == "replicaset")
                {
                    replica_set = value;
                }
                else if (name == "tlscafile")
                {
                    tls_ca_file = value;
                }
                else if (name == "tlscertificatekeyfile")
                {
                    tls_certificate_key_file = value;
                }
                else if (name == "tlscertificatekeyfilepassword")
                {
                    tls_certificate_key_file_password = value;
                }
                break;
            }
        }
    }

    /// TLS.
    {
        /// Without an explicit choice, a DNS seed list and every option that configures TLS imply it.
        /// A boolean option with an empty value is not counted: it is ignored above.
        auto has_value = [&](std::string_view name)
        {
            auto option = find_option(name);
            return option != options.end() && !option->second.empty();
        };
        if (!has_value("tls") && !has_value("ssl"))
        {
            tls = is_srv
                || has_option("tlscafile") || has_option("sslcertificateauthorityfile")
                || has_option("tlscertificatekeyfile") || has_option("sslclientcertificatekeyfile")
                || has_option("tlscertificatekeyfilepassword") || has_option("sslclientcertificatekeypassword")
                || has_value("tlsallowinvalidcertificates") || has_value("sslallowinvalidcertificates")
                || has_value("tlsallowinvalidhostnames") || has_value("sslallowinvalidhostnames")
                || has_value("tlsinsecure") || has_value("tlsdisableocspendpointcheck")
                || has_value("tlsdisablecertificaterevocationcheck");
        }

        const bool has_allow_invalid_certificates = has_option("tlsallowinvalidcertificates") || has_option("sslallowinvalidcertificates");
        const bool has_allow_invalid_hostnames = has_option("tlsallowinvalidhostnames") || has_option("sslallowinvalidhostnames");
        const bool has_disable_revocation_check = has_option("tlsdisablecertificaterevocationcheck");
        const bool has_disable_ocsp_check = has_option("tlsdisableocspendpointcheck");

        /// The broader option implies the narrower ones, so having both suggests a misunderstanding.
        if (has_option("tlsinsecure")
            && (has_allow_invalid_certificates || has_allow_invalid_hostnames || has_disable_ocsp_check || has_disable_revocation_check))
            throwInvalid(
                "tlsinsecure may not be specified with tlsallowinvalidcertificates, tlsallowinvalidhostnames, "
                "tlsdisableocspendpointcheck, or tlsdisablecertificaterevocationcheck");
        if (has_allow_invalid_certificates && (has_disable_revocation_check || has_disable_ocsp_check))
            throwInvalid(
                "tlsallowinvalidcertificates may not be specified with tlsdisableocspendpointcheck or tlsdisablecertificaterevocationcheck");
        if (has_disable_revocation_check && has_disable_ocsp_check)
            throwInvalid("tlsdisablecertificaterevocationcheck may not be specified with tlsdisableocspendpointcheck");

        if (tls_insecure)
        {
            tls_allow_invalid_certificates = true;
            tls_allow_invalid_hostnames = true;
        }
    }

    /// Authentication.
    {
        if (auth_source && auth_source->empty())
            throwInvalid("authSource may not be specified as an empty string");
        if (auth_source && (auth_source->find_first_of("/\\. \"") != String::npos || auth_source->size() >= 64))
            throwInvalid("invalid authSource: the database name contains disallowed characters or is too long");

        if (!auth_mechanism.empty())
        {
            const auto * known_mechanism = std::find_if(
                std::begin(known_auth_mechanisms), std::end(known_auth_mechanisms),
                [&](std::string_view known) { return equalsCaseInsensitive(auth_mechanism, known); });
            if (known_mechanism == std::end(known_auth_mechanisms))
                throwInvalid(
                    "unsupported value for authMechanism: must be one of "
                    "['MONGODB-OIDC', 'SCRAM-SHA-1', 'SCRAM-SHA-256', 'PLAIN', 'MONGODB-X509', 'GSSAPI', 'MONGODB-AWS']");
            auth_mechanism = *known_mechanism;
        }
        else if (has_option("authmechanism"))
        {
            throwInvalid(
                "unsupported value for authMechanism: must be one of "
                "['MONGODB-OIDC', 'SCRAM-SHA-1', 'SCRAM-SHA-256', 'PLAIN', 'MONGODB-X509', 'GSSAPI', 'MONGODB-AWS']");
        }

        if (hasCredentials())
        {
            const std::string_view mechanism_name = auth_mechanism.empty() ? std::string_view("default") : std::string_view(auth_mechanism);
            const bool has_username = username && !username->empty();
            const bool is_external = auth_mechanism == "MONGODB-X509" || auth_mechanism == "GSSAPI" || auth_mechanism == "MONGODB-AWS"
                || auth_mechanism == "MONGODB-OIDC";

            const bool requires_username = auth_mechanism.empty() || auth_mechanism == "SCRAM-SHA-1" || auth_mechanism == "SCRAM-SHA-256"
                || auth_mechanism == "PLAIN" || auth_mechanism == "GSSAPI";
            if (requires_username && !has_username)
                throwInvalid("'{}' authentication mechanism requires a username", mechanism_name);

            const bool requires_password = auth_mechanism == "SCRAM-SHA-1" || auth_mechanism == "SCRAM-SHA-256" || auth_mechanism == "PLAIN";
            if (requires_password && !password)
                throwInvalid("'{}' authentication mechanism requires a password", mechanism_name);

            const bool prohibits_password = auth_mechanism == "MONGODB-X509" || auth_mechanism == "MONGODB-OIDC";
            if (prohibits_password && password)
                throwInvalid("'{}' authentication mechanism does not accept a password", mechanism_name);

            if (is_external && auth_source && *auth_source != "$external")
                throwInvalid(R"('{}' authentication mechanism requires "$external" authSource)", mechanism_name);

            if (auth_mechanism == "MONGODB-AWS" && username.has_value() != password.has_value())
                throwInvalid("'{}' authentication mechanism does not accept a username or a password without the other", mechanism_name);
        }
    }

    /// The topology.
    if (direct_connection.value_or(false))
    {
        if (is_srv)
            throwInvalid("an SRV connection string is not allowed with the directConnection option");
        if (hosts.size() > 1)
            throwInvalid("multiple seeds are not allowed with the directConnection option");
    }

    if (load_balanced)
    {
        if (hosts.size() > 1)
            throwInvalid(R"(a connection string with "loadbalanced" enabled must not contain more than one host)");
        if (!replica_set.empty())
            throwInvalid(R"(a connection string with "loadbalanced" enabled must not contain the option "replicaset")");
        if (direct_connection.value_or(false))
            throwInvalid(R"(a connection string with "loadbalanced" enabled must not contain the option "directconnection" enabled)");
    }

    /// The read preference.
    if (!read_preference.empty() || has_option("readpreference"))
    {
        auto mode = tryParseReadMode(read_preference);
        if (!mode)
            throwInvalid("unsupported readPreference value");
        read_mode = *mode;
    }

    /// The primary is always up to date and has no alternatives to choose from by tags.
    if (read_mode == ReadMode::Primary && (!read_tag_sets.empty() || max_staleness_seconds != -1))
        throwInvalid("invalid read preference: tags and maxStalenessSeconds cannot be used with the mode 'primary'");
}

String URI::getAuthSource() const
{
    if (auth_source)
        return *auth_source;

    if (auth_mechanism.empty() || auth_mechanism == "SCRAM-SHA-1" || auth_mechanism == "SCRAM-SHA-256")
        return database.empty() ? "admin" : database;

    if (auth_mechanism == "PLAIN")
        return database.empty() ? "$external" : database;

    return "$external";
}

}
