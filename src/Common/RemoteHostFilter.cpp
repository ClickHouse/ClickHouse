#include <Poco/URI.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/RemoteHostFilter.h>
#include <Common/StringUtils.h>
#include <Common/Exception.h>
#include <Common/parseAddress.h>
#include <Common/re2.h>
#include <IO/WriteHelpers.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int UNACCEPTABLE_URL;
}

bool RemoteHostFilter::checkURL(const Poco::URI & uri, bool throw_on_error) const
{
    const std::string host_and_port = uri.getHost() + ":" + toString(uri.getPort());
    if (checkForDirectEntry(uri.getHost()) || checkForDirectEntry(host_and_port))
        return true;
    if (!throw_on_error)
        return false;

    /// Only the host and port are checked. The rest of the URL can carry secrets and is not printed.
    throw Exception(ErrorCodes::UNACCEPTABLE_URL, "URL \"{}\" is not allowed in configuration file, "
                                                  "see <remote_url_allow_hosts>", host_and_port);
}

void RemoteHostFilter::checkHostAndPort(const std::string & host, const std::string & port) const
{
    if (!checkForDirectEntry(host) &&
        !checkForDirectEntry(host + ":" + port))
        throw Exception(ErrorCodes::UNACCEPTABLE_URL, "URL \"{}:{}\" is not allowed in configuration file, "
                                                      "see <remote_url_allow_hosts>", host, port);
}

std::string RemoteHostFilter::checkAndGetCanonicalHostAndPort(
    const std::string & host_and_port, UInt16 default_port, const std::string & description) const
{
    for (const char c : host_and_port)
    {
        const bool is_visible_ascii = isPrintableASCII(c) && c != ' ';
        const bool is_url_separator = c == '/' || c == '@' || c == '\\';
        if (!is_visible_ascii || is_url_separator)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Unexpected character '{}' in {} '{}': expected host[:port]",
                c, description, host_and_port);
    }

    const auto [host, port] = parseAddress(host_and_port, default_port);
    if (host.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty host in {} '{}'", description, host_and_port);

    checkHostAndPort(host, toString(port));

    return host + ':' + toString(port);
}

void RemoteHostFilter::setValuesFromConfig(const Poco::Util::AbstractConfiguration & config)
{
    std::unordered_set<std::string> new_primary_hosts;
    std::vector<std::string> new_regexp_hosts;
    std::unordered_set<std::string> new_s3_buckets;
    const bool has_config = config.has("remote_url_allow_hosts");

    if (has_config)
    {
        std::vector<std::string> keys;
        config.keys("remote_url_allow_hosts", keys);

        for (const auto & key : keys)
        {
            if (startsWith(key, "host_regexp"))
                new_regexp_hosts.push_back(config.getString("remote_url_allow_hosts." + key));
            else if (startsWith(key, "host"))
                new_primary_hosts.insert(config.getString("remote_url_allow_hosts." + key));
            else if (startsWith(key, "s3_bucket"))
            {
                const auto value = config.getString("remote_url_allow_hosts." + key);
                const auto slash = value.find('/');
                if (slash == 0 || slash == std::string::npos || slash + 1 == value.size() || value.find('/', slash + 1) != std::string::npos)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "<s3_bucket> \"{}\" in <remote_url_allow_hosts> must have the form host/bucket or host:port/bucket", value);
                new_s3_buckets.insert(value);
            }
        }
    }

    std::lock_guard guard(hosts_mutex);
    primary_hosts = std::move(new_primary_hosts);
    regexp_hosts = std::move(new_regexp_hosts);
    s3_buckets = std::move(new_s3_buckets);
    is_initialized = has_config;
}

bool RemoteHostFilter::isBucketAllowed(const std::string & endpoint_host, UInt16 endpoint_port, const std::string & bucket) const
{
    if (!is_initialized)
        return true;

    std::lock_guard guard(hosts_mutex);
    return s3_buckets.contains(endpoint_host + "/" + bucket)
        || s3_buckets.contains(endpoint_host + ":" + toString(endpoint_port) + "/" + bucket);
}

namespace
{

/// The host part of a `<host>` entry: `host:port` and `[ipv6]:port` lose the port; anything else, including a bare
/// IPv6 address, is a host on its own.
std::string_view hostPartOfEntry(std::string_view entry)
{
    if (entry.starts_with('['))
    {
        const auto closing = entry.find(']');
        if (closing != std::string_view::npos)
            return entry.substr(1, closing - 1);
        return entry;
    }

    const auto colon = entry.find(':');
    if (colon == std::string_view::npos || entry.find(':', colon + 1) != std::string_view::npos)
        return entry;
    return entry.substr(0, colon);
}

}

bool RemoteHostFilter::checkHostName(const std::string & host) const
{
    if (!is_initialized)
        return true;

    /// A resolver takes the host as a C string and stops at the first NUL, so it would resolve another name than the
    /// one checked here, as in `checkForDirectEntry`.
    if (host.contains('\0'))
        return false;

    std::lock_guard guard(hosts_mutex);

    if (primary_hosts.contains(host))
        return true;

    for (const auto & entry : primary_hosts)
        if (hostPartOfEntry(entry) == host)
            return true;

    for (const auto & regexp : regexp_hosts)
        if (re2::RE2::FullMatch(host, regexp))
            return true;

    for (const auto & entry : s3_buckets)
    {
        /// The form `host[:port]/bucket` is validated in `setValuesFromConfig`.
        const std::string_view entry_view = entry;
        const auto slash = entry_view.find('/');
        const auto endpoint_host = hostPartOfEntry(entry_view.substr(0, slash));
        const auto bucket = entry_view.substr(slash + 1);
        if (host == endpoint_host
            || (host.size() == bucket.size() + 1 + endpoint_host.size() && host.starts_with(bucket)
                && host[bucket.size()] == '.' && host.ends_with(endpoint_host)))
            return true;
    }

    return false;
}

bool RemoteHostFilter::checkHostAndPortOrBucketEndpoint(const std::string & host, UInt16 port) const
{
    const std::string host_and_port = host + ":" + toString(port);
    if (checkForDirectEntry(host) || checkForDirectEntry(host_and_port))
        return true;

    /// An IPv6 address is written in brackets in a `<host>` entry with a port.
    if (host.contains(':') && !host.starts_with('[') && checkForDirectEntry("[" + host + "]:" + toString(port)))
        return true;

    std::lock_guard guard(hosts_mutex);

    for (const auto & entry : s3_buckets)
    {
        /// The form `host[:port]/bucket` is validated in `setValuesFromConfig`.
        const std::string_view entry_view = entry;
        const auto slash = entry_view.find('/');
        const auto endpoint = entry_view.substr(0, slash);
        const auto bucket = entry_view.substr(slash + 1);

        if (endpoint == host || endpoint == host_and_port)
            return true;

        /// The virtual-hosted style: `bucket.endpoint`.
        if (host.size() > bucket.size() + 1 && host.starts_with(bucket) && host[bucket.size()] == '.')
        {
            const std::string endpoint_host = host.substr(bucket.size() + 1);
            if (endpoint == endpoint_host || endpoint == endpoint_host + ":" + toString(port))
                return true;
        }
    }

    return false;
}

bool RemoteHostFilter::checkForDirectEntry(const std::string & str) const
{
    if (!is_initialized)
        /// Allow everything by default.
        return true;

    /// Connectors take the host as a C string and stop at the first NUL, so the checked string must not contain one.
    if (str.contains('\0'))
        return false;

    std::lock_guard guard(hosts_mutex);

    if (primary_hosts.contains(str))
        return true;

    for (const auto & regexp : regexp_hosts)
        if (re2::RE2::FullMatch(str, regexp))
            return true;

    return false;
}
}
