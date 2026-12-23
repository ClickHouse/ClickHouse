#pragma once

#include <atomic>
#include <string>
#include <vector>
#include <mutex>
#include <unordered_set>
#include <base/defines.h>
#include <base/types.h>


namespace Poco { class URI; }
namespace Poco { namespace Util { class AbstractConfiguration; } }

namespace DB
{
class RemoteHostFilter
{
/**
 * This class checks if URL is allowed.
 * If primary_hosts, regexp_hosts and s3_buckets are empty all urls are allowed.
 */
public:
    /// Returns whether the URL is allowed. With throw_on_error, throws UNACCEPTABLE_URL instead of returning false.
    bool checkURL(const Poco::URI & uri, bool throw_on_error = true) const;

    bool isBucketAllowed(const std::string & endpoint_host, UInt16 endpoint_port, const std::string & bucket) const;

    void setValuesFromConfig(const Poco::Util::AbstractConfiguration & config);

    void checkHostAndPort(const std::string & host, const std::string & port) const; /// Does the same as checkURL, but for host and port.

    /// Returns whether a connection to some port of `host` can be allowed, for checks that do not know the port,
    /// such as a name resolution. A `<host>` entry matches by its host part, a `<host_regexp>` matches the bare
    /// host name, and an `<s3_bucket>` entry `host/bucket` matches both `host` and the virtual-hosted `bucket.host`.
    bool checkHostName(const std::string & host) const;

    /// Returns whether a connection to `host` on `port` is allowed: as `checkURL` does, and also by an `<s3_bucket>`
    /// entry whose endpoint is `host` (on `port`, if the entry has a port), or `bucket.host` for the virtual-hosted
    /// style. For the checks that know the endpoint but not the rest of the URL, such as a connection pool.
    bool checkHostAndPortOrBucketEndpoint(const std::string & host, UInt16 port) const;

    /// Parses a `host[:port]` string, checks it as checkHostAndPort does, and returns it rebuilt as
    /// `host:port` with an explicit port - the string to hand to a client library in place of the
    /// original value, so the library dials exactly what the filter saw. A string whose re-parse by
    /// a client library could disagree with this parse is rejected with `BAD_ARGUMENTS`: only
    /// visible ASCII is accepted, and `/`, `@`, `\` and an empty host are rejected.
    /// `description` names the checked value in error messages, e.g. "Kafka broker".
    std::string checkAndGetCanonicalHostAndPort(const std::string & host_and_port, UInt16 default_port, const std::string & description) const;

private:
    std::atomic_bool is_initialized = false;

    mutable std::mutex hosts_mutex;
    std::unordered_set<std::string> primary_hosts TSA_GUARDED_BY(hosts_mutex);  /// Allowed primary (<host>) URL from config.xml
    std::vector<std::string> regexp_hosts TSA_GUARDED_BY(hosts_mutex);          /// Allowed regexp (<host_regexp>) URL from config.xml
    std::unordered_set<std::string> s3_buckets TSA_GUARDED_BY(hosts_mutex);     /// Allowed `host[:port]/bucket` (<s3_bucket>) from config.xml

    /// Checks if the primary_hosts and regexp_hosts contain str. If primary_hosts and regexp_hosts are empty return true.
    bool checkForDirectEntry(const std::string & str) const;
};
}
