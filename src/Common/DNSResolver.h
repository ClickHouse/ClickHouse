#pragma once
#include <Poco/Net/IPAddress.h>
#include <Poco/Net/SocketAddress.h>
#include <memory>
#include <utility>
#include <base/types.h>
#include <Core/Names.h>
#include <boost/noncopyable.hpp>
#include <Common/LoggingFormatStringHelpers.h>


namespace Poco { class Logger; }

namespace DB
{

using LoggerPtr = std::shared_ptr<Poco::Logger>;

/// A singleton implementing DNS names resolving with optional DNS cache
/// The cache is being updated asynchronous in separate thread (see DNSCacheUpdater)
/// or it could be updated manually via drop() method.
class DNSResolver : private boost::noncopyable
{
public:
    using IPAddresses = std::vector<Poco::Net::IPAddress>;
    using CacheEntry = struct
    {
        IPAddresses addresses;
        std::chrono::system_clock::time_point cached_at;
    };

    static DNSResolver & instance();

    DNSResolver(const DNSResolver &) = delete;

    /// Accepts host names like 'example.com' or '127.0.0.1' or '::1' and resolves its IP
    Poco::Net::IPAddress resolveHost(const std::string & host);

    /// Accepts host names like 'example.com' or '127.0.0.1' or '::1' and resolves all its IPs
    /// resolveHostAllInOriginOrder returns addresses with the same order as system call returns it
    IPAddresses resolveHostAllInOriginOrder(const std::string & host);
    /// resolveHostAll returns addresses in random order
    IPAddresses resolveHostAll(const std::string & host);

    /// Accepts host names like 'example.com:port' or '127.0.0.1:port' or '[::1]:port' and resolves its IP and port
    Poco::Net::SocketAddress resolveAddress(const std::string & host_and_port);

    /// Splits 'example.com:port', '127.0.0.1:port' or '[::1]:port' the same way `resolveAddress` does.
    /// The returned host is stripped of the square brackets, so it can be passed to the methods above.
    static std::pair<std::string, UInt16> splitHostAndPort(const std::string & host_and_port);

    Poco::Net::SocketAddress resolveAddress(const std::string & host, UInt16 port);

    std::vector<Poco::Net::SocketAddress> resolveAddressList(const std::string & host, UInt16 port);

    /// Accepts host IP and resolves its host names
    std::unordered_set<String> reverseResolve(const Poco::Net::IPAddress & address);

    /// Get this server host name
    String getHostName();
    /// Updates host name and its IPs
    /// Returns true if IPs of the host name have been changed
    bool updateHostNameAndAddresses();

    /// Disables caching
    void setDisableCacheFlag(bool is_disabled = true);

    /// Set a limit of entries in cache
    void setCacheMaxEntries(UInt64 cache_max_entries);

    /// Drops all caches
    void dropCache();

    /// Removes an entry from cache or does nothing
    void removeHostFromCache(const std::string & host);

    /// Incremented each time the cached addresses of some host may have changed: `updateCache` found
    /// new addresses, a host entry was added (also after an eviction), removed, or the cache was
    /// dropped. A connection opened before the last change compares its address with the cached
    /// addresses of its host, see `Connection::forceConnected`.
    [[nodiscard]] UInt64 getAddressesChangeCounter() const;

    /// Updates all known hosts in cache.
    void updateCache(UInt32 max_consecutive_failures);

    void setFilterSettings(bool dns_allow_resolve_names_to_ipv4, bool dns_allow_resolve_names_to_ipv6);

    [[nodiscard]] bool getFilterIPv4() const;
    [[nodiscard]] bool getFilterIPv6() const;

    /// Returns a copy of cache entries
    [[nodiscard]] std::vector<std::pair<std::string, CacheEntry>> cacheEntries() const;

    ~DNSResolver();

private:
    template <typename UpdateF, typename ElemsT>
    void updateCacheImpl(
        UpdateF && update_func,
        ElemsT && elems,
        UInt32 max_consecutive_failures,
        FormatStringHelper<String> notfound_log_msg,
        FormatStringHelper<String> dropped_log_msg);

    DNSResolver();

    struct Impl;
    std::unique_ptr<Impl> impl;

    struct AddressFilter;
    std::unique_ptr<AddressFilter> addressFilter;

    LoggerPtr log;

    /// Updates cached value and returns true it has been changed.
    bool updateHost(const String & host);
    bool updateAddress(const Poco::Net::IPAddress & address);

    void addToNewHosts(const String & host);
    void addToNewAddresses(const Poco::Net::IPAddress & address);

    IPAddresses resolveIPAddressWithCache(const std::string & host);
    IPAddresses getResolvedIPAddressesWithFiltering(const std::string & host);
    std::unordered_set<String> reverseResolveWithCache(const Poco::Net::IPAddress & address);
};

}
