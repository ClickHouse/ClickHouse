#pragma once

#include <IO/ConnectionTimeouts.h>

#include <Common/ProfileEvents.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProxyConfiguration.h>
#include <Common/logger_useful.h>

#include <base/defines.h>

#include <Poco/Timespan.h>
#include <Poco/Net/HTTPClientSession.h>
#include "config.h"

#if USE_SSL
#    include <Poco/Net/Context.h>
#endif

#include <chrono>
#include <cstdint>
#include <mutex>
#include <memory>
#include <optional>
#include <vector>

namespace DB
{

class IHTTPConnectionPoolForEndpoint
{
public:
    struct Metrics
    {
        const ProfileEvents::Event created = ProfileEvents::end();
        const ProfileEvents::Event reused = ProfileEvents::end();
        const ProfileEvents::Event reset = ProfileEvents::end();
        const ProfileEvents::Event preserved = ProfileEvents::end();
        const ProfileEvents::Event expired = ProfileEvents::end();
        const ProfileEvents::Event errors = ProfileEvents::end();
        const ProfileEvents::Event elapsed_microseconds = ProfileEvents::end();

        const CurrentMetrics::Metric stored_count = CurrentMetrics::end();
        const CurrentMetrics::Metric active_count = CurrentMetrics::end();
    };

    using Ptr =  std::shared_ptr<IHTTPConnectionPoolForEndpoint>;
    using Connection = Poco::Net::HTTPClientSession;
    using ConnectionPtr = std::shared_ptr<Poco::Net::HTTPClientSession>;

    /// can throw Poco::Net::Exception, DB::NetException, DB::Exception
    /// With a `deadline`, connecting and reconnecting the connection try no address after it.
    virtual ConnectionPtr getConnection(
        const ConnectionTimeouts & timeouts, UInt64 * connect_time, std::optional<std::chrono::steady_clock::time_point> deadline) = 0;
    ConnectionPtr getConnection(const ConnectionTimeouts & timeouts, UInt64 * connect_time)
    {
        return getConnection(timeouts, connect_time, std::nullopt);
    }
    [[nodiscard]] virtual const Metrics & getMetrics() const = 0;
    virtual ~IHTTPConnectionPoolForEndpoint() = default;

    IHTTPConnectionPoolForEndpoint(const IHTTPConnectionPoolForEndpoint &) = delete;
    IHTTPConnectionPoolForEndpoint & operator=(const IHTTPConnectionPoolForEndpoint &) = delete;

protected:
    IHTTPConnectionPoolForEndpoint() = default;

};

enum class HTTPConnectionGroupType : uint8_t
{
    DISK,
    STORAGE,
    HTTP,
    AMBER,
};

/// How a pooled connection does socket I/O. It is fixed for the lifetime of the connection,
/// including a response body that is read later. Independent of `HTTPConnectionGroupType`,
/// which defines limits and metrics.
enum class HTTPConnectionTransport : uint8_t
{
    /// Poco sockets: waiting for I/O in a fiber holds its scheduler thread, so the other fibers of the thread do not run.
    FiberUnaware,
    /// Silk sockets: waiting for I/O suspends the calling fiber, a plain thread waits through a proxy fiber.
    FiberAware,
};

class HTTPConnectionPools
{
public:
    struct Limits
    {
        size_t soft_limit = 100;
        size_t warning_limit = 1000;
        size_t store_limit = 10000;
        size_t hard_limit = 25000;

        static constexpr size_t warning_step = 100;
    };

    struct SocketBufferSizes
    {
        size_t rcvbuf = 0;
        size_t sndbuf = 0;
    };

    /// Socket inodes of live connections, grouped by connection pool type.
    struct PoolSocketInodes
    {
        std::vector<uint64_t> disk;
        std::vector<uint64_t> storage;
        std::vector<uint64_t> http;

        [[nodiscard]] bool empty() const { return disk.empty() && storage.empty() && http.empty(); }
    };

    HTTPConnectionPools(const HTTPConnectionPools &) = delete;
    HTTPConnectionPools & operator=(const HTTPConnectionPools &) = delete;

private:
    HTTPConnectionPools();

public:
    static HTTPConnectionPools & instance();

    void setLimits(Limits disk, Limits storage, Limits http, Limits amber);
    /// Whether the group holds at least `soft_limit` connections, in use and idle together. Above
    /// the soft limit the pool economizes connections: idle ones expire sooner, and readers that
    /// consult this stop keeping a connection open between reads.
    [[nodiscard]] bool isSoftLimitReached(HTTPConnectionGroupType type) const;
    void setSocketBufferSizes(SocketBufferSizes disk, SocketBufferSizes storage, SocketBufferSizes http, SocketBufferSizes amber);
    [[nodiscard]] SocketBufferSizes getSocketBufferSizes(HTTPConnectionGroupType type) const;
    void dropCache();

    IHTTPConnectionPoolForEndpoint::Ptr getPool(
        HTTPConnectionGroupType type,
        const Poco::URI & uri,
        const ProxyConfiguration & proxy_configuration,
        HTTPConnectionTransport transport = HTTPConnectionTransport::FiberUnaware
#if USE_SSL
        , Poco::Net::Context::Ptr client_tls_context = nullptr
#endif
    );

    /// Collect socket inodes of all tracked HTTP connections, grouped by pool type.
    /// Inodes are cached snapshots updated on connect, reconnect, and keep-alive store.
    PoolSocketInodes getSocketInodes();

private:
    class Impl;
    std::unique_ptr<Impl> impl;
};

}
