#include <Common/timespanFromSeconds.h>
#include <Common/HTTPConnectionPool.h>
#include <Common/HTTPConnectionInfo.h>
#include <Common/HostResolvePool.h>

#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/CurrentMetrics.h>
#include <Common/logger_useful.h>
#include <Common/Exception.h>
#include <Common/ErrorCodes.h>
#include <Common/FailPoint.h>
#include <Common/ProxyConfiguration.h>
#include <Common/CurrentThread.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/SipHash.h>
#include <Common/maskURIPassword.h>
#include <Common/Scheduler/ResourceGuard.h>
#include <Common/proxyConfigurationToPocoProxyConfig.h>
#include <base/scope_guard.h>

#include <IO/SocketPeerClosed.h>

#include <Poco/Net/HTTPClientSession.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Net/NetException.h>
#include <Poco/RegularExpression.h>
#include <Poco/Timespan.h>

#include <climits>
#if !defined(OS_WINDOWS)
/// On Windows the socket API comes from `winsock2.h`, which `Poco/Net/SocketDefs.h` includes.
#include <sys/socket.h>
#include <sys/stat.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#endif

#include <queue>
#include <cstdint>
#include <type_traits>
#include <unordered_set>
#include <unordered_map>

#include "config.h"

#if USE_SSL
#include <Poco/Net/HTTPSClientSession.h>
#include <Poco/Net/SecureStreamSocket.h>
#include <Poco/Net/SSLException.h>
#endif

#if USE_SILK
#include <Common/Silk/FiberStreamSocketImpl.h>
#if USE_SSL
#include <Common/Silk/SecureFiberStreamSocketImpl.h>
#include <Poco/Net/SSLManager.h>
#endif
#endif


namespace ProfileEvents
{
    extern const Event StorageConnectionsCreated;
    extern const Event StorageConnectionsReused;
    extern const Event StorageConnectionsReset;
    extern const Event StorageConnectionsPreserved;
    extern const Event StorageConnectionsExpired;
    extern const Event StorageConnectionsErrors;
    extern const Event StorageConnectionsElapsedMicroseconds;

    extern const Event DiskConnectionsCreated;
    extern const Event DiskConnectionsReused;
    extern const Event DiskConnectionsReset;
    extern const Event DiskConnectionsPreserved;
    extern const Event DiskConnectionsExpired;
    extern const Event DiskConnectionsErrors;
    extern const Event DiskConnectionsElapsedMicroseconds;

    extern const Event AmberConnectionsCreated;
    extern const Event AmberConnectionsReused;
    extern const Event AmberConnectionsReset;
    extern const Event AmberConnectionsPreserved;
    extern const Event AmberConnectionsExpired;
    extern const Event AmberConnectionsErrors;
    extern const Event AmberConnectionsElapsedMicroseconds;

    extern const Event HTTPConnectionsCreated;
    extern const Event HTTPConnectionsReused;
    extern const Event HTTPConnectionsReset;
    extern const Event HTTPConnectionsPreserved;
    extern const Event HTTPConnectionsExpired;
    extern const Event HTTPConnectionsErrors;
    extern const Event HTTPConnectionsElapsedMicroseconds;
}


namespace CurrentMetrics
{
    extern const Metric StorageConnectionsStored;
    extern const Metric StorageConnectionsTotal;

    extern const Metric DiskConnectionsStored;
    extern const Metric DiskConnectionsTotal;

    extern const Metric AmberConnectionsStored;
    extern const Metric AmberConnectionsTotal;

    extern const Metric HTTPConnectionsStored;
    extern const Metric HTTPConnectionsTotal;
}

namespace
{
    constexpr size_t roundUp(size_t x, size_t rounding)
    {
        chassert(rounding > 0);
        return (x + rounding) / rounding * rounding;
    }
    static_assert(roundUp(10000, 100) == 10100);
    static_assert(roundUp(10001, 100) == 10100);
    static_assert(roundUp(10099, 100) == 10100);
    static_assert(roundUp(10100, 100) == 10200);
}

namespace DB
{

namespace FailPoints
{
    extern const char http_connection_socket_inode_unavailable[];
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNSUPPORTED_URI_SCHEME;
    extern const int HTTP_CONNECTION_LIMIT_REACHED;
    extern const int TIMEOUT_EXCEEDED;
}


static const char * connectionGroupTypeToString(HTTPConnectionGroupType type)
{
    switch (type)
    {
        case HTTPConnectionGroupType::DISK: return "Disk";
        case HTTPConnectionGroupType::STORAGE: return "Storage";
        case HTTPConnectionGroupType::HTTP: return "HTTP";
        case HTTPConnectionGroupType::AMBER: return "Amber";
    }
}


static IHTTPConnectionPoolForEndpoint::Metrics getMetricsForStorageConnectionPool()
{
    return IHTTPConnectionPoolForEndpoint::Metrics{
        .created = ProfileEvents::StorageConnectionsCreated,
        .reused = ProfileEvents::StorageConnectionsReused,
        .reset = ProfileEvents::StorageConnectionsReset,
        .preserved = ProfileEvents::StorageConnectionsPreserved,
        .expired = ProfileEvents::StorageConnectionsExpired,
        .errors = ProfileEvents::StorageConnectionsErrors,
        .elapsed_microseconds = ProfileEvents::StorageConnectionsElapsedMicroseconds,
        .stored_count = CurrentMetrics::StorageConnectionsStored,
        .active_count = CurrentMetrics::StorageConnectionsTotal,
    };
}


static IHTTPConnectionPoolForEndpoint::Metrics getMetricsForDiskConnectionPool()
{
    return IHTTPConnectionPoolForEndpoint::Metrics{
        .created = ProfileEvents::DiskConnectionsCreated,
        .reused = ProfileEvents::DiskConnectionsReused,
        .reset = ProfileEvents::DiskConnectionsReset,
        .preserved = ProfileEvents::DiskConnectionsPreserved,
        .expired = ProfileEvents::DiskConnectionsExpired,
        .errors = ProfileEvents::DiskConnectionsErrors,
        .elapsed_microseconds = ProfileEvents::DiskConnectionsElapsedMicroseconds,
        .stored_count = CurrentMetrics::DiskConnectionsStored,
        .active_count = CurrentMetrics::DiskConnectionsTotal,
    };
}


static IHTTPConnectionPoolForEndpoint::Metrics getMetricsForAmberConnectionPool()
{
    return IHTTPConnectionPoolForEndpoint::Metrics{
        .created = ProfileEvents::AmberConnectionsCreated,
        .reused = ProfileEvents::AmberConnectionsReused,
        .reset = ProfileEvents::AmberConnectionsReset,
        .preserved = ProfileEvents::AmberConnectionsPreserved,
        .expired = ProfileEvents::AmberConnectionsExpired,
        .errors = ProfileEvents::AmberConnectionsErrors,
        .elapsed_microseconds = ProfileEvents::AmberConnectionsElapsedMicroseconds,
        .stored_count = CurrentMetrics::AmberConnectionsStored,
        .active_count = CurrentMetrics::AmberConnectionsTotal,
    };
}


static IHTTPConnectionPoolForEndpoint::Metrics getMetricsForHTTPConnectionPool()
{
    return IHTTPConnectionPoolForEndpoint::Metrics{
        .created = ProfileEvents::HTTPConnectionsCreated,
        .reused = ProfileEvents::HTTPConnectionsReused,
        .reset = ProfileEvents::HTTPConnectionsReset,
        .preserved = ProfileEvents::HTTPConnectionsPreserved,
        .expired = ProfileEvents::HTTPConnectionsExpired,
        .errors = ProfileEvents::HTTPConnectionsErrors,
        .elapsed_microseconds = ProfileEvents::HTTPConnectionsElapsedMicroseconds,
        .stored_count = CurrentMetrics::HTTPConnectionsStored,
        .active_count = CurrentMetrics::HTTPConnectionsTotal,
    };
}


static IHTTPConnectionPoolForEndpoint::Metrics getConnectionPoolMetrics(HTTPConnectionGroupType type)
{
    switch (type)
    {
        case HTTPConnectionGroupType::STORAGE:
            return getMetricsForStorageConnectionPool();
        case HTTPConnectionGroupType::DISK:
            return getMetricsForDiskConnectionPool();
        case HTTPConnectionGroupType::HTTP:
            return getMetricsForHTTPConnectionPool();
        case HTTPConnectionGroupType::AMBER:
            return getMetricsForAmberConnectionPool();
    }
}


class ConnectionGroup
{
public:
    using Ptr = std::shared_ptr<ConnectionGroup>;

    explicit ConnectionGroup(HTTPConnectionGroupType type_) : type(type_), metrics(getConnectionPoolMetrics(type_)) { }

    void setLimits(HTTPConnectionPools::Limits limits_)
    {
        std::lock_guard lock(mutex);
        limits = std::move(limits_);
        mute_warning_until = 0;
    }

    HTTPConnectionPools::Limits getLimits() const
    {
        std::lock_guard lock(mutex);
        return limits;
    }

    void setSocketBufferSizes(HTTPConnectionPools::SocketBufferSizes sizes)
    {
        if (sizes.rcvbuf > static_cast<size_t>(INT_MAX))
        {
            LOG_ERROR(log, "rcvbuf value {} exceeds maximum {}, ignore buffer settings for {}", sizes.rcvbuf, INT_MAX, connectionGroupTypeToString(type));
            return;
        }
        if (sizes.sndbuf > static_cast<size_t>(INT_MAX))
        {
            LOG_ERROR(log, "sndbuf value {} exceeds maximum {}, ignore buffer settings for {}", sizes.sndbuf, INT_MAX, connectionGroupTypeToString(type));
            return;
        }

        std::lock_guard lock(mutex);
        if (sizes.rcvbuf != socket_buffer_sizes.rcvbuf || sizes.sndbuf != socket_buffer_sizes.sndbuf)
            LOG_DEBUG(log, "Socket buffer sizes updated for group {}: rcvbuf={}, sndbuf={}", connectionGroupTypeToString(type), sizes.rcvbuf, sizes.sndbuf);

        socket_buffer_sizes = sizes;
    }

    HTTPConnectionPools::SocketBufferSizes getSocketBufferSizes() const
    {
        std::lock_guard lock(mutex);
        return socket_buffer_sizes;
    }

    bool isSoftLimitReached() const
    {
        std::lock_guard lock(mutex);
        return total_connections_in_group >= limits.soft_limit;
    }

    /// Reserve a slot for an idle connection that an endpoint pool is about to store for reuse.
    /// Returns false when the store limit is reached; the caller then resets the connection.
    ///
    /// The limit bounds only the stored (idle) connections, not the connections in use. Comparing it
    /// against the total in the group would switch the cache off entirely as soon as the concurrency
    /// exceeds the limit: every request would then open and close its own TCP connection, and the
    /// churn would exhaust the ephemeral port range of the host with sockets in `CLOSE-WAIT`.
    bool tryReserveStoredConnection()
    {
        std::lock_guard lock(mutex);
        if (stored_connections_in_group >= limits.store_limit)
            return false;
        ++stored_connections_in_group;
        CurrentMetrics::add(metrics.stored_count);
        return true;
    }

    /// Release the slots of stored connections that were reused, expired, or dropped with their pool.
    void releaseStoredConnections(size_t count) noexcept
    {
        if (count == 0)
            return;
        std::lock_guard lock(mutex);
        chassert(stored_connections_in_group >= count);
        stored_connections_in_group -= count;
        CurrentMetrics::sub(metrics.stored_count, count);
    }

    void atConnectionCreate(Poco::Net::HTTPClientSession * session, std::string host, UInt16 port)
    {
        std::lock_guard lock(mutex);

        if (isHardLimitReached())
            throw Exception(
                ErrorCodes::HTTP_CONNECTION_LIMIT_REACHED,
                "Cannot create new connection to {}:{}, hard limit {} for connections in group {} is reached",
                host, port, limits.hard_limit, connectionGroupTypeToString(getType()));

        ++total_connections_in_group;
        live_connections.emplace(session, 0);

        if (total_connections_in_group >= limits.warning_limit && total_connections_in_group >= mute_warning_until)
        {
            mute_warning_until = roundUp(total_connections_in_group, HTTPConnectionPools::Limits::warning_step);
            LOG_WARNING(log, "Too many active sessions in group {}, count {}, warning limit {}, next warning at {}",
                        connectionGroupTypeToString(type), total_connections_in_group, limits.warning_limit, mute_warning_until);
        }
    }

    void updateSocketInode(Poco::Net::HTTPClientSession * session, uint64_t inode) noexcept
    {
        std::lock_guard lock(mutex);
        if (auto it = live_connections.find(session); it != live_connections.end())
            it->second = inode;
    }

    void atConnectionDestroy(Poco::Net::HTTPClientSession * session) noexcept
    {
        std::lock_guard lock(mutex);

        --total_connections_in_group;
        live_connections.erase(session);

        const size_t gap = 20;
        const size_t reduced_warning_limit = limits.warning_limit > gap ? limits.warning_limit - gap : 1;
        if (mute_warning_until > 0 && total_connections_in_group < reduced_warning_limit)
        {
            LOG_WARNING(log, "Sessions count is OK in the group {}, count {}", connectionGroupTypeToString(type), total_connections_in_group);
            mute_warning_until = 0;
        }
    }

    HTTPConnectionGroupType getType() const { return type; }

    const IHTTPConnectionPoolForEndpoint::Metrics & getMetrics() const { return metrics; }

    /// Return cached socket inodes of all tracked connections.
    /// Inodes are updated by PooledConnection after each connect/reconnect.
    std::vector<uint64_t> getSocketInodes() const
    {
        std::lock_guard lock(mutex);
        std::vector<uint64_t> inodes;
        inodes.reserve(live_connections.size());
        for (const auto & [_, inode] : live_connections)
        {
            if (inode != 0)
                inodes.push_back(inode);
        }
        return inodes;
    }

private:
    bool isHardLimitReached() const TSA_REQUIRES(mutex)
    {
        return limits.hard_limit > 0 && total_connections_in_group >= limits.hard_limit;
    }

    const HTTPConnectionGroupType type;
    const IHTTPConnectionPoolForEndpoint::Metrics metrics;

    LoggerPtr log = getLogger("ConnectionGroup");

    mutable std::mutex mutex;
    HTTPConnectionPools::Limits limits TSA_GUARDED_BY(mutex) = HTTPConnectionPools::Limits();
    size_t total_connections_in_group TSA_GUARDED_BY(mutex) = 0;
    size_t stored_connections_in_group TSA_GUARDED_BY(mutex) = 0;
    size_t mute_warning_until TSA_GUARDED_BY(mutex) = 0;
    HTTPConnectionPools::SocketBufferSizes socket_buffer_sizes TSA_GUARDED_BY(mutex);
    std::unordered_map<Poco::Net::HTTPClientSession *, uint64_t> live_connections TSA_GUARDED_BY(mutex);
};


class IExtendedPool : public IHTTPConnectionPoolForEndpoint
{
public:
    using Ptr = std::shared_ptr<IExtendedPool>;

    [[nodiscard]] virtual HTTPConnectionGroupType getGroupType() const = 0;
    /// Appends expired connections to `expired_connections` for the caller to destroy after releasing its locks:
    /// closing a TLS connection may do socket I/O. Returns the number of connections left.
    virtual size_t wipeExpired(std::vector<IHTTPConnectionPoolForEndpoint::ConnectionPtr> & expired_connections) = 0;
};


// Session data hooks implementation for integration with resource scheduler.
// Hooks are created per every request-response pair and are registered/unregistered in HTTP session.
// * `atStart()` send resource request to the scheduler every time HTTP session is going to send or receive
//   data to/from socket. `start()` waits for the scheduler confirmation. This way scheduler might
//   throttle and/or schedule socket data streams.
// * `atFinish()` hook is called on successful socket read/write operation.
//   It informs the scheduler that operation is complete, which allows the scheduler to control the total
//   amount of in-flight bytes and/or operations.
// * `atFail()` hook is called on failure of socket operation. The purpose is to correct the amount of bytes
//   passed through the scheduler queue to ensure fair bandwidth allocation even in presence of errors.
struct ResourceGuardSessionDataHooks : public Poco::Net::IHTTPSessionDataHooks
{
    ResourceGuardSessionDataHooks(ResourceLink link_, const ResourceGuard::Metrics * metrics, LoggerPtr log_, const String & method, const String & uri)
        : link(link_)
        , log(log_)
        , http_request(method + " " + uri)
    {
        request.metrics = metrics;
        chassert(link);
    }

    ~ResourceGuardSessionDataHooks() override
    {
        request.assertFinished(); // Never destruct with an active request
    }

    void atStart(int bytes) override
    {
        Stopwatch timer;
        try
        {
            request.enqueue(bytes, link);
            request.wait();
        }
        catch (...)
        {
            // The request failed in `enqueue()` (before it was linked into the scheduler) or in `wait()`.
            // `HTTPSession::write`/`HTTPSession::receive` catch the propagating exception and unconditionally
            // call `atFail()` while unwinding, so recover the request to the `Finished` state now and keep
            // `active` false. Otherwise `atFail()` would call `request.finish()` on a non-`Dequeued` request,
            // tripping `chassert(state == Dequeued)` in debug builds and corrupting the queue budget in release.
            request.recoverAfterConstructorFailure(link);
            throw;
        }
        active = true;
        timer.stop();
        if (timer.elapsedMilliseconds() >= 5000)
            LOG_INFO(log, "Resource request took too long to finish: {} ms for {}", timer.elapsedMilliseconds(), http_request);
    }

    void atFinish(int bytes) override
    {
        if (!active)
            return;
        active = false;
        request.finish(bytes, link);
    }

    void atFail() override
    {
        if (!active)
            return;
        active = false;
        request.finish(0, link);
    }

    void atUnrequested(int bytes) override
    {
        /// The bytes came inside another request, where waiting for a slot could wait for that request itself:
        /// they are charged to the budget of the queue instead, so that the next requests pay for them.
        if (link.queue)
            link.queue->adjustBudget(0, bytes);
        ProfileEvents::increment(request.metrics->cost, static_cast<ProfileEvents::Count>(bytes));
    }

    ResourceLink link;
    ResourceGuard::Request request;
    bool active = false; // Whether `request` is active (granted by the scheduler and not yet finished)
    LoggerPtr log;
    String http_request;
};


// EndpointConnectionPool manage connections to the endpoint
// Features:
// - it uses HostResolver for address selecting. See Common/HostResolver.h for more info.
// - it minimizes number of `Session::connect()`/`Session::reconnect()` calls
//   - stores only connected and ready to use sessions
//   - connection could be reused even when limits are reached
// - soft limit, warn limit, store limit
// - `Session::reconnect()` uses the pool as well
// - comprehensive sensors
// - session is reused according its inner state, automatically
template <class Session>
class EndpointConnectionPool : public std::enable_shared_from_this<EndpointConnectionPool<Session>>, public IExtendedPool
{
private:
    friend class HTTPConnectionPools;

    using WeakPtr = std::weak_ptr<EndpointConnectionPool<Session>>;

    class PooledConnection : public Session
    {
    public:
        using Ptr = std::shared_ptr<PooledConnection>;

        using Session::mustReconnect;

        void markAsExpired()
        {
            isExpired = true;
        }

        /// Take over another session's socket, together with everything we know about that socket.
        ///
        /// `Poco::Net::HTTPClientSession::assign` moves the socket from one session object to
        /// another, and the pool does this on both of its reuse paths: when a returning connection
        /// is preserved for the pool, and when a borrowed one is swapped in on reconnect. The
        /// fields below describe the socket, not the wrapper around it, so they have to travel with
        /// it - otherwise every borrow of the same live keep-alive socket would mint a fresh
        /// `connection_id` and restart `connection_requests` at zero, and grouping by the id would
        /// stop following the connection it is supposed to identify.
        void assignFrom(PooledConnection & other)
        {
            /// Take the copies first: `Poco::Net::HTTPClientSession::assign` ends by resetting the
            /// source session, which runs the `reset` override below and clears the very fields we
            /// are about to read. That is the right thing for the source - the socket is ours now,
            /// and it must not keep claiming it - but reading it afterwards would hand us an
            /// unidentified socket and mint a new id for a connection that did not change.
            const UInt64 other_connection_id = other.connection_id;
            const Poco::Timestamp other_established_at = other.established_at;
            const int other_socket_fd = other.socket_fd;
            const UInt64 other_socket_inode = other.socket_inode;
            const UInt32 other_requests_on_socket = other.requests_on_socket;
            const Poco::Timespan other_last_idle_time = other.last_idle_time;
            const Poco::Timestamp other_idle_since = other.idle_since;

            Session::assign(other);

            connection_id = other_connection_id;
            established_at = other_established_at;
            socket_fd = other_socket_fd;
            socket_inode = other_socket_inode;
            requests_on_socket = other_requests_on_socket;
            last_idle_time = other_last_idle_time;
            idle_since = other_idle_since;
        }

        /// Called on every path that drops this session's socket. The fd number and the inode are
        /// only a cache used to tell "still the same socket" from "a new one", and the OS recycles
        /// both aggressively: a close followed by a connect routinely returns the very same pair.
        /// Forgetting them here is what makes `notifySocketInode` mint a new `connection_id` -
        /// and restart the age and the request count - for what is really a new TCP connection.
        void forgetSocketIdentity()
        {
            socket_fd = -1;
            socket_inode = 0;
        }

        /// Called when the connection is stored in the pool: from now on it is idle.
        ///
        /// Poco's own last-request timestamp cannot serve for this. It is updated when the request
        /// headers go out, so the time since then includes the transfer of the request and response
        /// bodies and whatever the user did with the connection before returning it - a warm
        /// connection that has just finished a long transfer would look as if it had been sitting
        /// in the pool all along.
        void markIdle()
        {
            idle_since.update();
        }

        /// Called when the connection is handed out from the pool: the time it spent there is the
        /// idle time of the next request it carries. A socket that has not carried a request yet
        /// was never idle after one, so it reports zero.
        void sampleIdleTime()
        {
            last_idle_time = requests_on_socket ? Poco::Timespan(Poco::Timestamp() - idle_since) : Poco::Timespan(0);
        }

        void reconnect(UInt64 * connect_time) override
        {
            if (deadline && std::chrono::steady_clock::now() >= *deadline)
                throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "The deadline passed before reconnecting to {}", Session::getHost());

            Session::close();
            forgetSocketIdentity();

            if (auto lock = pool.lock())
            {
                auto timeouts = getTimeouts(*this);
                auto new_connection = lock->getPooledConnection(timeouts, connect_time, deadline);
                assignFrom(*new_connection);
                Session::setKeepAliveRequest(Session::getKeepAliveRequest() + 1);
            }
            else
            {
                if (deadline)
                    setTimeouts(*this, getTimeouts(*this).getCappedAt(*deadline));
                auto timer = CurrentThread::getProfileEvents().timer(metrics.elapsed_microseconds);
                Session::reconnect(connect_time);
                ProfileEvents::increment(metrics.created);
            }
            /// Poco can reconnect from inside sendRequest when the borrowed connection turns out
            /// to be dead. The idle time of the socket that is going to carry the request was
            /// sampled when `getPooledConnection` handed it out, and `assignFrom` carried it over;
            /// a freshly opened socket gets zero from `notifySocketInode`. The connection itself is
            /// published by `sendRequest` once the request has gone out, so it describes this
            /// socket, not the discarded one.
            notifySocketInode();
        }

        [[nodiscard]] String getTarget() const
        {
            if (!Session::getProxyConfig().host.empty())
                return fmt::format("{}:{} over proxy {}",
                                   Session::getHost(),
                                   Session::getPort(),
                                   Session::getProxyConfig().host);
            return fmt::format("{}:{}",
                               Session::getHost(),
                               Session::getPort());
        }

        /// Installs IO scheduling hooks and per-thread throttlers on the session.
        /// It has to run before any socket I/O of the exchange starts, so both send entrypoints call it.
        void installTransportHooks(const Poco::Net::HTTPRequest & request)
        {
            // Set data hooks for IO scheduling
            if (ResourceLink link = CurrentThread::getReadResourceLink())
                Session::setReceiveDataHooks(std::make_shared<ResourceGuardSessionDataHooks>(link, ResourceGuard::Metrics::getIORead(), log, request.getMethod(), request.getURI()));
            if (ResourceLink link = CurrentThread::getWriteResourceLink())
                Session::setSendDataHooks(std::make_shared<ResourceGuardSessionDataHooks>(link, ResourceGuard::Metrics::getIOWrite(), log, request.getMethod(), request.getURI()));
            if (auto throttler = CurrentThread::getReadThrottler())
                Session::setReceiveThrottler(throttler);
            if (auto throttler = CurrentThread::getWriteThrottler())
                Session::setSendThrottler(throttler);
        }

        /// Runs one of Poco's send entrypoints, recording the connection that carried the request.
        ///
        /// Only for a request that is going to be logged: the pool is shared by many callers that
        /// never read it, and they should not pay for the sampling.
        ///
        /// The connection is published only after the send returns, i.e. once the request has
        /// actually been written to the socket. Anything that throws before that - a failed
        /// reconnect of a dead keep-alive socket, the IO scheduler refusing the request in the
        /// data hooks - leaves the slot empty, so the row the caller writes for the error does
        /// not claim a connection that never carried it.
        template <typename Send>
        decltype(auto) sendWithConnectionInfo(const Poco::Net::HTTPRequest & request, Send && send)
        {
            const bool capture_connection_info = isHTTPConnectionInfoCaptureEnabled();
            if (capture_connection_info)
                beginHTTPConnectionInfoRequest();

            installTransportHooks(request);

            decltype(auto) result = send();
            if (capture_connection_info)
                publishConnectionInfo();
            ++requests_on_socket;

            /// The idle time belongs to the first request after the connection left the pool. Any
            /// further request over the same checkout follows the previous one on a connection its
            /// user was holding, not one that was idle in the pool.
            last_idle_time = Poco::Timespan(0);

            return result;
        }

        Poco::Net::HTTPClientSession::BodyInfo
        sendRequestHeaders(Poco::Net::HTTPRequest & request, UInt64 * connect_time, UInt64 * first_byte_time) override
        {
            return sendWithConnectionInfo(request, [&]() { return Session::sendRequestHeaders(request, connect_time, first_byte_time); });
        }

        /// `getConnection` hands out a full `Poco::Net::HTTPClientSession`, so callers may still use the
        /// legacy iostream API. It does not go through `sendRequestHeaders`, hence the separate override.
        std::ostream & sendRequest(Poco::Net::HTTPRequest & request, UInt64 * connect_time, UInt64 * first_byte_time) override
        {
            return sendWithConnectionInfo(request, [&]() -> std::ostream & { return Session::sendRequest(request, connect_time, first_byte_time); });
        }

        void reset() override
        {
            Session::reset();
            forgetSocketIdentity();
        }

        ~PooledConnection() override
        {
            /// Unregister from live_connections first, before tearing down session internals,
            /// so that the async metrics thread cannot dereference a partially-destructed session.
            group->atConnectionDestroy(this);

            Session::setSendDataHooks();
            Session::setReceiveDataHooks();
            Session::setSendThrottler();
            Session::setReceiveThrottler();

            if (!isExpired)
                if (auto lock = pool.lock())
                    lock->atConnectionDestroy(*this);

            CurrentMetrics::sub(metrics.active_count);
        }

    private:
        friend class EndpointConnectionPool;

        template <class... Args>
        explicit PooledConnection(
                EndpointConnectionPool::WeakPtr pool_,
                ConnectionGroup::Ptr group_,
                IHTTPConnectionPoolForEndpoint::Metrics metrics_,
                Args &&... args)
            : Session(std::forward<Args>(args)...)
            , pool(std::move(pool_))
            , group(group_)
            , metrics(std::move(metrics_))
        {
            // atConnectionCreate can throw. If it does, this object's constructor fails and its destructor won't be called,
            // so we must call atConnectionCreate before incrementing active_count to avoid leaking the metric increment.
            group->atConnectionCreate(this, Session::getHost(), Session::getPort());
            CurrentMetrics::add(metrics.active_count);
        }

        template <class... Args>
        static Ptr create(Args &&... args)
        {
            /// Pool is global, we shouldn't attribute this memory to query/user.
            ServerOwnedMemoryScope server_owned;

            struct make_shared_enabler : public PooledConnection
            {
                explicit make_shared_enabler(Args &&... args) : PooledConnection(std::forward<Args>(args)...) { }
            };
            return std::make_shared<make_shared_enabler>(std::forward<Args>(args)...);
        }

        /// Notify the connection group about the current socket inode, and give the socket an
        /// identity the first time we see it.
        ///
        /// Called on every route by which a session gets a connected socket: `doConnect`, the
        /// `reconnect` override (which Poco also uses for the lazy connect inside sendRequest), and
        /// the copy made by `assignFrom` when a connection is stored for reuse. The identity is
        /// derived from the socket itself, so calling it again for a socket already seen is
        /// harmless: `publishConnectionInfo` does that as a safety net, but only for requests that
        /// are going to be logged, so the fstat is not paid on every request through the pool.
        void notifySocketInode()
        {
            int fd = -1;
            UInt64 inode = 0;
#if defined(OS_WINDOWS)
            /// A Windows `SOCKET` is not a file descriptor and has no inode, so the socket gets no
            /// identity here and `fd` stays negative.
#else
            try
            {
                fd = Session::socket().impl()->sockfd();
                if (fd >= 0)
                {
                    struct stat st; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
                    if (fstat(fd, &st) == 0)
                        inode = st.st_ino;
                }
            }
            catch (...) // NOLINT(bugprone-empty-catch) Ok: socket may not be connected yet
            {
            }
#endif

            /// Not every OS exposes an inode for a socket: on macOS `fstat` succeeds with `st_ino`
            /// set to zero. The inode is then reported as zero, but the socket still gets its
            /// identity - it is told apart from the previous one by the fd alone, which is enough
            /// because every path that drops a socket calls `forgetSocketIdentity`.
            fiu_do_on(FailPoints::http_connection_socket_inode_unavailable,
            {
                inode = 0;
            });

            if (fd < 0)
                return;

            if (fd != socket_fd || inode != socket_inode)
            {
                /// A socket we have not identified yet. Note the OS recycles both fds and inodes,
                /// so the pair can repeat across connections - which is exactly why the id below
                /// exists and why callers should group by it instead.
                socket_fd = fd;
                socket_inode = inode;
                connection_id = nextHTTPConnectionId();
                established_at.update();
                requests_on_socket = 0;
                last_idle_time = Poco::Timespan(0);
            }

            group->updateSocketInode(this, inode);
        }

        void doConnect(UInt64 * connect_time)
        {
            forgetSocketIdentity();
            Session::reconnect(connect_time);
            notifySocketInode();
        }

        /// Local port of the current socket, or zero when it has none yet. Asks the OS directly
        /// instead of `Poco::Net::Socket::address`, which throws for a socket that is not bound.
        UInt16 getLocalPort()
        {
            const auto fd = Session::socket().impl()->sockfd();
            if (fd == POCO_INVALID_SOCKET)
                return 0;

            sockaddr_storage address{};
            socklen_t address_length = sizeof(address);
            if (0 != ::getsockname(fd, reinterpret_cast<sockaddr *>(&address), &address_length))
                return 0;

            if (address.ss_family == AF_INET)
                return ntohs(reinterpret_cast<const sockaddr_in &>(address).sin_port);
            if (address.ss_family == AF_INET6)
                return ntohs(reinterpret_cast<const sockaddr_in6 &>(address).sin6_port);
            return 0;
        }

        /// Record which connection is carrying the current request, for whoever logs it. Every
        /// number here is scoped to the socket rather than to the session object wrapping it, so a
        /// row can never claim a socket is new but has been idle for a minute.
        void publishConnectionInfo()
        {
            notifySocketInode();

            HTTPConnectionInfo info;
            info.has_value = true;
            info.id = connection_id;
            info.socket_inode = socket_inode;
            info.local_port = getLocalPort();
            info.requests_served = requests_on_socket;
            info.age_microseconds = static_cast<UInt64>(std::max<Poco::Timestamp::TimeDiff>(0, Poco::Timestamp() - established_at));
            info.idle_microseconds = static_cast<UInt64>(std::max<Poco::Timespan::TimeDiff>(0, last_idle_time.totalMicroseconds()));
            setCurrentHTTPConnectionInfo(info);
        }

        /// Whether the underlying socket has actually established a connection to a remote peer.
        /// `Poco::Net::Socket::peerAddress` issues `getpeername`, which succeeds only once the
        /// socket is connected; a failed TCP connect leaves the fd open but without a peer, so
        /// this reliably tells a completed TCP connect apart from one that never linked up.
        /// Used to decide whether a connect-time failure belongs to the resolved address (TCP
        /// connect itself failed) or to local post-connect socket setup (timeouts, `TCP_NODELAY`),
        /// which `Poco::Net::HTTPSession::connect` performs after the TCP connect has succeeded.
        bool isConnectedToPeer()
        {
            try
            {
                Session::socket().peerAddress();
                return true;
            }
            catch (...) // NOLINT(bugprone-empty-catch) Ok: no peer means the TCP connect did not complete
            {
                return false;
            }
        }

        /// A connection can only be reused when both the request and the response of the last
        /// exchange were transferred to the end: anything left unsent or unread would be taken
        /// for a part of the next request or response.
        /// Not `const`: for a chunked response body the check has to peek into the socket to tell
        /// a body that ended exactly at the last chunk from a truncated one.
        bool isCompleted()
        {
            return Session::isRequestBodyComplete() && Session::isResponseBodyComplete();
        }

        EndpointConnectionPool::WeakPtr pool;
        ConnectionGroup::Ptr group;
        IHTTPConnectionPoolForEndpoint::Metrics metrics;
        bool isExpired = false;

        LoggerPtr log = getLogger("PooledConnection");

        /// State of the current TCP connection, reset together whenever a socket we have not seen
        /// before turns up, so the numbers reported always describe one and the same socket.
        UInt64 connection_id = 0;
        Poco::Timestamp established_at;
        int socket_fd = -1;
        UInt64 socket_inode = 0;
        UInt32 requests_on_socket = 0;
        /// How long the socket had been idle in the pool when it was handed out for the next request.
        Poco::Timespan last_idle_time;
        /// When the socket was last stored in the pool.
        Poco::Timestamp idle_since;
        /// The deadline of the request the connection is handed out for, a reconnect keeps to it as well.
        std::optional<std::chrono::steady_clock::time_point> deadline;
    };

    using Connection = PooledConnection;
    using ConnectionPtr = PooledConnection::Ptr;

    struct GreaterByLastRequest
    {
        static bool operator()(const ConnectionPtr & l, const ConnectionPtr & r)
        {
            return l->getLastRequest() + l->getKeepAliveTimeout() > r->getLastRequest() + r->getKeepAliveTimeout();
        }
    };

    using ConnectionsMinHeap = std::priority_queue<ConnectionPtr, std::vector<ConnectionPtr>, GreaterByLastRequest>;

public:
    template <class... Args>
    static Ptr create(Args &&... args)
    {
        struct make_shared_enabler : public EndpointConnectionPool<Session>
        {
            explicit make_shared_enabler(Args &&... args) : EndpointConnectionPool<Session>(std::forward<Args>(args)...) { }
        };
        return std::make_shared<make_shared_enabler>(std::forward<Args>(args)...);
    }

    ~EndpointConnectionPool() override
    {
        group->releaseStoredConnections(stored_connections.size());
    }

    [[nodiscard]] String getTarget() const
    {
        if (!proxy_configuration.isEmpty())
            return fmt::format("{} over proxy {}",
                               host, proxy_configuration.host);
        return host;
    }

    using IHTTPConnectionPoolForEndpoint::getConnection;

    IHTTPConnectionPoolForEndpoint::ConnectionPtr getConnection(
        const ConnectionTimeouts & timeouts, UInt64 * connect_time, std::optional<std::chrono::steady_clock::time_point> deadline) override
    {
        return getPooledConnection(timeouts, connect_time, deadline);
    }

    /// Same as `getConnection`, but keeps the concrete type: `PooledConnection::reconnect` needs it
    /// in order to inherit the socket's identity from the connection it takes over.
    ConnectionPtr getPooledConnection(
        const ConnectionTimeouts & timeouts, UInt64 * connect_time, std::optional<std::chrono::steady_clock::time_point> deadline)
    {
        std::vector<IHTTPConnectionPoolForEndpoint::ConnectionPtr> expired_connections;

        SCOPE_EXIT({
            ServerOwnedMemoryScope server_owned;
            expired_connections.clear();
        });

        ConnectionPtr reused_connection;

        {
            std::lock_guard lock(mutex);
            expired_connections.reserve(stored_connections.size());

            wipeExpiredImpl(expired_connections);

            if (!stored_connections.empty())
            {
                reused_connection = stored_connections.top();
                stored_connections.pop();
            }
        }

        if (reused_connection)
        {
            ProfileEvents::increment(getMetrics().reused, 1);
            group->releaseStoredConnections(1);

            reused_connection->sampleIdleTime();

            setTimeouts(*reused_connection, timeouts);
            /// For a reconnect while the connection is borrowed, see `PooledConnection::reconnect`.
            reused_connection->deadline = deadline;

            /// Apply socket buffer sizes outside the lock because applySocketBufferSizes
            /// can throw, and PooledConnection destructor during stack unwinding would
            /// try to re-lock this mutex, causing a deadlock.
            applySocketBufferSizes(*reused_connection, group->getSocketBufferSizes());

            return reused_connection;
        }

        /// `prepareNewConnection` keeps to the deadline while connecting; the connection keeps it for a reconnect while
        /// it is borrowed, see `PooledConnection::reconnect`.
        auto new_connection = prepareNewConnection(timeouts, connect_time, deadline);
        new_connection->deadline = deadline;
        return new_connection;
    }

    [[nodiscard]] const IHTTPConnectionPoolForEndpoint::Metrics & getMetrics() const override
    {
        return group->getMetrics();
    }

    [[nodiscard]] HTTPConnectionGroupType getGroupType() const override
    {
        return group->getType();
    }

    size_t wipeExpired(std::vector<IHTTPConnectionPoolForEndpoint::ConnectionPtr> & expired_connections) override
    {
        std::lock_guard lock(mutex);
        return wipeExpiredImpl(expired_connections);
    }

    size_t wipeExpiredImpl(std::vector<IHTTPConnectionPoolForEndpoint::ConnectionPtr> & expired_connections) TSA_REQUIRES(mutex)
    {
        const size_t expired_before = expired_connections.size();
        SCOPE_EXIT({
            const size_t wiped = expired_connections.size() - expired_before;
            group->releaseStoredConnections(wiped);
            ProfileEvents::increment(getMetrics().expired, wiped);
        });

        auto is_soft_limit_reached = group->isSoftLimitReached();
        while (!stored_connections.empty())
        {
            auto connection = stored_connections.top();

            if (!isExpired(connection, is_soft_limit_reached) && !isStale(*connection))
                return stored_connections.size();

            /// Appended before it is removed: if `push_back` throws, the connection stays stored and accounted.
            expired_connections.push_back(connection);
            connection->markAsExpired();
            stored_connections.pop();
        }

        return stored_connections.size();
    }

private:
    EndpointConnectionPool(
        ConnectionGroup::Ptr group_,
        HTTPConnectionTransport transport_,
        String host_,
        UInt16 port_,
        bool https_,
        ProxyConfiguration proxy_configuration_
#if USE_SSL
        , Poco::Net::Context::Ptr client_tls_context_
#endif
    )
        : host(std::move(host_))
        , port(port_)
        , https(https_)
        , proxy_configuration(std::move(proxy_configuration_))
        , group(group_)
        , transport(transport_)
#if USE_SSL
        , client_tls_context(client_tls_context_)
#endif
    {
    }

    WeakPtr getWeakFromThis() { return EndpointConnectionPool::weak_from_this(); }

    ConnectionPtr createConnection()
    {
#if USE_SILK
        if (transport == HTTPConnectionTransport::FiberAware)
        {
            Poco::Net::StreamSocket socket;
            if (https)
#if USE_SSL
                socket = Poco::Net::StreamSocket(new Silk::SecureFiberStreamSocketImpl(
                    client_tls_context ? client_tls_context : Poco::Net::SSLManager::instance().defaultClientContext()));
#else
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                    "HTTPS protocol is disabled because poco library was built without NetSSL support.");
#endif
            else
                socket = Poco::Net::StreamSocket(new Silk::FiberStreamSocketImpl);
            auto connection = PooledConnection::create(this->getWeakFromThis(), group, getMetrics(), socket);
            connection->setHost(host);
            connection->setPort(port);
            return connection;
        }
#endif
#if USE_SSL
        if constexpr (std::is_same_v<Session, Poco::Net::HTTPSClientSession>)
        {
            if (client_tls_context)
                return PooledConnection::create(this->getWeakFromThis(), group, getMetrics(), host, port, client_tls_context);
        }
#endif
        return PooledConnection::create(this->getWeakFromThis(), group, getMetrics(), host, port);
    }

    bool isExpired(ConnectionPtr connection, bool isSoftLimitReached) TSA_REQUIRES(mutex)
    {
        if (isSoftLimitReached)
            return connection->isKeepAliveExpired(0.1);
        return connection->isKeepAliveExpired(0.8);
    }

    /// Apply SO_RCVBUF/SO_SNDBUF to a connection socket.
    /// Note: once setsockopt(SO_RCVBUF) is called on a socket, the kernel permanently
    /// disables TCP autotuning for that socket. Changing the setting back to 0 will stop
    /// calling setsockopt on new connections, but already-configured pooled connections
    /// will retain their fixed buffer sizes until they expire naturally from the pool.
    static void applySocketBufferSizes(Session & connection, const HTTPConnectionPools::SocketBufferSizes & buf_sizes)
    {
        if (buf_sizes.rcvbuf > 0)
            connection.socket().setReceiveBufferSize(static_cast<int>(buf_sizes.rcvbuf));
        if (buf_sizes.sndbuf > 0)
            connection.socket().setSendBufferSize(static_cast<int>(buf_sizes.sndbuf));
    }

    /// Detect connections that are not safe to hand out again: ones the remote end has silently
    /// closed (the next request would fail with "No message received", NoMessageException), and
    /// ones with unread data pending. An idle keep-alive connection must have nothing to read;
    /// pending bytes are an unsolicited response (e.g. a queued `408 Request Timeout` a server
    /// sends before closing an idle connection) that the next borrower would misparse as the
    /// response to its own request.
    ///
    /// The previous check reported the connection stale whenever `poll(SELECT_READ, 0)` found it
    /// readable, on the assumption that an idle keep-alive connection has no data pending. On a
    /// plain socket that assumption holds, but on an HTTPS connection it produces a false positive:
    /// `poll` reflects the raw TCP socket, so an unread TLS post-handshake record (a session ticket
    /// or `KeyUpdate`) makes an entirely live secure connection look readable, i.e. stale, and the
    /// pool discards it and reconnects - at the cost of a fresh TLS handshake - on nearly every
    /// borrow. `getSocketState` is TLS-aware: it uses `SSL_peek` on a secure socket to tell real
    /// application data (`DataPending`) and a real close (a FIN or a `close_notify`, `Closed`)
    /// apart from a harmless post-handshake record (`Idle`). Anything but `Idle` is stale - the
    /// same behavior as `poll` on a plain socket, without the TLS false positive.
    static bool isStale(Session & connection)
    {
        try
        {
            return DB::getSocketState(connection.socket()) != DB::SocketState::Idle;
        }
        catch (const Poco::Exception &)
        {
            return true;
        }
    }


    /// Establish a connection through a non-bypassed proxy. Poco connects to the proxy, which
    /// resolves and reaches the target, so the target `HostResolver` is not consulted and
    /// `_resolved_host` is left empty (Poco then uses `_host` for the proxy request / `CONNECT`
    /// target). A connect failure here belongs to the proxy, so it propagates without resolver
    /// bookkeeping or per-address retry.
    ConnectionPtr prepareConnectionViaProxy(
        const ConnectionTimeouts & timeouts,
        UInt64 * connect_time,
        const Poco::Net::HTTPClientSession::ProxyConfig & poco_proxy_config,
        std::optional<std::chrono::steady_clock::time_point> deadline)
    {
        if (deadline && std::chrono::steady_clock::now() >= *deadline)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "The deadline passed before connecting to {} through a proxy", host);

        /// The proxy host name is resolved by Poco (`HTTPClientSession::reconnect` builds a
        /// `SocketAddress` out of `ProxyConfig::host`), so it does not go through the DNS cache.
        /// It cannot be replaced with a resolved address here: when TLS terminates at the proxy
        /// rather than at the target - an `https` proxy, or an `http` proxy with tunneling turned
        /// off - Poco also uses `ProxyConfig::host` as the TLS peer name
        /// (`HTTPSClientSession::connect` calls `setPeerHostName(getProxyHost())`), and an address
        /// there would break certificate verification. Routing it through the cache needs a
        /// resolved-proxy-host field in the session, mirroring `setResolvedHost`.
#if USE_SILK
        /// `HTTPSClientSession::connect` tunnels through a separate proxy session and wraps its socket in TLS
        /// with ordinary Poco sockets, so the connection would block despite its transport.
        if (transport == HTTPConnectionTransport::FiberAware && https && poco_proxy_config.tunnel)
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Cannot connect to {} over tunneling proxy {}: tunneling is not supported for fiber-aware HTTPS connections",
                host, proxy_configuration.host);
#endif
        auto connection = createConnection();
        connection->setKeepAlive(true);
        connection->setProxyConfig(poco_proxy_config);

        try
        {
            setTimeouts(*connection, deadline ? timeouts.getCappedAt(*deadline) : timeouts);

            auto timer = CurrentThread::getProfileEvents().timer(getMetrics().elapsed_microseconds);
            connection->doConnect(connect_time);
            applySocketBufferSizes(*connection, group->getSocketBufferSizes());
        }
        catch (...)
        {
            ProfileEvents::increment(getMetrics().errors);
            (*connection).reset();
            throw;
        }

        ProfileEvents::increment(getMetrics().created);
        return connection;
    }

    ConnectionPtr prepareNewConnection(
        const ConnectionTimeouts & timeouts, UInt64 * connect_time, std::optional<std::chrono::steady_clock::time_point> deadline)
    {
        /// `Poco::Net::HTTPClientSession::reconnect` uses the proxy only when
        /// `!_proxyConfig.host.empty() && !bypassProxy()`; route that case to
        /// `prepareConnectionViaProxy`, which does not touch the target `HostResolver`. When
        /// `no_proxy` matches the target host (`bypassProxy()` true) Poco connects directly to
        /// `_resolved_host`, so per-address retries and `setFail` apply as in the no-proxy case.
        auto poco_proxy_config = proxy_configuration.isEmpty()
            ? Poco::Net::HTTPClientSession::ProxyConfig{}
            : proxyConfigurationToPocoProxyConfig(proxy_configuration);
        /// Mirrors `Poco::Net::HTTPClientSession::bypassProxy`; keep in sync on Poco upgrades.
        const bool proxy_bypassed_for_host = !poco_proxy_config.nonProxyHosts.empty()
            && Poco::RegularExpression::match(
                host,
                poco_proxy_config.nonProxyHosts,
                Poco::RegularExpression::RE_CASELESS | Poco::RegularExpression::RE_ANCHORED);
        const bool retry_resolved_addresses = proxy_configuration.isEmpty() || proxy_bypassed_for_host;

        if (!retry_resolved_addresses)
            return prepareConnectionViaProxy(timeouts, connect_time, poco_proxy_config, deadline);

        /// When DNS returns several addresses (e.g. an IPv4 and an IPv6 record), try the next one
        /// if the first fails with a network error. `max_connect_attempts` bounds real connect
        /// attempts; duplicate addresses from the resolver are skipped without consuming one, and
        /// `max_resolve_iterations` caps the loop so duplicates cannot starve real attempts or loop
        /// forever.
        static constexpr size_t max_connect_attempts = 4;
        static constexpr size_t max_resolve_iterations = 16;

        auto resolver = HostResolversPool::instance().getResolver(host);
        std::unordered_set<String> tried_addresses;
        std::exception_ptr last_net_error;
        size_t connect_attempts = 0;

        /// Pessimize the resolved address, swallowing any exception so we don't mask the original failure
        /// or abort the retry across addresses. The DNS refresh that comes with it is synchronous, so it is
        /// skipped after the deadline.
        auto pessimize = [&deadline](HostResolver::Entry & failed_address) noexcept
        {
            try
            {
                failed_address.setFail(/*refresh=*/ !deadline || std::chrono::steady_clock::now() < *deadline);
            }
            catch (...)
            {
                /// setFail can throw. Log it, since it is not worth throwing.
                tryLogCurrentException("HTTPConnectionPool", "Ignored exception from setFail during retry");
            }
        };

        /// Shared body for the `NetException` and `TimeoutException` paths. `HTTPSession::connect`
        /// (and `SecureSocketImpl::connect` for HTTPS) does the TCP connect first, then socket setup
        /// / the TLS handshake, which can fail after a peer exists. Probe the socket: a failure with
        /// a peer is a post-connect problem, so leave the address a success and propagate (return
        /// false); a failure before a peer is a per-address routing failure, so save the error,
        /// pessimize, and retry (return true).
        auto onConnectFailure = [&](ConnectionPtr & failed_connection, HostResolver::Entry & failed_address) -> bool
        {
            ProfileEvents::increment(getMetrics().errors);
            const bool tcp_connected = failed_connection->isConnectedToPeer();
            (*failed_connection).reset();
            if (tcp_connected)
                return false;
            last_net_error = std::current_exception();
            pessimize(failed_address);
            return true;
        };

        /// Report the cumulative time spent across all connect attempts, including the failed
        /// ones. The accumulated value is written back on every exit from the loop below -
        /// success or failure - by this scope guard. `connect_time == nullptr` callers are
        /// unaffected: the guard only writes through a non-null pointer.
        UInt64 total_connect_time = 0;
        SCOPE_EXIT({ if (connect_time) *connect_time = total_connect_time; });

        /// No connect and no address refresh starts after the deadline; the error of the last connect, if any, is the reason.
        auto expired = [&] { return deadline && std::chrono::steady_clock::now() >= *deadline; };
        auto throw_expired = [&]
        {
            if (last_net_error)
                std::rethrow_exception(last_net_error);
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "The deadline passed before connecting to {}", host);
        };

        for (size_t i = 0; i < max_resolve_iterations && connect_attempts < max_connect_attempts; ++i)
        {
            /// `resolve` can refresh the addresses synchronously.
            if (expired())
                throw_expired();

            auto address = resolver->resolve();
            if (expired())
            {
                address.setUnused();
                throw_expired();
            }

            if (!tried_addresses.insert(*address).second)
            {
                /// Already attempted this address in an earlier iteration. No real network
                /// attempt happened, so report neither success nor failure: `setUnused` suppresses
                /// the destructor's `setSuccess` without the `setFail` side effects (DNS refresh,
                /// `HostResolverFailed` bump).
                address.setUnused();
                continue;
            }

            const ConnectionTimeouts attempt_timeouts = deadline ? timeouts.getCappedAt(*deadline) : timeouts;

            ++connect_attempts;

            ConnectionPtr connection;
            try
            {
                /// `PooledConnection::create` (via `ConnectionGroup::atConnectionCreate`) can throw
                /// at the group hard limit, before any connect attempt. The catch below calls
                /// `setUnused` so the destructor records neither success nor failure for an address
                /// we never connected to.
                connection = createConnection();
                connection->setKeepAlive(true);

                if (!proxy_configuration.isEmpty())
                {
                    connection->setProxyConfig(poco_proxy_config);
                }

                connection->setResolvedHost(*address);
            }
            catch (...)
            {
                address.setUnused();
                throw;
            }

            try
            {
                setTimeouts(*connection, attempt_timeouts);

                auto timer = CurrentThread::getProfileEvents().timer(getMetrics().elapsed_microseconds);
                /// `reconnect` records this attempt's duration on success and failure; accumulate it
                /// into `total_connect_time`. The guard fires during unwinding, before the catch
                /// handlers, so a failed attempt's time is counted too.
                UInt64 attempt_connect_time = 0;
                SCOPE_EXIT({ total_connect_time += attempt_connect_time; });
                connection->doConnect(&attempt_connect_time);
            }
#if USE_SSL
            catch (const Poco::Net::SSLException &)
            {
                /// `SSLException` derives from `NetException`, but a TLS/certificate failure is not
                /// a per-address routing problem and would recur on any address. Propagate without
                /// `setFail`; `setUnused` so the destructor does not record a spurious success.
                address.setUnused();
                ProfileEvents::increment(getMetrics().errors);
                (*connection).reset();
                throw;
            }
#endif
            catch (const Poco::Net::NetException &)
            {
                if (onConnectFailure(connection, address))
                    continue;
                throw;
            }
            catch (const Poco::TimeoutException &)
            {
                /// `Poco::TimeoutException` derives from `Poco::RuntimeException`, not
                /// `Poco::Net::NetException`, so it needs its own clause to be retried instead of
                /// falling into `catch (...)` and propagating at once.
                if (onConnectFailure(connection, address))
                    continue;
                throw;
            }
            catch (...)
            {
                ProfileEvents::increment(getMetrics().errors);
                /// Post-connect socket setup in `HTTPSession::connect` can also throw
                /// non-`NetException` errors (`setsockopt` mapped to `Poco::IOException` /
                /// `Poco::InvalidArgumentException`) after the TCP connect succeeded. Probe as in the
                /// `NetException` handler: with a peer the address was reachable, so propagate
                /// without `setFail`.
                const bool tcp_connected = connection->isConnectedToPeer();
                (*connection).reset();
                if (!tcp_connected)
                    pessimize(address);
                throw;
            }

            /// Apply socket buffer sizes only after a successful connect. A failure here is a local
            /// socket-option error, not a routing problem, so it propagates without `setFail` (the
            /// address stays a success). Reset first so `atConnectionDestroy` does not pool a
            /// half-configured socket.
            try
            {
                applySocketBufferSizes(*connection, group->getSocketBufferSizes());
            }
            catch (...)
            {
                ProfileEvents::increment(getMetrics().errors);
                (*connection).reset();
                throw;
            }

            /// The connection is fully established and configured.
            ProfileEvents::increment(getMetrics().created);
            return connection;
        }

        chassert(last_net_error);
        std::rethrow_exception(last_net_error);
    }

    void atConnectionDestroy(PooledConnection & connection) noexcept
    {
        if (connection.getKeepAliveRequest() >= connection.getKeepAliveMaxRequests())
        {
            ProfileEvents::increment(getMetrics().expired, 1);
            return;
        }

        if (!connection.connected() || connection.mustReconnect() || !connection.isCompleted() || connection.buffered())
        {
            ProfileEvents::increment(getMetrics().reset, 1);
            return;
        }

        /// The slot is reserved before the connection is stored, so endpoint pools of the same group
        /// that store connections concurrently cannot overshoot the limit together.
        if (!group->tryReserveStoredConnection())
        {
            ProfileEvents::increment(getMetrics().reset, 1);
            return;
        }

        try
        {
            auto connection_to_store = createConnection();
            connection_to_store->assignFrom(connection);
            connection_to_store->notifySocketInode();
            connection_to_store->markIdle();

            {
                ServerOwnedMemoryScope server_owned;
                std::lock_guard lock(mutex);
                stored_connections.push(connection_to_store);
            }

            ProfileEvents::increment(getMetrics().preserved, 1);
        }
        catch (...)
        {
            group->releaseStoredConnections(1);
            ProfileEvents::increment(getMetrics().reset, 1);
            tryLogCurrentException("HTTPConnectionPool", "Failed to preserve connection for reuse");
        }
    }


    const std::string host;
    const UInt16 port;
    const bool https;
    const ProxyConfiguration proxy_configuration;
    const ConnectionGroup::Ptr group;
    const HTTPConnectionTransport transport;
#if USE_SSL
    const Poco::Net::Context::Ptr client_tls_context;
#endif

    std::mutex mutex;
    ConnectionsMinHeap stored_connections TSA_GUARDED_BY(mutex);
};

struct EndpointPoolKey
{
    HTTPConnectionGroupType connection_group;
    HTTPConnectionTransport transport;
    String target_host;
    UInt16 target_port;
    bool is_target_https;
    ProxyConfiguration proxy_config;
#if USE_SSL
    const Poco::Net::Context * client_tls_context = nullptr;
#endif

    bool operator==(const EndpointPoolKey & rhs) const
    {
        return std::tie(
                   connection_group,
                   transport,
                   target_host,
                   target_port,
                   is_target_https,
                   proxy_config.host,
                   proxy_config.port,
                   proxy_config.protocol,
                   proxy_config.tunneling,
                   proxy_config.original_request_protocol,
                   proxy_config.no_proxy_hosts,
                   proxy_config.username,
                   proxy_config.password
#if USE_SSL
                   , client_tls_context
#endif
                   )
            == std::tie(
                   rhs.connection_group,
                   rhs.transport,
                   rhs.target_host,
                   rhs.target_port,
                   rhs.is_target_https,
                   rhs.proxy_config.host,
                   rhs.proxy_config.port,
                   rhs.proxy_config.protocol,
                   rhs.proxy_config.tunneling,
                   rhs.proxy_config.original_request_protocol,
                   rhs.proxy_config.no_proxy_hosts,
                   rhs.proxy_config.username,
                   rhs.proxy_config.password
#if USE_SSL
                   , rhs.client_tls_context
#endif
                   );
    }
};

struct Hasher
{
    size_t operator()(const EndpointPoolKey & k) const
    {
        SipHash s;
        s.update(k.connection_group);
        s.update(k.transport);
        s.update(k.target_host);
        s.update(k.target_port);
        s.update(k.is_target_https);
        s.update(k.proxy_config.host);
        s.update(k.proxy_config.port);
        s.update(k.proxy_config.protocol);
        s.update(k.proxy_config.tunneling);
        s.update(k.proxy_config.original_request_protocol);
        s.update(k.proxy_config.username);
        s.update(k.proxy_config.password);
#if USE_SSL
        s.update(reinterpret_cast<uintptr_t>(k.client_tls_context));
#endif
        return s.get64();
    }
};

static IExtendedPool::Ptr createConnectionPool(
    ConnectionGroup::Ptr group,
    HTTPConnectionTransport transport,
    std::string host,
    UInt16 port,
    bool secure,
    ProxyConfiguration proxy_configuration
#if USE_SSL
    , Poco::Net::Context::Ptr client_tls_context
#endif
    )
{
    if (secure)
    {
#if USE_SSL
        return EndpointConnectionPool<Poco::Net::HTTPSClientSession>::create(
            group, transport, std::move(host), port, secure, std::move(proxy_configuration), std::move(client_tls_context));
#else
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED, "HTTPS support is disabled, because ClickHouse was built without SSL library");
#endif
    }
    else
    {
        return EndpointConnectionPool<Poco::Net::HTTPClientSession>::create(
            group, transport, std::move(host), port, secure, std::move(proxy_configuration)
#if USE_SSL
            , nullptr
#endif
        );
    }
}

class HTTPConnectionPools::Impl
{
private:
    const size_t DEFAULT_WIPE_TIMEOUT_SECONDS = 10 * 60;
    const Poco::Timespan wipe_timeout = timespanFromSeconds(DEFAULT_WIPE_TIMEOUT_SECONDS);

    ConnectionGroup::Ptr disk_group = std::make_shared<ConnectionGroup>(HTTPConnectionGroupType::DISK);
    ConnectionGroup::Ptr storage_group = std::make_shared<ConnectionGroup>(HTTPConnectionGroupType::STORAGE);
    ConnectionGroup::Ptr http_group = std::make_shared<ConnectionGroup>(HTTPConnectionGroupType::HTTP);
    ConnectionGroup::Ptr amber_group = std::make_shared<ConnectionGroup>(HTTPConnectionGroupType::AMBER);

    /// If multiple mutexes are held simultaneously,
    /// they should be locked in this order:
    /// HTTPConnectionPools::mutex, then EndpointConnectionPool::mutex, then ConnectionGroup::mutex.
    std::mutex mutex;

    std::unordered_map<EndpointPoolKey, IExtendedPool::Ptr, Hasher> endpoints_pool TSA_GUARDED_BY(mutex);
    Poco::Timestamp last_wipe_time TSA_GUARDED_BY(mutex);

public:
    IHTTPConnectionPoolForEndpoint::Ptr getPool(
        HTTPConnectionGroupType type, const Poco::URI & uri, const ProxyConfiguration & proxy_configuration, HTTPConnectionTransport transport
#if USE_SSL
        , Poco::Net::Context::Ptr client_tls_context
#endif
    )
    {
        Poco::Timestamp now;

        /// Destroyed after `mutex` is released.
        std::vector<IHTTPConnectionPoolForEndpoint::ConnectionPtr> expired_connections;
        std::vector<IExtendedPool::Ptr> dropped_pools;
        SCOPE_EXIT({
            ServerOwnedMemoryScope server_owned;
            dropped_pools.clear();
            expired_connections.clear();
        });

        std::lock_guard lock(mutex);

        if (now - last_wipe_time > wipe_timeout)
        {
            wipeExpired(expired_connections, dropped_pools);
            last_wipe_time = now;
        }

        return getPoolImpl(type, uri, proxy_configuration, transport
#if USE_SSL
            , client_tls_context
#endif
        );
    }

    void setLimits(HTTPConnectionPools::Limits disk, HTTPConnectionPools::Limits storage, HTTPConnectionPools::Limits http, HTTPConnectionPools::Limits amber)
    {
        disk_group->setLimits(std::move(disk));
        storage_group->setLimits(std::move(storage));
        http_group->setLimits(std::move(http));
        amber_group->setLimits(std::move(amber));
    }

    void setSocketBufferSizes(
        HTTPConnectionPools::SocketBufferSizes disk,
        HTTPConnectionPools::SocketBufferSizes storage,
        HTTPConnectionPools::SocketBufferSizes http,
        HTTPConnectionPools::SocketBufferSizes amber)
    {
        disk_group->setSocketBufferSizes(std::move(disk));
        storage_group->setSocketBufferSizes(std::move(storage));
        http_group->setSocketBufferSizes(std::move(http));
        amber_group->setSocketBufferSizes(std::move(amber));
    }

    [[nodiscard]] HTTPConnectionPools::SocketBufferSizes getSocketBufferSizes(HTTPConnectionGroupType type) const
    {
        /// ConnectionGroup has its own mutex, no need for Impl::mutex here.
        /// The groups are created once in the constructor and never replaced.
        switch (type)
        {
            case HTTPConnectionGroupType::DISK:
                return disk_group->getSocketBufferSizes();
            case HTTPConnectionGroupType::STORAGE:
                return storage_group->getSocketBufferSizes();
            case HTTPConnectionGroupType::HTTP:
                return http_group->getSocketBufferSizes();
            case HTTPConnectionGroupType::AMBER:
                return amber_group->getSocketBufferSizes();
        }
    }

    [[nodiscard]] bool isSoftLimitReached(HTTPConnectionGroupType type) const
    {
        /// ConnectionGroup has its own mutex, no need for Impl::mutex here.
        switch (type)
        {
            case HTTPConnectionGroupType::DISK:
                return disk_group->isSoftLimitReached();
            case HTTPConnectionGroupType::STORAGE:
                return storage_group->isSoftLimitReached();
            case HTTPConnectionGroupType::HTTP:
                return http_group->isSoftLimitReached();
            case HTTPConnectionGroupType::AMBER:
                return amber_group->isSoftLimitReached();
        }
    }

    void dropCache()
    {
        /// The pools and their stored connections are destroyed after `mutex` is released.
        decltype(endpoints_pool) dropped_pools;
        SCOPE_EXIT({
            ServerOwnedMemoryScope server_owned;
            dropped_pools.clear();
        });

        std::lock_guard lock(mutex);
        dropped_pools.swap(endpoints_pool);
    }

    HTTPConnectionPools::PoolSocketInodes getSocketInodes()
    {
        /// ConnectionGroup has its own mutex, no need for Impl::mutex here.
        /// The groups are created once in the constructor and never replaced.
        return {
            .disk = disk_group->getSocketInodes(),
            .storage = storage_group->getSocketInodes(),
            .http = http_group->getSocketInodes()
        };
    }

    std::unique_ptr<HTTPConnectionPools::ExternalConnection> registerExternalConnection(
        HTTPConnectionGroupType type, Poco::Net::HTTPClientSession & session)
    {
        /// ConnectionGroup has its own mutex, no need for Impl::mutex here.
        /// The groups are created once in the constructor and never replaced.
        return std::make_unique<ExternalConnectionImpl>(getGroup(type), session);
    }

protected:
    class ExternalConnectionImpl final : public HTTPConnectionPools::ExternalConnection
    {
    public:
        ExternalConnectionImpl(ConnectionGroup::Ptr group_, Poco::Net::HTTPClientSession & session_)
            : group(std::move(group_))
            , session(&session_)
        {
            /// Can throw. Then this object is not constructed and its destructor does not run, so the
            /// metric below is incremented only once the registration has succeeded.
            group->atConnectionCreate(session, session->getHost(), session->getPort());
            CurrentMetrics::add(group->getMetrics().active_count);
        }

        ~ExternalConnectionImpl() override
        {
            if (stored)
                group->releaseStoredConnections(1);
            group->atConnectionDestroy(session);
            CurrentMetrics::sub(group->getMetrics().active_count);
        }

        void onConnected(Poco::Net::HTTPClientSession & connected_session) override
        {
            chassert(&connected_session == session);
            const auto buf_sizes = group->getSocketBufferSizes();
            if (buf_sizes.rcvbuf > 0)
                connected_session.socket().setReceiveBufferSize(static_cast<int>(buf_sizes.rcvbuf));
            if (buf_sizes.sndbuf > 0)
                connected_session.socket().setSendBufferSize(static_cast<int>(buf_sizes.sndbuf));

#if !defined(OS_WINDOWS)
            /// A Windows `SOCKET` is not a file descriptor and has no inode, as in `notifySocketInode`.
            const auto fd = connected_session.socket().impl()->sockfd();
            struct stat st; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init)
            if (fd >= 0 && fstat(fd, &st) == 0)
                group->updateSocketInode(session, st.st_ino);
#endif
        }

        bool tryReserveStored() override
        {
            chassert(!stored);
            stored = group->tryReserveStoredConnection();
            return stored;
        }

        void releaseStored() noexcept override
        {
            chassert(stored);
            if (!stored)
                return;
            group->releaseStoredConnections(1);
            stored = false;
        }

    private:
        const ConnectionGroup::Ptr group;
        Poco::Net::HTTPClientSession * const session;
        bool stored = false;
    };

    ConnectionGroup::Ptr & getGroup(HTTPConnectionGroupType type)
    {
        switch (type)
        {
            case HTTPConnectionGroupType::DISK:
                return disk_group;
            case HTTPConnectionGroupType::STORAGE:
                return storage_group;
            case HTTPConnectionGroupType::HTTP:
                return http_group;
            case HTTPConnectionGroupType::AMBER:
                return amber_group;
        }
    }

    IExtendedPool::Ptr getPoolImpl(
        HTTPConnectionGroupType type, const Poco::URI & uri, const ProxyConfiguration & proxy_configuration, HTTPConnectionTransport transport
#if USE_SSL
        , Poco::Net::Context::Ptr client_tls_context
#endif
    )
        TSA_REQUIRES(mutex)
    {
        auto [host, port, secure] = getHostPortSecure(uri, proxy_configuration);
#if USE_SSL
        if (client_tls_context && !secure)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A custom client TLS context requires HTTPS");
        auto key = EndpointPoolKey{type, transport, host, port, secure, proxy_configuration, client_tls_context.get()};
#else
        auto key = EndpointPoolKey{type, transport, host, port, secure, proxy_configuration};
#endif

        auto it = endpoints_pool.find(key);
        if (it != endpoints_pool.end())
            return it->second;

        /// Pools of both transports share the group, so the group limits cover all its connections.
        it = endpoints_pool.emplace(key, createConnectionPool(getGroup(type), transport, std::move(host), port, secure, proxy_configuration
#if USE_SSL
            , client_tls_context
#endif
        )).first;

        return it->second;
    }

    /// A pool found empty can store a returned connection before it is erased, so erased pools
    /// go to `dropped_pools` for the caller to destroy after releasing `mutex`, like expired connections.
    void wipeExpired(
        std::vector<IHTTPConnectionPoolForEndpoint::ConnectionPtr> & expired_connections,
        std::vector<IExtendedPool::Ptr> & dropped_pools) TSA_REQUIRES(mutex)
    {
        for (auto it = endpoints_pool.begin(); it != endpoints_pool.end();)
        {
            const auto & pool = it->second;
            auto left_connections = pool->wipeExpired(expired_connections);
            if (left_connections != 0 || pool->getGroupType() == HTTPConnectionGroupType::DISK)
            {
                ++it;
                continue;
            }

            dropped_pools.push_back(pool);
            it = endpoints_pool.erase(it);
        }
    }

    static bool useSecureConnection(const Poco::URI & uri, const ProxyConfiguration & proxy_configuration)
    {
        if (uri.getScheme() == "http")
            return false;

        if (uri.getScheme() != "https")
        {
            std::string masked_uri = uri.toString();
            maskURIUserinfo(masked_uri);
            maskPresignedURLParameters(masked_uri);
            throw Exception(ErrorCodes::UNSUPPORTED_URI_SCHEME, "Unsupported scheme in URI '{}'", masked_uri);
        }

        if (!proxy_configuration.isEmpty())
        {
            if (ProxyConfiguration::Protocol::HTTP == proxy_configuration.protocol && !proxy_configuration.tunneling)
            {
                // If it is an HTTPS request, proxy server is HTTP and user opted for tunneling off, we must not create an HTTPS request.
                // The desired flow is: HTTP request to the proxy server, then proxy server will initiate an HTTPS request to the target server.
                // There is a weak link in the security, but that's what the user opted for.
                return false;
            }
        }

        return true;
    }

    static std::tuple<std::string, UInt16, bool> getHostPortSecure(const Poco::URI & uri, const ProxyConfiguration & proxy_configuration)
    {
        return std::make_tuple(uri.getHost(), uri.getPort(), useSecureConnection(uri, proxy_configuration));
    }
};

HTTPConnectionPools::HTTPConnectionPools()
    : impl(std::make_unique<HTTPConnectionPools::Impl>())
{
}

HTTPConnectionPools & HTTPConnectionPools::instance()
{
    static HTTPConnectionPools instance;
    return instance;
}

void HTTPConnectionPools::setLimits(HTTPConnectionPools::Limits disk, HTTPConnectionPools::Limits storage, HTTPConnectionPools::Limits http, HTTPConnectionPools::Limits amber)
{
    impl->setLimits(std::move(disk), std::move(storage), std::move(http), std::move(amber));
}

void HTTPConnectionPools::setSocketBufferSizes(HTTPConnectionPools::SocketBufferSizes disk, HTTPConnectionPools::SocketBufferSizes storage, HTTPConnectionPools::SocketBufferSizes http, HTTPConnectionPools::SocketBufferSizes amber)
{
    impl->setSocketBufferSizes(std::move(disk), std::move(storage), std::move(http), std::move(amber));
}

HTTPConnectionPools::SocketBufferSizes HTTPConnectionPools::getSocketBufferSizes(HTTPConnectionGroupType type) const
{
    return impl->getSocketBufferSizes(type);
}

bool HTTPConnectionPools::isSoftLimitReached(HTTPConnectionGroupType type) const
{
    return impl->isSoftLimitReached(type);
}

void HTTPConnectionPools::dropCache()
{
    impl->dropCache();
}

IHTTPConnectionPoolForEndpoint::Ptr HTTPConnectionPools::getPool(
    HTTPConnectionGroupType type, const Poco::URI & uri, const ProxyConfiguration & proxy_configuration, HTTPConnectionTransport transport
#if USE_SSL
    , Poco::Net::Context::Ptr client_tls_context
#endif
    )
{
    return impl->getPool(type, uri, proxy_configuration, transport
#if USE_SSL
        , client_tls_context
#endif
    );
}

HTTPConnectionPools::PoolSocketInodes HTTPConnectionPools::getSocketInodes()
{
    return impl->getSocketInodes();
}

std::unique_ptr<HTTPConnectionPools::ExternalConnection>
HTTPConnectionPools::registerExternalConnection(HTTPConnectionGroupType type, Poco::Net::HTTPClientSession & session)
{
    return impl->registerExternalConnection(type, session);
}

void setIOSchedulingSessionHooks(Poco::Net::HTTPClientSession & session, const Poco::Net::HTTPRequest & request)
{
    static LoggerPtr log = getLogger("HTTPSessionIOScheduling");
    if (ResourceLink link = CurrentThread::getReadResourceLink())
        session.setReceiveDataHooks(std::make_shared<ResourceGuardSessionDataHooks>(link, ResourceGuard::Metrics::getIORead(), log, request.getMethod(), request.getURI()));
    else
        session.setReceiveDataHooks();
    if (ResourceLink link = CurrentThread::getWriteResourceLink())
        session.setSendDataHooks(std::make_shared<ResourceGuardSessionDataHooks>(link, ResourceGuard::Metrics::getIOWrite(), log, request.getMethod(), request.getURI()));
    else
        session.setSendDataHooks();
}

}
