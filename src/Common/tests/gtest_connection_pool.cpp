#include "config.h"

#include <IO/ReadWriteBufferFromHTTP.h>
#include <IO/WriteBufferFromHTTP.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/HTTPConnectionInfo.h>
#include <Common/HTTPConnectionPool.h>
#include <Common/HostResolvePool.h>
#include <Common/ProxyConfigurationResolverProvider.h>
#include <Common/RemoteProxyConfigurationResolver.h>
#include <Common/proxyConfigurationToPocoProxyConfig.h>
#include <Common/Throttler.h>
#include <Common/ThreadStatus.h>
#include <Common/Silk/tests/gtest_silk_scheduler.h>
#include <Common/tests/gtest_global_context.h>
#include <base/scope_guard.h>
#include <base/sleep.h>
#include <base/unit.h>

#include <Poco/URI.h>
#include <Poco/Net/IPAddress.h>
#include <Poco/Net/MessageHeader.h>
#include <Poco/Net/NetException.h>
#include <Poco/Net/HTTPClientBody.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Server/tests/TestHTTPServer.h>
#include <Poco/Net/HTTPServerParams.h>
#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketImpl.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Util/MapConfiguration.h>

#if USE_SSL
#include <Common/tests/gtest_ephemeral_certificate.h>
#include <Poco/Net/AcceptCertificateHandler.h>
#include <Poco/Net/HTTPSClientSession.h>
#include <Poco/Net/SSLManager.h>
#include <Poco/Net/SecureServerSocket.h>
#endif

#include <atomic>
#include <chrono>
#include <thread>
#include <limits>
#include <optional>

#include <gtest/gtest.h>

namespace DB::FailPoints
{
extern const char http_connection_socket_inode_unavailable[];
}

namespace DB::ErrorCodes
{
extern const int SUPPORT_IS_DISABLED;
extern const int TIMEOUT_EXCEEDED;
}

namespace
{

template<class T>
class SafeHandler
{
public:
    using Ptr = std::shared_ptr<SafeHandler<T>>;

    SafeHandler() = default;
    SafeHandler(SafeHandler<T>&) = delete;
    SafeHandler& operator=(SafeHandler<T>&) = delete;

    T get()
    {
        std::lock_guard lock(mutex);
        return obj;
    }

    void set(T && options_)
    {
        std::lock_guard lock(mutex);
        obj = std::move(options_);
    }

protected:
    std::mutex mutex;
    T obj = {};
};

struct RequestOptions
{
    size_t slowdown_receive = 0;
    int overwrite_keep_alive_timeout = 0;
    int overwrite_keep_alive_max_requests = 10;
    String reason;
};

class MockRequestHandler : public DB::HTTPRequestHandler
{
public:
    explicit MockRequestHandler(SafeHandler<RequestOptions>::Ptr options_)
        : options(options_)
    {
    }

    void handleRequest(DB::HTTPServerRequest & request, DB::HTTPServerResponse & response, const ProfileEvents::Event &) override
    {
        int value = request.getKeepAliveTimeout();
        ASSERT_GT(value, 0);

        auto params = options->get();

        if (params.overwrite_keep_alive_timeout > 0)
            response.setKeepAliveTimeout(params.overwrite_keep_alive_timeout, params.overwrite_keep_alive_max_requests);

        response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
        if (!params.reason.empty())
            response.setReason(params.reason);
        auto size = request.getContentLength();
        if (size > 0)
            response.setContentLength(size); // ContentLength is required for keep alive
        else
            response.setChunkedTransferEncoding(true); // or chunk encoding

        if (params.slowdown_receive > 0)
            sleepForSeconds(params.slowdown_receive);

        /// The request is read to its end before the response starts: the server keeps the connection only then.
        DB::sendResponse(response, DB::readRequestBody(request));
    }

    SafeHandler<RequestOptions>::Ptr options;
};

class HTTPRequestHandlerFactory : public DB::HTTPRequestHandlerFactory
{
public:
    explicit HTTPRequestHandlerFactory(SafeHandler<RequestOptions>::Ptr options_)
        : options(options_)
    {
    }

    std::unique_ptr<DB::HTTPRequestHandler> createRequestHandler(const DB::HTTPServerRequest &) override
    {
        return std::make_unique<MockRequestHandler>(options);
    }

    SafeHandler<RequestOptions>::Ptr options;
};

}

using HTTPSession = Poco::Net::HTTPClientSession;
using HTTPSessionPtr = std::shared_ptr<Poco::Net::HTTPClientSession>;

class ConnectionPoolTest : public testing::Test {
protected:
    ConnectionPoolTest()
    {
        options = std::make_shared<SafeHandler<RequestOptions>>();

        startServer();
    }

    void SetUp() override {
        timeouts = DB::ConnectionTimeouts();
        DB::HTTPConnectionPools::Limits def_limits{};
        DB::HTTPConnectionPools::instance().setLimits(def_limits, def_limits, def_limits, def_limits);

        options->set(RequestOptions());

        DB::HTTPConnectionPools::instance().dropCache();
        DB::CurrentThread::getProfileEvents().resetCounters();
        // Code here will be called immediately after the constructor (right
        // before each test).
    }

    void TearDown() override {
        // Code here will be called immediately after each test (right
        // before the destructor).
        DB::HTTPConnectionPools::Limits def_limits{};
        DB::HTTPConnectionPools::instance().setLimits(def_limits, def_limits, def_limits, def_limits);
        DB::HTTPConnectionPools::instance().dropCache();
    }

    DB::IHTTPConnectionPoolForEndpoint::Ptr getPool()
    {
        auto uri = Poco::URI(getServerUrl());
        return DB::HTTPConnectionPools::instance().getPool(DB::HTTPConnectionGroupType::HTTP, uri, DB::ProxyConfiguration{});
    }

    [[nodiscard]] std::string getServerUrl() const
    {
        return "http://" + server_data.server->socket().address().toString();
    }

    void startServer()
    {
        startServer(new Poco::Net::HTTPServerParams);
    }

    /// Restarts the server with another time after which it closes an idle connection. The server does not
    /// take it from the `Keep-Alive` header of a request, so a test that waits for the server to close
    /// the connections says here when it does.
    void startServerWithKeepAliveTimeout(Poco::Timespan keep_alive_timeout)
    {
        Poco::Net::HTTPServerParams::Ptr params = new Poco::Net::HTTPServerParams;
        params->setKeepAliveTimeout(keep_alive_timeout);
        startServer(params);
    }

    void startServer(Poco::Net::HTTPServerParams::Ptr params)
    {
        server_data.reset();
        server_data.handler_factory = std::make_shared<HTTPRequestHandlerFactory>(options);
        server_data.server =  std::make_unique<DB::TestHTTPServer>(
            server_data.handler_factory, server_data.port, params);

        server_data.server->start();
    }

    [[nodiscard]] DB::TestHTTPServer & getServer() const
    {
        return *server_data.server;
    }

    void setSlowDown(size_t seconds)
    {
        auto opt = options->get();
        opt.slowdown_receive = seconds;
        options->set(std::move(opt));
    }

    void setOverWriteKeepAlive(size_t seconds, int max_requests)
    {
        auto opt = options->get();
        opt.overwrite_keep_alive_timeout = int(seconds);
        opt.overwrite_keep_alive_max_requests= max_requests;
        options->set(std::move(opt));
    }

    DB::ConnectionTimeouts timeouts;
    SafeHandler<RequestOptions>::Ptr options;

    struct ServerData
    {
        // just some port to avoid collisions with others tests
        UInt16 port = 9871;

        DB::HTTPRequestHandlerFactoryPtr handler_factory;
        std::unique_ptr<DB::TestHTTPServer> server;

        ServerData() = default;
        ServerData(ServerData &&) = default;
        ServerData & operator =(ServerData &&) = delete;

        void reset()
        {
            if (server)
            {
                DB::HTTPConnectionPools::instance().dropCache();
                server->stop();
            }

            server = nullptr;
            handler_factory = nullptr;
        }

        ~ServerData() {
            reset();
        }
    };

    ServerData server_data;
};


static void wait_until(std::function<bool()> pred)
{
    while (!pred())
        sleepForMilliseconds(10);
}

static void echoRequest(const String & data, HTTPSession & session)
{
    {
        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_PUT, "/", "HTTP/1.1"); // HTTP/1.1 is required for keep alive
        request.setContentLength(data.size());
        auto request_body = DB::sendHTTPRequest(session, request);
        DB::writeString(data, *request_body);
        request_body->finalize();
    }

    {
        Poco::Net::HTTPResponse response;
        auto response_body = DB::receiveHTTPResponse(session, response);
        ASSERT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_OK);

        String result;
        DB::readStringUntilEOF(result, *response_body);
        ASSERT_EQ(data, result);
    }
}

TEST_F(ConnectionPoolTest, CanConnect)
{
    auto pool = getPool();
    auto connection = pool->getConnection(timeouts, nullptr);

    ASSERT_TRUE(connection->connected());
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[pool->getMetrics().created]);

    ASSERT_EQ(1, CurrentMetrics::get(pool->getMetrics().active_count));
    ASSERT_EQ(0, CurrentMetrics::get(pool->getMetrics().stored_count));

    wait_until([&] () { return getServer().currentConnections() == 1; });
    ASSERT_EQ(1, getServer().currentConnections());
    ASSERT_EQ(1, getServer().totalConnections());

    (*connection).reset();

    wait_until([&] () { return getServer().currentConnections() == 0; });
    ASSERT_EQ(0, getServer().currentConnections());
    ASSERT_EQ(1, getServer().totalConnections());

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[pool->getMetrics().created]);
}

TEST_F(ConnectionPoolTest, CanRequest)
{
    auto pool = getPool();
    auto connection = pool->getConnection(timeouts, nullptr);

    echoRequest("Hello", *connection);

    ASSERT_EQ(1, getServer().totalConnections());
    ASSERT_EQ(1, getServer().currentConnections());

    (*connection).reset();

    wait_until([&] () { return getServer().currentConnections() == 0; });
    ASSERT_EQ(0, getServer().currentConnections());
    ASSERT_EQ(1, getServer().totalConnections());

    auto metrics = pool->getMetrics();

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);

    ASSERT_EQ(1, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));
}

TEST_F(ConnectionPoolTest, CanPreserve)
{
    auto pool = getPool();
    auto metrics = pool->getMetrics();

    {
        auto connection = pool->getConnection(timeouts, nullptr);
    }

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);

    ASSERT_EQ(1, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(1, CurrentMetrics::get(metrics.stored_count));

    wait_until([&] () { return getServer().currentConnections() == 1; });
    ASSERT_EQ(1, getServer().currentConnections());
}

TEST_F(ConnectionPoolTest, CanReuse)
{
    auto pool = getPool();
    auto metrics = pool->getMetrics();

    {
        auto connection = pool->getConnection(timeouts, nullptr);
    }

    {
        auto connection = pool->getConnection(timeouts, nullptr);

        ASSERT_EQ(1, CurrentMetrics::get(metrics.active_count));
        ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));

        wait_until([&] () { return getServer().currentConnections() == 1; });
        ASSERT_EQ(1, getServer().currentConnections());

        echoRequest("Hello", *connection);

        ASSERT_EQ(1, getServer().totalConnections());
        ASSERT_EQ(1, getServer().currentConnections());

        ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
        ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
        ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reused]);
        ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);

        (*connection).reset();
    }

    ASSERT_EQ(0, CurrentMetrics::get(pool->getMetrics().active_count));
    ASSERT_EQ(0, CurrentMetrics::get(pool->getMetrics().stored_count));

    wait_until([&] () { return getServer().currentConnections() == 0; });
    ASSERT_EQ(0, getServer().currentConnections());
    ASSERT_EQ(1, getServer().totalConnections());

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reset]);
}

TEST_F(ConnectionPoolTest, CanReuse10)
{
    auto pool = getPool();
    auto metrics = pool->getMetrics();

    for (int i = 0; i < 10; ++i)
    {
        auto connection = pool->getConnection(timeouts, nullptr);
        echoRequest("Hello", *connection);
    }

    {
        auto connection = pool->getConnection(timeouts, nullptr);
        (*connection).reset(); // reset just not to wait its expiration here
    }

    wait_until([&] () { return getServer().currentConnections() == 0; });
    ASSERT_EQ(0, getServer().currentConnections());
    ASSERT_EQ(1, getServer().totalConnections());


    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(10, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(10, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reset]);

    ASSERT_EQ(0, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));
}

TEST_F(ConnectionPoolTest, CanReuse5)
{
    auto ka = Poco::Timespan(1, 0); // 1 seconds
    timeouts.withHTTPKeepAliveTimeout(ka);
    startServerWithKeepAliveTimeout(ka);

    auto pool = getPool();
    auto metrics = pool->getMetrics();

    std::vector<DB::HTTPSessionPtr> connections;
    connections.reserve(5);
    for (int i = 0; i < 5; ++i)
    {
        connections.push_back(pool->getConnection(timeouts, nullptr));
    }
    connections.clear();

    ASSERT_EQ(5, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(5, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(5, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(5, CurrentMetrics::get(metrics.stored_count));

    wait_until([&] () { return getServer().currentConnections() == 5; });
    ASSERT_EQ(5, getServer().currentConnections());
    ASSERT_EQ(5, getServer().totalConnections());

    for (int i = 0; i < 5; ++i)
    {
        auto connection = pool->getConnection(timeouts, nullptr);
        echoRequest("Hello", *connection);
    }

    ASSERT_EQ(5, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(10, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(5, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(5, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(5, CurrentMetrics::get(metrics.stored_count));

    /// wait until all connections are timeouted
    wait_until([&] () { return getServer().currentConnections() == 0; });

    {
        // just to trigger pool->wipeExpired();
        auto connection = pool->getConnection(timeouts, nullptr);
        (*connection).reset();
    }

    ASSERT_EQ(6, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(10, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(5, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(5, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(0, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));
}

TEST_F(ConnectionPoolTest, CanReconnectAndCreate)
{
    auto pool = getPool();
    auto metrics = pool->getMetrics();

    std::vector<HTTPSessionPtr> in_use;

    const size_t count = 3;
    for (int i = 0; i < count; ++i)
    {
        auto connection = pool->getConnection(timeouts, nullptr);
        in_use.push_back(connection);
    }

    ASSERT_EQ(count, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(count, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));

    auto connection = std::move(in_use.back());
    in_use.pop_back();

    echoRequest("Hello", *connection);

    connection->abort(); // further usage requires reconnect, new connection

    echoRequest("Hello", *connection);

    ASSERT_EQ(count+1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(count, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));
}

TEST_F(ConnectionPoolTest, CanReconnectAndReuse)
{
    auto ka = Poco::Timespan(1, 0); // 1 seconds
    timeouts.withHTTPKeepAliveTimeout(ka);
    startServerWithKeepAliveTimeout(ka);

    auto pool = getPool();
    auto metrics = pool->getMetrics();

    std::vector<HTTPSessionPtr> in_use;

    const size_t count = 3;
    for (int i = 0; i < count; ++i)
    {
        auto connection = pool->getConnection(timeouts, nullptr);
        /// make some request in order to show to the server the keep alive headers
        echoRequest("Hello", *connection);
        in_use.push_back(std::move(connection));
    }
    in_use.clear();

    for (int i = 0; i < count; ++i)
    {
        auto connection = pool->getConnection(timeouts, nullptr);
        in_use.push_back(std::move(connection));
    }

    auto connection = std::move(in_use.back());
    in_use.pop_back();
    in_use.clear(); // other connection will be reused

    echoRequest("Hello", *connection);

    connection->abort(); // further usage requires reconnect, reuse connection from pool

    echoRequest("Hello", *connection);

    (*connection).reset();

    wait_until([&] () { return getServer().currentConnections() == 0; });
    ASSERT_EQ(0, getServer().currentConnections());
    ASSERT_EQ(count, getServer().totalConnections());

    ASSERT_EQ(count, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(count + count - 1, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(count + 1, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(count-1, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(count-2, CurrentMetrics::get(metrics.stored_count));
}

/// The code that logs a blob storage request (S3, Azure) opens an `HTTPConnectionInfoScope` around
/// issuing the request and writing the row that describes it; nothing is published outside of one.
/// This is that pattern in miniature: request, then take, inside one scope.
static DB::HTTPConnectionInfo echoRequestAndTakeConnectionInfo(const String & data, HTTPSession & session)
{
    DB::HTTPConnectionInfoScope scope(true);
    echoRequest(data, session);
    return DB::takeCurrentHTTPConnectionInfo();
}

/// The connection info published for a request must describe the socket that actually carried it.
/// The three tests below exercise `PooledConnection::reconnect`, which swaps the whole socket - and
/// the bookkeeping that goes with it - out from under a session that is already in the middle of a
/// request, or fails trying.

TEST_F(ConnectionPoolTest, ConnectionInfoNewIdAfterReconnect)
{
    auto pool = getPool();

    auto connection = pool->getConnection(timeouts, nullptr);

    auto first = echoRequestAndTakeConnectionInfo("Hello", *connection);
    ASSERT_TRUE(first.has_value);
    ASSERT_NE(0, first.id);
    ASSERT_EQ(0, first.requests_served);

    connection->abort(); // further usage requires reconnect, the pool is empty so a new socket

    auto second = echoRequestAndTakeConnectionInfo("Hello", *connection);
    ASSERT_TRUE(second.has_value);

    /// A different TCP connection, even though the kernel usually hands back the same file
    /// descriptor number - and often the same socket inode - right after the previous one closed.
    ASSERT_NE(first.id, second.id);
    ASSERT_EQ(0, second.requests_served);
}

/// Some systems expose no inode for a socket: on macOS `fstat` succeeds with `st_ino` set to zero.
/// The connection must get its identity all the same, keep it across reuse, and get a new one
/// on reconnect.
TEST_F(ConnectionPoolTest, ConnectionInfoWithoutSocketInode)
{
    DB::FailPointInjection::enableFailPoint(DB::FailPoints::http_connection_socket_inode_unavailable);
    SCOPE_EXIT(DB::FailPointInjection::disableFailPoint(DB::FailPoints::http_connection_socket_inode_unavailable));

    auto ka = Poco::Timespan(10, 0); // 10 seconds
    timeouts.withHTTPKeepAliveTimeout(ka);

    auto pool = getPool();

    DB::HTTPConnectionInfo first;
    {
        auto connection = pool->getConnection(timeouts, nullptr);
        first = echoRequestAndTakeConnectionInfo("Hello", *connection);
    } // returned to the pool

    ASSERT_TRUE(first.has_value);
    ASSERT_NE(0, first.id);
    ASSERT_EQ(0, first.socket_inode);
    ASSERT_EQ(0, first.requests_served);

    auto connection = pool->getConnection(timeouts, nullptr);
    auto reused = echoRequestAndTakeConnectionInfo("Hello", *connection);

    ASSERT_TRUE(reused.has_value);
    ASSERT_EQ(first.id, reused.id);
    ASSERT_EQ(0, reused.socket_inode);
    ASSERT_EQ(1, reused.requests_served);

    connection->abort(); // further usage requires reconnect, the pool is empty so a new socket

    auto reconnected = echoRequestAndTakeConnectionInfo("Hello", *connection);

    ASSERT_TRUE(reconnected.has_value);
    ASSERT_NE(0, reconnected.id);
    ASSERT_NE(first.id, reconnected.id);
    ASSERT_EQ(0, reconnected.socket_inode);
    ASSERT_EQ(0, reconnected.requests_served);
}

TEST_F(ConnectionPoolTest, ConnectionInfoIdleTimeAfterReconnect)
{
    auto ka = Poco::Timespan(10, 0); // 10 seconds
    timeouts.withHTTPKeepAliveTimeout(ka);

    auto pool = getPool();

    auto first_connection = pool->getConnection(timeouts, nullptr);
    echoRequestAndTakeConnectionInfo("Hello", *first_connection);

    DB::HTTPConnectionInfo stored_info;
    {
        auto second_connection = pool->getConnection(timeouts, nullptr);
        stored_info = echoRequestAndTakeConnectionInfo("Hello", *second_connection);
    } // returned to the pool, and starts sitting there idle from now on

    ASSERT_TRUE(stored_info.has_value);
    ASSERT_EQ(0, stored_info.idle_microseconds); // its first and only request so far

    const uint64_t idle_for_microseconds = 300 * 1000;
    sleepForMicroseconds(idle_for_microseconds);

    first_connection->abort(); // further usage requires reconnect, reuse the idle stored connection

    auto reused = echoRequestAndTakeConnectionInfo("Hello", *first_connection);

    ASSERT_TRUE(reused.has_value);
    /// The very socket that was waiting in the pool, with its own history - not a fresh one, and
    /// not the aborted one.
    ASSERT_EQ(stored_info.id, reused.id);
    ASSERT_EQ(1, reused.requests_served);
    /// And the idle time is how long that socket really waited, not the sample taken for its
    /// previous request.
    ASSERT_GE(reused.idle_microseconds, idle_for_microseconds / 2);
}

/// The idle time is the time a connection spent in the pool, not the time since its previous
/// request went out. The latter also covers the transfer of that request's response, so a warm
/// connection that has just finished a slow exchange and is borrowed again right away would land
/// among the stale ones this column exists to find.
TEST_F(ConnectionPoolTest, ConnectionInfoIdleTimeExcludesTransfer)
{
    auto ka = Poco::Timespan(10, 0); // 10 seconds
    timeouts.withHTTPKeepAliveTimeout(ka);

    auto pool = getPool();

    DB::HTTPConnectionInfo slow_info;
    {
        auto connection = pool->getConnection(timeouts, nullptr);
        echoRequestAndTakeConnectionInfo("Hello", *connection);

        setSlowDown(1);
        slow_info = echoRequestAndTakeConnectionInfo("Hello", *connection);
        setSlowDown(0);
    } // returned to the pool right after the slow response has been read

    ASSERT_TRUE(slow_info.has_value);
    /// A second request over the same checkout: the connection was held by its user, not idle.
    ASSERT_EQ(0, slow_info.idle_microseconds);

    auto connection = pool->getConnection(timeouts, nullptr);
    auto reused = echoRequestAndTakeConnectionInfo("Hello", *connection);

    ASSERT_TRUE(reused.has_value);
    ASSERT_EQ(slow_info.id, reused.id);
    ASSERT_EQ(2, reused.requests_served);
    /// Borrowed again immediately: the second the server spent on the previous response is not idle time.
    ASSERT_LT(reused.idle_microseconds, 500 * 1000);
}

/// A reconnect can also fail, and then the request never reaches a socket at all. The caller learns
/// that from the exception and writes its error row inside the same scope - failed requests being
/// among the rows users inspect most closely - so the slot must not still be holding the identity of
/// the socket that was discarded on the way.
TEST_F(ConnectionPoolTest, ConnectionInfoClearedWhenReconnectFails)
{
    /// A hard limit of one, reached by the connection below, so its reconnect cannot obtain a
    /// replacement: `PooledConnection::create` throws `HTTP_CONNECTION_LIMIT_REACHED` before any
    /// connect attempt is made. The store limit of zero keeps the pool empty, so there is no stored
    /// connection to be reused instead.
    DB::HTTPConnectionPools::Limits limits {0, 0, 0, 1};
    DB::HTTPConnectionPools::instance().setLimits(limits, limits, limits, limits);

    auto pool = getPool();

    auto connection = pool->getConnection(timeouts, nullptr);

    auto first = echoRequestAndTakeConnectionInfo("Hello", *connection);
    ASSERT_TRUE(first.has_value);
    ASSERT_NE(0, first.id);

    connection->abort(); // further usage requires a reconnect - the one that is going to fail

    {
        DB::HTTPConnectionInfoScope scope(true);

        auto data = String("Hello");
        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_PUT, "/", "HTTP/1.1");
        request.setContentLength(data.size());
        ASSERT_ANY_THROW(connection->sendRequestHeaders(request));

        /// This is where the caller logs the failure. No socket carried the request, so the row
        /// reports zeroes - and in particular neither the id, nor the request count, nor the age of
        /// the socket that was dropped.
        auto info = DB::takeCurrentHTTPConnectionInfo();
        ASSERT_FALSE(info.has_value);
        ASSERT_NE(first.id, info.id);
    }
}

/// The pool is shared with everything that speaks HTTP - `StorageURL`, dictionary sources, the
/// proxy resolver, the REST catalogs, the SDKs' credential refreshes - and none of that logs to
/// `system.blob_storage_log`. A request they make must not be left in the slot for the next blob
/// storage row on this thread, which would otherwise report a socket it never used - including rows
/// for local or HDFS object storage, which use no HTTP connection at all.
TEST_F(ConnectionPoolTest, ConnectionInfoIsNotPublishedOutsideScope)
{
    auto pool = getPool();

    auto connection = pool->getConnection(timeouts, nullptr);

    echoRequest("Hello", *connection);
    ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);

    /// A blob storage request in between is recorded as usual.
    auto info = echoRequestAndTakeConnectionInfo("Hello", *connection);
    ASSERT_TRUE(info.has_value);
    ASSERT_NE(0, info.id);

    /// And an unrelated request after it does not resurrect the slot.
    echoRequest("Hello", *connection);
    ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);
}

/// Not every request made inside a scope ends up taken: the SDK may retry, refresh credentials on
/// the way, or the code that opened the scope may skip writing its row. Whatever is left when the
/// scope ends must go with it - otherwise a later row on this thread, possibly for a request that
/// never reached the wire, would inherit it. This is the stale-slot case that a post-upload
/// `HeadObject` existence check, which no row describes, used to produce when the scope was owned
/// by the HTTP client rather than by the logging code.
TEST_F(ConnectionPoolTest, ConnectionInfoIsClearedWhenScopeEnds)
{
    auto pool = getPool();

    auto connection = pool->getConnection(timeouts, nullptr);

    {
        DB::HTTPConnectionInfoScope scope(true);
        echoRequest("Hello", *connection);
        /// Published, but deliberately not taken.
    }
    ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);

    /// The next scoped request starts from a clean slot and sees only itself.
    {
        DB::HTTPConnectionInfoScope scope(true);
        auto before = DB::takeCurrentHTTPConnectionInfo();
        ASSERT_FALSE(before.has_value);

        echoRequest("Hello", *connection);
        auto info = DB::takeCurrentHTTPConnectionInfo();
        ASSERT_TRUE(info.has_value);
        ASSERT_EQ(1, info.requests_served);

        /// Taking is one-shot: the tail entries of a batch that shared one request see nothing.
        ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);
    }
    ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);
}

/// A logging site whose `system.blob_storage_log` is turned off opens a disabled scope: nothing is
/// published for its requests, but they still count towards the socket's request number.
TEST_F(ConnectionPoolTest, ConnectionInfoIsNotPublishedInDisabledScope)
{
    auto pool = getPool();

    auto connection = pool->getConnection(timeouts, nullptr);

    {
        DB::HTTPConnectionInfoScope scope(false);
        ASSERT_FALSE(DB::isHTTPConnectionInfoCaptureEnabled());
        echoRequest("Hello", *connection);
        ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);
    }

    auto info = echoRequestAndTakeConnectionInfo("Hello", *connection);
    ASSERT_TRUE(info.has_value);
    ASSERT_EQ(1, info.requests_served);
}

/// A row whose timing covers several requests - an SDK that retried a write, a credential refresh
/// made on the way to it - cannot honestly name a connection: `elapsed_microseconds` describes the
/// whole sequence, including the backoff sleeps, while at most one of the sockets could be named.
/// The retrying Azure write paths log exactly one such row, so the columns must come out empty
/// there rather than describing whichever attempt happened to be last.
TEST_F(ConnectionPoolTest, ConnectionInfoIsEmptyWhenScopeSpansSeveralRequests)
{
    auto pool = getPool();

    auto connection = pool->getConnection(timeouts, nullptr);

    {
        DB::HTTPConnectionInfoScope scope(true);
        echoRequest("Hello", *connection);
        echoRequest("Hello", *connection);
        ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);
    }

    /// And the ambiguity does not outlive the scope that had it: the next single request is
    /// recorded as usual.
    auto info = echoRequestAndTakeConnectionInfo("Hello", *connection);
    ASSERT_TRUE(info.has_value);
    ASSERT_EQ(2, info.requests_served);
}

/// The object storage transports count each attempt before setting up its connection, which can
/// fail on its own - a connect timeout that the SDK then retries never reaches the pooled session.
/// Such a retry still makes the entry span several attempts, while an attempt that does reach the
/// pooled session must not be counted a second time there.
TEST_F(ConnectionPoolTest, ConnectionInfoCountsAttemptsFailedBeforeSending)
{
    auto pool = getPool();

    auto connection = pool->getConnection(timeouts, nullptr);

    {
        DB::HTTPConnectionInfoScope scope(true);
        DB::beginHTTPConnectionInfoTransportAttempt(/* logged_request = */ true);
        echoRequest("Hello", *connection);
        auto info = DB::takeCurrentHTTPConnectionInfo();
        ASSERT_TRUE(info.has_value);
        ASSERT_EQ(0, info.requests_served);
    }

    {
        DB::HTTPConnectionInfoScope scope(true);
        DB::beginHTTPConnectionInfoTransportAttempt(/* logged_request = */ true); /// fails while connecting, then retried
        DB::beginHTTPConnectionInfoTransportAttempt(/* logged_request = */ true);
        echoRequest("Hello", *connection);
        ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);
    }
}

/// A credential's token request can be the only request that reaches the wire inside the scope of a
/// logged one: when the token endpoint rejects it, the SDK throws before the object request is sent,
/// and the read path still writes an error row for the blob. That row must not carry the identity
/// service's connection, whether the token request came through a helper transport or as a raw
/// request made by a credentials provider. A helper request still counts towards the requests the
/// entry spans, so a logged request that follows it is not attributed either.
TEST_F(ConnectionPoolTest, ConnectionInfoIgnoresHelperRequests)
{
    auto pool = getPool();

    auto connection = pool->getConnection(timeouts, nullptr);

    {
        DB::HTTPConnectionInfoScope scope(true);
        DB::beginHTTPConnectionInfoTransportAttempt(/* logged_request = */ false);
        echoRequest("Hello", *connection);
        ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);
    }

    {
        DB::HTTPConnectionInfoScope scope(true);
        {
            DB::HTTPConnectionInfoHelperRequests helper_requests;
            echoRequest("Hello", *connection);
        }
        ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);
    }

    {
        DB::HTTPConnectionInfoScope scope(true);
        DB::beginHTTPConnectionInfoTransportAttempt(/* logged_request = */ false);
        echoRequest("Hello", *connection);
        DB::beginHTTPConnectionInfoTransportAttempt(/* logged_request = */ true);
        echoRequest("Hello", *connection);
        ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);
    }

    /// The helper status ends with the guard: the next logged request is recorded as usual.
    {
        DB::HTTPConnectionInfoScope scope(true);
        DB::beginHTTPConnectionInfoTransportAttempt(/* logged_request = */ true);
        echoRequest("Hello", *connection);
        auto info = DB::takeCurrentHTTPConnectionInfo();
        ASSERT_TRUE(info.has_value);
        ASSERT_EQ(4, info.requests_served);
    }
}

/// The remote proxy resolver sends its own pooled request from inside the S3 client, before the
/// object request's transport attempt is counted. When the lookup times out, the S3 call fails without
/// sending the object request, and the read path still writes an error row for the blob. That row must
/// not carry the resolver's connection - and neither must a row whose lookup succeeded.
TEST_F(ConnectionPoolTest, ConnectionInfoIgnoresProxyResolverRequests)
{
    DB::RemoteProxyHostFetcherImpl fetcher;
    auto uri = Poco::URI(getServerUrl() + "/proxy");

    {
        DB::HTTPConnectionInfoScope scope(true);
        ASSERT_NO_THROW(fetcher.fetch(uri, timeouts));
        ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);
    }

    {
        /// A connect attempt of the object request failed, and its retry looks the proxy up again.
        DB::HTTPConnectionInfoScope scope(true);
        DB::beginHTTPConnectionInfoTransportAttempt(/* logged_request = */ true);
        ASSERT_NO_THROW(fetcher.fetch(uri, timeouts));
        ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);
    }

    {
        /// The object request went out, failed with a retryable error, and its retry - counted before
        /// the proxy is resolved - could not even reach the resolver. The row spans both attempts.
        auto pool = getPool();
        auto connection = pool->getConnection(timeouts, nullptr);
        DB::HTTPConnectionInfoScope scope(true);
        DB::beginHTTPConnectionInfoTransportAttempt(/* logged_request = */ true);
        echoRequest("Hello", *connection);
        DB::beginHTTPConnectionInfoTransportAttempt(/* logged_request = */ true);
        ASSERT_ANY_THROW(fetcher.fetch(Poco::URI("http://127.0.0.1:1/proxy"), timeouts));
        ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);
    }

    setSlowDown(2);
    timeouts.withReceiveTimeout(1);

    {
        DB::HTTPConnectionInfoScope scope(true);
        ASSERT_ANY_THROW(fetcher.fetch(uri, timeouts));
        ASSERT_FALSE(DB::takeCurrentHTTPConnectionInfo().has_value);
    }
}

TEST_F(ConnectionPoolTest, ReceiveTimeout)
{
    setSlowDown(2);
    timeouts.withReceiveTimeout(1);

    auto pool = getPool();
    auto metrics = pool->getMetrics();

    {
        auto connection = pool->getConnection(timeouts, nullptr);
        ASSERT_ANY_THROW(
            echoRequest("Hello", *connection);
        );
    }

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(0, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));

    {
        timeouts.withReceiveTimeout(3);
        auto connection = pool->getConnection(timeouts, nullptr);
        ASSERT_NO_THROW(
            echoRequest("Hello", *connection);
        );
    }

    ASSERT_EQ(2, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(1, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(1, CurrentMetrics::get(metrics.stored_count));

    {
        /// timeouts have effect for reused session
        timeouts.withReceiveTimeout(1);
        auto connection = pool->getConnection(timeouts, nullptr);
        ASSERT_ANY_THROW(
            echoRequest("Hello", *connection);
        );
    }

    ASSERT_EQ(2, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(2, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(0, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));
}

TEST_F(ConnectionPoolTest, ReadWriteBufferFromHTTP)
{
    std::string_view message = "Hello ReadWriteBufferFromHTTP";
    auto uri = Poco::URI(getServerUrl());
    auto metrics = DB::HTTPConnectionPools::instance().getPool(DB::HTTPConnectionGroupType::HTTP, uri, DB::ProxyConfiguration{})->getMetrics();

    Poco::Net::HTTPBasicCredentials empty_creds;
    auto buf_from_http = DB::BuilderRWBufferFromHTTP(uri)
                             .withBypassProxy(true)
                             .withConnectionGroup(DB::HTTPConnectionGroupType::HTTP)
                             .withOutCallback(
                                 [&] (DB::WriteBuffer & out)
                                 {
                                     DB::writeString(message, out);
                                 })
                             .withDelayInit(false)
                             .create(empty_creds);

    ASSERT_EQ(1, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));

    char buf[256];
    std::fill(buf, buf + sizeof(buf), 0);

    buf_from_http->readStrict(buf, message.size());
    ASSERT_EQ(std::string_view(buf), message);
    ASSERT_TRUE(buf_from_http->eof());

    buf_from_http.reset();

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(1, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(1, CurrentMetrics::get(metrics.stored_count));
}

/// The code of the `DB::Exception` a request with `deadline` fails with, 0 if it succeeds.
static int requestWithDeadline(
    const Poco::URI & uri,
    std::chrono::steady_clock::time_point deadline,
    bool bypass_proxy = true,
    std::chrono::milliseconds body_delay = {},
    std::chrono::steady_clock::time_point * body_written = nullptr)
{
    Poco::Net::HTTPBasicCredentials empty_creds;
    try
    {
        DB::BuilderRWBufferFromHTTP(uri)
            .withBypassProxy(bypass_proxy)
            .withDeadline(deadline)
            .withOutCallback([body_delay, body_written] (DB::WriteBuffer & out)
            {
                std::this_thread::sleep_for(body_delay);
                DB::writeString("Hello", out);
                if (body_written)
                    *body_written = std::chrono::steady_clock::now();
            })
            .withDelayInit(false)
            .create(empty_creds);
    }
    catch (const DB::Exception & e)
    {
        return e.code();
    }
    return 0;
}

TEST_F(ConnectionPoolTest, ReadWriteBufferFromHTTPEndsAtDeadline)
{
    setSlowDown(2);

    const auto start = std::chrono::steady_clock::now();
    ASSERT_EQ(DB::ErrorCodes::TIMEOUT_EXCEEDED, requestWithDeadline(Poco::URI(getServerUrl()), start + std::chrono::milliseconds(500)));

    const auto elapsed = std::chrono::steady_clock::now() - start;
    ASSERT_GE(elapsed, std::chrono::milliseconds(400));
    ASSERT_LT(elapsed, std::chrono::milliseconds(1500));
}

TEST_F(ConnectionPoolTest, ReadWriteBufferFromHTTPSlowBodyLeavesLessTimeForResponse)
{
    setSlowDown(4);

    /// Writing the request body takes 1200 ms of the 1500 ms. The response wait then gets the 300 ms left, not the
    /// 1500 ms the try started with.
    const auto start = std::chrono::steady_clock::now();
    std::chrono::steady_clock::time_point body_written;
    ASSERT_EQ(
        DB::ErrorCodes::TIMEOUT_EXCEEDED,
        requestWithDeadline(
            Poco::URI(getServerUrl()),
            start + std::chrono::milliseconds(1500),
            /*bypass_proxy=*/ true,
            std::chrono::milliseconds(1200),
            &body_written));

    ASSERT_LT(std::chrono::steady_clock::now() - body_written, std::chrono::milliseconds(1000));
}

TEST_F(ConnectionPoolTest, WriteBufferFromHTTPReportsAnEarlyErrorAtTheNextWrite)
{
    /// A server that answers `404` after the request header and never reads the body.
    Poco::Net::ServerSocket server(Poco::Net::SocketAddress("127.0.0.1", 0));
    std::atomic<bool> stop = false;
    std::thread responder([&]
    {
        std::vector<Poco::Net::StreamSocket> open;
        while (!stop)
        {
            if (!server.poll(Poco::Timespan(10'000), Poco::Net::Socket::SELECT_READ))
                continue;
            auto socket = server.acceptConnection();
            char request[4096];
            socket.receiveBytes(request, sizeof(request));
            const std::string answer = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
            socket.sendBytes(answer.data(), static_cast<int>(answer.size()));
            open.push_back(socket);
        }
    });
    SCOPE_EXIT({
        stop = true;
        responder.join();
    });

    auto out = DB::BuilderWriteBufferFromHTTP(Poco::URI("http://" + server.address().toString() + "/"))
                   .withConnectionGroup(DB::HTTPConnectionGroupType::HTTP)
                   .withBypassProxy(true)
                   .withTimeouts(timeouts)
                   .create();

    /// The server reads nothing, so the body cannot leave without the client seeing the answer. The
    /// producer gets the error at a write, and does not write the rest of the body for nothing.
    constexpr size_t chunks = 64;
    const std::string chunk(1 << 20, 'x');
    size_t written = 0;
    try
    {
        for (; written < chunks; ++written)
            out->write(chunk.data(), chunk.size());
        FAIL() << "The whole body was written after the server had answered";
    }
    catch (const DB::HTTPException & e)
    {
        EXPECT_EQ(e.getHTTPStatus(), Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
    }
    EXPECT_LT(written, chunks);
}

TEST_F(ConnectionPoolTest, ReadWriteBufferFromHTTPNoBackoffAfterSlowRetryCleanup)
{
    /// A server that sends the headers of a chunked response and then nothing.
    Poco::Net::ServerSocket server(Poco::Net::SocketAddress("127.0.0.1", 0));
    std::atomic<bool> stop = false;
    std::thread responder([&]
    {
        std::vector<Poco::Net::StreamSocket> open;
        while (!stop)
        {
            if (!server.poll(Poco::Timespan(10'000), Poco::Net::Socket::SELECT_READ))
                continue;
            auto socket = server.acceptConnection();
            char request[4096];
            socket.receiveBytes(request, sizeof(request));
            const std::string headers = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n";
            socket.sendBytes(headers.data(), static_cast<int>(headers.size()));
            open.push_back(socket);
        }
    });
    SCOPE_EXIT({
        stop = true;
        responder.join();
    });

    /// Reading the first chunk header times out at 500 ms, and a 1500 ms backoff would still end before the 2400 ms
    /// deadline, with 400 ms to spare for a slow build. But dropping the response reads the chunk header once more,
    /// until at least 1000 ms, and then the backoff no longer fits.
    DB::ReadSettings settings;
    settings.http_settings.retry_initial_backoff_ms = 1500;
    settings.http_settings.retry_max_backoff_ms = 3000;
    Poco::Net::HTTPBasicCredentials empty_creds;
    auto request = [&](std::chrono::steady_clock::time_point start, const DB::ReadWriteBufferFromHTTP::CancellationPtr & cancellation)
    {
        DB::BuilderRWBufferFromHTTP(Poco::URI("http://" + server.address().toString() + "/"))
            .withBypassProxy(true)
            .withSettings(settings)
            .withTimeouts(timeouts.withReceiveTimeout(Poco::Timespan(500'000)))
            .withDeadline(start + std::chrono::milliseconds(2400))
            .withCancellation(cancellation)
            .withDelayInit(false)
            .create(empty_creds);
    };

    {
        const auto start = std::chrono::steady_clock::now();
        try
        {
            request(start, nullptr);
            FAIL() << "the request succeeded";
        }
        catch (const DB::Exception & e)
        {
            ASSERT_EQ(DB::ErrorCodes::TIMEOUT_EXCEEDED, e.code());
        }
        ASSERT_LT(std::chrono::steady_clock::now() - start, std::chrono::milliseconds(2400));
    }

    {
        /// A read cancelled while the response is being dropped, or earlier, is reported as interrupted, not as a timeout.
        auto cancellation = std::make_shared<DB::ReadWriteBufferFromHTTP::Cancellation>();
        const auto start = std::chrono::steady_clock::now();
        std::thread canceller([&]
        {
            std::this_thread::sleep_until(start + std::chrono::milliseconds(750));
            cancellation->cancel(/*softly=*/ false);
        });
        SCOPE_EXIT({ canceller.join(); });
        ASSERT_THROW(request(start, cancellation), DB::ReadInterruptedException);
    }
}

TEST_F(ConnectionPoolTest, ReadWriteBufferFromHTTPCancelledOpenResponseAtDeadline)
{
    /// A server that sends the first 16 bytes of a longer response and then nothing.
    Poco::Net::ServerSocket server(Poco::Net::SocketAddress("127.0.0.1", 0));
    std::atomic<bool> stop = false;
    std::thread responder([&]
    {
        std::vector<Poco::Net::StreamSocket> open;
        while (!stop)
        {
            if (!server.poll(Poco::Timespan(10'000), Poco::Net::Socket::SELECT_READ))
                continue;
            auto socket = server.acceptConnection();
            char request[4096];
            socket.receiveBytes(request, sizeof(request));
            const std::string response = "HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\n0123456789abcdef";
            socket.sendBytes(response.data(), static_cast<int>(response.size()));
            open.push_back(socket);
        }
    });
    SCOPE_EXIT({
        stop = true;
        responder.join();
    });

    /// The first buffer is read before the deadline. The read is then cancelled, and the next buffer is asked for after
    /// the deadline: it is reported as interrupted, not as a timeout.
    auto cancellation = std::make_shared<DB::ReadWriteBufferFromHTTP::Cancellation>();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(300);
    Poco::Net::HTTPBasicCredentials empty_creds;
    auto buf = DB::BuilderRWBufferFromHTTP(Poco::URI("http://" + server.address().toString() + "/"))
        .withBypassProxy(true)
        .withBufSize(16)
        .withDeadline(deadline)
        .withCancellation(cancellation)
        .withDelayInit(false)
        .create(empty_creds);
    ASSERT_EQ(16, buf->available());

    cancellation->cancel(/*softly=*/ false);
    std::this_thread::sleep_until(deadline);
    buf->position() = buf->buffer().end();
    ASSERT_THROW(buf->next(), DB::ReadInterruptedException);
}

TEST_F(ConnectionPoolTest, ReadWriteBufferFromHTTPCancelledPastDeadlineIsInterrupted)
{
    auto cancellation = std::make_shared<DB::ReadWriteBufferFromHTTP::Cancellation>();
    cancellation->cancel(/*softly=*/ false);
    Poco::Net::HTTPBasicCredentials empty_creds;
    ASSERT_THROW(
        DB::BuilderRWBufferFromHTTP(Poco::URI(getServerUrl()))
            .withBypassProxy(true)
            .withDeadline(std::chrono::steady_clock::now())
            .withCancellation(cancellation)
            .withDelayInit(false)
            .create(empty_creds),
        DB::ReadInterruptedException);
}

TEST_F(ConnectionPoolTest, ReadWriteBufferFromHTTPPastDeadlineOpensNoConnection)
{
    auto metrics = getPool()->getMetrics();

    ASSERT_EQ(DB::ErrorCodes::TIMEOUT_EXCEEDED, requestWithDeadline(Poco::URI(getServerUrl()), std::chrono::steady_clock::now()));

    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
}

TEST_F(ConnectionPoolTest, ReadWriteBufferFromHTTPPastDeadlineSkipsProxyDiscovery)
{
    /// A proxy resolver that accepts connections and never replies.
    Poco::Net::ServerSocket resolver_server(Poco::Net::SocketAddress("127.0.0.1", 0));
    Poco::AutoPtr<Poco::Util::MapConfiguration> config(new Poco::Util::MapConfiguration());
    config->setString("proxy", "");
    config->setString("proxy.http", "");
    config->setString("proxy.http.resolver", "");
    config->setString("proxy.http.resolver.endpoint", "http://" + resolver_server.address().toString() + "/hostname");
    config->setString("proxy.http.resolver.proxy_scheme", "http");
    config->setString("proxy.http.resolver.proxy_port", "3128");
    auto context = getContext().context;
    context->setConfig(config);
    SCOPE_EXIT({ context->setConfig(Poco::AutoPtr<Poco::Util::MapConfiguration>(new Poco::Util::MapConfiguration())); });

    const auto uri = Poco::URI(getServerUrl());
    ASSERT_EQ(DB::ErrorCodes::TIMEOUT_EXCEEDED, requestWithDeadline(uri, std::chrono::steady_clock::now(), /*bypass_proxy=*/ false));
    ASSERT_FALSE(resolver_server.poll(Poco::Timespan(0), Poco::Net::Socket::SELECT_READ));

    /// The configuration does route proxy discovery to that resolver.
    ASSERT_ANY_THROW(DB::ProxyConfigurationResolverProvider::get(DB::ProxyConfiguration::Protocol::HTTP)->resolve());
    ASSERT_TRUE(resolver_server.poll(Poco::Timespan(0), Poco::Net::Socket::SELECT_READ));
}

TEST_F(ConnectionPoolTest, ProxyConnectFailureDoesNotPessimizeTarget)
{
    /// In proxy mode `Poco::Net::HTTPClientSession::reconnect` connects to the proxy
    /// host and ignores `_resolved_host`, so retrying alternative resolved target
    /// addresses does not change the network path. A connect failure on the proxy
    /// path must not pessimize the target-host resolver state and must not run the
    /// resolved-address retry loop (it would only inflate the error count without
    /// any chance of success).
    auto uri = Poco::URI(getServerUrl());

    DB::ProxyConfiguration proxy_config;
    proxy_config.host = "127.0.0.1";
    /// TCPMUX (port 1) is a reserved port that almost never has a listener,
    /// so connect attempts return ECONNREFUSED synchronously.
    proxy_config.port = 1;
    proxy_config.protocol = DB::ProxyConfiguration::Protocol::HTTP;

    auto pool = DB::HTTPConnectionPools::instance().getPool(
        DB::HTTPConnectionGroupType::HTTP, uri, proxy_config);
    auto metrics = pool->getMetrics();
    auto resolver_metrics = DB::HostResolver::getMetrics();

    UInt64 failed_before = DB::CurrentThread::getProfileEvents()[resolver_metrics.failed];

    ASSERT_ANY_THROW({
        auto connection = pool->getConnection(timeouts, nullptr);
    });

    /// Exactly one connect attempt: the retry loop is gated to direct connections only.
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.errors]);
    /// `setFail` was not called on any target address: the failure is on the proxy path,
    /// and pessimizing the target resolver would mis-attribute the failure (and trigger
    /// extra DNS refreshes for a host that was never actually contacted).
    ASSERT_EQ(failed_before, DB::CurrentThread::getProfileEvents()[resolver_metrics.failed]);
}

TEST_F(ConnectionPoolTest, ProxyConnectSkipsTargetResolution)
{
    /// In non-bypassed proxy mode the proxy resolves and reaches the target, so the target
    /// host must not be resolved locally: the name may be resolvable only by the proxy (an
    /// internal/proxy-only hostname), and a local DNS lookup would fail the request before the
    /// proxy is even contacted. Use a target host that is guaranteed not to resolve (the
    /// `.invalid` TLD, RFC 6761) together with a proxy whose port has no listener. With local
    /// resolution skipped, the request must reach the proxy connect and fail there with a
    /// connection error, not with a DNS lookup of the unresolvable target.
    auto uri = Poco::URI("http://proxy-only-target.invalid:9999");

    DB::ProxyConfiguration proxy_config;
    proxy_config.host = "127.0.0.1";
    /// TCPMUX (port 1) is a reserved port that almost never has a listener,
    /// so connect attempts fail with ECONNREFUSED ("Connection refused").
    proxy_config.port = 1;
    proxy_config.protocol = DB::ProxyConfiguration::Protocol::HTTP;

    auto pool = DB::HTTPConnectionPools::instance().getPool(
        DB::HTTPConnectionGroupType::HTTP, uri, proxy_config);

    bool reached_proxy_connect = false;
    try
    {
        auto connection = pool->getConnection(timeouts, nullptr);
        FAIL() << "Expected the proxy connect to fail";
    }
    catch (const Poco::Exception & e)
    {
        /// The error must come from connecting to the proxy endpoint, proving the unresolvable
        /// target host was never resolved locally. Had local resolution run, the request would
        /// have failed first with a DNS error naming the target host. The positive signal is a
        /// connection-level failure ("Connection refused" from the listener-less proxy port):
        /// `Poco::Net::SocketImpl::connect` with a timeout reports a refused peer via `SO_ERROR`
        /// after `poll`, and that path throws a `ConnectionRefusedException` whose message has no
        /// address, so the proxy address text is not a reliable marker - match on the error kind,
        /// and accept the address too for the synchronous-failure path.
        const std::string text = e.displayText();
        reached_proxy_connect = text.contains("Connection refused")
            || text.contains("127.0.0.1:1");
        ASSERT_EQ(std::string::npos, text.find("proxy-only-target.invalid"))
            << "Target host was resolved locally: " << text;
    }
    ASSERT_TRUE(reached_proxy_connect);
}

TEST_F(ConnectionPoolTest, ProxyConnectionReportsProxyInResolvedAddress)
{
    /// A proxied connection must report the proxy endpoint through `getResolvedAddress`.
    auto uri = Poco::URI("http://proxy-only-target.invalid:9999");

    DB::ProxyConfiguration proxy_config;
    proxy_config.host = "127.0.0.1";
    proxy_config.port = server_data.server->socket().address().port();
    proxy_config.protocol = DB::ProxyConfiguration::Protocol::HTTP;

    auto pool = DB::HTTPConnectionPools::instance().getPool(
        DB::HTTPConnectionGroupType::HTTP, uri, proxy_config);

    auto connection = pool->getConnection(timeouts, nullptr);
    ASSERT_TRUE(connection->connected());
    ASSERT_EQ("127.0.0.1:" + std::to_string(proxy_config.port), connection->getResolvedAddress());
}

TEST_F(ConnectionPoolTest, BypassedProxyReportsTargetInResolvedAddress)
{
    /// A bypassed proxy must report the target endpoint through `getResolvedAddress`.
    auto uri = Poco::URI(getServerUrl());

    DB::ProxyConfiguration proxy_config;
    proxy_config.host = "127.0.0.1";
    proxy_config.port = 1;
    proxy_config.protocol = DB::ProxyConfiguration::Protocol::HTTP;
    proxy_config.no_proxy_hosts = DB::buildPocoNonProxyHosts(uri.getHost());

    auto pool = DB::HTTPConnectionPools::instance().getPool(
        DB::HTTPConnectionGroupType::HTTP, uri, proxy_config);

    auto connection = pool->getConnection(timeouts, nullptr);
    ASSERT_TRUE(connection->connected());
    ASSERT_EQ(server_data.server->socket().address().toString(), connection->getResolvedAddress());
}

#if USE_SILK

/// The transport is fixed for the lifetime of a connection: a connection stored by one transport is never reused by the
/// other. Pools of both transports belong to the same group, so they share its metrics.
TEST_F(ConnectionPoolTest, TransportsDoNotShareConnectionsButShareGroupMetrics)
{
    /// A fiber-aware connection used from a plain thread needs the scheduler.
    initializeFiberSchedulerForTests();

    timeouts.withHTTPKeepAliveTimeout(Poco::Timespan(10, 0));

    auto uri = Poco::URI(getServerUrl());
    auto fiber_unaware_pool = DB::HTTPConnectionPools::instance().getPool(
        DB::HTTPConnectionGroupType::HTTP, uri, DB::ProxyConfiguration{}, DB::HTTPConnectionTransport::FiberUnaware);
    auto fiber_aware_pool = DB::HTTPConnectionPools::instance().getPool(
        DB::HTTPConnectionGroupType::HTTP, uri, DB::ProxyConfiguration{}, DB::HTTPConnectionTransport::FiberAware);
    auto metrics = fiber_unaware_pool->getMetrics();

    DB::HTTPConnectionInfo fiber_unaware_info;
    {
        auto connection = fiber_unaware_pool->getConnection(timeouts, nullptr);
        fiber_unaware_info = echoRequestAndTakeConnectionInfo("Hello", *connection);
    } // returned to the pool
    ASSERT_TRUE(fiber_unaware_info.has_value);
    ASSERT_EQ(1, CurrentMetrics::get(metrics.stored_count));

    /// The stored fiber-unaware connection is not handed out to the fiber-aware pool.
    DB::HTTPConnectionInfo fiber_aware_info;
    {
        auto connection = fiber_aware_pool->getConnection(timeouts, nullptr);
        fiber_aware_info = echoRequestAndTakeConnectionInfo("Hello", *connection);
    } // returned to the pool
    ASSERT_TRUE(fiber_aware_info.has_value);
    ASSERT_NE(fiber_unaware_info.id, fiber_aware_info.id);
    ASSERT_EQ(0, fiber_aware_info.requests_served);

    /// Each transport reuses its own connection.
    {
        auto connection = fiber_unaware_pool->getConnection(timeouts, nullptr);
        auto reused = echoRequestAndTakeConnectionInfo("Hello", *connection);
        ASSERT_EQ(fiber_unaware_info.id, reused.id);
        ASSERT_EQ(1, reused.requests_served);
    }
    {
        auto connection = fiber_aware_pool->getConnection(timeouts, nullptr);
        auto reused = echoRequestAndTakeConnectionInfo("Hello", *connection);
        ASSERT_EQ(fiber_aware_info.id, reused.id);
        ASSERT_EQ(1, reused.requests_served);
    }

    /// Both connections are counted in the metrics of their group; `active_count` includes stored connections.
    ASSERT_EQ(2, getServer().totalConnections());
    ASSERT_EQ(2, CurrentMetrics::get(metrics.stored_count));
    ASSERT_EQ(2, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(2, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(2, DB::CurrentThread::getProfileEvents()[metrics.reused]);
}

#if USE_SSL

/// `HTTPSClientSession` tunnels through the proxy with ordinary Poco sockets, so a fiber-aware HTTPS connection over a
/// tunneling proxy is rejected before it connects anywhere instead of blocking the thread of a fiber.
TEST_F(ConnectionPoolTest, FiberAwareHTTPSThroughTunnelingProxyIsRejected)
{
    initializeFiberSchedulerForTests();

    auto uri = Poco::URI("https://127.0.0.1:9999");

    DB::ProxyConfiguration proxy_config;
    proxy_config.host = "127.0.0.1";
    /// TCPMUX (port 1) is a reserved port that almost never has a listener, so a connect attempt would fail.
    proxy_config.port = 1;
    proxy_config.protocol = DB::ProxyConfiguration::Protocol::HTTP;
    proxy_config.tunneling = true;
    proxy_config.original_request_protocol = DB::ProxyConfiguration::Protocol::HTTPS;

    auto pool = DB::HTTPConnectionPools::instance().getPool(
        DB::HTTPConnectionGroupType::HTTP, uri, proxy_config, DB::HTTPConnectionTransport::FiberAware);
    auto metrics = pool->getMetrics();

    int error_code = 0;
    try
    {
        auto connection = pool->getConnection(timeouts, nullptr);
    }
    catch (const DB::Exception & e)
    {
        error_code = e.code();
    }
    ASSERT_EQ(DB::ErrorCodes::SUPPORT_IS_DISABLED, error_code);
    /// No connect attempt was made.
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.errors]);
}

#endif

#endif

TEST_F(ConnectionPoolTest, RetriesNextAddressOnConnectFailure)
{
    /// Regression test for the PR's core fallback path: when the first resolved
    /// address fails to connect with `Poco::Net::NetException` (e.g. ECONNREFUSED
    /// on a dual-stack host whose first address is unroutable), the *current*
    /// request must recover by trying the next resolved address instead of
    /// propagating the network error.

    /// Bind a server only to `127.0.0.1` (not wildcard), so connect attempts to
    /// other loopback IPs (`127.0.0.99` below) are not silently accepted by the
    /// existing test fixture server.
    constexpr UInt16 secondary_port = 9872;
    const String test_host = "dual-stack-test.invalid";
    const Poco::Net::IPAddress bad_ip("127.0.0.99");
    const Poco::Net::IPAddress good_ip("127.0.0.1");

    auto secondary_options = std::make_shared<SafeHandler<RequestOptions>>();
    secondary_options->set(RequestOptions());
    DB::HTTPRequestHandlerFactoryPtr factory = std::make_shared<HTTPRequestHandlerFactory>(secondary_options);
    Poco::Net::SocketAddress bind_addr(good_ip, secondary_port);
    Poco::Net::ServerSocket server_socket(bind_addr);
    auto secondary_server = std::make_unique<DB::TestHTTPServer>(
        factory, server_socket, new Poco::Net::HTTPServerParams);
    secondary_server->start();
    SCOPE_EXIT({ DB::HTTPConnectionPools::instance().dropCache(); secondary_server->stop(); });

    /// Mock resolver. First call (from the resolver's constructor `update`) returns
    /// only the bad address, so it is the only candidate `selectBest` can pick on
    /// the first iteration. The connect attempt fails, the `NetException` catch
    /// path calls `address.setFail()`, which re-runs `update` and the second call
    /// returns both addresses - with the bad one pessimized, `selectBest` then
    /// deterministically picks the working address.
    ///
    /// The injected mock resolver is registered in the global `HostResolversPool`
    /// and outlives this test scope, so capture the call counter by value through
    /// a `shared_ptr` to avoid leaving a dangling reference behind. The address
    /// values are likewise captured by value (and pre-constructed above), which
    /// also lets the static analyzer see that they are read.
    auto resolve_calls = std::make_shared<std::atomic<size_t>>(0);
    auto resolve_func = [resolve_calls, bad_ip, good_ip](const String &) -> std::vector<Poco::Net::IPAddress>
    {
        if (resolve_calls->fetch_add(1) == 0)
            return {bad_ip};
        return {bad_ip, good_ip};
    };

    struct ResolveMock : public DB::HostResolver
    {
        using ResolveFunction = DB::HostResolver::ResolveFunction;
        ResolveMock(String h, Poco::Timespan history_, ResolveFunction f)
            : DB::HostResolver(std::move(f), std::move(h), history_)
        {}
    };

    auto mock_resolver = std::make_shared<ResolveMock>(
        test_host,
        Poco::Timespan(60 * 1000 * 1000),
        std::move(resolve_func));
    DB::HostResolversPool::instance().injectResolverForTest(test_host, mock_resolver);

    auto uri = Poco::URI("http://" + test_host + ":" + std::to_string(secondary_port));
    auto pool = DB::HTTPConnectionPools::instance().getPool(
        DB::HTTPConnectionGroupType::HTTP, uri, DB::ProxyConfiguration{});
    auto metrics = pool->getMetrics();
    auto resolver_metrics = DB::HostResolver::getMetrics();

    UInt64 created_before = DB::CurrentThread::getProfileEvents()[metrics.created];
    UInt64 errors_before = DB::CurrentThread::getProfileEvents()[metrics.errors];
    UInt64 failed_before = DB::CurrentThread::getProfileEvents()[resolver_metrics.failed];

    UInt64 connect_time = 0;
    auto connection = pool->getConnection(timeouts, &connect_time);
    ASSERT_TRUE(connection->connected());

    /// First attempt: connect to `bad_ip` → fails (counted in `errors` and resolver `failed`).
    /// Retry: connect to `good_ip` → succeeds (counted in `created`).
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created] - created_before);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.errors] - errors_before);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[resolver_metrics.failed] - failed_before);

    /// The retry path must still report the connection-establishment time to the caller: the
    /// connect duration is accumulated across the failed and the successful attempt and written
    /// back even though the first address failed. A unit test cannot deterministically time a
    /// slow failed attempt, but a populated (non-zero) value here guards the accumulation
    /// plumbing against a regression that would leave `connect_time` unwritten on the retry path.
    ASSERT_GT(connect_time, 0u);

    /// The recovered connection is fully usable.
    echoRequest("Hello", *connection);
}

/// Connects to `server` until its accept queue is full, so that it answers no further SYN and a connect to it waits
/// until its timeout. Returns false if the queue does not fill up.
static bool fillAcceptQueue(Poco::Net::ServerSocket & server, std::vector<Poco::Net::StreamSocket> & queued)
{
    while (queued.size() < 16)
    {
        Poco::Net::StreamSocket socket;
        try
        {
            socket.connect(server.address(), Poco::Timespan(100'000));
        }
        catch (const Poco::TimeoutException &)
        {
            return true;
        }
        queued.push_back(socket);
    }
    return false;
}

TEST_F(ConnectionPoolTest, NoNextAddressAfterDeadline)
{
    /// The first address keeps the connect until the deadline: its accept queue is full, so it does not answer a SYN.
    /// The second address accepts.
    constexpr UInt16 port = 9873;
    const String test_host = "deadline-test.invalid";
    const Poco::Net::IPAddress slow_ip("127.0.0.98");
    const Poco::Net::IPAddress good_ip("127.0.0.1");

    Poco::Net::ServerSocket good_server(Poco::Net::SocketAddress(good_ip, port));
    Poco::Net::ServerSocket slow_server(Poco::Net::SocketAddress(slow_ip, port), /*backlog=*/ 1);
    std::vector<Poco::Net::StreamSocket> queued;
    ASSERT_TRUE(fillAcceptQueue(slow_server, queued));

    /// Resolving the host again would take 3 s. A failed connect asks for it, and so does `resolve` 400 ms after the last
    /// resolution, which is sooner than the connect gives up.
    auto resolve_calls = std::make_shared<std::atomic<size_t>>(0);
    auto resolve_func = [resolve_calls, slow_ip, good_ip](const String &) -> std::vector<Poco::Net::IPAddress>
    {
        if (resolve_calls->fetch_add(1) > 0)
            sleepForSeconds(3);
        return {slow_ip, good_ip};
    };

    struct ResolveMock : public DB::HostResolver
    {
        using ResolveFunction = DB::HostResolver::ResolveFunction;
        ResolveMock(String h, Poco::Timespan history_, ResolveFunction f)
            : DB::HostResolver(std::move(f), std::move(h), history_)
        {}
    };

    auto resolver = std::make_shared<ResolveMock>(test_host, Poco::Timespan(1200 * 1000), std::move(resolve_func));
    DB::HostResolversPool::instance().injectResolverForTest(test_host, resolver);

    /// Ban the good address, so that the pool tries the slow one first.
    bool good_banned = false;
    for (size_t i = 0; i < 64 && !good_banned; ++i)
    {
        auto entry = resolver->resolve();
        good_banned = *entry == good_ip.toString();
        if (good_banned)
            entry.setFail(/*refresh=*/ false);
        else
            entry.setUnused();
    }
    ASSERT_TRUE(good_banned);

    auto uri = Poco::URI("http://" + test_host + ":" + std::to_string(port));
    auto pool = DB::HTTPConnectionPools::instance().getPool(DB::HTTPConnectionGroupType::HTTP, uri, DB::ProxyConfiguration{});
    auto metrics = pool->getMetrics();

    const auto start = std::chrono::steady_clock::now();
    ASSERT_ANY_THROW(pool->getConnection(timeouts, nullptr, start + std::chrono::milliseconds(500)));
    ASSERT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(1));

    /// Once the slow address fails, both are banned, so both are selectable again: the good one is not tried after the
    /// deadline, and the host is not resolved again.
    ASSERT_EQ(1, resolve_calls->load());
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.errors]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.created]);
}

TEST_F(ConnectionPoolTest, NoConnectAfterResolutionUsesUpDeadline)
{
    constexpr UInt16 port = 9874;
    const String test_host = "slow-resolution-test.invalid";
    const Poco::Net::IPAddress good_ip("127.0.0.1");
    Poco::Net::ServerSocket good_server(Poco::Net::SocketAddress(good_ip, port));

    /// The refresh due on the first `resolve` takes 600 ms, longer than the 300 ms deadline.
    auto resolve_calls = std::make_shared<std::atomic<size_t>>(0);
    auto resolve_func = [resolve_calls, good_ip](const String &) -> std::vector<Poco::Net::IPAddress>
    {
        if (resolve_calls->fetch_add(1) > 0)
            sleepForMilliseconds(600);
        return {good_ip};
    };

    struct ResolveMock : public DB::HostResolver
    {
        using ResolveFunction = DB::HostResolver::ResolveFunction;
        ResolveMock(String h, Poco::Timespan history_, ResolveFunction f)
            : DB::HostResolver(std::move(f), std::move(h), history_)
        {}
    };

    /// History 3 us: a refresh is due 1 us after the first resolution.
    DB::HostResolversPool::instance().injectResolverForTest(
        test_host, std::make_shared<ResolveMock>(test_host, Poco::Timespan(3), std::move(resolve_func)));

    auto uri = Poco::URI("http://" + test_host + ":" + std::to_string(port));
    auto pool = DB::HTTPConnectionPools::instance().getPool(DB::HTTPConnectionGroupType::HTTP, uri, DB::ProxyConfiguration{});
    auto metrics = pool->getMetrics();

    try
    {
        pool->getConnection(timeouts, nullptr, std::chrono::steady_clock::now() + std::chrono::milliseconds(300));
        FAIL() << "connected after the deadline";
    }
    catch (const DB::Exception & e)
    {
        ASSERT_EQ(DB::ErrorCodes::TIMEOUT_EXCEEDED, e.code());
    }

    ASSERT_EQ(2, resolve_calls->load());
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_FALSE(good_server.poll(Poco::Timespan(0), Poco::Net::Socket::SELECT_READ));
}

TEST_F(ConnectionPoolTest, ProxyConnectKeepsToDeadline)
{
    /// A proxy that does not answer a SYN.
    Poco::Net::ServerSocket proxy_server(Poco::Net::SocketAddress("127.0.0.97", 9875), /*backlog=*/ 1);
    std::vector<Poco::Net::StreamSocket> queued;
    ASSERT_TRUE(fillAcceptQueue(proxy_server, queued));

    DB::ProxyConfiguration proxy_config;
    proxy_config.host = "127.0.0.97";
    proxy_config.port = 9875;
    proxy_config.protocol = DB::ProxyConfiguration::Protocol::HTTP;
    auto pool = DB::HTTPConnectionPools::instance().getPool(
        DB::HTTPConnectionGroupType::HTTP, Poco::URI("http://proxy-deadline-target.invalid:9999"), proxy_config);
    auto metrics = pool->getMetrics();

    try
    {
        pool->getConnection(timeouts, nullptr, std::chrono::steady_clock::now());
        FAIL() << "connected after the deadline";
    }
    catch (const DB::Exception & e)
    {
        ASSERT_EQ(DB::ErrorCodes::TIMEOUT_EXCEEDED, e.code());
    }
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.errors]);

    const auto start = std::chrono::steady_clock::now();
    ASSERT_ANY_THROW(pool->getConnection(timeouts, nullptr, start + std::chrono::milliseconds(300)));
    ASSERT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(1));
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.errors]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.created]);
}

TEST_F(ConnectionPoolTest, ReconnectWithoutPoolKeepsToDeadline)
{
    auto pool = getPool();
    const auto metrics = pool->getMetrics();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(200);
    auto connection = pool->getConnection(timeouts, nullptr, deadline);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);

    /// The endpoint pool goes away while the connection is borrowed, and the connection loses its socket, so the next
    /// request reconnects it directly.
    pool.reset();
    DB::HTTPConnectionPools::instance().dropCache();
    (*connection).reset();
    std::this_thread::sleep_until(deadline);

    try
    {
        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, "/", "HTTP/1.1");
        DB::sendHTTPRequest(*connection, request)->finalize();
        FAIL() << "reconnected after the deadline";
    }
    catch (const DB::Exception & e)
    {
        ASSERT_EQ(DB::ErrorCodes::TIMEOUT_EXCEEDED, e.code());
    }
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
}

TEST_F(ConnectionPoolTest, StoreLimit)
{
    DB::HTTPConnectionPools::Limits zero_limits {0, 0, 0};
    DB::HTTPConnectionPools::instance().setLimits(zero_limits, zero_limits, zero_limits, zero_limits);

    auto pool = getPool();
    auto metrics = pool->getMetrics();

    {
        auto connection = pool->getConnection(timeouts, nullptr);
    }

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(0, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));
}

/// The store limit bounds only the idle connections kept for reuse, not the connections in use:
/// a group whose concurrency exceeds the limit still stores up to `store_limit` connections.
TEST_F(ConnectionPoolTest, StoreLimitCountsOnlyStoredConnections)
{
    DB::HTTPConnectionPools::Limits limits {100, 1000, 2, 0};
    DB::HTTPConnectionPools::instance().setLimits(limits, limits, limits, limits);

    auto pool = getPool();
    auto metrics = pool->getMetrics();

    std::vector<DB::HTTPSessionPtr> connections;
    for (int i = 0; i < 5; ++i)
    {
        connections.push_back(pool->getConnection(timeouts, nullptr));
        echoRequest("Hello", *connections.back());
    }

    ASSERT_EQ(5, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(5, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));

    /// Release two connections while three are still in use. The group holds five connections,
    /// above the store limit of two, but none of them is stored yet, so both are preserved.
    connections.resize(3);

    ASSERT_EQ(2, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(5, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(2, CurrentMetrics::get(metrics.stored_count));

    /// The store is full now, so the remaining connections are reset after use.
    connections.clear();

    ASSERT_EQ(2, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(3, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(2, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(2, CurrentMetrics::get(metrics.stored_count));

    /// Reusing a stored connection frees its slot, so the connection is preserved again after use.
    {
        auto connection = pool->getConnection(timeouts, nullptr);
        echoRequest("Hello", *connection);

        ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reused]);
        ASSERT_EQ(2, CurrentMetrics::get(metrics.active_count));
        ASSERT_EQ(1, CurrentMetrics::get(metrics.stored_count));
    }

    ASSERT_EQ(5, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(3, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(3, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);
    ASSERT_EQ(2, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(2, CurrentMetrics::get(metrics.stored_count));
}

TEST_F(ConnectionPoolTest, HardLimit)
{
    DB::HTTPConnectionPools::Limits limits {0, 0, 1, 1};
    DB::HTTPConnectionPools::instance().setLimits(limits, limits, limits, limits);

    auto pool = getPool();
    auto metrics = pool->getMetrics();

    {
        auto connection1 = pool->getConnection(timeouts, nullptr);
        ASSERT_ANY_THROW(pool->getConnection(timeouts, nullptr));
    }

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(1, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(1, CurrentMetrics::get(metrics.stored_count));
}

/// The soft limit counts the connections in use and the idle ones stored for reuse together.
TEST_F(ConnectionPoolTest, SoftLimitReached)
{
    DB::HTTPConnectionPools::Limits limits {2, 1000, 10, 0};
    DB::HTTPConnectionPools::instance().setLimits(limits, limits, limits, limits);

    auto pool = getPool();
    ASSERT_FALSE(DB::HTTPConnectionPools::instance().isSoftLimitReached(DB::HTTPConnectionGroupType::HTTP));

    {
        auto connection1 = pool->getConnection(timeouts, nullptr);
        ASSERT_FALSE(DB::HTTPConnectionPools::instance().isSoftLimitReached(DB::HTTPConnectionGroupType::HTTP));

        auto connection2 = pool->getConnection(timeouts, nullptr);
        ASSERT_TRUE(DB::HTTPConnectionPools::instance().isSoftLimitReached(DB::HTTPConnectionGroupType::HTTP));

        /// Other groups are not affected.
        ASSERT_FALSE(DB::HTTPConnectionPools::instance().isSoftLimitReached(DB::HTTPConnectionGroupType::DISK));

        echoRequest("Hello", *connection1);
        echoRequest("Hello", *connection2);
    }

    /// Both connections are stored for reuse and still count.
    ASSERT_EQ(2, CurrentMetrics::get(pool->getMetrics().stored_count));
    ASSERT_TRUE(DB::HTTPConnectionPools::instance().isSoftLimitReached(DB::HTTPConnectionGroupType::HTTP));

    /// Dropping the endpoint pool with its stored connections frees the group.
    pool.reset();
    DB::HTTPConnectionPools::instance().dropCache();
    ASSERT_FALSE(DB::HTTPConnectionPools::instance().isSoftLimitReached(DB::HTTPConnectionGroupType::HTTP));
}

TEST_F(ConnectionPoolTest, NoReceiveCall)
{
    auto pool = getPool();
    auto metrics = pool->getMetrics();

    {
        auto connection = pool->getConnection(timeouts, nullptr);

        {
            auto data = String("Hello");
            Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_PUT, "/", "HTTP/1.1"); // HTTP/1.1 is required for keep alive
            request.setContentLength(data.size());
            auto request_body = DB::sendHTTPRequest(*connection, request);
            DB::writeString(data, *request_body);
            request_body->finalize();
        }
    }

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(0, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));
}

/// A request body with `Content-Length` written through `sendHTTPRequest` with a buffer much smaller
/// than the body, so that it leaves in many pieces. The server echoes the body back, and the second
/// exchange on the reused connection checks that the first body ended exactly at its `Content-Length`.
TEST_F(ConnectionPoolTest, FixedLengthRequestBodyInManyWrites)
{
    auto pool = getPool();
    auto metrics = pool->getMetrics();

    String data;
    for (size_t i = 0; i < 10000; ++i)
        data += std::to_string(i) + "\n";

    for (size_t attempt = 0; attempt < 2; ++attempt)
    {
        auto connection = pool->getConnection(timeouts, nullptr);

        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_PUT, "/", "HTTP/1.1");
        request.setContentLength(data.size());
        auto request_body = DB::sendHTTPRequest(*connection, request, 137);
        for (size_t pos = 0; pos < data.size(); pos += 1000)
            DB::writeString(data.substr(pos, 1000), *request_body);
        request_body->finalize();

        Poco::Net::HTTPResponse response;
        auto response_body = DB::receiveHTTPResponse(*connection, response);
        ASSERT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_OK);
        ASSERT_EQ(response.getContentLength64(), static_cast<Int64>(data.size()));

        String result;
        DB::readStringUntilEOF(result, *response_body);
        ASSERT_EQ(data, result);
    }

    ASSERT_EQ(1, getServer().totalConnections());
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(2, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);
}

namespace
{

/// Reads `size` bytes of a response body, or fewer if the body ends before.
size_t readBody(Poco::Net::HTTPResponseBodyReader & body, char * to, size_t size)
{
    size_t total = 0;
    while (total < size)
    {
        const size_t read = body.read(to + total, size - total);
        if (read == 0)
            break;
        total += read;
    }
    return total;
}

}

/// `getConnection` hands out the full `Poco::Net::HTTPClientSession` interface, so a caller may
/// drive a pooled connection with `Poco::Net::HTTPRequestBodyWriter` and
/// `Poco::Net::HTTPResponseBodyReader` instead of `sendHTTPRequest`/`receiveHTTPResponse`, as the
/// code that cannot use the buffers of ClickHouse does. The pool decides whether a connection can
/// be reused from the completeness of the last request and response, and these tests pin that this
/// decision stays correct for that API as well: a half-sent request or a half-read response must
/// never let a connection back into the pool, because its leftover bytes would be taken for the
/// beginning of the next exchange.
TEST_F(ConnectionPoolTest, PocoBodyApiCompleteExchangeIsPreserved)
{
    auto pool = getPool();
    auto metrics = pool->getMetrics();

    const auto data = String("Hello");

    {
        auto connection = pool->getConnection(timeouts, nullptr);

        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_PUT, "/", "HTTP/1.1"); // HTTP/1.1 is required for keep alive
        request.setContentLength(data.size());
        Poco::Net::HTTPRequestBodyWriter request_body(*connection, connection->sendRequestHeaders(request));
        request_body.write(data.data(), data.size());
        request_body.finish();

        Poco::Net::HTTPResponse response;
        Poco::Net::HTTPResponseBodyReader response_body(*connection, connection->receiveResponseHeaders(response));
        ASSERT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_OK);

        String result;
        result.resize(data.size());
        ASSERT_EQ(result.size(), readBody(response_body, result.data(), result.size()));
        ASSERT_EQ(data, result);
    }

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);

    ASSERT_EQ(1, CurrentMetrics::get(metrics.stored_count));
}

TEST_F(ConnectionPoolTest, PocoBodyApiHalfReadResponseIsNotPreserved)
{
    auto pool = getPool();
    auto metrics = pool->getMetrics();

    /// The body has to be larger than the buffer of the session, so that a part of it is
    /// left in the socket and not merely in that buffer.
    const auto data = String(1_MiB, 'x');

    {
        auto connection = pool->getConnection(timeouts, nullptr);

        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_PUT, "/", "HTTP/1.1");
        request.setContentLength(data.size());
        Poco::Net::HTTPRequestBodyWriter request_body(*connection, connection->sendRequestHeaders(request));
        request_body.write(data.data(), data.size());
        request_body.finish();

        Poco::Net::HTTPResponse response;
        Poco::Net::HTTPResponseBodyReader response_body(*connection, connection->receiveResponseHeaders(response));
        ASSERT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_OK);

        /// Read a part of the body and leave the rest of it in the socket.
        char first = 0;
        ASSERT_EQ(1, readBody(response_body, &first, 1));
        ASSERT_EQ(data[0], first);
    }

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reset]);

    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));
}

TEST_F(ConnectionPoolTest, PocoBodyApiHalfSentRequestIsNotPreserved)
{
    auto pool = getPool();
    auto metrics = pool->getMetrics();

    {
        auto connection = pool->getConnection(timeouts, nullptr);

        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_PUT, "/", "HTTP/1.1");
        request.setContentLength(10);
        /// Announce ten bytes of body and send fewer of them.
        Poco::Net::HTTPRequestBodyWriter request_body(*connection, connection->sendRequestHeaders(request));
        request_body.write("Hi", 2);
        request_body.finish();
    }

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reset]);

    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));
}

namespace
{

/// Records every throttling request so that a test can tell whether the transport consulted it.
class CountingThrottler : public DB::IThrottler
{
public:
    bool throttle(size_t amount, size_t) override
    {
        bytes += amount;
        return false;
    }

    bool isThrottling() const override { return false; }
    Int64 getAvailable() override { return std::numeric_limits<Int64>::max(); }
    UInt64 getMaxSpeed() const override { return 0; }
    UInt64 getMaxBurst() const override { return 0; }

    std::atomic<size_t> bytes{0};
};

}

/// IO scheduling hooks and the per-thread throttlers have to be installed before any socket I/O of
/// the exchange starts. `getConnection` hands out the full `Poco::Net::HTTPClientSession`, so that
/// has to hold for a caller of `sendRequestHeaders` that writes and reads the bodies with
/// `Poco::Net::HTTPRequestBodyWriter` and `Poco::Net::HTTPResponseBodyReader` as well - otherwise
/// such a caller would do its network I/O outside of the throttling.
TEST_F(ConnectionPoolTest, PocoBodyApiIsThrottled)
{
    auto pool = getPool();

    auto read_throttler = std::make_shared<CountingThrottler>();
    auto write_throttler = std::make_shared<CountingThrottler>();

    const auto data = String("Hello");

    {
        /// The throttlers live in the `ThreadStatus`, which a unit test does not have by default.
        /// Do not put a bare `ThreadStatus` on the stack: its destructor resets `current_thread` for good,
        /// and later tests in the same process would fail with `Thread status was not initialized`.
        DB::MainThreadStatus::getInstance();

        DB::CurrentThread::ReadThrottlingScope read_scope(read_throttler);
        DB::CurrentThread::WriteThrottlingScope write_scope(write_throttler);

        auto connection = pool->getConnection(timeouts, nullptr);

        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_PUT, "/", "HTTP/1.1");
        request.setContentLength(data.size());
        Poco::Net::HTTPRequestBodyWriter request_body(*connection, connection->sendRequestHeaders(request));
        request_body.write(data.data(), data.size());
        request_body.finish();

        Poco::Net::HTTPResponse response;
        Poco::Net::HTTPResponseBodyReader response_body(*connection, connection->receiveResponseHeaders(response));
        ASSERT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_OK);

        String result;
        result.resize(data.size());
        ASSERT_EQ(result.size(), readBody(response_body, result.data(), result.size()));
        ASSERT_EQ(data, result);
    }

    ASSERT_GT(write_throttler->bytes.load(), 0);
    ASSERT_GT(read_throttler->bytes.load(), 0);
}

/// A `PUT`, `POST` or `PATCH` with neither `Content-Length` nor chunked encoding carries a body
/// that is delimited by the end of the connection (`BodyEncoding::UntilEOF`). Writing its last byte
/// therefore does not end it - the server goes on waiting for more - so the request can never be
/// completed on a connection that is to be reused, and the pool has to drop that connection. None
/// of the callers in the server sends such a request, they all set one framing or the other, but
/// the transport must not promise reusability it cannot deliver: the next borrower would start its
/// request inside the body of this one.
TEST_F(ConnectionPoolTest, RequestBodyWithoutFramingIsNotPreserved)
{
    auto pool = getPool();
    auto metrics = pool->getMetrics();

    {
        auto connection = pool->getConnection(timeouts, nullptr);

        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_PUT, "/", "HTTP/1.1");
        auto request_body = DB::sendHTTPRequest(*connection, request);
        DB::writeString("Hello", *request_body);
        request_body->finalize();

        /// Everything the caller had was written, and the request is still not complete.
        ASSERT_FALSE(connection->isRequestBodyComplete());
    }

    /// No response is read here: the server cannot know that the body ended, which is the whole
    /// reason this connection is not reusable. The pool resets it.
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reset]);

    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));
}

/// A response with neither `Content-Length` nor chunked encoding carries a body that is delimited
/// by the end of the connection (`BodyEncoding::UntilEOF`): the server closes its side to end it.
/// Reading such a body to the end must not make the connection reusable - the pool only checks that
/// the socket is still open, and the next borrower would write its request into a connection the
/// server has already closed.
TEST_F(ConnectionPoolTest, ResponseBodyUntilEOFIsNotPreserved)
{
    Poco::Net::ServerSocket server_socket(Poco::Net::SocketAddress("127.0.0.1", 0));
    std::thread server_thread([&]
    {
        Poco::Net::StreamSocket socket = server_socket.acceptConnection();
        std::string request;
        char buf[1024];
        while (!request.contains("\r\n\r\n"))
        {
            const int n = socket.receiveBytes(buf, sizeof(buf));
            if (n <= 0)
                return;
            request.append(buf, n);
        }
        /// HTTP/1.1 without `Connection: close` is keep-alive, and the body has no framing.
        const std::string response = "HTTP/1.1 200 OK\r\n\r\nHello";
        socket.sendBytes(response.data(), static_cast<int>(response.size()));
        socket.shutdownSend();
    });
    SCOPE_EXIT({ server_thread.join(); });

    auto uri = Poco::URI("http://" + server_socket.address().toString());
    auto pool = DB::HTTPConnectionPools::instance().getPool(DB::HTTPConnectionGroupType::HTTP, uri, DB::ProxyConfiguration{});
    auto metrics = pool->getMetrics();

    {
        auto connection = pool->getConnection(timeouts, nullptr);

        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, "/", "HTTP/1.1");
        DB::sendHTTPRequest(*connection, request)->finalize();

        Poco::Net::HTTPResponse response;
        auto response_body = DB::receiveHTTPResponse(*connection, response);
        ASSERT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_OK);
        ASSERT_TRUE(response.getKeepAlive());

        String result;
        DB::readStringUntilEOF(result, *response_body);
        ASSERT_EQ("Hello", result);
        ASSERT_TRUE(response_body->isResponseComplete());
    }

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reset]);

    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));
}

TEST_F(ConnectionPoolTest, ReconnectedWhenConnectionIsHoldTooLong)
{
    auto ka = Poco::Timespan(1, 0); // 1 seconds
    timeouts.withHTTPKeepAliveTimeout(ka);
    startServerWithKeepAliveTimeout(ka);

    auto pool = getPool();
    auto metrics = pool->getMetrics();

    {
        auto connection = pool->getConnection(timeouts, nullptr);

        echoRequest("Hello", *connection);

        auto fake_ka = Poco::Timespan(30 * 1000 * 1000); // 30 seconds
        timeouts.withHTTPKeepAliveTimeout(fake_ka);
        DB::setTimeouts(*connection, timeouts); // new keep alive timeout has no effect

        wait_until([&] () { return getServer().currentConnections() == 0; });

        ASSERT_EQ(1, connection->connected());
        ASSERT_EQ(1, connection->getKeepAlive());
        ASSERT_EQ(1000, connection->getKeepAliveTimeout().totalMilliseconds());
        ASSERT_EQ(1, connection->isKeepAliveExpired(connection->getKeepAliveReliability()));

        echoRequest("Hello", *connection);
    }


    ASSERT_EQ(2, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(1, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(1, CurrentMetrics::get(metrics.stored_count));
}

TEST_F(ConnectionPoolTest, ReconnectedWhenConnectionIsNearlyExpired)
{
    auto ka = Poco::Timespan(1, 0); // 1 seconds
    timeouts.withHTTPKeepAliveTimeout(ka);

    auto pool = getPool();
    auto metrics = pool->getMetrics();

    {
        {
            auto connection = pool->getConnection(timeouts, nullptr);
            echoRequest("Hello", *connection);
        }

        sleepForMilliseconds(900);

        {
            auto connection = pool->getConnection(timeouts, nullptr);
            echoRequest("Hello", *connection);
        }
    }

    ASSERT_EQ(2, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(2, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(1, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(1, CurrentMetrics::get(metrics.stored_count));
}

TEST_F(ConnectionPoolTest, ServerOverwriteKeepAlive)
{
    auto ka = Poco::Timespan(30, 0); // 30 seconds
    timeouts.withHTTPKeepAliveTimeout(ka);

    auto pool = getPool();
    auto metrics = pool->getMetrics();

    {
        auto connection = pool->getConnection(timeouts, nullptr);
        echoRequest("Hello", *connection);
        ASSERT_EQ(30, timeouts.http_keep_alive_timeout.totalSeconds());
        ASSERT_EQ(30, connection->getKeepAliveTimeout().totalSeconds());
    }

    {
        setOverWriteKeepAlive(1, 10);
        auto connection = pool->getConnection(timeouts, nullptr);
        echoRequest("Hello", *connection);
        ASSERT_EQ(30, timeouts.http_keep_alive_timeout.totalSeconds());
        ASSERT_EQ(1, connection->getKeepAliveTimeout().totalSeconds());
    }

    {
        // server do not overwrite it in the following requests but client has to remember last agreed value
        setOverWriteKeepAlive(0, 0);
        auto connection = pool->getConnection(timeouts, nullptr);
        echoRequest("Hello", *connection);
        ASSERT_EQ(30, timeouts.http_keep_alive_timeout.totalSeconds());
        ASSERT_EQ(1, connection->getKeepAliveTimeout().totalSeconds());
    }

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(3, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(2, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(1, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(1, CurrentMetrics::get(metrics.stored_count));
}

TEST_F(ConnectionPoolTest, MaxRequests)
{
    auto ka = Poco::Timespan(30, 0); // 30 seconds
    timeouts.withHTTPKeepAliveTimeout(ka);
    auto max_requests = 5;
    timeouts.http_keep_alive_max_requests = max_requests;

    auto pool = getPool();
    auto metrics = pool->getMetrics();

    for (int i = 1; i <= max_requests - 1; ++i)
    {
        auto connection = pool->getConnection(timeouts, nullptr);
        echoRequest("Hello", *connection);
        ASSERT_EQ(30, connection->getKeepAliveTimeout().totalSeconds());
        ASSERT_EQ(max_requests, connection->getKeepAliveMaxRequests());
        ASSERT_EQ(i, connection->getKeepAliveRequest());
    }

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(max_requests-1, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(max_requests-2, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(1, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(1, CurrentMetrics::get(metrics.stored_count));

    {
        auto connection = pool->getConnection(timeouts, nullptr);
        echoRequest("Hello", *connection);
        ASSERT_EQ(30, connection->getKeepAliveTimeout().totalSeconds());
        ASSERT_EQ(max_requests, connection->getKeepAliveMaxRequests());
        ASSERT_EQ(max_requests, connection->getKeepAliveRequest());
    }

    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(max_requests-1, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(max_requests-1, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(1, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(0, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));
}


TEST_F(ConnectionPoolTest, ServerOverwriteMaxRequests)
{
    auto ka = Poco::Timespan(30, 0); // 30 seconds
    timeouts.withHTTPKeepAliveTimeout(ka);

    auto pool = getPool();
    auto metrics = pool->getMetrics();

    {
        auto connection = pool->getConnection(timeouts, nullptr);
        echoRequest("Hello", *connection);
        ASSERT_EQ(30, connection->getKeepAliveTimeout().totalSeconds());
        ASSERT_EQ(1000, connection->getKeepAliveMaxRequests());
        ASSERT_EQ(1, connection->getKeepAliveRequest());
    }

    auto max_requests = 3;
    setOverWriteKeepAlive(5, max_requests);

    for (int i = 2; i <= 10*max_requests; ++i)
    {
        auto connection = pool->getConnection(timeouts, nullptr);
        echoRequest("Hello", *connection);
        ASSERT_EQ(5, connection->getKeepAliveTimeout().totalSeconds());
        ASSERT_EQ(max_requests, connection->getKeepAliveMaxRequests());
        ASSERT_EQ(((i-1) % max_requests) + 1, connection->getKeepAliveRequest());
    }

    ASSERT_EQ(10, DB::CurrentThread::getProfileEvents()[metrics.created]);
    ASSERT_EQ(10*max_requests-10, DB::CurrentThread::getProfileEvents()[metrics.preserved]);
    ASSERT_EQ(10*max_requests-10, DB::CurrentThread::getProfileEvents()[metrics.reused]);
    ASSERT_EQ(0, DB::CurrentThread::getProfileEvents()[metrics.reset]);
    ASSERT_EQ(10, DB::CurrentThread::getProfileEvents()[metrics.expired]);

    ASSERT_EQ(0, CurrentMetrics::get(metrics.active_count));
    ASSERT_EQ(0, CurrentMetrics::get(metrics.stored_count));
}

namespace
{

template <typename ExpectedException>
void expectSocketErrorNamesAddress(int code)
{
    const std::string address = "10.255.255.1:9000";
    try
    {
        Poco::Net::SocketImpl::error(code, address);
        FAIL() << "No exception for error code " << code;
    }
    catch (const ExpectedException & e)
    {
        ASSERT_TRUE(e.displayText().contains(address)) << e.displayText();
        ASSERT_EQ(code, e.code());
    }
    catch (const Poco::Exception & e)
    {
        FAIL() << "Unexpected " << e.className() << " for error code " << code << ": " << e.displayText();
    }
}

}

TEST(SocketImplError, ResetAbortedAndTimeoutNameTheAddress)
{
    /// A deferred connect error reaches these rows with the dialled address; it must not be dropped.
    expectSocketErrorNamesAddress<Poco::Net::ConnectionResetException>(POCO_ECONNRESET);
    expectSocketErrorNamesAddress<Poco::Net::ConnectionAbortedException>(POCO_ECONNABORTED);
    expectSocketErrorNamesAddress<Poco::TimeoutException>(POCO_ETIMEDOUT);
}

TEST(HTTPClientSessionProxyTunnel, ReportsProxyInResolvedAddress)
{
    /// `proxyTunnel` (used by WebSocket) dials the proxy, so the proxy is what must be reported.
    Poco::Net::ServerSocket port_probe(Poco::Net::SocketAddress(Poco::Net::IPAddress("127.0.0.1"), 0));
    const auto dead_port = port_probe.address().port();
    port_probe.close();

    struct ExposedSession : public Poco::Net::HTTPClientSession
    {
        using Poco::Net::HTTPClientSession::HTTPClientSession;
        using Poco::Net::HTTPClientSession::proxyTunnel;
    };

    ExposedSession session("tunnel-target.invalid", 9999);
    Poco::Net::HTTPClientSession::ProxyConfig proxy_config;
    proxy_config.host = "127.0.0.1";
    proxy_config.port = dead_port;
    session.setProxyConfig(proxy_config);

    ASSERT_THROW(session.proxyTunnel(), Poco::Exception);
    ASSERT_EQ("127.0.0.1:" + std::to_string(dead_port), session.getResolvedAddress());
}

namespace
{

/// Accepts one connection on a local port, reads the request header and answers with fixed bytes.
struct OneResponseServer
{
    explicit OneResponseServer(std::string response_)
        : response(std::move(response_))
        , server(Poco::Net::SocketAddress("127.0.0.1", 0))
        , responder([this]
        {
            /// A client that fails before it connects must not leave the destructor waiting forever.
            if (!server.poll(Poco::Timespan(10, 0), Poco::Net::Socket::SELECT_READ))
                return;
            auto socket = server.acceptConnection();
            std::string request;
            char data[4096];
            while (!request.contains("\r\n\r\n"))
            {
                const int received = socket.receiveBytes(data, sizeof(data));
                if (received <= 0)
                    return;
                request.append(data, received);
            }
            socket.sendBytes(response.data(), static_cast<int>(response.size()));
        })
    {
    }

    ~OneResponseServer() { responder.join(); }

    [[nodiscard]] Poco::UInt16 port() const { return server.address().port(); }

    const std::string response;
    Poco::Net::ServerSocket server;
    std::thread responder;
};

}

TEST(HTTPClientSessionProxyTunnel, SkipsInterimResponses)
{
    /// The final answer of the proxy to `CONNECT` follows an interim `103`, and the error names it.
    OneResponseServer proxy("HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\n\r\n");

    struct ExposedSession : public Poco::Net::HTTPClientSession
    {
        using Poco::Net::HTTPClientSession::HTTPClientSession;
        using Poco::Net::HTTPClientSession::proxyTunnel;
    };

    ExposedSession session("tunnel-target.invalid", 9999);
    Poco::Net::HTTPClientSession::ProxyConfig proxy_config;
    proxy_config.host = "127.0.0.1";
    proxy_config.port = proxy.port();
    session.setProxyConfig(proxy_config);

    try
    {
        session.proxyTunnel();
        FAIL() << "Expected the proxy to refuse the tunnel";
    }
    catch (const Poco::Net::HTTPException & e)
    {
        ASSERT_TRUE(e.displayText().contains("Proxy Authentication Required")) << e.displayText();
    }
}

#if USE_SSL
TEST_F(ConnectionPoolTest, ProxyTunnelDialsTheCallerResolvedAddress)
{
    /// The proxy is named 127.0.0.1 but `connect` is handed 127.0.0.99: the tunnel must use
    /// the given record instead of resolving the name again.
    Poco::Net::ServerSocket port_probe(Poco::Net::SocketAddress(Poco::Net::IPAddress("127.0.0.1"), 0));
    const auto dead_port = port_probe.address().port();
    port_probe.close();

    struct ExposedSession : public Poco::Net::HTTPSClientSession
    {
        using Poco::Net::HTTPSClientSession::HTTPSClientSession;
        using Poco::Net::HTTPSClientSession::connect;
    };

    EphemeralCert cert;
    ExposedSession session("tunnel-target.invalid", 9999, cert.makeContext(Poco::Net::Context::CLIENT_USE));
    Poco::Net::HTTPClientSession::ProxyConfig proxy_config;
    proxy_config.host = "127.0.0.1";
    proxy_config.port = dead_port;
    session.setProxyConfig(proxy_config);

    try
    {
        session.connect(Poco::Net::SocketAddress("127.0.0.99", dead_port));
        FAIL() << "Expected the tunnel connect to fail";
    }
    catch (const Poco::Exception & e)
    {
        ASSERT_TRUE(e.displayText().contains("127.0.0.99")) << "The tunnel did not dial the given address: " << e.displayText();
    }
}
#endif

/// Not built under ASan, TSan or MSan: their runtimes replace `operator new`, so the query tracker has nothing to report.
#if USE_SSL && !defined(ADDRESS_SANITIZER) && !defined(THREAD_SANITIZER) && !defined(MEMORY_SANITIZER)
namespace
{

/// Serves the handler of the test over TLS. The client takes the self-signed certificate.
class TLSTestServer
{
public:
    explicit TLSTestServer(DB::HTTPRequestHandlerFactoryPtr factory)
        : socket(Poco::Net::SocketAddress("127.0.0.1", 0), 64, cert.makeContext(Poco::Net::Context::SERVER_USE))
        , server(std::move(factory), socket, makeParams())
    {
        /// The client uses the default context. Until the end of the test, this overrules the handler that comes with it.
        Poco::Net::SSLManager::instance().defaultClientContext();
        accept_certificate.emplace(/* handleErrorsOnServerSide = */ false);
        server.start();
    }

    /// The server waits for its connections when it stops.
    ~TLSTestServer() { DB::HTTPConnectionPools::instance().dropCache(); }

    [[nodiscard]] Poco::URI uri() const { return Poco::URI("https://127.0.0.1:" + std::to_string(socket.address().port())); }

private:
    static Poco::Net::HTTPServerParams::Ptr makeParams()
    {
        Poco::Net::HTTPServerParams::Ptr params = new Poco::Net::HTTPServerParams;
        params->setMaxKeepAliveRequests(2000);
        return params;
    }

    EphemeralCert cert;
    Poco::Net::SecureServerSocket socket;
    std::optional<Poco::Net::AcceptCertificateHandler> accept_certificate;
    DB::TestHTTPServer server;
};

/// A chunked request and a chunked response: the request body goes out with `sendNow`, and the chunk headers of the
/// response are read with `getCharRaw`.
void echoChunked(const String & data, HTTPSession & session)
{
    {
        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_POST, "/", "HTTP/1.1");
        request.setChunkedTransferEncoding(true);
        auto request_body = DB::sendHTTPRequest(session, request);
        DB::writeString(data, *request_body);
        request_body->finalize();
    }

    Poco::Net::HTTPResponse response;
    auto response_body = DB::receiveHTTPResponse(session, response);
    ASSERT_EQ(response.getStatus(), Poco::Net::HTTPResponse::HTTP_OK);
    ASSERT_TRUE(response.getChunkedTransferEncoding());
    String result;
    DB::readStringUntilEOF(result, *response_body);
    ASSERT_EQ(data, result);
}

/// Runs `work` in a thread of a query, and returns the memory the query is charged for after it. The query holds a
/// buffer all along, so that it can also be credited for memory it was not charged for.
Int64 queryMemoryAfter(const std::function<void()> & work)
{
    static constexpr Int64 held = 16 << 20;
    Int64 charged = 0;
    std::thread thread([&]
    {
        try
        {
            DB::ThreadStatus thread_status;
            auto group = std::make_shared<DB::ThreadGroup>(getContext().context, 0);
            DB::CurrentThread::attachToGroupIfDetached(group);
            std::vector<char> buffer(held, 'x');
            work();
            /// Flushes the memory the thread has not reported yet.
            DB::CurrentThread::detachFromGroupIfNotDetached();
            charged = group->memory_tracker.get() - held;
        }
        catch (...)
        {
            ADD_FAILURE() << DB::getCurrentExceptionMessage(true);
        }
    });
    thread.join();
    return charged;
}

constexpr Int64 query_memory_tolerance = 64 << 10;

}

/// A pooled connection is the server's: a query is not charged for one it opens, also when the pool destroys it later.
TEST_F(ConnectionPoolTest, MemoryOfExpiredTLSConnections)
{
    TLSTestServer server(std::make_shared<HTTPRequestHandlerFactory>(options));
    Int64 created = 0;
    Int64 reused = 0;

    const Int64 charged = queryMemoryAfter([&]
    {
        auto metrics = DB::HTTPConnectionPools::instance().getPool(DB::HTTPConnectionGroupType::HTTP, server.uri(), DB::ProxyConfiguration{})->getMetrics();
        const auto created_before = DB::CurrentThread::getProfileEvents()[metrics.created];
        const auto reused_before = DB::CurrentThread::getProfileEvents()[metrics.reused];
        for (size_t i = 0; i < 128; ++i)
        {
            {
                auto pool = DB::HTTPConnectionPools::instance().getPool(DB::HTTPConnectionGroupType::HTTP, server.uri(), DB::ProxyConfiguration{});
                auto connection = pool->getConnection(timeouts, nullptr);
                echoChunked("Hello", *connection);
            }
            /// As the pool does with a connection that has expired.
            DB::HTTPConnectionPools::instance().dropCache();
        }
        created = DB::CurrentThread::getProfileEvents()[metrics.created] - created_before;
        reused = DB::CurrentThread::getProfileEvents()[metrics.reused] - reused_before;
    });

    ASSERT_EQ(128, created);
    ASSERT_EQ(0, reused);
    ASSERT_LT(std::abs(charged), query_memory_tolerance) << "the query is charged " << charged << " bytes";
}

/// A connection that is not stored is destroyed in the thread of the query.
TEST_F(ConnectionPoolTest, MemoryOfDiscardedTLSConnections)
{
    TLSTestServer server(std::make_shared<HTTPRequestHandlerFactory>(options));
    DB::HTTPConnectionPools::Limits def_limits{};
    DB::HTTPConnectionPools::Limits no_store_limits{};
    no_store_limits.store_limit = 0;
    DB::HTTPConnectionPools::instance().setLimits(def_limits, def_limits, no_store_limits, def_limits);
    Int64 created = 0;
    Int64 preserved = 0;

    const Int64 charged = queryMemoryAfter([&]
    {
        auto pool = DB::HTTPConnectionPools::instance().getPool(DB::HTTPConnectionGroupType::HTTP, server.uri(), DB::ProxyConfiguration{});
        auto metrics = pool->getMetrics();
        const auto created_before = DB::CurrentThread::getProfileEvents()[metrics.created];
        const auto preserved_before = DB::CurrentThread::getProfileEvents()[metrics.preserved];
        for (size_t i = 0; i < 128; ++i)
        {
            auto connection = pool->getConnection(timeouts, nullptr);
            echoChunked("Hello", *connection);
        }
        created = DB::CurrentThread::getProfileEvents()[metrics.created] - created_before;
        preserved = DB::CurrentThread::getProfileEvents()[metrics.preserved] - preserved_before;
    });

    ASSERT_EQ(128, created);
    ASSERT_EQ(0, preserved);
    ASSERT_LT(std::abs(charged), query_memory_tolerance) << "the query is charged " << charged << " bytes";
}

/// Every request over a reused connection allocates into it: a response header, a read buffer for the new object.
/// The reason phrase is too long for the inline buffer of a string.
TEST_F(ConnectionPoolTest, MemoryOfReusedTLSConnection)
{
    RequestOptions long_reason;
    long_reason.reason = String(200, 'x');
    options->set(std::move(long_reason));
    TLSTestServer server(std::make_shared<HTTPRequestHandlerFactory>(options));
    Int64 created = 0;
    Int64 reused = 0;

    const Int64 charged = queryMemoryAfter([&]
    {
        auto pool = DB::HTTPConnectionPools::instance().getPool(DB::HTTPConnectionGroupType::HTTP, server.uri(), DB::ProxyConfiguration{});
        auto metrics = pool->getMetrics();
        const auto created_before = DB::CurrentThread::getProfileEvents()[metrics.created];
        const auto reused_before = DB::CurrentThread::getProfileEvents()[metrics.reused];
        for (size_t i = 0; i < 1000; ++i)
        {
            auto connection = pool->getConnection(timeouts, nullptr);
            echoChunked("Hello", *connection);
        }
        created = DB::CurrentThread::getProfileEvents()[metrics.created] - created_before;
        reused = DB::CurrentThread::getProfileEvents()[metrics.reused] - reused_before;
    });

    ASSERT_EQ(1, created);
    ASSERT_EQ(999, reused);
    ASSERT_LT(std::abs(charged), query_memory_tolerance) << "the query is charged " << charged << " bytes";
}
#endif
