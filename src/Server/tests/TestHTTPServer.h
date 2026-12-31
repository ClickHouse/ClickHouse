#pragma once

#include <IO/ReadHelpers.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <Server/HTTP/HTTPContext.h>
#include <Server/HTTP/HTTPRequestHandlerFactory.h>
#include <Server/HTTP/HTTPServerConnection.h>
#include <Server/TCPServer.h>
#include <Server/TCPServerConnectionFactory.h>

#include <Poco/Net/HTTPServerParams.h>
#include <Poco/Net/ServerSocket.h>

#include <atomic>
#include <string_view>


namespace DB
{

/// Serves `HTTPRequestHandlerFactory` handlers with `HTTPServerConnection` on a `TCPServer`, for unit tests.
/// It is the HTTP server of ClickHouse without its configuration: `params` say whether and for how long
/// a connection is kept between the requests, and how long a request may take.
class TestHTTPServer
{
public:
    TestHTTPServer(
        HTTPRequestHandlerFactoryPtr factory,
        const Poco::Net::ServerSocket & socket_,
        Poco::Net::HTTPServerParams::Ptr params = new Poco::Net::HTTPServerParams)
        : server_socket(socket_)
        , thread_pool(params->getMaxThreads() > 0 ? params->getMaxThreads() : 16)
        , server(new ConnectionFactory(*this, params, std::move(factory)), thread_pool, server_socket, params)
    {
    }

    TestHTTPServer(
        HTTPRequestHandlerFactoryPtr factory,
        UInt16 port,
        Poco::Net::HTTPServerParams::Ptr params = new Poco::Net::HTTPServerParams)
        : TestHTTPServer(std::move(factory), Poco::Net::ServerSocket(port), params)
    {
    }

    ~TestHTTPServer() { stop(); }

    void start() { server.start(); }

    /// Stops accepting and waits until every connection has finished: the connections reference the server.
    void stop()
    {
        server.stop();
        thread_pool.wait();
    }

    const Poco::Net::ServerSocket & socket() const { return server_socket; }

    /// Connections being served.
    size_t currentConnections() const { return current_connections; }

    /// Connections served so far.
    size_t totalConnections() const { return total_connections; }

private:
    /// The limits of a request header are the defaults of the server. The timeouts of a connection are the one of `params`,
    /// and the header of a request has no timeout of its own.
    class Context : public IHTTPContext
    {
    public:
        explicit Context(Poco::Timespan timeout_) : timeout(timeout_) {}

        [[nodiscard]] uint64_t getMaxHstsAge() const override { return 0; }
        [[nodiscard]] uint64_t getMaxUriSize() const override { return 1048576; }
        [[nodiscard]] uint64_t getMaxFields() const override { return 1000000; }
        [[nodiscard]] uint64_t getMaxFieldNameSize() const override { return 131072; }
        [[nodiscard]] uint64_t getMaxFieldValueSize() const override { return 131072; }
        [[nodiscard]] uint64_t getMaxRequestHeaderSize() const override { return 10485760; }
        [[nodiscard]] Poco::Timespan getHeadersReadTimeout() const override { return Poco::Timespan(0); }
        [[nodiscard]] Poco::Timespan getReceiveTimeout() const override { return timeout; }
        [[nodiscard]] Poco::Timespan getSendTimeout() const override { return timeout; }

    private:
        const Poco::Timespan timeout;
    };

    /// The connection of the server, counted from its creation until it is destroyed (after its socket is closed).
    class Connection : public HTTPServerConnection
    {
    public:
        Connection(
            TestHTTPServer & owner_,
            HTTPContextPtr context,
            TCPServer & tcp_server,
            const Poco::Net::StreamSocket & socket,
            Poco::Net::HTTPServerParams::Ptr params,
            HTTPRequestHandlerFactoryPtr factory)
            : HTTPServerConnection(std::move(context), tcp_server, socket, params, std::move(factory))
            , owner(owner_)
        {
            ++owner.total_connections;
            ++owner.current_connections;
        }

        ~Connection() override { --owner.current_connections; }

    private:
        TestHTTPServer & owner;
    };

    class ConnectionFactory : public TCPServerConnectionFactory
    {
    public:
        ConnectionFactory(TestHTTPServer & owner_, Poco::Net::HTTPServerParams::Ptr params_, HTTPRequestHandlerFactoryPtr factory_)
            : owner(owner_)
            , context(std::make_shared<Context>(params_->getTimeout()))
            , params(params_)
            , factory(std::move(factory_))
        {
        }

        Poco::Net::TCPServerConnection * createConnectionImpl(const Poco::Net::StreamSocket & socket, TCPServer & tcp_server) override
        {
            return new Connection(owner, context, tcp_server, socket, params, factory);
        }

    private:
        TestHTTPServer & owner;
        HTTPContextPtr context;
        Poco::Net::HTTPServerParams::Ptr params;
        HTTPRequestHandlerFactoryPtr factory;
    };

    Poco::Net::ServerSocket server_socket;
    std::atomic<size_t> current_connections = 0;
    std::atomic<size_t> total_connections = 0;
    TCPServerThreadPool thread_pool;
    /// Declared after the pool it uses.
    TCPServer server;
};

/// The body of a request, read to its end. A connection is kept for the next request only if the handler
/// has read the body before it sends the response, see `HTTPServerResponse::allowKeepAliveIFFRequestIsFullyRead`.
inline String readRequestBody(HTTPServerRequest & request)
{
    String body;
    readStringUntilEOF(body, *request.getStream());
    return body;
}

/// Sends the header of a response with the status and the fields that are set in it, and `body` after it.
/// The framing of the body is the one that the header says: without `Content-Length` and without chunked
/// transfer encoding, the body ends with the connection.
inline void sendResponse(HTTPServerResponse & response, std::string_view body = {})
{
    auto out = response.send();
    out->write(body.data(), body.size());
    out->finalize();
}

/// Sends the header of a response that has no body, such as `204 No Content`, and keeps the connection
/// for the next request, as other servers do: `HTTPServerResponse::send` closes it after such a response.
inline void sendResponseWithoutBody(HTTPServerResponse & response)
{
    WriteBufferFromPocoSocket out(response.getSocket());
    response.writeStatus(out);
    response.writeHeaders(out);
    out.finalize();
}

}
