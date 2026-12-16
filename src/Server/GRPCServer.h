#pragma once

#include "config.h"

#if USE_GRPC

#include "clickhouse_grpc.grpc.pb.h"
#include <Poco/Net/SocketAddress.h>
#include <base/types.h>
#include <Common/Logger.h>
#include <Server/IGRPCServer.h>

namespace Poco { class Logger; }

namespace grpc
{
class Server;
class ServerCompletionQueue;
}

namespace DB
{
class IServer;
class TCPServerThreadPool;

class GRPCServer : public IGRPCServer
{
public:
    GRPCServer(IServer & iserver_, const Poco::Net::SocketAddress & address_to_listen_, TCPServerThreadPool & thread_pool_);
    ~GRPCServer() override;

    /// Starts the server. A new thread will be created that waits for and accepts incoming connections.
    void start() override;

    /// Stops the server. No new connections will be accepted.
    void stop() override;

    /// Returns the port this server is listening to.
    [[nodiscard]] UInt16 portNumber() const override { return address_to_listen.port(); }

    /// Returns the number of currently handled connections.
    [[nodiscard]] size_t currentConnections() const override;

    /// Returns the number of current threads.
    [[nodiscard]] size_t currentThreads() const override;

    [[nodiscard]] size_t refusedConnections() const override;

private:
    using GRPCService = clickhouse::grpc::ClickHouse::AsyncService;
    class Runner;

    IServer & iserver;
    const Poco::Net::SocketAddress address_to_listen;
    TCPServerThreadPool & thread_pool;
    LoggerRawPtr log;
    GRPCService grpc_service;
    std::unique_ptr<grpc::Server> grpc_server;
    std::unique_ptr<grpc::ServerCompletionQueue> queue;
    std::unique_ptr<Runner> runner;
};
}
#endif
