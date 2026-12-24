#pragma once

#include <Poco/SharedPtr.h>
#include <Server/TCPProtocolStackData.h>
#include <Common/SignalHandlers.h>


namespace Poco
{
namespace Net
{
    class StreamSocket;
    class TCPServerConnection;
}
}

namespace DB
{

class TCPServer;

class TCPServerConnectionFactory
{
public:
    using Ptr = Poco::SharedPtr<TCPServerConnectionFactory>;

    virtual ~TCPServerConnectionFactory() = default;

    /// The server does not accept connections anymore, the existing ones may still be running. The factory must finish its own
    /// background work here, because the tables can be shut down before the factory is destroyed.
    /// It must not throw.
    virtual void onServerStop() {}

    Poco::Net::TCPServerConnection * createConnection(const Poco::Net::StreamSocket & socket, TCPServer & tcp_server)
    {
        /// Refuse connections as soon as server is crashed.
        if (isCrashed())
            return nullptr;
        return createConnectionImpl(socket, tcp_server);
    }

    Poco::Net::TCPServerConnection * createConnection(const Poco::Net::StreamSocket & socket, TCPServer & tcp_server, TCPProtocolStackData & stack_data)
    {
        if (isCrashed())
            return nullptr;
        return createConnectionImpl(socket, tcp_server, stack_data);
    }

    /// Creates the connection for an accepted socket of `tcp_server`.
    virtual Poco::Net::TCPServerConnection * createConnectionImpl(const Poco::Net::StreamSocket & socket, TCPServer & tcp_server) = 0;
    virtual Poco::Net::TCPServerConnection * createConnectionImpl(const Poco::Net::StreamSocket & socket, TCPServer & tcp_server, TCPProtocolStackData &/* stack_data */)
    {
        return createConnectionImpl(socket, tcp_server);
    }
};

}
