#pragma once

#include <atomic>
#include <memory>
#include <Server/IServer.h>
#include <Server/TCPServerConnectionFactory.h>
#include <Core/PostgreSQLProtocol.h>
#include <Common/ProfileEvents.h>
#include "config.h"

namespace DB
{

class PostgreSQLHandlerFactory : public TCPServerConnectionFactory
{
private:
    IServer & server;
    LoggerPtr log;
    ProfileEvents::Event read_event;
    ProfileEvents::Event write_event;

#if USE_SSL
    std::string conf_name;

    bool ssl_enabled = true;
#else
    bool ssl_enabled = false;
#endif

    bool secure_required = false;

    /// If set, overrides the `default_session_user` server setting for this listener.
    std::optional<String> default_session_user;

    VectorWithMemoryTracking<std::shared_ptr<PostgreSQLProtocol::PGAuthentication::AuthenticationMethod>> auth_methods;

    Poco::Net::TCPServerConnection * createHandler(const Poco::Net::StreamSocket & socket, TCPServer & tcp_server, const String & forwarded_for);

public:
    explicit PostgreSQLHandlerFactory(
        IServer & server_,
        bool secure_required_,
#if USE_SSL
        const std::string & conf_name_,
#endif
        const ProfileEvents::Event & read_event_ = ProfileEvents::end(),
        const ProfileEvents::Event & write_event_ = ProfileEvents::end(),
        std::optional<String> default_session_user_ = {});

    Poco::Net::TCPServerConnection * createConnectionImpl(const Poco::Net::StreamSocket & socket, TCPServer & server) override;

    /// For an endpoint of the `protocols` section. Behind a `proxy1` layer, `stack_data` has the client address of the PROXY header.
    Poco::Net::TCPServerConnection * createConnectionImpl(const Poco::Net::StreamSocket & socket, TCPServer & server, TCPProtocolStackData & stack_data) override;
};
}
