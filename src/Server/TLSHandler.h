#pragma once

#include <Poco/Net/TCPServerConnection.h>
#include <Server/TCPProtocolStackData.h>
#include <Poco/Util/LayeredConfiguration.h>

#include <Poco/Net/Context.h>
#include <Poco/Net/SecureStreamSocket.h>
#include <Poco/Net/SSLManager.h>

namespace DB
{

class TLSHandler : public Poco::Net::TCPServerConnection
{
    using SecureStreamSocket = Poco::Net::SecureStreamSocket;
    using SSLManager = Poco::Net::SSLManager;
    using Context = Poco::Net::Context;
    using StreamSocket = Poco::Net::StreamSocket;
    using LayeredConfiguration = Poco::Util::LayeredConfiguration;
public:
    explicit TLSHandler(const StreamSocket & socket, const LayeredConfiguration & config_, const std::string & prefix_, TCPProtocolStackData & stack_data_);

    void run() override;

private:
    Context::Params params;
    Context::Usage usage;
    int disabled_protocols = 0;
    bool extended_verification = false;
    bool prefer_server_ciphers = false;
    bool uses_server_certificate = false;
    std::string static_private_key_file;
    std::string static_certificate_file;
    const LayeredConfiguration & config;
    std::string prefix;
    TCPProtocolStackData & stack_data;
};


}
