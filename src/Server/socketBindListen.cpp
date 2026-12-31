#include <Server/socketBindListen.h>

#include <Core/ServerSettings.h>
#include <Common/makeSocketAddress.h>

namespace DB
{

namespace ServerSetting
{
    extern const ServerSettingsUInt32 listen_backlog;
    extern const ServerSettingsBool listen_reuse_port;
}

Poco::Net::SocketAddress socketBindListen(
    const ServerSettings & server_settings,
    Poco::Net::ServerSocket & socket,
    const std::string & host,
    UInt16 port,
    LoggerRawPtr log)
{
    auto address = makeSocketAddress(host, port, log);
#if defined(OS_WINDOWS)
    /// On Windows `SO_REUSEADDR` is not what it is on the other platforms. With it, a socket can be bound to an
    /// address that another socket already listens on, so a second server would start on the ports of the first
    /// one, and each of them would get some of the connections. And it is not needed there for what it is for on
    /// the other platforms: the address of a listening socket that was closed can be bound again at once.
    const bool reuse_address = false;
#else
    const bool reuse_address = true;
#endif
    socket.bind(address, reuse_address, /* reusePort= */ server_settings[ServerSetting::listen_reuse_port]);
    /// If caller requests any available port from the OS, discover it after binding.
    if (port == 0)
    {
        address = socket.address();
        LOG_DEBUG(log, "Requested any available port (port == 0), actual port is {:d}", address.port());
    }

    socket.listen(/* backlog= */ server_settings[ServerSetting::listen_backlog]);

    return address;
}

}
