#pragma once

#include <Storages/Kafka/Clients/Net/Transport.h>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <base/defines.h>

#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>

#include <memory>
#include <mutex>
#include <optional>
#include <vector>

namespace DB::Kafka::Net
{

/// Which of the addresses of a host name a connection attempt starts with.
///
/// A host name can have several addresses, and one of them can take the whole time of an attempt without
/// an answer: the packets are dropped on the way, or the broker accepts the connection and is hung. The
/// transports of a client share this object. An attempt starts with the address that worked the last time
/// (`TCPTransport::confirmPeer`), and otherwise with the address after the one that the last attempt
/// tried, so the attempts get to every address instead of repeating the first one.
class AddressRotation
{
public:
    /// The index of the address to start with, for an endpoint (`host:port`) that has `count` addresses now.
    [[nodiscard]] size_t getStart(const String & endpoint, size_t count) const;
    void setStart(const String & endpoint, size_t index);

private:
    mutable std::mutex mutex;
    UnorderedMapWithMemoryTracking<String, size_t> starts TSA_GUARDED_BY(mutex);
};

/// TCP transport over a non-blocking Poco::Net::StreamSocket.
///
/// Poco (and ClickHouse around it) provides socket lifecycle, connect, options
/// and address resolution (cached DB::DNSResolver). The waiting itself stays
/// a poll(2) over {socket fd, WakeupSource pipe} in deadline slices, so
/// Client::wakeup() interrupts blocked calls — the same raw-fd multiplexing
/// ClickHouse uses for cancellable reads (PacketReceiver,
/// RemoteQueryExecutorReadContext). The data path uses raw recv/send with an
/// explicit EINTR retry: Poco's non-blocking receiveBytes/sendBytes throw on
/// EINTR, which the query profiler signals would trigger spuriously.
class TCPTransport : public Transport
{
public:
    /// `wakeup` may be null (no interruption support, e.g. tests). `rotation` may be null: every attempt
    /// starts with the first address then.
    explicit TCPTransport(std::shared_ptr<const WakeupSource> wakeup, std::shared_ptr<AddressRotation> rotation = nullptr);

    void connect(const String & host, UInt16 port, const Deadline & deadline) override;
    void confirmPeer() override;
    size_t readSome(char * data, size_t size, const Deadline & deadline) override;
    void writeAll(std::string_view data, const Deadline & deadline) override;
    bool readable() override;
    void close() override;
    [[nodiscard]] bool isOpen() const override { return socket.impl()->initialized(); }
    [[nodiscard]] int getPollFD() const override { return isOpen() ? sockFd() : -1; }

protected:
    /// The addresses of a host name, from `DNSResolver`. The tests replace it: the resolution of a name that
    /// is not in the cache is a call of the system resolver, which nothing interrupts.
    virtual std::vector<Poco::Net::SocketAddress> resolve(const String & host, UInt16 port);

    /// Connects to the first of the addresses that accepts the connection, starting with the one that the
    /// rotation says. An address that refuses the connection is skipped at once; an address that does not
    /// answer takes the rest of the time, and the next attempt starts after it. `endpoint` names the
    /// addresses in the rotation and in the messages.
    void connectToAny(const std::vector<Poco::Net::SocketAddress> & addresses, const String & endpoint, const Deadline & deadline);

    /// Wait until the socket is ready for `events` (POLLIN/POLLOUT), the
    /// deadline expires (throws Timeout), or a wakeup arrives (throws Wakeup).
    /// `events` has the native type of pollfd::events.
    void waitReady(short events, const Deadline & deadline, const char * op); /// NOLINT(google-runtime-int)

    [[nodiscard]] int sockFd() const { return socket.impl()->sockfd(); }

    std::shared_ptr<const WakeupSource> wakeup_source;
    std::shared_ptr<AddressRotation> address_rotation;
    /// The endpoint and the index of the address that the socket is connected to, when the endpoint
    /// has several addresses.
    struct ConnectedAddress
    {
        String endpoint;
        size_t index = 0;
    };
    std::optional<ConnectedAddress> connected_address;
    /// TLSTransport swaps in a SecureStreamSocket after the TCP connect.
    Poco::Net::StreamSocket socket;
};

}
