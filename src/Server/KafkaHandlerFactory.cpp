#include <Server/KafkaHandlerFactory.h>

#if !defined(OS_WINDOWS)
#include <Access/Common/AccessFlags.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <Interpreters/Context.h>
#include <Interpreters/Session.h>
#include <Server/IServer.h>
#include <Server/KafkaBroker.h>
#include <Common/StringWithMemoryTracking.h>
#include <Server/KafkaMemory.h>
#include <Storages/Kafka/Clients/Protocol/Compression.h>
#include <Server/TCPServer.h>
#include <Poco/Net/TCPServerConnection.h>
#include <Poco/StringTokenizer.h>
#include <Poco/Util/LayeredConfiguration.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <Common/parseAddress.h>
#include <Common/logger_useful.h>

#include <algorithm>

namespace DB
{
namespace ErrorCodes
{
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int INCORRECT_DATA;
}

namespace
{
/// Requests and responses of all connections, each. Smaller requests are not counted.
constexpr size_t max_memory_bytes = 512 << 20;
constexpr size_t small_frame_bytes = 64 << 10;
/// Of one connection. Clients have 5 by default.
constexpr size_t max_requests_in_flight = 100;
constexpr std::chrono::milliseconds max_wait_for_memory{10000};
constexpr std::chrono::seconds max_wait_for_client{30};
/// The default of Kafka. Clients connect again when they need to.
constexpr double max_idle_seconds = 600;

class KafkaHandler final : public Poco::Net::TCPServerConnection
{
public:
    KafkaHandler(
        const Poco::Net::StreamSocket & socket_,
        TCPServer & tcp_,
        IServer & server_,
        const KafkaEndpoint & endpoint_,
        KafkaLog & log_,
        KafkaWriter & writer_,
        KafkaGroups * groups_,
        KafkaMemory & requests_,
        KafkaMemory & responses_)
        : TCPServerConnection(socket_)
        , tcp(tcp_)
        , server(server_)
        , endpoint(endpoint_)
        , log(log_)
        , writer(writer_)
        , groups(groups_)
        , requests(requests_)
        , responses(responses_)
    {
    }

    void run() override
    {
        try
        {
            Session session(server.context(), ClientInfo::Interface::TCP);
            session.authenticate(endpoint.user, "", socket().peerAddress());
            auto context = session.makeSessionContext();
            const auto address = socket().address();
            KafkaBroker broker{session, endpoint, address.host().toString(), address.port(), log, writer, groups, requests, responses};
            context->checkAccess(AccessType::SELECT, endpoint.table);
            validateKafkaTable(context, endpoint);
            log.start();
            /// Who stops in the middle of a request or a response must not keep its memory.
            socket().setReceiveTimeout(Poco::Timespan(max_wait_for_client.count(), 0));
            socket().setSendTimeout(Poco::Timespan(max_wait_for_client.count(), 0));
            ReadBufferFromPocoSocket in(socket());
            AutoCanceledWriteBuffer<WriteBufferFromPocoSocket> out(socket());
            Stopwatch idle;

            /// Clients send the next batches before the previous ones are confirmed. Start them all, so that they share inserts.
            /// The answers have to be in the order of the requests.
            DequeWithMemoryTracking<KafkaProduce> in_flight;
            const auto send = [&](const String & response)
            {
                out.write(response.data(), response.size());
                idle.restart();
            };
            const auto finish_first = [&]
            {
                send(in_flight.front().finish());
                in_flight.pop_front();
            };
            const auto finish_ready = [&]
            {
                while (!in_flight.empty() && in_flight.front().isReady())
                    finish_first();
                out.next();
            };
            const auto finish_all = [&]
            {
                while (!in_flight.empty())
                    finish_first();
                out.next();
            };

            while (tcp.isOpen())
            {
                if (!in_flight.empty())
                {
                    finish_ready();
                    if (in_flight.size() >= max_requests_in_flight || (!in_flight.empty() && !in.available() && !in.poll(0)))
                    {
                        /// Others that share its insert are ready too then.
                        finish_first();
                        finish_ready();
                        continue;
                    }
                }
                if (in_flight.empty() && !in.available() && !in.poll(1'000'000))
                {
                    if (idle.elapsedSeconds() > max_idle_seconds)
                        break;
                    continue;
                }
                if (in.eof())
                    break;

                Int32 size;
                readBinaryBigEndian(size, in);
                if (size < 8 || size > (8 << 20))
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid Kafka frame size {}", size);
                /// The announced size, before any of it has arrived.
                std::optional<KafkaMemory::Lease> lease;
                if (!in_flight.empty())
                {
                    if (auto reserved = requests.tryReserve(size))
                        lease.emplace(std::move(*reserved));
                    else
                        finish_all();
                }
                if (!lease && static_cast<size_t>(size) > small_frame_bytes)
                    lease.emplace(requests.reserve(size, max_wait_for_memory));
                StringWithMemoryTracking frame(size, '\0');
                in.readStrict(frame.data(), frame.size());
                if (KafkaBroker::isProduce(frame))
                {
                    in_flight.emplace_back(broker, std::move(frame), std::move(lease));
                    continue;
                }
                finish_all();
                send(broker.handle(frame));
                out.next();
                broker.response_memory.reset();
            }
            finish_all();
            out.finalize();
        }
        catch (...)
        {
            tryLogCurrentException("KafkaHandler");
        }
    }

private:
    TCPServer & tcp;
    IServer & server;
    const KafkaEndpoint & endpoint;
    KafkaLog & log;
    KafkaWriter & writer;
    KafkaGroups * groups;
    KafkaMemory & requests;
    KafkaMemory & responses;
};

class KafkaHandlerFactory final : public TCPServerConnectionFactory
{
public:
    KafkaHandlerFactory(IServer & server_, KafkaEndpoint endpoint_, size_t max_connections_)
        : server(server_)
        , max_connections(max_connections_)
        , endpoint(std::move(endpoint_))
        , log(server.context(), endpoint)
        , writer(server.context(), log, endpoint)
        , listener(endpoint.brokers.empty() ? nullptr : KafkaGroups::listen(server.context(), endpoint))
        , groups(listener ? listener->groups : nullptr)
    {
    }

    Poco::Net::TCPServerConnection * createConnectionImpl(const Poco::Net::StreamSocket & socket, TCPServer & tcp) override
    {
        /// Consumers stay connected, and the threads are shared with the other interfaces.
        if (tcp.currentThreads() > max_connections)
        {
            LOG_WARNING(getLogger("KafkaHandler"), "Refusing connection from {}: there are already {}", socket.peerAddress().toString(), max_connections);
            return nullptr;
        }
        return new KafkaHandler(socket, tcp, server, endpoint, log, writer, groups.get(), requests, responses);
    }

    void onServerStop() override
    {
        listener.reset();
        writer.stop();
        log.stop();
    }

private:
    IServer & server;
    const size_t max_connections;
    KafkaEndpoint endpoint;
    KafkaLog log;
    KafkaWriter writer;
    std::shared_ptr<KafkaGroups::Listener> listener;
    const std::shared_ptr<KafkaGroups> groups;
    KafkaMemory requests{max_memory_bytes};
    KafkaMemory responses{max_memory_bytes};
};
}

static Kafka::Protocol::CompressionType parseCompression(const String & name)
{
    using enum Kafka::Protocol::CompressionType;
    for (const auto type : {None, Gzip, Snappy, Lz4, Zstd})
        if (name == Kafka::Protocol::compressionTypeName(type) && Kafka::Protocol::compressionSupported(type))
            return type;
    throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Kafka compression '{}' is not one of none, gzip, snappy, lz4 and zstd", name);
}

TCPServerConnectionFactory::Ptr createKafkaHandlerFactory(IServer & server, const String & path, const std::optional<String> & user)
{
    const auto & config = server.config();
    const auto partitions = config.getInt(path + ".partitions");
    Poco::StringTokenizer topics(
        config.getString(path + ".topics"), ",", Poco::StringTokenizer::TOK_TRIM | Poco::StringTokenizer::TOK_IGNORE_EMPTY);
    if (!user || user->empty() || topics.count() == 0 || partitions < 1 || partitions > (1 << 20))
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Kafka requires default_session_user, topics and 1 to 1048576 partitions");
    StorageID table(config.getString(path + ".database"), config.getString(path + ".table"));

    /// For example `1@first.example.com:9092,2@second.example.com:9092`.
    const Int32 broker_id = config.getInt(path + ".broker_id", 1);
    VectorWithMemoryTracking<KafkaBrokerAddress> brokers;
    const Poco::StringTokenizer addresses(
        config.getString(path + ".brokers", ""), ",", Poco::StringTokenizer::TOK_TRIM | Poco::StringTokenizer::TOK_IGNORE_EMPTY);
    for (const auto & address : addresses)
    {
        const auto at = address.find('@');
        if (at == String::npos)
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Kafka broker '{}' must have the form id@host:port", address);
        const auto [host, port] = parseAddress(address.substr(at + 1), 0);
        brokers.push_back({parse<Int32>(address.substr(0, at)), host, port});
        for (size_t i = 0; i + 1 < brokers.size(); ++i)
            if (brokers[i].id == brokers.back().id)
                throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Kafka broker id {} is used twice", brokers.back().id);
    }
    /// A producer that was idle for longer starts over with a new id, and can repeat its last batches then.
    const std::chrono::seconds producer_expiration(config.getUInt(path + ".producer_expiration_seconds", 7 * 24 * 3600));
    const std::chrono::seconds offset_expiration(config.getUInt(path + ".offset_expiration_seconds", 7 * 24 * 3600));
    const auto max_connections = config.getUInt(path + ".max_connections", 1024);
    if (!max_connections)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Kafka max_connections must not be 0");
    if (!brokers.empty() && !std::ranges::contains(brokers, broker_id, &KafkaBrokerAddress::id))
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Kafka broker_id {} is not among the brokers", broker_id);
    return new KafkaHandlerFactory(
        server,
        {*user, std::move(table), {topics.begin(), topics.end()}, partitions, broker_id, std::move(brokers), producer_expiration, offset_expiration, parseCompression(config.getString(path + ".compression", "none"))},
        max_connections);
}
}
#endif
