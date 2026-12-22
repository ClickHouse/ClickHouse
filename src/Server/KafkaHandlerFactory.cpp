#include <Server/KafkaHandlerFactory.h>

#if !defined(OS_WINDOWS)
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <Interpreters/Context.h>
#include <Interpreters/Session.h>
#include <Server/IServer.h>
#include <Server/KafkaBroker.h>
#include <Server/TCPServer.h>
#include <Poco/Net/TCPServerConnection.h>
#include <Poco/StringTokenizer.h>
#include <Poco/Util/LayeredConfiguration.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int INVALID_CONFIG_PARAMETER;
    extern const int INCORRECT_DATA;
}

namespace
{
class KafkaHandler final : public Poco::Net::TCPServerConnection
{
public:
    KafkaHandler(const Poco::Net::StreamSocket & socket_, TCPServer & tcp_, IServer & server_, const KafkaEndpoint & endpoint_)
        : TCPServerConnection(socket_)
        , tcp(tcp_)
        , server(server_)
        , endpoint(endpoint_)
    {
    }

    void run() override
    {
        try
        {
            Session session(server.context(), ClientInfo::Interface::TCP);
            session.authenticate(endpoint.user, "", socket().peerAddress());
            auto context = session.makeSessionContext();
            context->setSetting("enable_streaming_queries", Field(UInt64{1}));
            context->setSetting("enable_parallel_replicas", Field(UInt64{0}));
            context->setSetting("use_query_cache", Field(UInt64{0}));
            const auto address = socket().address();
            KafkaBroker broker{session, endpoint, address.host().toString(), address.port()};
            broker.validateTable();
            ReadBufferFromPocoSocket in(socket());
            AutoCanceledWriteBuffer<WriteBufferFromPocoSocket> out(socket());
            while (tcp.isOpen())
            {
                if (!in.available() && !in.poll(1'000'000))
                    continue;
                if (in.eof())
                    break;

                Int32 size;
                readBinaryBigEndian(size, in);
                if (size < 8 || size > (8 << 20))
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid Kafka frame size {}", size);
                String frame(size, '\0');
                in.readStrict(frame.data(), frame.size());
                Int32 wait_ms = 0;
                auto response = broker.handle(frame, wait_ms);
                if (response.empty())
                    continue;

                if (wait_ms > 0 && !in.available())
                    in.poll(wait_ms * 1000);
                out.write(response.data(), response.size());
                out.next();
            }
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
};

class KafkaHandlerFactory final : public TCPServerConnectionFactory
{
public:
    KafkaHandlerFactory(IServer & server_, KafkaEndpoint endpoint_)
        : server(server_)
        , endpoint(std::move(endpoint_))
    {
    }

    Poco::Net::TCPServerConnection * createConnectionImpl(const Poco::Net::StreamSocket & socket, TCPServer & tcp) override
    {
        return new KafkaHandler(socket, tcp, server, endpoint);
    }

private:
    IServer & server;
    KafkaEndpoint endpoint;
};
}

TCPServerConnectionFactory::Ptr createKafkaHandlerFactory(IServer & server, const String & path, const std::optional<String> & user)
{
    const auto & config = server.config();
    const auto partitions = config.getInt(path + ".partitions");
    Poco::StringTokenizer topics(
        config.getString(path + ".topics"), ",", Poco::StringTokenizer::TOK_TRIM | Poco::StringTokenizer::TOK_IGNORE_EMPTY);
    if (!user || user->empty() || topics.count() == 0 || partitions < 1 || partitions > 1024)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Kafka requires default_session_user, topics and 1 to 1024 partitions");
    StorageID table(config.getString(path + ".database"), config.getString(path + ".table"));
    return new KafkaHandlerFactory(server, {*user, std::move(table), {topics.begin(), topics.end()}, partitions});
}
}
#endif
