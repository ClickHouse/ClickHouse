#pragma once

#include <Server/Kafka/KafkaProtocol.h>
#include <Server/Kafka/KafkaTopics.h>

#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <Poco/Net/TCPServerConnection.h>

#include <chrono>
#include <memory>
#include <unordered_set>


namespace CurrentMetrics
{
    extern const Metric KafkaConnection;
}

namespace DB
{

class IServer;
class Session;
class TCPServer;
class ReadBufferFromPocoSocket;
class WriteBufferFromPocoSocket;

/** A server of the Kafka protocol, which makes the MergeTree tables available as Kafka topics,
  * see `KafkaTopics.h`. The requests of a connection are processed one by one, as in Kafka.
  */
class KafkaHandler : public Poco::Net::TCPServerConnection
{
public:
    KafkaHandler(
        const Poco::Net::StreamSocket & socket_,
        IServer & server_,
        TCPServer & tcp_server_,
        const KafkaBroker::BrokerSettings & settings_,
        bool secure_,
        UInt64 connection_id_,
        const ProfileEvents::Event & read_event_,
        const ProfileEvents::Event & write_event_);

    ~KafkaHandler() override;

    void run() override;

private:
    struct RequestHeader
    {
        KafkaBroker::ApiKey api_key{};
        Int16 api_version = 0;
        Int32 correlation_id = 0;
        String client_id;
    };

    /// Returns false if the connection has to be closed.
    bool processRequest(const String & request);
    void processSaslToken(const String & token);

    void authenticate(const String & user, const String & password);
    void authenticateDefaultUserIfNeeded();
    ContextMutablePtr makeQueryContext();
    [[nodiscard]] bool isCancelled() const;

    /// Reads `size` bytes of a request into `to`, they have to arrive before the deadline. Returns false if the server is shutting down.
    bool readRequestBytes(String & to, size_t size, std::chrono::steady_clock::time_point deadline);

    /// Whether the user may see the consumer groups, or, with `write`, be a member of a group and change it.
    [[nodiscard]] bool isGroupAccessGranted(bool write) const;

    /// The groups of `group_ids` whose state the user may see. If a row policy restricts the user on the table
    /// of committed offsets, these are only the groups with committed offsets visible to the user.
    [[nodiscard]] std::unordered_set<String> visibleGroups(const std::vector<String> & group_ids);

    String advertisedHost();
    Int32 advertisedPort();

    void apiVersions(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void metadata(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    bool produce(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void fetch(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void listOffsets(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void findCoordinator(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void joinGroup(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void syncGroup(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void heartbeat(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void leaveGroup(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void offsetCommit(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void offsetFetch(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void listGroups(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void describeGroups(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void initProducerId(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void createTopics(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void deleteTopics(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    void saslHandshake(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);
    bool saslAuthenticate(const RequestHeader & header, KafkaBroker::Reader & in, KafkaBroker::Writer & out);

    IServer & server;
    TCPServer & tcp_server;
    const KafkaBroker::BrokerSettings settings;
    /// The connection is to `kafka_port_secure`, over TLS.
    const bool secure;
    const UInt64 connection_id;
    LoggerPtr log = getLogger("KafkaHandler");

    std::unique_ptr<Session> session;
    bool authenticated = false;
    /// After a SaslHandshake of version 0, the SASL token is sent without a Kafka request header.
    bool expect_raw_sasl_token = false;
    bool sasl_handshake_done = false;

    std::shared_ptr<ReadBufferFromPocoSocket> in;
    std::shared_ptr<WriteBufferFromPocoSocket> out;

    ProfileEvents::Event read_event;
    ProfileEvents::Event write_event;

    CurrentMetrics::Increment metric_increment{CurrentMetrics::KafkaConnection};
};

}
