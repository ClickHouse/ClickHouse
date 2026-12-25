#pragma once

#include <Storages/NATS/INATSConsumer.h>

#include <chrono>

namespace DB
{

/// JetStream: pulls messages of an existing durable pull consumer with the requests of the JetStream API,
/// and acknowledges them after they are inserted. One pull request is outstanding at a time, while the consumer
/// is read from, and while it is idle and has nothing buffered (see `StorageNATS::maintainIdleConsumers`), so that
/// at most one batch is delivered to a consumer that nobody reads.
class NATSJetStreamConsumer : public INATSConsumer
{
public:
    NATSJetStreamConsumer(
        const NATSConfiguration & configuration,
        String stream_name_,
        String consumer_name_,
        const std::vector<String> & subjects,
        const String & subscribe_queue_name,
        LoggerPtr log,
        const std::atomic<bool> & stopped);

    [[nodiscard]] bool needsAck() const override { return true; }

protected:
    void subscribeImpl() override;
    void unsubscribeImpl() override;
    std::optional<NATSClient::Message> receiveImpl(UInt64 timeout_ms) override;
    std::optional<NATSClient::Message> acceptMessage(NATSClient::Message message) override;
    void drainBeforeUnsubscribe(std::vector<String> & replies, std::vector<String> & empty_replies) override;
    void keepReceivingWhileIdle() override;

private:
    void requestPull();
    /// Whether a new pull request can be sent: none is waiting on the server, and the last refusal is long enough ago.
    bool canRequestPull();

    const String stream_name;
    const String consumer_name;

    String inbox;
    UInt64 sid = 0;

    /// Bounded by the limits of the durable consumer, which rejects larger pull requests.
    size_t pull_batch = 0;
    std::chrono::nanoseconds pull_expires{0};

    bool pull_outstanding = false;
    /// The server refused the last pull request.
    bool pull_refused = false;
    /// After a refusal (e.g. the consumer or the stream is gone), the next pull request is sent not before this time.
    std::chrono::steady_clock::time_point pull_retry_after;
    /// The server refused pull requests for good (e.g. the consumer was deleted): reading fails with it until subscribing again.
    String permanent_pull_error;
    size_t pull_remaining = 0;
    std::chrono::steady_clock::time_point pull_expires_at;
};

}
