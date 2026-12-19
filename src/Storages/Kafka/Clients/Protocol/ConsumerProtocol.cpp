#include <Storages/Kafka/Clients/Protocol/ConsumerProtocol.h>

#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <algorithm>

namespace DB::Kafka::Protocol
{

Bytes ConsumerSubscription::encode() const
{
    Writer w;
    w.writeInt16(0);
    w.writeArray(topics, [](Writer & wt, const String & topic) { wt.writeString(topic); });
    w.writeNullableBytes(std::nullopt);
    return w.take();
}

ConsumerSubscription ConsumerSubscription::decode(std::string_view data)
{
    Reader r(data);
    const Int16 version = r.readInt16();
    if (version < 0)
        throwProtocol(fmt::format("Consumer subscription has a negative version {}", version));
    ConsumerSubscription subscription;
    subscription.topics = r.readArray<String>([](Reader & rt) { return rt.readString(); });
    /// The rest (user data, owned partitions, generation, rack) is not needed by the eager assignors.
    return subscription;
}

Bytes ConsumerAssignment::encode() const
{
    Writer w;
    w.writeInt16(0);
    w.writeInt32(static_cast<Int32>(partitions.size()));
    for (const auto & [topic, topic_partitions] : partitions)
    {
        w.writeString(topic);
        w.writeArray(topic_partitions, [](Writer & wp, Int32 partition) { wp.writeInt32(partition); });
    }
    w.writeNullableBytes(std::nullopt);
    return w.take();
}

ConsumerAssignment ConsumerAssignment::decode(std::string_view data)
{
    ConsumerAssignment assignment;
    if (data.empty())
        return assignment;

    Reader r(data);
    const Int16 version = r.readInt16();
    if (version < 0)
        throwProtocol(fmt::format("Consumer assignment has a negative version {}", version));

    struct TopicPartitions
    {
        String topic;
        VectorWithMemoryTracking<Int32> partitions;
    };
    auto topics = r.readArray<TopicPartitions>([](Reader & rt)
    {
        TopicPartitions res;
        res.topic = rt.readString();
        res.partitions = rt.readArray<Int32>([](Reader & rp) { return rp.readInt32(); });
        return res;
    });
    for (auto & [topic, topic_partitions] : topics)
    {
        auto & dst = assignment.partitions[topic];
        dst.insert(dst.end(), topic_partitions.begin(), topic_partitions.end());
    }
    for (auto & [topic, topic_partitions] : assignment.partitions)
    {
        std::sort(topic_partitions.begin(), topic_partitions.end());
        topic_partitions.erase(std::unique(topic_partitions.begin(), topic_partitions.end()), topic_partitions.end());
    }
    return assignment;
}

}
