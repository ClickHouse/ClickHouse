#include <Storages/Kafka/Clients/Protocol/Messages/Metadata.h>

namespace DB::Kafka::Protocol
{

namespace
{

/// `include_cluster_authorized_operations` in the request and
/// `cluster_authorized_operations` in the response exist only in v8-v10.
constexpr bool hasClusterAuthorizedOperations(Int16 version)
{
    return version >= 8 && version <= 10;
}

}

void MetadataRequest::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, min_version, max_version, "Metadata");
    const bool flex = flexible(version);
    w.writeNullableArr(topics, flex, [version, flex](Writer & wr, const MetadataRequestTopic & topic)
    {
        if (version >= 10)
        {
            wr.writeTopicID(topic.topic_id);
            wr.writeCompactNullableString(topic.name);
        }
        else
        {
            /// Below v10 the name is non-nullable (and there is no topic id).
            wr.writeStr(topic.name.value_or(""), flex);
        }
        wr.writeTags(flex);
    });
    w.writeBool(allow_auto_topic_creation);
    if (hasClusterAuthorizedOperations(version))
        w.writeBool(false); /// include_cluster_authorized_operations
    if (version >= 8)
        w.writeBool(include_topic_authorized_operations);
    w.writeTags(flex);
}

MetadataRequest MetadataRequest::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, min_version, max_version, "Metadata");
    const bool flex = flexible(version);
    MetadataRequest req;
    req.topics = r.readNullableArr<MetadataRequestTopic>(flex, [version, flex](Reader & rd)
    {
        MetadataRequestTopic topic;
        if (version >= 10)
        {
            topic.topic_id = rd.readTopicID();
            topic.name = rd.readCompactNullableString();
        }
        else
        {
            topic.name = rd.readStr(flex);
        }
        rd.readTags(flex);
        return topic;
    });
    req.allow_auto_topic_creation = r.readBool();
    if (hasClusterAuthorizedOperations(version))
        r.readBool(); /// include_cluster_authorized_operations
    if (version >= 8)
        req.include_topic_authorized_operations = r.readBool();
    r.readTags(flex);
    return req;
}

void MetadataResponse::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, MetadataRequest::min_version, MetadataRequest::max_version, "Metadata");
    const bool flex = MetadataRequest::flexible(version);
    w.writeInt32(throttle_time_ms);
    w.writeArr(brokers, flex, [flex](Writer & wr, const MetadataBroker & broker)
    {
        wr.writeInt32(broker.node_id);
        wr.writeStr(broker.host, flex);
        wr.writeInt32(broker.port);
        wr.writeNullableStr(broker.rack, flex);
        wr.writeTags(flex);
    });
    w.writeNullableStr(cluster_id, flex);
    w.writeInt32(controller_id);
    w.writeArr(topics, flex, [version, flex](Writer & wr, const MetadataTopic & topic)
    {
        wr.writeInt16(topic.error_code);
        if (version >= 12)
            wr.writeCompactNullableString(topic.name);
        else
            wr.writeStr(topic.name.value_or(""), flex);
        if (version >= 10)
            wr.writeTopicID(topic.topic_id);
        wr.writeBool(topic.is_internal);
        wr.writeArr(topic.partitions, flex, [version, flex](Writer & wp, const MetadataPartition & partition)
        {
            wp.writeInt16(partition.error_code);
            wp.writeInt32(partition.partition_index);
            wp.writeInt32(partition.leader_id);
            if (version >= 7)
                wp.writeInt32(partition.leader_epoch);
            auto write_node = [](Writer & wn, Int32 node) { wn.writeInt32(node); };
            wp.writeArr(partition.replica_nodes, flex, write_node);
            wp.writeArr(partition.isr_nodes, flex, write_node);
            if (version >= 5)
                wp.writeArr(partition.offline_replicas, flex, write_node);
            wp.writeTags(flex);
        });
        if (version >= 8)
            wr.writeInt32(topic.topic_authorized_operations);
        wr.writeTags(flex);
    });
    if (hasClusterAuthorizedOperations(version))
        w.writeInt32(INT32_MIN); /// cluster_authorized_operations
    w.writeTags(flex);
}

MetadataResponse MetadataResponse::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, MetadataRequest::min_version, MetadataRequest::max_version, "Metadata");
    const bool flex = MetadataRequest::flexible(version);
    MetadataResponse resp;
    resp.throttle_time_ms = r.readInt32();
    resp.brokers = r.readArr<MetadataBroker>(flex, [flex](Reader & rd)
    {
        MetadataBroker broker;
        broker.node_id = rd.readInt32();
        broker.host = rd.readStr(flex);
        broker.port = rd.readInt32();
        broker.rack = rd.readNullableStr(flex);
        rd.readTags(flex);
        return broker;
    });
    resp.cluster_id = r.readNullableStr(flex);
    resp.controller_id = r.readInt32();
    resp.topics = r.readArr<MetadataTopic>(flex, [version, flex](Reader & rd)
    {
        MetadataTopic topic;
        topic.error_code = rd.readInt16();
        if (version >= 12)
            topic.name = rd.readCompactNullableString();
        else
            topic.name = rd.readStr(flex);
        if (version >= 10)
            topic.topic_id = rd.readTopicID();
        topic.is_internal = rd.readBool();
        topic.partitions = rd.readArr<MetadataPartition>(flex, [version, flex](Reader & rp)
        {
            MetadataPartition partition;
            partition.error_code = rp.readInt16();
            partition.partition_index = rp.readInt32();
            partition.leader_id = rp.readInt32();
            /// -1 is what the protocol uses for "the leader epoch is unknown".
            partition.leader_epoch = version >= 7 ? rp.readInt32() : -1;
            auto read_node = [](Reader & rn) { return rn.readInt32(); };
            partition.replica_nodes = rp.readArr<Int32>(flex, read_node);
            partition.isr_nodes = rp.readArr<Int32>(flex, read_node);
            if (version >= 5)
                partition.offline_replicas = rp.readArr<Int32>(flex, read_node);
            rp.readTags(flex);
            return partition;
        });
        if (version >= 8)
            topic.topic_authorized_operations = rd.readInt32();
        rd.readTags(flex);
        return topic;
    });
    if (hasClusterAuthorizedOperations(version))
        r.readInt32(); /// cluster_authorized_operations
    r.readTags(flex);
    return resp;
}

}
