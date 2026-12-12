#include <Storages/Kafka/Clients/Protocol/Messages/OffsetCommit.h>

namespace DB::Kafka::Protocol
{

namespace
{

/// `retention_time_ms` exists only in v2-v4 (later versions always use the broker's retention).
constexpr bool hasRetentionTime(Int16 version)
{
    return version >= 2 && version <= 4;
}

}

void OffsetCommitRequest::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, min_version, max_version, "OffsetCommit");
    const bool flex = flexible(version);
    w.writeStr(group_id, flex);
    w.writeInt32(generation_id_or_member_epoch);
    w.writeStr(member_id, flex);
    if (version >= 7)
        w.writeNullableStr(group_instance_id, flex);
    if (hasRetentionTime(version))
        w.writeInt64(retention_time_ms);
    w.writeArr(topics, flex, [flex, version](Writer & wr, const OffsetCommitTopic & topic)
    {
        wr.writeStr(topic.name, flex);
        wr.writeArr(topic.partitions, flex, [flex, version](Writer & wp, const OffsetCommitPartition & partition)
        {
            wp.writeInt32(partition.partition_index);
            wp.writeInt64(partition.committed_offset);
            if (version >= 6)
                wp.writeInt32(partition.committed_leader_epoch);
            wp.writeNullableStr(partition.committed_metadata, flex);
            wp.writeTags(flex);
        });
        wr.writeTags(flex);
    });
    w.writeTags(flex);
}

OffsetCommitRequest OffsetCommitRequest::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, min_version, max_version, "OffsetCommit");
    const bool flex = flexible(version);
    OffsetCommitRequest req;
    req.group_id = r.readStr(flex);
    req.generation_id_or_member_epoch = r.readInt32();
    req.member_id = r.readStr(flex);
    if (version >= 7)
        req.group_instance_id = r.readNullableStr(flex);
    if (hasRetentionTime(version))
        req.retention_time_ms = r.readInt64();
    req.topics = r.readArr<OffsetCommitTopic>(flex, [flex, version](Reader & rd)
    {
        OffsetCommitTopic topic;
        topic.name = rd.readStr(flex);
        topic.partitions = rd.readArr<OffsetCommitPartition>(flex, [flex, version](Reader & rp)
        {
            OffsetCommitPartition partition;
            partition.partition_index = rp.readInt32();
            partition.committed_offset = rp.readInt64();
            if (version >= 6)
                partition.committed_leader_epoch = rp.readInt32();
            partition.committed_metadata = rp.readNullableStr(flex);
            rp.readTags(flex);
            return partition;
        });
        rd.readTags(flex);
        return topic;
    });
    r.readTags(flex);
    return req;
}

void OffsetCommitResponse::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, OffsetCommitRequest::min_version, OffsetCommitRequest::max_version, "OffsetCommit");
    const bool flex = OffsetCommitRequest::flexible(version);
    if (version >= 3)
        w.writeInt32(throttle_time_ms);
    w.writeArr(topics, flex, [flex](Writer & wr, const OffsetCommitTopicResponse & topic)
    {
        wr.writeStr(topic.name, flex);
        wr.writeArr(topic.partitions, flex, [flex](Writer & wp, const OffsetCommitPartitionResponse & partition)
        {
            wp.writeInt32(partition.partition_index);
            wp.writeInt16(partition.error_code);
            wp.writeTags(flex);
        });
        wr.writeTags(flex);
    });
    w.writeTags(flex);
}

OffsetCommitResponse OffsetCommitResponse::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, OffsetCommitRequest::min_version, OffsetCommitRequest::max_version, "OffsetCommit");
    const bool flex = OffsetCommitRequest::flexible(version);
    OffsetCommitResponse resp;
    if (version >= 3)
        resp.throttle_time_ms = r.readInt32();
    resp.topics = r.readArr<OffsetCommitTopicResponse>(flex, [flex](Reader & rd)
    {
        OffsetCommitTopicResponse topic;
        topic.name = rd.readStr(flex);
        topic.partitions = rd.readArr<OffsetCommitPartitionResponse>(flex, [flex](Reader & rp)
        {
            OffsetCommitPartitionResponse partition;
            partition.partition_index = rp.readInt32();
            partition.error_code = rp.readInt16();
            rp.readTags(flex);
            return partition;
        });
        rd.readTags(flex);
        return topic;
    });
    r.readTags(flex);
    return resp;
}

}
