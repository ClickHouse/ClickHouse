#include <Storages/Kafka/Clients/Protocol/Messages/OffsetFetch.h>

namespace DB::Kafka::Protocol
{

namespace
{

void encodeTopic(Writer & w, const OffsetFetchTopic & topic, bool flex)
{
    w.writeStr(topic.name, flex);
    w.writeArr(topic.partition_indexes, flex, [](Writer & wp, Int32 p) { wp.writeInt32(p); });
    w.writeTags(flex);
}

void encodeTopics(Writer & w, const std::optional<VectorWithMemoryTracking<OffsetFetchTopic>> & topics, Int16 version)
{
    const bool flex = OffsetFetchRequest::flexible(version);
    /// A null array ("all topics of the group") can be expressed from v2 on.
    if (!topics && version < 2)
        throw Exception(ErrorKind::Protocol, "OffsetFetch v{} cannot request all the topics of a group", version);
    w.writeNullableArr(topics, flex, [flex](Writer & wt, const OffsetFetchTopic & topic) { encodeTopic(wt, topic, flex); });
}

std::optional<VectorWithMemoryTracking<OffsetFetchTopic>> decodeTopics(Reader & r, Int16 version)
{
    const bool flex = OffsetFetchRequest::flexible(version);
    auto topics = r.readNullableArr<OffsetFetchTopic>(flex, [flex](Reader & rt)
    {
        OffsetFetchTopic topic;
        topic.name = rt.readStr(flex);
        topic.partition_indexes = rt.readArr<Int32>(flex, [](Reader & rp) { return rp.readInt32(); });
        rt.readTags(flex);
        return topic;
    });
    if (!topics && version < 2)
        throwProtocol(fmt::format("OffsetFetch v{} carries a null topic array", version));
    return topics;
}

void encodeTopicResponses(Writer & w, const VectorWithMemoryTracking<OffsetFetchTopicResponse> & topics, Int16 version)
{
    const bool flex = OffsetFetchRequest::flexible(version);
    w.writeArr(topics, flex, [flex, version](Writer & wt, const OffsetFetchTopicResponse & topic)
    {
        wt.writeStr(topic.name, flex);
        wt.writeArr(topic.partitions, flex, [flex, version](Writer & wp, const OffsetFetchPartitionResponse & partition)
        {
            wp.writeInt32(partition.partition_index);
            wp.writeInt64(partition.committed_offset);
            if (version >= 5)
                wp.writeInt32(partition.committed_leader_epoch);
            wp.writeNullableStr(partition.metadata, flex);
            wp.writeInt16(partition.error_code);
            wp.writeTags(flex);
        });
        wt.writeTags(flex);
    });
}

VectorWithMemoryTracking<OffsetFetchTopicResponse> decodeTopicResponses(Reader & r, Int16 version)
{
    const bool flex = OffsetFetchRequest::flexible(version);
    return r.readArr<OffsetFetchTopicResponse>(flex, [flex, version](Reader & rt)
    {
        OffsetFetchTopicResponse topic;
        topic.name = rt.readStr(flex);
        topic.partitions = rt.readArr<OffsetFetchPartitionResponse>(flex, [flex, version](Reader & rp)
        {
            OffsetFetchPartitionResponse partition;
            partition.partition_index = rp.readInt32();
            partition.committed_offset = rp.readInt64();
            if (version >= 5)
                partition.committed_leader_epoch = rp.readInt32();
            partition.metadata = rp.readNullableStr(flex);
            partition.error_code = rp.readInt16();
            rp.readTags(flex);
            return partition;
        });
        rt.readTags(flex);
        return topic;
    });
}

}

void OffsetFetchRequest::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, min_version, max_version, "OffsetFetch");
    const bool flex = flexible(version);
    if (version >= 8)
    {
        w.writeArr(groups, flex, [flex, version](Writer & wr, const OffsetFetchGroup & group)
        {
            wr.writeStr(group.group_id, flex);
            /// v9 would emit MemberID + MemberEpoch here.
            encodeTopics(wr, group.topics, version);
            wr.writeTags(flex);
        });
        w.writeBool(require_stable);
    }
    else
    {
        /// v1-v7: one group at the top level.
        if (groups.size() != 1)
            throw Exception(ErrorKind::Protocol, "OffsetFetch v{} carries exactly one group, got {}", version, groups.size());
        w.writeStr(groups.front().group_id, flex);
        encodeTopics(w, groups.front().topics, version);
        if (version >= 7)
            w.writeBool(require_stable);
    }
    w.writeTags(flex);
}

OffsetFetchRequest OffsetFetchRequest::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, min_version, max_version, "OffsetFetch");
    const bool flex = flexible(version);
    OffsetFetchRequest req;
    if (version >= 8)
    {
        req.groups = r.readArr<OffsetFetchGroup>(flex, [flex, version](Reader & rd)
        {
            OffsetFetchGroup group;
            group.group_id = rd.readStr(flex);
            group.topics = decodeTopics(rd, version);
            rd.readTags(flex);
            return group;
        });
        req.require_stable = r.readBool();
    }
    else
    {
        OffsetFetchGroup group;
        group.group_id = r.readStr(flex);
        group.topics = decodeTopics(r, version);
        req.groups = {std::move(group)};
        if (version >= 7)
            req.require_stable = r.readBool();
    }
    r.readTags(flex);
    return req;
}

void OffsetFetchResponse::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, OffsetFetchRequest::min_version, OffsetFetchRequest::max_version, "OffsetFetch");
    const bool flex = OffsetFetchRequest::flexible(version);
    if (version >= 3)
        w.writeInt32(throttle_time_ms);
    if (version >= 8)
    {
        w.writeArr(groups, flex, [flex, version](Writer & wr, const OffsetFetchGroupResponse & group)
        {
            wr.writeStr(group.group_id, flex);
            encodeTopicResponses(wr, group.topics, version);
            wr.writeInt16(group.error_code);
            wr.writeTags(flex);
        });
    }
    else
    {
        if (groups.size() != 1)
            throw Exception(ErrorKind::Protocol, "OffsetFetch v{} carries exactly one group, got {}", version, groups.size());
        const auto & group = groups.front();
        encodeTopicResponses(w, group.topics, version);
        /// v1 has no group-level error code: errors are reported per partition.
        if (version >= 2)
            w.writeInt16(group.error_code);
    }
    w.writeTags(flex);
}

OffsetFetchResponse OffsetFetchResponse::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, OffsetFetchRequest::min_version, OffsetFetchRequest::max_version, "OffsetFetch");
    const bool flex = OffsetFetchRequest::flexible(version);
    OffsetFetchResponse resp;
    if (version >= 3)
        resp.throttle_time_ms = r.readInt32();
    if (version >= 8)
    {
        resp.groups = r.readArr<OffsetFetchGroupResponse>(flex, [flex, version](Reader & rd)
        {
            OffsetFetchGroupResponse group;
            group.group_id = rd.readStr(flex);
            group.topics = decodeTopicResponses(rd, version);
            group.error_code = rd.readInt16();
            rd.readTags(flex);
            return group;
        });
    }
    else
    {
        /// v1-v7: flat single group; the group id is not echoed back.
        OffsetFetchGroupResponse group;
        group.topics = decodeTopicResponses(r, version);
        /// v1 has no group-level error code: it stays NONE, errors are reported per partition.
        if (version >= 2)
            group.error_code = r.readInt16();
        resp.groups = {std::move(group)};
    }
    r.readTags(flex);
    return resp;
}

}
