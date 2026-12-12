#include <Storages/Kafka/Clients/Protocol/Messages/GroupMembership.h>

namespace DB::Kafka::Protocol
{

namespace
{

/// Some brokers send null where the schema says non-nullable bytes (an empty assignment); accept both.
Bytes readBytesOrEmpty(Reader & r, bool compact)
{
    auto bytes = r.readNullableBytesField(compact);
    return bytes ? std::move(*bytes) : Bytes{};
}

}

void JoinGroupRequest::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, min_version, max_version, "JoinGroup");
    const bool flex = flexible(version);
    w.writeStr(group_id, flex);
    w.writeInt32(session_timeout_ms);
    w.writeInt32(rebalance_timeout_ms);
    w.writeStr(member_id, flex);
    if (version >= 5)
        w.writeNullableStr(group_instance_id, flex);
    w.writeStr(protocol_type, flex);
    w.writeArr(protocols, flex, [flex](Writer & wp, const JoinGroupProtocol & protocol)
    {
        wp.writeStr(protocol.name, flex);
        wp.writeBytesField(protocol.metadata, flex);
        wp.writeTags(flex);
    });
    if (version >= 8)
        w.writeNullableStr(reason, flex);
    w.writeTags(flex);
}

JoinGroupRequest JoinGroupRequest::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, min_version, max_version, "JoinGroup");
    const bool flex = flexible(version);
    JoinGroupRequest req;
    req.group_id = r.readStr(flex);
    req.session_timeout_ms = r.readInt32();
    req.rebalance_timeout_ms = r.readInt32();
    req.member_id = r.readStr(flex);
    if (version >= 5)
        req.group_instance_id = r.readNullableStr(flex);
    req.protocol_type = r.readStr(flex);
    req.protocols = r.readArr<JoinGroupProtocol>(flex, [flex](Reader & rp)
    {
        JoinGroupProtocol protocol;
        protocol.name = rp.readStr(flex);
        protocol.metadata = readBytesOrEmpty(rp, flex);
        rp.readTags(flex);
        return protocol;
    });
    if (version >= 8)
        req.reason = r.readNullableStr(flex);
    r.readTags(flex);
    return req;
}

void JoinGroupResponse::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, JoinGroupRequest::min_version, JoinGroupRequest::max_version, "JoinGroup");
    const bool flex = JoinGroupRequest::flexible(version);
    if (version >= 2)
        w.writeInt32(throttle_time_ms);
    w.writeInt16(error_code);
    w.writeInt32(generation_id);
    if (version >= 7)
    {
        w.writeNullableStr(protocol_type, flex);
        w.writeNullableStr(protocol_name, flex);
    }
    else
        w.writeStr(protocol_name.value_or(""), flex);
    w.writeStr(leader, flex);
    if (version >= 9)
        w.writeBool(skip_assignment);
    w.writeStr(member_id, flex);
    w.writeArr(members, flex, [flex, version](Writer & wm, const JoinGroupMember & member)
    {
        wm.writeStr(member.member_id, flex);
        if (version >= 5)
            wm.writeNullableStr(member.group_instance_id, flex);
        wm.writeBytesField(member.metadata, flex);
        wm.writeTags(flex);
    });
    w.writeTags(flex);
}

JoinGroupResponse JoinGroupResponse::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, JoinGroupRequest::min_version, JoinGroupRequest::max_version, "JoinGroup");
    const bool flex = JoinGroupRequest::flexible(version);
    JoinGroupResponse resp;
    if (version >= 2)
        resp.throttle_time_ms = r.readInt32();
    resp.error_code = r.readInt16();
    resp.generation_id = r.readInt32();
    if (version >= 7)
    {
        resp.protocol_type = r.readNullableStr(flex);
        resp.protocol_name = r.readNullableStr(flex);
    }
    else
        resp.protocol_name = r.readStr(flex);
    resp.leader = r.readStr(flex);
    if (version >= 9)
        resp.skip_assignment = r.readBool();
    resp.member_id = r.readStr(flex);
    resp.members = r.readArr<JoinGroupMember>(flex, [flex, version](Reader & rm)
    {
        JoinGroupMember member;
        member.member_id = rm.readStr(flex);
        if (version >= 5)
            member.group_instance_id = rm.readNullableStr(flex);
        member.metadata = readBytesOrEmpty(rm, flex);
        rm.readTags(flex);
        return member;
    });
    r.readTags(flex);
    return resp;
}

void SyncGroupRequest::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, min_version, max_version, "SyncGroup");
    const bool flex = flexible(version);
    w.writeStr(group_id, flex);
    w.writeInt32(generation_id);
    w.writeStr(member_id, flex);
    if (version >= 3)
        w.writeNullableStr(group_instance_id, flex);
    if (version >= 5)
    {
        w.writeNullableStr(protocol_type, flex);
        w.writeNullableStr(protocol_name, flex);
    }
    w.writeArr(assignments, flex, [flex](Writer & wa, const SyncGroupAssignment & assignment)
    {
        wa.writeStr(assignment.member_id, flex);
        wa.writeBytesField(assignment.assignment, flex);
        wa.writeTags(flex);
    });
    w.writeTags(flex);
}

SyncGroupRequest SyncGroupRequest::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, min_version, max_version, "SyncGroup");
    const bool flex = flexible(version);
    SyncGroupRequest req;
    req.group_id = r.readStr(flex);
    req.generation_id = r.readInt32();
    req.member_id = r.readStr(flex);
    if (version >= 3)
        req.group_instance_id = r.readNullableStr(flex);
    if (version >= 5)
    {
        req.protocol_type = r.readNullableStr(flex);
        req.protocol_name = r.readNullableStr(flex);
    }
    req.assignments = r.readArr<SyncGroupAssignment>(flex, [flex](Reader & ra)
    {
        SyncGroupAssignment assignment;
        assignment.member_id = ra.readStr(flex);
        assignment.assignment = readBytesOrEmpty(ra, flex);
        ra.readTags(flex);
        return assignment;
    });
    r.readTags(flex);
    return req;
}

void SyncGroupResponse::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, SyncGroupRequest::min_version, SyncGroupRequest::max_version, "SyncGroup");
    const bool flex = SyncGroupRequest::flexible(version);
    if (version >= 1)
        w.writeInt32(throttle_time_ms);
    w.writeInt16(error_code);
    if (version >= 5)
    {
        w.writeNullableStr(protocol_type, flex);
        w.writeNullableStr(protocol_name, flex);
    }
    w.writeBytesField(assignment, flex);
    w.writeTags(flex);
}

SyncGroupResponse SyncGroupResponse::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, SyncGroupRequest::min_version, SyncGroupRequest::max_version, "SyncGroup");
    const bool flex = SyncGroupRequest::flexible(version);
    SyncGroupResponse resp;
    if (version >= 1)
        resp.throttle_time_ms = r.readInt32();
    resp.error_code = r.readInt16();
    if (version >= 5)
    {
        resp.protocol_type = r.readNullableStr(flex);
        resp.protocol_name = r.readNullableStr(flex);
    }
    resp.assignment = readBytesOrEmpty(r, flex);
    r.readTags(flex);
    return resp;
}

void HeartbeatRequest::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, min_version, max_version, "Heartbeat");
    const bool flex = flexible(version);
    w.writeStr(group_id, flex);
    w.writeInt32(generation_id);
    w.writeStr(member_id, flex);
    if (version >= 3)
        w.writeNullableStr(group_instance_id, flex);
    w.writeTags(flex);
}

HeartbeatRequest HeartbeatRequest::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, min_version, max_version, "Heartbeat");
    const bool flex = flexible(version);
    HeartbeatRequest req;
    req.group_id = r.readStr(flex);
    req.generation_id = r.readInt32();
    req.member_id = r.readStr(flex);
    if (version >= 3)
        req.group_instance_id = r.readNullableStr(flex);
    r.readTags(flex);
    return req;
}

void HeartbeatResponse::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, HeartbeatRequest::min_version, HeartbeatRequest::max_version, "Heartbeat");
    if (version >= 1)
        w.writeInt32(throttle_time_ms);
    w.writeInt16(error_code);
    w.writeTags(HeartbeatRequest::flexible(version));
}

HeartbeatResponse HeartbeatResponse::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, HeartbeatRequest::min_version, HeartbeatRequest::max_version, "Heartbeat");
    HeartbeatResponse resp;
    if (version >= 1)
        resp.throttle_time_ms = r.readInt32();
    resp.error_code = r.readInt16();
    r.readTags(HeartbeatRequest::flexible(version));
    return resp;
}

void LeaveGroupRequest::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, min_version, max_version, "LeaveGroup");
    const bool flex = flexible(version);
    w.writeStr(group_id, flex);
    if (version < 3)
    {
        w.writeStr(member_id, flex);
        return;
    }
    /// An array with the single member.
    if (flex)
        w.writeUnsignedVarint(2);
    else
        w.writeInt32(1);
    w.writeStr(member_id, flex);
    w.writeNullableStr(group_instance_id, flex);
    if (version >= 5)
        w.writeNullableStr(reason, flex);
    w.writeTags(flex);
    w.writeTags(flex);
}

LeaveGroupRequest LeaveGroupRequest::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, min_version, max_version, "LeaveGroup");
    const bool flex = flexible(version);
    LeaveGroupRequest req;
    req.group_id = r.readStr(flex);
    if (version < 3)
    {
        req.member_id = r.readStr(flex);
        return req;
    }
    const UInt32 count = flex ? r.readUnsignedVarint() - 1 : static_cast<UInt32>(r.readInt32());
    if (count != 1)
        throwProtocol(fmt::format("LeaveGroup request with {} members is not supported", count));
    req.member_id = r.readStr(flex);
    req.group_instance_id = r.readNullableStr(flex);
    if (version >= 5)
        req.reason = r.readNullableStr(flex);
    r.readTags(flex);
    r.readTags(flex);
    return req;
}

void LeaveGroupResponse::encode(Writer & w, Int16 version) const
{
    checkVersionSupported(version, LeaveGroupRequest::min_version, LeaveGroupRequest::max_version, "LeaveGroup");
    const bool flex = LeaveGroupRequest::flexible(version);
    if (version >= 1)
        w.writeInt32(throttle_time_ms);
    w.writeInt16(error_code);
    if (version >= 3)
    {
        w.writeArr(members, flex, [flex](Writer & wm, const LeaveGroupMemberResponse & member)
        {
            wm.writeStr(member.member_id, flex);
            wm.writeNullableStr(member.group_instance_id, flex);
            wm.writeInt16(member.error_code);
            wm.writeTags(flex);
        });
    }
    w.writeTags(flex);
}

LeaveGroupResponse LeaveGroupResponse::decode(Reader & r, Int16 version)
{
    checkVersionSupported(version, LeaveGroupRequest::min_version, LeaveGroupRequest::max_version, "LeaveGroup");
    const bool flex = LeaveGroupRequest::flexible(version);
    LeaveGroupResponse resp;
    if (version >= 1)
        resp.throttle_time_ms = r.readInt32();
    resp.error_code = r.readInt16();
    if (version >= 3)
    {
        resp.members = r.readArr<LeaveGroupMemberResponse>(flex, [flex](Reader & rm)
        {
            LeaveGroupMemberResponse member;
            member.member_id = rm.readStr(flex);
            member.group_instance_id = rm.readNullableStr(flex);
            member.error_code = rm.readInt16();
            rm.readTags(flex);
            return member;
        });
    }
    r.readTags(flex);
    return resp;
}

}
