#pragma once

/// API keys for the subset of the Kafka protocol this client implements.

#include <base/types.h>

namespace DB::Kafka::Protocol
{

/// The base type is the wire type (INT16 in the request header) on purpose.
enum class APIKey : Int16 // NOLINT(performance-enum-size)
{
    Produce = 0,
    Fetch = 1,
    ListOffsets = 2,
    Metadata = 3,
    OffsetCommit = 8,
    OffsetFetch = 9,
    FindCoordinator = 10,
    JoinGroup = 11,
    Heartbeat = 12,
    LeaveGroup = 13,
    SyncGroup = 14,
    SASLHandshake = 17,
    APIVersions = 18,
    InitProducerId = 22,
    SASLAuthenticate = 36,
};

constexpr Int16 toWire(APIKey key)
{
    return static_cast<Int16>(key);
}

constexpr const char * apiKeyName(APIKey key)
{
    switch (key)
    {
        case APIKey::Produce: return "Produce";
        case APIKey::Fetch: return "Fetch";
        case APIKey::ListOffsets: return "ListOffsets";
        case APIKey::Metadata: return "Metadata";
        case APIKey::OffsetCommit: return "OffsetCommit";
        case APIKey::OffsetFetch: return "OffsetFetch";
        case APIKey::FindCoordinator: return "FindCoordinator";
        case APIKey::JoinGroup: return "JoinGroup";
        case APIKey::Heartbeat: return "Heartbeat";
        case APIKey::LeaveGroup: return "LeaveGroup";
        case APIKey::SyncGroup: return "SyncGroup";
        case APIKey::SASLHandshake: return "SASLHandshake";
        case APIKey::APIVersions: return "APIVersions";
        case APIKey::InitProducerId: return "InitProducerId";
        case APIKey::SASLAuthenticate: return "SASLAuthenticate";
    }
    return "UNKNOWN";
}

}
