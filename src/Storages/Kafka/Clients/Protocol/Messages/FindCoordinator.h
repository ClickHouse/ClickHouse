#pragma once

/// FindCoordinator (api_key 10), supported range: v1-v4 (flexible since v3).
///
/// v4 batches coordinator keys. v1-v3 carry a single key and a flat
/// single-coordinator response (v1 is the oldest with `key_type` and the
/// error message: Kafka 0.11; v3 is the same layout in the flexible encoding).
/// The codec maps v1-v3 onto the same structs: `coordinator_keys[0]` on the
/// way out, a single-element `coordinators` vector (with the key left empty —
/// these responses do not echo it) on the way in.

#include <Storages/Kafka/Clients/Protocol/APIKey.h>
#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <optional>
#include <vector>

namespace DB::Kafka::Protocol
{

/// key_type values defined by the protocol.
inline constexpr Int8 coordinator_type_group = 0;
inline constexpr Int8 coordinator_type_transaction = 1;

struct Coordinator
{
    String key;
    Int32 node_id = -1;
    String host;
    Int32 port = -1;
    Int16 error_code = 0;
    std::optional<String> error_message;

    bool operator==(const Coordinator &) const = default;
};

struct FindCoordinatorResponse
{
    Int32 throttle_time_ms = 0;
    VectorWithMemoryTracking<Coordinator> coordinators;

    bool operator==(const FindCoordinatorResponse &) const = default;

    static FindCoordinatorResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

struct FindCoordinatorRequest
{
    using Response = FindCoordinatorResponse;
    static constexpr APIKey api_key = APIKey::FindCoordinator;
    static constexpr Int16 min_version = 1;
    static constexpr Int16 max_version = 4;
    static constexpr bool flexible(Int16 version) { return version >= 3; }
    static constexpr bool responseHeaderFlexible(Int16 version) { return version >= 3; }

    Int8 key_type = coordinator_type_group;
    VectorWithMemoryTracking<String> coordinator_keys;

    bool operator==(const FindCoordinatorRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static FindCoordinatorRequest decode(Reader & r, Int16 version);
};

}
