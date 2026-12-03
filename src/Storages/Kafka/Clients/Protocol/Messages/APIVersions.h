#pragma once

/// APIVersions (api_key 18), supported range: v3.
///
/// Special case: even though the API is flexible, the response uses response
/// header v0 — the broker has to reply before it knows the client version.

#include <Storages/Kafka/Clients/Protocol/APIKey.h>
#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <vector>

namespace DB::Kafka::Protocol
{

struct APIVersionRange
{
    Int16 api_key = 0;
    Int16 min_version = 0;
    Int16 max_version = 0;

    bool operator==(const APIVersionRange &) const = default;
};

struct APIVersionsResponse
{
    Int16 error_code = 0;
    std::vector<APIVersionRange> api_keys;
    Int32 throttle_time_ms = 0;

    bool operator==(const APIVersionsResponse &) const = default;

    static APIVersionsResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

struct APIVersionsRequest
{
    using Response = APIVersionsResponse;
    static constexpr APIKey api_key = APIKey::APIVersions;
    static constexpr Int16 min_version = 3;
    static constexpr Int16 max_version = 3;
    static constexpr bool flexible(Int16) { return true; }
    /// APIVersions response always uses header v0, regardless of api_version.
    static constexpr bool responseHeaderFlexible(Int16) { return false; }

    String client_software_name;
    String client_software_version;

    bool operator==(const APIVersionsRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static APIVersionsRequest decode(Reader & r, Int16 version);
};

}
