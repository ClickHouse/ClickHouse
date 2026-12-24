#pragma once

/// APIVersions (api_key 18), supported range: v0-v3 (flexible since v3).
///
/// Special case: even though the API is flexible from v3, the response uses
/// response header v0 — the broker has to reply before it knows the client version.
///
/// v0-v2 requests have an empty body; v3 adds the client software name and
/// version. The response gained `throttle_time_ms` in v1.
///
/// A broker that does not know the requested version answers with the
/// `UNSUPPORTED_VERSION` error in the v0 response layout, whatever version
/// was asked for (the supported range of this API is listed since Kafka 2.4,
/// older brokers send an empty list) — see `decodeUnsupportedVersion`.

#include <Storages/Kafka/Clients/Protocol/APIKey.h>
#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <string_view>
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
    VectorWithMemoryTracking<APIVersionRange> api_keys;
    /// On the wire from v1.
    Int32 throttle_time_ms = 0;

    bool operator==(const APIVersionsResponse &) const = default;

    static APIVersionsResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;

    /// The error code of a response body without consuming it. It is the
    /// first field in every version, so it tells which layout the rest has.
    static Int16 peekErrorCode(std::string_view body);

    /// Decode the answer to a request of a version the broker does not know:
    /// always the v0 layout. Bytes after it (if any) are ignored.
    static APIVersionsResponse decodeUnsupportedVersion(Reader & r);
};

struct APIVersionsRequest
{
    using Response = APIVersionsResponse;
    static constexpr APIKey api_key = APIKey::APIVersions;
    static constexpr Int16 min_version = 0;
    static constexpr Int16 max_version = 3;
    static constexpr bool flexible(Int16 version) { return version >= 3; }
    /// APIVersions response always uses header v0, regardless of api_version.
    static constexpr bool responseHeaderFlexible(Int16) { return false; }

    /// On the wire from v3.
    String client_software_name;
    String client_software_version;

    bool operator==(const APIVersionsRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static APIVersionsRequest decode(Reader & r, Int16 version);
};

}
