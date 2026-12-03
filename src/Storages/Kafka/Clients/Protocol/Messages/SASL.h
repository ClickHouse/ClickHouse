#pragma once

/// SASLHandshake (api_key 17) v1 — NON-flexible (classic strings, no tagged
/// fields; this API never went flexible).
/// SASLAuthenticate (api_key 36) v1-v2 — v2 is flexible, v1 (Kafka 2.4 max)
/// is the non-flexible form with the same fields.

#include <Storages/Kafka/Clients/Protocol/APIKey.h>
#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <optional>
#include <vector>

namespace DB::Kafka::Protocol
{

struct SASLHandshakeResponse
{
    Int16 error_code = 0;
    std::vector<String> mechanisms;

    bool operator==(const SASLHandshakeResponse &) const = default;

    static SASLHandshakeResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

struct SASLHandshakeRequest
{
    using Response = SASLHandshakeResponse;
    static constexpr APIKey api_key = APIKey::SASLHandshake;
    static constexpr Int16 min_version = 1;
    static constexpr Int16 max_version = 1;
    static constexpr bool flexible(Int16) { return false; }
    static constexpr bool responseHeaderFlexible(Int16) { return false; }

    String mechanism;

    bool operator==(const SASLHandshakeRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static SASLHandshakeRequest decode(Reader & r, Int16 version);
};

struct SASLAuthenticateResponse
{
    Int16 error_code = 0;
    std::optional<String> error_message;
    Bytes auth_bytes;
    Int64 session_lifetime_ms = 0;

    bool operator==(const SASLAuthenticateResponse &) const = default;

    static SASLAuthenticateResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

struct SASLAuthenticateRequest
{
    using Response = SASLAuthenticateResponse;
    static constexpr APIKey api_key = APIKey::SASLAuthenticate;
    static constexpr Int16 min_version = 1;
    static constexpr Int16 max_version = 2;
    static constexpr bool flexible(Int16 version) { return version >= 2; }
    static constexpr bool responseHeaderFlexible(Int16 version) { return version >= 2; }

    Bytes auth_bytes;

    bool operator==(const SASLAuthenticateRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static SASLAuthenticateRequest decode(Reader & r, Int16 version);
};

}
