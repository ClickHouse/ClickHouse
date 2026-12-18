#pragma once

/// SASLHandshake (api_key 17) v1 — NON-flexible (classic strings, no tagged
/// fields; this API never went flexible). v0 (Kafka 0.10 - 0.11) is not
/// supported on purpose: after a v0 handshake the SASL tokens travel as raw
/// size-prefixed frames instead of `SASLAuthenticate` requests, so SASL needs
/// Kafka 1.0 or newer.
/// SASLAuthenticate (api_key 36) v0-v2 — v0 (Kafka 1.0 - 2.1) has no
/// `session_lifetime_ms`, v1 adds it (KIP-368), v2 is the same in the flexible
/// encoding.

#include <Storages/Kafka/Clients/Protocol/APIKey.h>
#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <optional>
#include <vector>

namespace DB::Kafka::Protocol
{

struct SASLHandshakeResponse
{
    Int16 error_code = 0;
    VectorWithMemoryTracking<String> mechanisms;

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
    /// v1+; 0 (no re-authentication deadline) when absent.
    Int64 session_lifetime_ms = 0;

    bool operator==(const SASLAuthenticateResponse &) const = default;

    static SASLAuthenticateResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

struct SASLAuthenticateRequest
{
    using Response = SASLAuthenticateResponse;
    static constexpr APIKey api_key = APIKey::SASLAuthenticate;
    static constexpr Int16 min_version = 0;
    static constexpr Int16 max_version = 2;
    static constexpr bool flexible(Int16 version) { return version >= 2; }
    static constexpr bool responseHeaderFlexible(Int16 version) { return version >= 2; }

    Bytes auth_bytes;

    bool operator==(const SASLAuthenticateRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static SASLAuthenticateRequest decode(Reader & r, Int16 version);
};

}
