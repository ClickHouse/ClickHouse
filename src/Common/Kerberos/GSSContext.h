#pragma once

#include <Common/Kerberos/Types.h>

#include <string_view>

/// The abstract GSS-API security context that the SPNEGO layer and the users of Kerberos work with.
/// The only implementation is the Kerberos 5 mechanism of RFC 4121 in `GSSKerberosContext.h`.
namespace DB::Kerberos
{

/// Context flags with the values of the GSS-API C bindings (RFC 2744), also the values in the RFC 4121 authenticator checksum.
namespace GSSFlag
{
    constexpr UInt32 DELEGATION = 0x01;
    constexpr UInt32 MUTUAL = 0x02;
    constexpr UInt32 REPLAY = 0x04;
    constexpr UInt32 SEQUENCE = 0x08;
    constexpr UInt32 CONFIDENTIALITY = 0x10;
    constexpr UInt32 INTEGRITY = 0x20;
    constexpr UInt32 ANONYMOUS = 0x40;
    constexpr UInt32 PROTECTION_READY = 0x80;
    constexpr UInt32 TRANSFER = 0x100;
    constexpr UInt32 DCE_STYLE = 0x1000;
    constexpr UInt32 IDENTIFY = 0x2000;
    constexpr UInt32 EXTENDED_ERROR = 0x4000;
}

/// Names of the set flags, for messages: `mutual, sequence`.
String gssFlagsToString(UInt32 flags);

/// One side of a GSS-API security context. Not thread safe: use one context from one thread at a time.
/// Every failure throws, and a context that threw must not be used any more.
class IGSSContext
{
public:
    virtual ~IGSSContext() = default;

    /// Consumes the token of the peer and returns the token to send to it, which may be empty.
    /// The first call of an initiator takes an empty token.
    virtual String step(std::string_view input_token) = 0;

    /// True when the context is established: the per-message functions and `getClientPrincipal` may be used.
    [[nodiscard]] virtual bool isComplete() const = 0;

    /// The flags of the established context (`GSSFlag`).
    [[nodiscard]] virtual UInt32 getFlags() const = 0;

    /// The encoded contents of the mechanism OID of the context, see `ASN1::ObjectIdentifier`.
    /// For an acceptor, the OID in the framing of the initiator token (one of the two Kerberos 5 OIDs).
    [[nodiscard]] virtual std::string_view getMechanism() const = 0;

    /// The authenticated client principal. Throws if the context is not complete.
    [[nodiscard]] virtual const PrincipalName & getClientPrincipal() const = 0;

    /// A MIC token of `message` (RFC 4121, section 4.2.6.1).
    virtual String getMIC(std::string_view message) = 0;

    /// Throws if `token` is not a valid MIC token of `message` from the peer, or breaks the sequence rules of the context.
    virtual void verifyMIC(std::string_view message, std::string_view token) = 0;
};

}
