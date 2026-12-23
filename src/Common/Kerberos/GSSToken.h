#pragma once

#include <base/types.h>

#include <string_view>

/// Context establishment tokens of the Kerberos 5 GSS-API mechanism: the framing of RFC 2743 section 3.1 with
/// the token identifiers of RFC 4121 section 4.1, and the authenticator checksum of RFC 4121 section 4.1.1.
namespace DB::Kerberos
{

/// Two byte token identifiers that follow the mechanism OID (RFC 4121, section 4.1).
namespace GSSTokenId
{
    constexpr UInt16 AP_REQ = 0x0100;
    constexpr UInt16 AP_REP = 0x0200;
    constexpr UInt16 KRB_ERROR = 0x0300;
}

/// `0x60`, DER length, the mechanism OID, the token identifier, then `message`.
/// `mechanism` is the encoded contents of the OID, see `ASN1::ObjectIdentifier`.
String frameKerberosToken(std::string_view mechanism, UInt16 token_id, std::string_view message);

struct KerberosToken
{
    /// One of `ASN1::ObjectIdentifier::KERBEROS_5` and `ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT`.
    std::string_view mechanism;
    UInt16 token_id = 0;
    /// The Kerberos message after the token identifier. Points into the input.
    std::string_view message;
};

/// Parses the framing. Throws if the token is malformed, has trailing bytes, or has another mechanism OID
/// than the two Kerberos 5 OIDs (MIT accepts both for acceptors).
KerberosToken parseKerberosToken(std::string_view token);

/// The checksum type of the authenticator checksum of RFC 4121, section 4.1.1.
constexpr Int32 GSS_CHECKSUM_TYPE = 0x8003;

/// The value of the authenticator checksum: zero channel bindings and `flags`, without delegation and extensions.
String makeAuthenticatorChecksum(UInt32 flags);

/// Parses the authenticator checksum value and returns the flags in it. The channel bindings are not checked,
/// as MIT does when the acceptor passes no channel bindings. A delegated credential and extensions are checked to be
/// well formed and are ignored.
UInt32 parseAuthenticatorChecksum(std::string_view value);

}
