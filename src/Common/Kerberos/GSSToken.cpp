#include <Common/Kerberos/GSSToken.h>

#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/GSSContext.h>
#include <base/unaligned.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

namespace Kerberos
{

namespace
{

/// Length of the channel bindings hash in the authenticator checksum.
constexpr size_t CHANNEL_BINDINGS_SIZE = 16;
/// The bindings length, the bindings hash and the flags.
constexpr size_t MIN_CHECKSUM_SIZE = 4 + CHANNEL_BINDINGS_SIZE + 4;
/// The option identifier of a delegated credential (`KRB_CRED`) after the flags.
constexpr UInt16 DELEGATION_OPTION = 1;

/// The tag of the RFC 2743 framing: `[APPLICATION 0] IMPLICIT SEQUENCE`.
constexpr ASN1::Tag FRAMING_TAG{ASN1::TagClass::Application, true, 0};

[[noreturn]] void throwBadChecksum(std::string_view reason)
{
    throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid GSS-API authenticator checksum: {}", reason);
}

}

String frameKerberosToken(std::string_view mechanism, UInt16 token_id, std::string_view message)
{
    ASN1::Writer inner;
    inner.writeObjectIdentifier(mechanism);
    char id[2];
    unalignedStoreBigEndian<UInt16>(id, token_id);
    inner.writeRaw(std::string_view(id, sizeof(id)));
    inner.writeRaw(message);

    ASN1::Writer outer;
    outer.writeElement(FRAMING_TAG, inner.data());
    return outer.release();
}

KerberosToken parseKerberosToken(std::string_view token)
{
    ASN1::Reader top(token);
    ASN1::Element element = top.readElement(FRAMING_TAG, "GSS-API token framing");
    top.expectEnd("GSS-API token framing");
    ASN1::Reader contents = top.enter(element, "GSS-API token framing");

    KerberosToken result;
    std::string_view mechanism = contents.readObjectIdentifier("GSS-API token mechanism");
    if (mechanism == ASN1::ObjectIdentifier::KERBEROS_5)
        result.mechanism = ASN1::ObjectIdentifier::KERBEROS_5;
    else if (mechanism == ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT)
        result.mechanism = ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT;
    else
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "GSS-API token of mechanism {} is not a Kerberos 5 token",
            ASN1::objectIdentifierToString(mechanism));

    std::string_view rest = contents.readRemaining();
    if (rest.size() < 2)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "GSS-API Kerberos token is too short: no token identifier");
    result.token_id = unalignedLoadBigEndian<UInt16>(rest.data());
    result.message = rest.substr(2);
    return result;
}

String makeAuthenticatorChecksum(UInt32 flags)
{
    if (flags & GSSFlag::DELEGATION)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Delegation of credentials is not supported");
    String value(MIN_CHECKSUM_SIZE, '\0');
    unalignedStoreLittleEndian<UInt32>(value.data(), CHANNEL_BINDINGS_SIZE);
    unalignedStoreLittleEndian<UInt32>(value.data() + 4 + CHANNEL_BINDINGS_SIZE, flags);
    return value;
}

UInt32 parseAuthenticatorChecksum(std::string_view value)
{
    if (value.size() < MIN_CHECKSUM_SIZE)
        throwBadChecksum(fmt::format("{} bytes, expected at least {}", value.size(), MIN_CHECKSUM_SIZE));
    const UInt32 bindings_size = unalignedLoadLittleEndian<UInt32>(value.data());
    if (bindings_size != CHANNEL_BINDINGS_SIZE)
        throwBadChecksum(fmt::format("channel bindings of {} bytes, expected {}", bindings_size, CHANNEL_BINDINGS_SIZE));
    const UInt32 flags = unalignedLoadLittleEndian<UInt32>(value.data() + 4 + CHANNEL_BINDINGS_SIZE);
    std::string_view rest = value.substr(MIN_CHECKSUM_SIZE);

    /// A delegated credential: two byte option identifier and length, little endian, then a `KRB-CRED`, skipped.
    if ((flags & GSSFlag::DELEGATION) && rest.size() >= 4)
    {
        const UInt16 option = unalignedLoadLittleEndian<UInt16>(rest.data());
        const UInt16 length = unalignedLoadLittleEndian<UInt16>(rest.data() + 2);
        rest.remove_prefix(4);
        if (option != DELEGATION_OPTION)
            throwBadChecksum(fmt::format("unknown option {} after the flags", option));
        if (length > rest.size())
            throwBadChecksum("delegated credential is truncated");
        rest.remove_prefix(length);
    }

    /// Extensions: four byte identifier and length, big endian. Each one consumes at least 8 bytes, so the loop is bounded.
    while (!rest.empty())
    {
        if (rest.size() < 8)
            throwBadChecksum("truncated extension");
        const UInt32 length = unalignedLoadBigEndian<UInt32>(rest.data() + 4);
        rest.remove_prefix(8);
        if (length > rest.size())
            throwBadChecksum("extension is truncated");
        rest.remove_prefix(length);
    }
    return flags;
}

}

}
