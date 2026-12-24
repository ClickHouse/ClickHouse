#pragma once

#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Messages.h>
#include <Common/Kerberos/Types.h>
#include <base/unaligned.h>

#include <cstdlib>
#include <limits>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// Shared code of the entry points of `kerberos_fuzzer`.
namespace DB::Kerberos::Fuzzing
{

/// The fixed time of every run.
inline constexpr Int64 NOW = 1800000000;

/// A `DB::Exception` other than `LOGICAL_ERROR` is an expected refusal of bad input.
template <typename Function>
void runCatchingExpected(Function && function)
{
    try
    {
        function();
    }
    catch (const DB::Exception & e)
    {
        if (e.code() == ErrorCodes::LOGICAL_ERROR)
            abort();
    }
}

/// Past the end it returns zeros and empty strings.
class Input
{
public:
    explicit Input(std::string_view data_) : data(data_) {}

    bool empty() const { return data.empty(); }

    UInt8 byte()
    {
        if (data.empty())
            return 0;
        UInt8 value = static_cast<UInt8>(data[0]);
        data.remove_prefix(1);
        return value;
    }

    bool flag() { return byte() & 1; }

    UInt16 uint16()
    {
        UInt16 value = byte();
        return static_cast<UInt16>((value << 8) | byte());
    }

    UInt32 uint32()
    {
        UInt32 value = uint16();
        return (value << 16) | uint16();
    }

    std::string_view bytes(size_t size)
    {
        std::string_view result = data.substr(0, size);
        data.remove_prefix(result.size());
        return result;
    }

    String shortString() { return String(bytes(byte())); }

    String string() { return String(bytes(uint16())); }

    std::string_view remaining() { return bytes(data.size()); }

private:
    std::string_view data;
};

inline void writePrincipalName(ASN1::Writer & writer, const PrincipalName & name)
{
    writer.writeSequence([&](ASN1::Writer & sequence)
    {
        sequence.writeContext(0, [&](ASN1::Writer & field) { field.writeInteger(name.type); });
        sequence.writeContext(1, [&](ASN1::Writer & field)
        {
            field.writeSequence([&](ASN1::Writer & components)
            {
                for (const auto & component : name.components)
                    components.writeGeneralString(component);
            });
        });
    });
}

inline void writeEncryptionKey(ASN1::Writer & writer, const EncryptionKey & key)
{
    writer.writeSequence([&](ASN1::Writer & sequence)
    {
        sequence.writeContext(0, [&](ASN1::Writer & field) { field.writeInteger(key.type); });
        sequence.writeContext(1, [&](ASN1::Writer & field) { field.writeOctetString(key.value); });
    });
}

/// `HostAddresses` or `AuthorizationData`: a sequence of `{type [0], bytes [1]}`.
template <typename List, typename Bytes>
void writeTypedList(ASN1::Writer & writer, const List & list, Bytes && bytes)
{
    writer.writeSequence([&](ASN1::Writer & sequence)
    {
        for (const auto & item : list)
        {
            sequence.writeSequence([&](ASN1::Writer & element)
            {
                element.writeContext(0, [&](ASN1::Writer & value) { value.writeInteger(item.type); });
                element.writeContext(1, [&](ASN1::Writer & value) { value.writeOctetString(bytes(item)); });
            });
        }
    });
}

inline void writeHostAddresses(ASN1::Writer & writer, const HostAddresses & addresses)
{
    writeTypedList(writer, addresses, [](const HostAddress & address) { return address.address; });
}

/// The KDC side of `decodeEncTicketPart`.
inline String encodeEncTicketPart(const EncTicketPart & part)
{
    ASN1::Writer writer;
    writer.writeApplication(MessageType::ENC_TICKET_PART, [&](ASN1::Writer & application)
    {
        application.writeSequence([&](ASN1::Writer & sequence)
        {
            sequence.writeContext(0, [&](ASN1::Writer & field) { field.writeFlags(part.flags); });
            sequence.writeContext(1, [&](ASN1::Writer & field) { writeEncryptionKey(field, part.key); });
            sequence.writeContext(2, [&](ASN1::Writer & field) { field.writeGeneralString(part.client.realm); });
            sequence.writeContext(3, [&](ASN1::Writer & field) { writePrincipalName(field, part.client); });
            sequence.writeContext(4, [&](ASN1::Writer & field)
            {
                field.writeSequence([&](ASN1::Writer & transited)
                {
                    transited.writeContext(0, [&](ASN1::Writer & inner) { inner.writeInteger(part.transited.type); });
                    transited.writeContext(1, [&](ASN1::Writer & inner) { inner.writeOctetString(part.transited.contents); });
                });
            });
            sequence.writeContext(5, [&](ASN1::Writer & field) { field.writeGeneralizedTime(part.auth_time); });
            if (part.start_time)
                sequence.writeContext(6, [&](ASN1::Writer & field) { field.writeGeneralizedTime(*part.start_time); });
            sequence.writeContext(7, [&](ASN1::Writer & field) { field.writeGeneralizedTime(part.end_time); });
            if (part.renew_till)
                sequence.writeContext(8, [&](ASN1::Writer & field) { field.writeGeneralizedTime(*part.renew_till); });
            if (!part.addresses.empty())
                sequence.writeContext(9, [&](ASN1::Writer & field) { writeHostAddresses(field, part.addresses); });
            if (!part.authorization_data.empty())
            {
                sequence.writeContext(10, [&](ASN1::Writer & field)
                {
                    writeTypedList(field, part.authorization_data, [](const AuthorizationDataEntry & entry) { return entry.data; });
                });
            }
        });
    });
    return writer.release();
}

/// The KDC side of `decodeEncKDCReplyPart`.
inline String encodeEncKDCReplyPart(const EncKDCReplyPart & part, UInt32 application_number)
{
    ASN1::Writer writer;
    writer.writeApplication(application_number, [&](ASN1::Writer & application)
    {
        application.writeSequence([&](ASN1::Writer & sequence)
        {
            sequence.writeContext(0, [&](ASN1::Writer & field) { writeEncryptionKey(field, part.key); });
            sequence.writeContext(1, [&](ASN1::Writer & field) { field.writeSequence([](ASN1::Writer &) {}); });
            sequence.writeContext(2, [&](ASN1::Writer & field) { field.writeUInt32(part.nonce); });
            sequence.writeContext(4, [&](ASN1::Writer & field) { field.writeFlags(part.flags); });
            sequence.writeContext(5, [&](ASN1::Writer & field) { field.writeGeneralizedTime(part.auth_time); });
            if (part.start_time)
                sequence.writeContext(6, [&](ASN1::Writer & field) { field.writeGeneralizedTime(*part.start_time); });
            sequence.writeContext(7, [&](ASN1::Writer & field) { field.writeGeneralizedTime(part.end_time); });
            if (part.renew_till)
                sequence.writeContext(8, [&](ASN1::Writer & field) { field.writeGeneralizedTime(*part.renew_till); });
            sequence.writeContext(9, [&](ASN1::Writer & field) { field.writeGeneralString(part.server.realm); });
            sequence.writeContext(10, [&](ASN1::Writer & field) { writePrincipalName(field, part.server); });
            if (!part.addresses.empty())
                sequence.writeContext(11, [&](ASN1::Writer & field) { writeHostAddresses(field, part.addresses); });
        });
    });
    return writer.release();
}

/// `AS-REP` or `TGS-REP`.
inline String encodeKDCReply(Int32 message_type, const PrincipalName & client, std::string_view ticket_der, const EncryptedData & encrypted_part)
{
    ASN1::Writer writer;
    writer.writeApplication(message_type, [&](ASN1::Writer & application)
    {
        application.writeSequence([&](ASN1::Writer & sequence)
        {
            sequence.writeContext(0, [&](ASN1::Writer & field) { field.writeInteger(5); });
            sequence.writeContext(1, [&](ASN1::Writer & field) { field.writeInteger(message_type); });
            sequence.writeContext(3, [&](ASN1::Writer & field) { field.writeGeneralString(client.realm); });
            sequence.writeContext(4, [&](ASN1::Writer & field) { writePrincipalName(field, client); });
            sequence.writeContext(5, [&](ASN1::Writer & field) { field.writeEncoded(ticket_der); });
            sequence.writeContext(6, [&](ASN1::Writer & field)
            {
                field.writeSequence([&](ASN1::Writer & data)
                {
                    data.writeContext(0, [&](ASN1::Writer & inner) { inner.writeInteger(encrypted_part.encryption_type); });
                    if (encrypted_part.key_version)
                        data.writeContext(1, [&](ASN1::Writer & inner) { inner.writeUInt32(*encrypted_part.key_version); });
                    data.writeContext(2, [&](ASN1::Writer & inner) { inner.writeOctetString(encrypted_part.cipher); });
                });
            });
        });
    });
    return writer.release();
}

inline String encodeMethodData(const PreauthenticationDataList & methods)
{
    ASN1::Writer writer;
    writer.writeSequence([&](ASN1::Writer & list)
    {
        for (const auto & method : methods)
        {
            list.writeSequence([&](ASN1::Writer & element)
            {
                element.writeContext(1, [&](ASN1::Writer & field) { field.writeInteger(method.type); });
                element.writeContext(2, [&](ASN1::Writer & field) { field.writeOctetString(method.value); });
            });
        }
    });
    return writer.release();
}

/// A keytab file of format `0x0502` with one entry per key.
inline String makeKeytabBytes(const VectorWithMemoryTracking<std::pair<PrincipalName, EncryptionKey>> & keys, UInt32 kvno)
{
    auto put16 = [](String & out, UInt16 value)
    {
        char buffer[2];
        unalignedStoreBigEndian<UInt16>(buffer, value);
        out.append(buffer, 2);
    };
    auto put32 = [](String & out, UInt32 value)
    {
        char buffer[4];
        unalignedStoreBigEndian<UInt32>(buffer, value);
        out.append(buffer, 4);
    };
    auto put_counted = [&](String & out, std::string_view value)
    {
        put16(out, static_cast<UInt16>(value.size()));
        out.append(value);
    };

    String out("\x05\x02", 2);
    for (const auto & [principal, key] : keys)
    {
        String entry;
        put16(entry, static_cast<UInt16>(principal.components.size()));
        put_counted(entry, principal.realm);
        for (const auto & component : principal.components)
            put_counted(entry, component);
        put32(entry, static_cast<UInt32>(principal.type));
        put32(entry, 1700000000);
        entry.push_back(static_cast<char>(kvno));
        put16(entry, static_cast<UInt16>(key.type));
        put_counted(entry, key.value);
        put32(entry, kvno);
        put32(out, static_cast<UInt32>(entry.size()));
        out += entry;
    }
    return out;
}

inline Int32 supportedType(UInt8 selector)
{
    static constexpr Int32 types[] = {17, 18, 19, 20};
    return types[selector % 4];
}

/// A fixed key, so that a corpus stays valid between runs.
inline EncryptionKey fixedKey(Int32 type, char fill)
{
    return EncryptionKey{type, String(type == 17 || type == 19 ? 16 : 32, fill)};
}

/// The keytab of a key of every supported type for `principal`.
inline Keytab makeKeytab(const PrincipalName & principal, char (*fill)(Int32), UInt32 kvno)
{
    VectorWithMemoryTracking<std::pair<PrincipalName, EncryptionKey>> keys;
    for (Int32 type : {17, 18, 19, 20})
        keys.emplace_back(principal, fixedKey(type, fill(type)));
    return Keytab::parse(makeKeytabBytes(keys, kvno));
}

/// The fixtures of the GSS-API and SPNEGO entry points: a service with a keytab and a client with a ticket for it.
inline constexpr UInt32 SERVICE_KEY_VERSION = 2;

inline PrincipalName clientPrincipal()
{
    return PrincipalName::parse("alice@TEST.REALM");
}

inline PrincipalName servicePrincipal()
{
    PrincipalName name = PrincipalName::parse("HTTP/host.test@TEST.REALM");
    name.type = NameType::SRV_HST;
    return name;
}

inline char serviceKeyFill(Int32 type)
{
    return static_cast<char>('A' + type);
}

inline EncryptionKey serviceKey(Int32 type)
{
    return fixedKey(type, serviceKeyFill(type));
}

inline EncryptionKey sessionKey(Int32 type)
{
    return fixedKey(type, 's');
}

inline std::shared_ptr<const Keytab> serviceKeytab()
{
    static const auto keytab = std::make_shared<const Keytab>(makeKeytab(servicePrincipal(), serviceKeyFill, SERVICE_KEY_VERSION));
    return keytab;
}

inline EncTicketPart validTicketPart(Int32 session_type)
{
    EncTicketPart part;
    part.flags = TicketFlag::INITIAL | TicketFlag::PRE_AUTHENT;
    part.key = sessionKey(session_type);
    part.client = clientPrincipal();
    part.transited.type = 1;
    part.auth_time = NOW - 3600;
    part.start_time = NOW - 3600;
    part.end_time = NOW + 3600;
    return part;
}

/// The DER of a ticket for the service with this plaintext.
inline String makeServiceTicket(Int32 ticket_type, std::optional<UInt32> key_version, std::string_view plaintext)
{
    Ticket ticket;
    ticket.server = servicePrincipal();
    ticket.encrypted_part.encryption_type = ticket_type;
    ticket.encrypted_part.key_version = key_version;
    ticket.encrypted_part.cipher = encrypt(serviceKey(ticket_type), KeyUsage::TICKET, plaintext);
    return encodeTicket(ticket);
}

/// A valid service ticket of the client, for `GSSKerberosInitiator`.
inline Credential serviceCredential(Int32 ticket_type, Int32 session_type)
{
    const EncTicketPart part = validTicketPart(session_type);
    Credential credential;
    credential.client = part.client;
    credential.server = servicePrincipal();
    credential.session_key = part.key;
    credential.auth_time = part.auth_time;
    credential.start_time = *part.start_time;
    credential.end_time = part.end_time;
    credential.ticket = makeServiceTicket(ticket_type, SERVICE_KEY_VERSION, encodeEncTicketPart(part));
    return credential;
}

/// A new replay cache for every input. Its start time is the earliest, so no authenticator is refused as stamped before it.
inline std::shared_ptr<GSSReplayCache> makeEmptyReplayCache()
{
    return std::make_shared<GSSReplayCache>(Time{std::numeric_limits<Int64>::min(), 0});
}

}
