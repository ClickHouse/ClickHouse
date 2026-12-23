#pragma once

#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/Messages.h>
#include <Common/Kerberos/Types.h>
#include <base/unaligned.h>

#include <cstdlib>
#include <optional>
#include <string_view>
#include <utility>

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// Shared code of the Kerberos fuzzers: an input reader, the KDC side encoders that `Messages.h` does not have,
/// and the check that tells an expected exception from a finding.
namespace DB::Kerberos::Fuzzing
{

/// The time every fuzzer runs at, so that results do not depend on the clock.
constexpr Int64 NOW = 1800000000;

inline void fixTime()
{
    static const bool done = []
    {
        setTimeSourceForTests([] { return Time{NOW, 123456}; });
        return true;
    }();
    (void)done;
}

/// Runs `function`; a `DB::Exception` other than `LOGICAL_ERROR` is an expected way to refuse bad input.
template <typename Function>
void runCatchingExpected(Function && function)
{
    try
    {
        function();
    }
    catch (const DB::Exception & e)
    {
        /// A bug, not a refusal of the input.
        if (e.code() == ErrorCodes::LOGICAL_ERROR)
            abort();
    }
}

/// Reads the input of a fuzzer as a sequence of values. Past the end it returns zeros and empty strings.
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

    /// `size` bytes or what is left.
    std::string_view bytes(size_t size)
    {
        std::string_view result = data.substr(0, size);
        data.remove_prefix(result.size());
        return result;
    }

    /// A string with a length prefix of one byte.
    String shortString() { return String(bytes(byte())); }

    /// A string with a length prefix of two bytes.
    String string() { return String(bytes(uint16())); }

    std::string_view remaining()
    {
        std::string_view result = data;
        data = {};
        return result;
    }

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

inline void writeEncryptedData(ASN1::Writer & writer, const EncryptedData & data)
{
    writer.writeSequence([&](ASN1::Writer & sequence)
    {
        sequence.writeContext(0, [&](ASN1::Writer & field) { field.writeInteger(data.encryption_type); });
        if (data.key_version)
            sequence.writeContext(1, [&](ASN1::Writer & field) { field.writeUInt32(*data.key_version); });
        sequence.writeContext(2, [&](ASN1::Writer & field) { field.writeOctetString(data.cipher); });
    });
}

inline void writeHostAddresses(ASN1::Writer & writer, const HostAddresses & addresses)
{
    writer.writeSequence([&](ASN1::Writer & list)
    {
        for (const auto & address : addresses)
        {
            list.writeSequence([&](ASN1::Writer & item)
            {
                item.writeContext(0, [&](ASN1::Writer & value) { value.writeInteger(address.type); });
                item.writeContext(1, [&](ASN1::Writer & value) { value.writeOctetString(address.address); });
            });
        }
    });
}

inline void writeAuthorizationData(ASN1::Writer & writer, const AuthorizationData & authorization_data)
{
    writer.writeSequence([&](ASN1::Writer & list)
    {
        for (const auto & entry : authorization_data)
        {
            list.writeSequence([&](ASN1::Writer & item)
            {
                item.writeContext(0, [&](ASN1::Writer & value) { value.writeInteger(entry.type); });
                item.writeContext(1, [&](ASN1::Writer & value) { value.writeOctetString(entry.data); });
            });
        }
    });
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
                sequence.writeContext(10, [&](ASN1::Writer & field) { writeAuthorizationData(field, part.authorization_data); });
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
            sequence.writeContext(6, [&](ASN1::Writer & field) { writeEncryptedData(field, encrypted_part); });
        });
    });
    return writer.release();
}

inline String encodeKRBError(Int32 error_code, const PrincipalName & server, const std::optional<String> & data)
{
    ASN1::Writer writer;
    writer.writeApplication(MessageType::KRB_ERROR, [&](ASN1::Writer & application)
    {
        application.writeSequence([&](ASN1::Writer & sequence)
        {
            sequence.writeContext(0, [&](ASN1::Writer & field) { field.writeInteger(5); });
            sequence.writeContext(1, [&](ASN1::Writer & field) { field.writeInteger(MessageType::KRB_ERROR); });
            sequence.writeContext(4, [&](ASN1::Writer & field) { field.writeGeneralizedTime(NOW); });
            sequence.writeContext(5, [&](ASN1::Writer & field) { field.writeInteger(0); });
            sequence.writeContext(6, [&](ASN1::Writer & field) { field.writeInteger(error_code); });
            sequence.writeContext(9, [&](ASN1::Writer & field) { field.writeGeneralString(server.realm); });
            sequence.writeContext(10, [&](ASN1::Writer & field) { writePrincipalName(field, server); });
            if (data)
                sequence.writeContext(12, [&](ASN1::Writer & field) { field.writeOctetString(*data); });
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

inline String encodeETypeInfo2(const VectorWithMemoryTracking<Int32> & types)
{
    ASN1::Writer writer;
    writer.writeSequence([&](ASN1::Writer & list)
    {
        for (Int32 type : types)
        {
            list.writeSequence([&](ASN1::Writer & entry)
            {
                entry.writeContext(0, [&](ASN1::Writer & field) { field.writeInteger(type); });
                entry.writeContext(1, [&](ASN1::Writer & field) { field.writeGeneralString("SALT"); });
            });
        }
    });
    return writer.release();
}

/// What the fake KDC needs from a request: the nonce, the realm, the server and the requested encryption types.
struct RequestSummary
{
    Int32 message_type = 0;
    String realm;
    std::optional<PrincipalName> server;
    Int64 till = 0;
    std::optional<Int64> renew_till;
    UInt32 nonce = 0;
    VectorWithMemoryTracking<Int32> encryption_types;
    /// The encryption type of the authenticator in `PA-TGS-REQ`, which is that of the session key of the ticket.
    std::optional<Int32> authenticator_type;
};

inline PrincipalName readPrincipalName(ASN1::Reader & reader)
{
    ASN1::FieldReader fields(reader.readSequence("PrincipalName"), "PrincipalName");
    PrincipalName name;
    name.type = fields.required(0, "name-type", &ASN1::Reader::readInt32);
    name.components = fields.required(1, "name-string", [](ASN1::Reader & field)
    {
        ASN1::Reader list = field.readSequence("name-string");
        VectorWithMemoryTracking<String> result;
        while (!list.empty())
            result.push_back(list.readGeneralString("name-string"));
        return result;
    });
    fields.finish();
    return name;
}

/// Decodes a request that our client made, so it is well formed.
inline RequestSummary decodeRequestSummary(std::string_view der)
{
    RequestSummary result;
    result.message_type = peekMessageType(der);
    ASN1::Reader top(der);
    ASN1::Reader application = top.readApplication(static_cast<UInt32>(result.message_type), "KDC-REQ");
    ASN1::FieldReader fields(application.readSequence("KDC-REQ"), "KDC-REQ");
    fields.required(1, "pvno", &ASN1::Reader::readInt32);
    fields.required(2, "msg-type", &ASN1::Reader::readInt32);
    if (auto padata = fields.optionalField(3))
    {
        ASN1::Reader list = padata->readSequence("padata");
        while (!list.empty())
        {
            ASN1::FieldReader element(list.readSequence("PA-DATA"), "PA-DATA");
            Int32 type = element.required(1, "padata-type", &ASN1::Reader::readInt32);
            String value = element.required(2, "padata-value", &ASN1::Reader::readOctetString);
            element.finish();
            if (type == PreauthenticationType::TGS_REQ)
                result.authenticator_type = decodeAPRequest(value).authenticator.encryption_type;
        }
    }
    ASN1::Reader body_field = fields.requiredField(4);
    fields.finish();

    ASN1::FieldReader body(body_field.readSequence("KDC-REQ-BODY"), "KDC-REQ-BODY");
    body.required(0, "kdc-options", &ASN1::Reader::readFlags);
    body.optional(1, "cname", readPrincipalName);
    result.realm = body.required(2, "realm", &ASN1::Reader::readGeneralString);
    result.server = body.optional(3, "sname", readPrincipalName);
    body.optional(4, "from", &ASN1::Reader::readGeneralizedTime);
    result.till = body.required(5, "till", &ASN1::Reader::readGeneralizedTime);
    result.renew_till = body.optional(6, "rtime", &ASN1::Reader::readGeneralizedTime);
    result.nonce = body.required(7, "nonce", &ASN1::Reader::readUInt32);
    result.encryption_types = body.required(8, "etype", [](ASN1::Reader & field)
    {
        ASN1::Reader list = field.readSequence("etype");
        VectorWithMemoryTracking<Int32> types;
        while (!list.empty())
            types.push_back(list.readInt32("etype"));
        return types;
    });
    body.finish();
    if (result.server)
        result.server->realm = result.realm;
    return result;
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

/// One of the four supported encryption types.
inline Int32 supportedType(UInt8 selector)
{
    static constexpr Int32 types[] = {17, 18, 19, 20};
    return types[selector % 4];
}

/// A fixed key of the type, so that a corpus stays valid between runs.
inline EncryptionKey fixedKey(Int32 type, char fill)
{
    return EncryptionKey{type, String(type == 17 || type == 19 ? 16 : 32, fill)};
}

}
