#pragma once

/// A fake KDC for offline tests, on a loopback TCP port, with test-only DER encoders and decoders of the KDC side
/// (`Messages.h` has no KDC side encoders). Used by the Kerberos tests and the tests of its callers.

#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/Messages.h>
#include <Common/Kerberos/Types.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdlib>
#include <functional>
#include <map>
#include <mutex>
#include <optional>
#include <thread>

namespace DB::Kerberos::FakeKDC
{

using namespace DB::Kerberos::ASN1;

constexpr Int32 AES128 = static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96);
constexpr Int32 AES256 = static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96);
constexpr Int32 AES128_SHA2 = static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA256_128);
constexpr Int32 AES256_SHA2 = static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA384_192);

/// Test-only DER encoders and decoders of the KDC side.

inline void writePrincipalName(Writer & writer, const PrincipalName & name)
{
    writer.writeSequence([&](Writer & sequence)
    {
        sequence.writeContext(0, [&](Writer & field) { field.writeInteger(name.type); });
        sequence.writeContext(1, [&](Writer & field)
        {
            field.writeSequence([&](Writer & components)
            {
                for (const auto & component : name.components)
                    components.writeGeneralString(component);
            });
        });
    });
}

inline PrincipalName readPrincipalName(Reader & reader)
{
    FieldReader fields(reader.readSequence("PrincipalName"), "PrincipalName");
    PrincipalName name;
    name.type = fields.required(0, "name-type", &Reader::readInt32);
    name.components = fields.required(1, "name-string", [](Reader & field)
    {
        Reader list = field.readSequence("name-string");
        VectorWithMemoryTracking<String> result;
        while (!list.empty())
            result.push_back(list.readGeneralString("name-string"));
        return result;
    });
    fields.finish();
    return name;
}

inline void writeEncryptionKey(Writer & writer, const EncryptionKey & key)
{
    writer.writeSequence([&](Writer & sequence)
    {
        sequence.writeContext(0, [&](Writer & field) { field.writeInteger(key.type); });
        sequence.writeContext(1, [&](Writer & field) { field.writeOctetString(key.value); });
    });
}

inline void writeEncryptedData(Writer & writer, const EncryptedData & data)
{
    writer.writeSequence([&](Writer & sequence)
    {
        sequence.writeContext(0, [&](Writer & field) { field.writeInteger(data.encryption_type); });
        if (data.key_version)
            sequence.writeContext(1, [&](Writer & field) { field.writeUInt32(*data.key_version); });
        sequence.writeContext(2, [&](Writer & field) { field.writeOctetString(data.cipher); });
    });
}

inline EncryptedData decodeEncryptedData(std::string_view der)
{
    Reader top(der);
    FieldReader fields(top.readSequence("EncryptedData"), "EncryptedData");
    EncryptedData data;
    data.encryption_type = fields.required(0, "etype", &Reader::readInt32);
    data.key_version = fields.optional(1, "kvno", &Reader::readUInt32);
    data.cipher = fields.required(2, "cipher", &Reader::readOctetString);
    fields.finish();
    top.expectEnd("EncryptedData");
    return data;
}

inline String encodeEncTicketPart(const EncTicketPart & part)
{
    Writer writer;
    writer.writeApplication(MessageType::ENC_TICKET_PART, [&](Writer & application)
    {
        application.writeSequence([&](Writer & sequence)
        {
            sequence.writeContext(0, [&](Writer & field) { field.writeFlags(part.flags); });
            sequence.writeContext(1, [&](Writer & field) { writeEncryptionKey(field, part.key); });
            sequence.writeContext(2, [&](Writer & field) { field.writeGeneralString(part.client.realm); });
            sequence.writeContext(3, [&](Writer & field) { writePrincipalName(field, part.client); });
            sequence.writeContext(4, [&](Writer & field)
            {
                field.writeSequence([&](Writer & transited)
                {
                    transited.writeContext(0, [&](Writer & inner) { inner.writeInteger(1); });
                    transited.writeContext(1, [&](Writer & inner) { inner.writeOctetString(""); });
                });
            });
            sequence.writeContext(5, [&](Writer & field) { field.writeGeneralizedTime(part.auth_time); });
            if (part.start_time)
                sequence.writeContext(6, [&](Writer & field) { field.writeGeneralizedTime(*part.start_time); });
            sequence.writeContext(7, [&](Writer & field) { field.writeGeneralizedTime(part.end_time); });
            if (part.renew_till)
                sequence.writeContext(8, [&](Writer & field) { field.writeGeneralizedTime(*part.renew_till); });
        });
    });
    return writer.release();
}

inline String encodeEncKDCReplyPart(const EncKDCReplyPart & part, UInt32 application_number)
{
    Writer writer;
    writer.writeApplication(application_number, [&](Writer & application)
    {
        application.writeSequence([&](Writer & sequence)
        {
            sequence.writeContext(0, [&](Writer & field) { writeEncryptionKey(field, part.key); });
            sequence.writeContext(1, [&](Writer & field) { field.writeSequence([](Writer &) {}); });
            sequence.writeContext(2, [&](Writer & field) { field.writeUInt32(part.nonce); });
            sequence.writeContext(4, [&](Writer & field) { field.writeFlags(part.flags); });
            sequence.writeContext(5, [&](Writer & field) { field.writeGeneralizedTime(part.auth_time); });
            if (part.start_time)
                sequence.writeContext(6, [&](Writer & field) { field.writeGeneralizedTime(*part.start_time); });
            sequence.writeContext(7, [&](Writer & field) { field.writeGeneralizedTime(part.end_time); });
            if (part.renew_till)
                sequence.writeContext(8, [&](Writer & field) { field.writeGeneralizedTime(*part.renew_till); });
            sequence.writeContext(9, [&](Writer & field) { field.writeGeneralString(part.server.realm); });
            sequence.writeContext(10, [&](Writer & field) { writePrincipalName(field, part.server); });
            if (!part.addresses.empty())
            {
                sequence.writeContext(11, [&](Writer & field)
                {
                    field.writeSequence([&](Writer & list)
                    {
                        for (const auto & address : part.addresses)
                        {
                            list.writeSequence([&](Writer & item)
                            {
                                item.writeContext(0, [&](Writer & value) { value.writeInteger(address.type); });
                                item.writeContext(1, [&](Writer & value) { value.writeOctetString(address.address); });
                            });
                        }
                    });
                });
            }
        });
    });
    return writer.release();
}

inline String encodeKDCReply(Int32 message_type, const PrincipalName & client, std::string_view ticket_der, const EncryptedData & encrypted_part)
{
    Writer writer;
    writer.writeApplication(message_type, [&](Writer & application)
    {
        application.writeSequence([&](Writer & sequence)
        {
            sequence.writeContext(0, [&](Writer & field) { field.writeInteger(5); });
            sequence.writeContext(1, [&](Writer & field) { field.writeInteger(message_type); });
            sequence.writeContext(3, [&](Writer & field) { field.writeGeneralString(client.realm); });
            sequence.writeContext(4, [&](Writer & field) { writePrincipalName(field, client); });
            sequence.writeContext(5, [&](Writer & field) { field.writeEncoded(ticket_der); });
            sequence.writeContext(6, [&](Writer & field) { writeEncryptedData(field, encrypted_part); });
        });
    });
    return writer.release();
}

inline String encodeKRBError(Int32 error_code, const PrincipalName & server, std::optional<String> data = {})
{
    Writer writer;
    writer.writeApplication(MessageType::KRB_ERROR, [&](Writer & application)
    {
        application.writeSequence([&](Writer & sequence)
        {
            sequence.writeContext(0, [&](Writer & field) { field.writeInteger(5); });
            sequence.writeContext(1, [&](Writer & field) { field.writeInteger(MessageType::KRB_ERROR); });
            sequence.writeContext(4, [&](Writer & field) { field.writeGeneralizedTime(currentTime().seconds); });
            sequence.writeContext(5, [&](Writer & field) { field.writeInteger(0); });
            sequence.writeContext(6, [&](Writer & field) { field.writeInteger(error_code); });
            sequence.writeContext(9, [&](Writer & field) { field.writeGeneralString(server.realm); });
            sequence.writeContext(10, [&](Writer & field) { writePrincipalName(field, server); });
            if (data)
                sequence.writeContext(12, [&](Writer & field) { field.writeOctetString(*data); });
        });
    });
    return writer.release();
}

inline String encodeMethodData(const VectorWithMemoryTracking<std::pair<Int32, String>> & methods)
{
    Writer writer;
    writer.writeSequence([&](Writer & list)
    {
        for (const auto & [type, value] : methods)
        {
            list.writeSequence([&](Writer & element)
            {
                element.writeContext(1, [&](Writer & field) { field.writeInteger(type); });
                element.writeContext(2, [&](Writer & field) { field.writeOctetString(value); });
            });
        }
    });
    return writer.release();
}

inline String encodeETypeInfo2(const VectorWithMemoryTracking<Int32> & types)
{
    Writer writer;
    writer.writeSequence([&](Writer & list)
    {
        for (Int32 type : types)
        {
            list.writeSequence([&](Writer & entry)
            {
                entry.writeContext(0, [&](Writer & field) { field.writeInteger(type); });
                entry.writeContext(1, [&](Writer & field) { field.writeGeneralString("SALT"); });
            });
        }
    });
    return writer.release();
}

struct DecodedRequest
{
    Int32 message_type = 0;
    PreauthenticationDataList preauthentication_data;
    KDCRequestBody body;
    /// The exact DER of the body, for the checksum of the TGS authenticator.
    String body_der;
};

inline DecodedRequest decodeKDCRequest(std::string_view der)
{
    DecodedRequest result;
    result.message_type = peekMessageType(der);
    Reader top(der);
    Reader application = top.readApplication(static_cast<UInt32>(result.message_type), "KDC-REQ");
    top.expectEnd("KDC-REQ");
    FieldReader fields(application.readSequence("KDC-REQ"), "KDC-REQ");
    EXPECT_EQ(fields.required(1, "pvno", &Reader::readInt32), 5);
    EXPECT_EQ(fields.required(2, "msg-type", &Reader::readInt32), result.message_type);
    if (auto padata = fields.optionalField(3))
    {
        Reader list = padata->readSequence("padata");
        while (!list.empty())
        {
            FieldReader element(list.readSequence("PA-DATA"), "PA-DATA");
            PreauthenticationData data;
            data.type = element.required(1, "padata-type", &Reader::readInt32);
            data.value = element.required(2, "padata-value", &Reader::readOctetString);
            element.finish();
            result.preauthentication_data.push_back(std::move(data));
        }
    }
    Reader body_field = fields.requiredField(4);
    Element body_element = body_field.readElement("KDC-REQ-BODY");
    result.body_der = String(body_element.encoding);
    fields.finish();

    Reader body_reader(result.body_der);
    FieldReader body(body_reader.readSequence("KDC-REQ-BODY"), "KDC-REQ-BODY");
    result.body.options = body.required(0, "kdc-options", &Reader::readFlags);
    result.body.client = body.optional(1, "cname", readPrincipalName);
    result.body.realm = body.required(2, "realm", &Reader::readGeneralString);
    result.body.server = body.optional(3, "sname", readPrincipalName);
    result.body.from = body.optional(4, "from", &Reader::readGeneralizedTime);
    result.body.till = body.required(5, "till", &Reader::readGeneralizedTime);
    result.body.renew_till = body.optional(6, "rtime", &Reader::readGeneralizedTime);
    result.body.nonce = body.required(7, "nonce", &Reader::readUInt32);
    result.body.encryption_types = body.required(8, "etype", [](Reader & field)
    {
        Reader list = field.readSequence("etype");
        VectorWithMemoryTracking<Int32> types;
        while (!list.empty())
            types.push_back(list.readInt32("etype"));
        return types;
    });
    body.finish();
    if (result.body.client)
        result.body.client->realm = result.body.realm;
    if (result.body.server)
        result.body.server->realm = result.body.realm;
    return result;
}

inline String frame(std::string_view message)
{
    String result;
    UInt32 length = static_cast<UInt32>(message.size());
    for (int shift = 24; shift >= 0; shift -= 8)
        result.push_back(static_cast<char>((length >> shift) & 0xFF));
    result.append(message);
    return result;
}

/// What the server sends back for one request.
struct Response
{
    /// Sent as is: the caller frames it.
    String bytes;
    /// Keep the connection open without answering until the client goes away.
    bool hold = false;
};

/// A TCP server on a loopback ephemeral port that answers each connection with `handler`.
class FakeKDCServer
{
public:
    using Handler = std::function<Response(std::string_view request)>;

    explicit FakeKDCServer(Handler handler_)
        : handler(std::move(handler_)), socket(Poco::Net::SocketAddress("127.0.0.1", 0))
    {
        port = socket.address().port();
        thread = std::thread([this] { run(); });
    }

    ~FakeKDCServer()
    {
        stop = true;
        thread.join();
    }

    UInt16 getPort() const { return port; }

private:
    void run()
    {
        while (!stop)
        {
            if (!socket.poll(Poco::Timespan(0, 20000), Poco::Net::Socket::SELECT_READ))
                continue;
            Poco::Net::StreamSocket connection = socket.acceptConnection();
            try
            {
                serve(connection);
            }
            catch (...) // NOLINT(bugprone-empty-catch)
            {
                /// The client may go away at any moment, which is what some tests do.
            }
        }
    }

    void receive(Poco::Net::StreamSocket & connection, char * buffer, size_t size)
    {
        size_t received = 0;
        while (received < size)
        {
            int result = connection.receiveBytes(buffer + received, static_cast<int>(size - received));
            if (result <= 0)
                throw std::runtime_error("closed");
            received += static_cast<size_t>(result);
        }
    }

    void serve(Poco::Net::StreamSocket & connection)
    {
        connection.setReceiveTimeout(Poco::Timespan(5, 0));
        unsigned char prefix[4];
        receive(connection, reinterpret_cast<char *>(prefix), 4);
        UInt32 length = (UInt32{prefix[0]} << 24) | (UInt32{prefix[1]} << 16) | (UInt32{prefix[2]} << 8) | UInt32{prefix[3]};
        String request(length, '\0');
        receive(connection, request.data(), length);
        Response response = handler(request);
        if (response.hold)
        {
            /// Waits until the client closes the connection or the server stops.
            char byte;
            while (!stop)
            {
                if (connection.poll(Poco::Timespan(0, 20000), Poco::Net::Socket::SELECT_READ) && connection.receiveBytes(&byte, 1) <= 0)
                    break;
            }
            return;
        }
        connection.sendBytes(response.bytes.data(), static_cast<int>(response.bytes.size()));
        connection.shutdownSend();
    }

    Handler handler;
    Poco::Net::ServerSocket socket;
    UInt16 port = 0;
    std::atomic<bool> stop{false};
    std::thread thread;
};

/// The parts of a reply that the tests can change before it is encoded.
struct ReplyParts
{
    Int32 message_type = 0;
    PrincipalName client;
    PrincipalName ticket_server;
    EncKDCReplyPart part;
};

/// A minimal KDC of one realm: AS with optional encrypted timestamp pre-authentication, TGS, renewal and referrals.
class FakeRealm
{
public:
    explicit FakeRealm(String realm_) : realm(std::move(realm_))
    {
        addServiceKey(PrincipalName::ticketGrantingService(realm, realm), generateRandomKey(AES256));
    }

    void addClientKey(const PrincipalName & principal, EncryptionKey key, UInt32 kvno = 1)
    {
        std::lock_guard lock(mutex);
        client_keys[principal.toString()].push_back({std::move(key), kvno});
    }

    void addServiceKey(const PrincipalName & principal, EncryptionKey key)
    {
        std::lock_guard lock(mutex);
        service_keys[principal.toString()] = std::move(key);
    }

    /// Requests for `name` (without realm, e.g. `svc/host` or `krbtgt/TARGET`) get `krbtgt/next_realm@realm`.
    void addReferral(const String & name, const String & next_realm)
    {
        std::lock_guard lock(mutex);
        referrals[name] = next_realm;
    }

    /// Flags that the policy of the realm sets on every ticket issued for `principal`, for example `OK_AS_DELEGATE`.
    void addIssuedFlags(const PrincipalName & principal, UInt32 flags)
    {
        std::lock_guard lock(mutex);
        issued_flags[principal.toString()] |= flags;
    }

    Response handle(std::string_view request_bytes)
    {
        std::lock_guard lock(mutex);
        requests.emplace_back(request_bytes);
        if (raw_response)
            return raw_response(request_bytes);
        DecodedRequest request = decodeKDCRequest(request_bytes);
        String reply = request.message_type == MessageType::AS_REQ ? handleAS(request) : handleTGS(request);
        return Response{frame(reply), false};
    }

    String realm;
    bool require_preauthentication = true;
    /// The order of the entries of ETYPE-INFO2; empty means no ETYPE-INFO2 at all.
    VectorWithMemoryTracking<Int32> etype_info_types{AES256};
    Int64 max_lifetime = 36000;
    /// Added to the flags of every initial ticket, as a KDC that was asked for them by another client (`kinit -f`).
    UInt32 initial_ticket_flags = 0;
    std::function<void(ReplyParts &)> tamper;
    std::function<Response(std::string_view)> raw_response;
    std::optional<Int32> force_error;
    /// Filled by `handle`.
    VectorWithMemoryTracking<String> requests;
    std::optional<Int32> preauthentication_type_used;

private:
    struct ClientKey
    {
        EncryptionKey key;
        UInt32 kvno = 1;
    };

    String issue(Int32 message_type, const PrincipalName & client, const PrincipalName & server, const EncryptionKey & server_key,
        const KDCRequestBody & body, UInt32 flags, const EncryptionKey & reply_key, Int32 reply_usage, std::optional<UInt32> reply_kvno,
        Int64 auth_time, std::optional<Int64> renew_till)
    {
        Int64 now = currentTime().seconds;
        EncryptionKey session_key = generateRandomKey(body.encryption_types.front());

        ReplyParts parts;
        parts.message_type = message_type;
        parts.client = client;
        parts.ticket_server = server;
        parts.part.key = session_key;
        parts.part.nonce = body.nonce;
        parts.part.flags = flags;
        parts.part.auth_time = auth_time;
        parts.part.start_time = now;
        parts.part.end_time = std::min(body.till, now + max_lifetime);
        parts.part.renew_till = renew_till;
        parts.part.server = server;
        if (tamper)
            tamper(parts);

        EncTicketPart ticket_part;
        ticket_part.flags = parts.part.flags;
        ticket_part.key = parts.part.key;
        ticket_part.client = client;
        ticket_part.auth_time = auth_time;
        ticket_part.start_time = parts.part.start_time;
        ticket_part.end_time = parts.part.end_time;
        ticket_part.renew_till = parts.part.renew_till;
        Ticket ticket;
        ticket.server = parts.ticket_server;
        ticket.encrypted_part.encryption_type = server_key.type;
        ticket.encrypted_part.key_version = 1;
        ticket.encrypted_part.cipher = encrypt(server_key, KeyUsage::TICKET, encodeEncTicketPart(ticket_part));

        EncryptedData encrypted_part;
        encrypted_part.encryption_type = reply_key.type;
        encrypted_part.key_version = reply_kvno;
        UInt32 application = message_type == MessageType::AS_REP ? MessageType::ENC_AS_REP_PART : MessageType::ENC_TGS_REP_PART;
        encrypted_part.cipher = encrypt(reply_key, reply_usage, encodeEncKDCReplyPart(parts.part, application));
        return encodeKDCReply(message_type, parts.client, encodeTicket(ticket), encrypted_part);
    }

    String handleAS(const DecodedRequest & request)
    {
        PrincipalName client = *request.body.client;
        PrincipalName server = *request.body.server;
        if (force_error)
            return encodeKRBError(*force_error, server);
        auto it = client_keys.find(client.toString());
        if (it == client_keys.end())
            return encodeKRBError(ErrorCode::KDC_ERR_C_PRINCIPAL_UNKNOWN, server);
        auto server_key = service_keys.find(server.toString());
        if (server_key == service_keys.end())
            return encodeKRBError(ErrorCode::KDC_ERR_S_PRINCIPAL_UNKNOWN, server);

        const ClientKey * reply_key = nullptr;
        for (Int32 type : request.body.encryption_types)
        {
            for (const auto & key : it->second)
                if (key.key.type == type && !reply_key)
                    reply_key = &key;
        }
        if (!reply_key)
            return encodeKRBError(ErrorCode::KDC_ERR_ETYPE_NOSUPP, server);

        UInt32 flags = TicketFlag::INITIAL | initial_ticket_flags;
        const PreauthenticationData * timestamp = nullptr;
        for (const auto & data : request.preauthentication_data)
            if (data.type == PreauthenticationType::ENC_TIMESTAMP)
                timestamp = &data;
        if (timestamp)
        {
            EncryptedData encrypted = decodeEncryptedData(timestamp->value);
            const ClientKey * key = nullptr;
            for (const auto & candidate : it->second)
                if (candidate.key.type == encrypted.encryption_type)
                    key = &candidate;
            if (!key)
                return encodeKRBError(ErrorCode::KDC_ERR_PREAUTH_FAILED, server);
            try
            {
                String plaintext = decrypt(key->key, KeyUsage::AS_REQ_PA_ENC_TIMESTAMP, encrypted.cipher);
                Reader reader(plaintext);
                FieldReader fields(reader.readSequence("PA-ENC-TS-ENC"), "PA-ENC-TS-ENC");
                Int64 time = fields.required(0, "patimestamp", &Reader::readGeneralizedTime);
                fields.optional(1, "pausec", &Reader::readInt32);
                fields.finish();
                if (std::abs(time - currentTime().seconds) > 300)
                    return encodeKRBError(ErrorCode::KRB_AP_ERR_SKEW, server);
            }
            catch (const Exception &)
            {
                return encodeKRBError(ErrorCode::KDC_ERR_PREAUTH_FAILED, server);
            }
            preauthentication_type_used = encrypted.encryption_type;
            reply_key = key;
            flags |= TicketFlag::PRE_AUTHENT;
        }
        else if (require_preauthentication)
        {
            VectorWithMemoryTracking<std::pair<Int32, String>> methods;
            if (!etype_info_types.empty())
                methods.emplace_back(PreauthenticationType::ETYPE_INFO2, encodeETypeInfo2(etype_info_types));
            methods.emplace_back(PreauthenticationType::ENC_TIMESTAMP, "");
            return encodeKRBError(ErrorCode::KDC_ERR_PREAUTH_REQUIRED, server, encodeMethodData(methods));
        }

        std::optional<Int64> renew_till;
        if (request.body.options & KDCOption::RENEWABLE)
        {
            flags |= TicketFlag::RENEWABLE;
            renew_till = request.body.renew_till;
        }
        return issue(MessageType::AS_REP, client, server, server_key->second, request.body, flags, reply_key->key,
            KeyUsage::AS_REP_ENCRYPTED_PART, reply_key->kvno, currentTime().seconds, renew_till);
    }

    String handleTGS(const DecodedRequest & request)
    {
        PrincipalName server = *request.body.server;
        if (force_error)
            return encodeKRBError(*force_error, server);
        EXPECT_EQ(request.preauthentication_data.size(), 1);
        EXPECT_EQ(request.preauthentication_data.at(0).type, PreauthenticationType::TGS_REQ);
        APRequest ap_request = decodeAPRequest(request.preauthentication_data.at(0).value);
        auto ticket_key = service_keys.find(ap_request.ticket.server.toString());
        if (ticket_key == service_keys.end())
            return encodeKRBError(ErrorCode::KRB_AP_ERR_NOT_US, server);
        EncTicketPart ticket = decodeEncTicketPart(decrypt(ticket_key->second, KeyUsage::TICKET, ap_request.ticket.encrypted_part.cipher));
        Authenticator authenticator = decodeAuthenticator(decrypt(ticket.key, KeyUsage::TGS_REQ_AUTHENTICATOR, ap_request.authenticator.cipher));
        EXPECT_EQ(authenticator.client, ticket.client);
        EXPECT_TRUE(authenticator.checksum.has_value());
        EXPECT_FALSE(authenticator.subkey.has_value());
        if (!authenticator.checksum
            || !verifyChecksum(ticket.key, KeyUsage::TGS_REQ_AUTHENTICATOR_CHECKSUM, request.body_der, authenticator.checksum->value))
            return encodeKRBError(ErrorCode::KRB_AP_ERR_MODIFIED, server);
        if (ticket.end_time <= currentTime().seconds)
            return encodeKRBError(ErrorCode::KRB_AP_ERR_TKT_EXPIRED, server);

        /// As MIT KDCs: these flags of the ticket are inherited only if the request asks for them.
        constexpr UInt32 on_request = TicketFlag::FORWARDABLE | TicketFlag::PROXIABLE | TicketFlag::MAY_POSTDATE;
        const UInt32 inherited = (ticket.flags & ~on_request) | (ticket.flags & request.body.options & on_request);
        if (request.body.options & KDCOption::RENEW)
        {
            if (!(ticket.flags & TicketFlag::RENEWABLE) || !(ap_request.ticket.server == server))
                return encodeKRBError(ErrorCode::KDC_ERR_BADOPTION, server);
            return issue(MessageType::TGS_REP, ticket.client, server, ticket_key->second, request.body, inherited, ticket.key,
                KeyUsage::TGS_REP_ENCRYPTED_PART_SESSION_KEY, {}, ticket.auth_time, ticket.renew_till);
        }

        PrincipalName issued = server;
        auto server_key = service_keys.find(server.toString());
        if (server_key == service_keys.end())
        {
            auto referral = referrals.find(server.toStringWithoutRealm());
            if (referral == referrals.end())
                return encodeKRBError(ErrorCode::KDC_ERR_S_PRINCIPAL_UNKNOWN, server);
            issued = PrincipalName::ticketGrantingService(referral->second, realm);
            server_key = service_keys.find(issued.toString());
            if (server_key == service_keys.end())
                return encodeKRBError(ErrorCode::KDC_ERR_S_PRINCIPAL_UNKNOWN, server);
        }
        /// `OK_AS_DELEGATE` comes only from the policy for the issued principal.
        UInt32 flags = inherited & ~(TicketFlag::INITIAL | TicketFlag::PRE_AUTHENT | TicketFlag::OK_AS_DELEGATE);
        if (auto it = issued_flags.find(issued.toString()); it != issued_flags.end())
            flags |= it->second;
        return issue(MessageType::TGS_REP, ticket.client, issued, server_key->second, request.body, flags, ticket.key,
            KeyUsage::TGS_REP_ENCRYPTED_PART_SESSION_KEY, {}, ticket.auth_time, ticket.renew_till);
    }

    std::mutex mutex;
    std::map<String, VectorWithMemoryTracking<ClientKey>> client_keys;
    std::map<String, EncryptionKey> service_keys;
    std::map<String, String> referrals;
    std::map<String, UInt32> issued_flags;
};

/// Keytab bytes in the format `0x0502`.
inline String makeKeytab(const VectorWithMemoryTracking<std::pair<PrincipalName, std::pair<EncryptionKey, UInt32>>> & entries)
{
    auto put16 = [](String & out, UInt16 value)
    {
        out.push_back(static_cast<char>(value >> 8));
        out.push_back(static_cast<char>(value));
    };
    auto put32 = [&](String & out, UInt32 value)
    {
        put16(out, static_cast<UInt16>(value >> 16));
        put16(out, static_cast<UInt16>(value));
    };
    auto put_string = [&](String & out, const String & value)
    {
        put16(out, static_cast<UInt16>(value.size()));
        out += value;
    };
    String result("\x05\x02", 2);
    for (const auto & [principal, key_and_version] : entries)
    {
        const auto & [key, kvno] = key_and_version;
        String entry;
        put16(entry, static_cast<UInt16>(principal.components.size()));
        put_string(entry, principal.realm);
        for (const auto & component : principal.components)
            put_string(entry, component);
        put32(entry, 1);
        put32(entry, 1700000000);
        entry.push_back(static_cast<char>(kvno & 0xFF));
        put16(entry, static_cast<UInt16>(key.type));
        put_string(entry, key.value);
        put32(entry, kvno);
        put32(result, static_cast<UInt32>(entry.size()));
        result += entry;
    }
    return result;
}

/// The children of `kerberos_settings` for `makeKerberosConfig`: the first realm is the default one, with a ticket lifetime
/// of 10 hours and a renew lifetime of 7 days. `extra` is more settings of the section, for example
/// `<permitted_encryption_types>aes256-cts-hmac-sha1-96</permitted_encryption_types>`.
inline String makeConfig(const VectorWithMemoryTracking<std::pair<String, VectorWithMemoryTracking<UInt16>>> & realms, const String & extra = "")
{
    String text = "<default_realm>" + realms.front().first + "</default_realm>"
        "<ticket_lifetime_seconds>36000</ticket_lifetime_seconds><renew_lifetime_seconds>604800</renew_lifetime_seconds>" + extra
        + "<realms>";
    for (const auto & [name, ports] : realms)
    {
        text += "<realm><name>" + name + "</name>";
        for (UInt16 port : ports)
            text += "<kdc>127.0.0.1:" + std::to_string(port) + "</kdc>";
        text += "</realm>";
    }
    return text + "</realms>";
}

/// A port on which nothing listens (taken from a socket that is closed again).
inline UInt16 closedPort()
{
    Poco::Net::ServerSocket socket(Poco::Net::SocketAddress("127.0.0.1", 0));
    UInt16 port = socket.address().port();
    socket.close();
    return port;
}

}
