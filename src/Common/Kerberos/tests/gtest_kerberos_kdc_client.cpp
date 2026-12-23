#include <Common/Kerberos/KDCClient.h>

#include <Access/KerberosInit.h>
#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Messages.h>
#include <Common/NetException.h>
#include <Common/Stopwatch.h>
#include <base/clickhouseGetEnv.h>

#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>

#include <gtest/gtest.h>
#include <Common/tests/gtest_unset_environment_variable.h>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <thread>

#include <fcntl.h>
#include <sys/resource.h>
#include <unistd.h>

#if defined(OS_LINUX)
#include <sched.h>
#include <sys/mount.h>
#include <sys/wait.h>
#endif

/// Offline tests of the KDC client against a fake KDC in this process, on loopback TCP ports.
/// The fake KDC builds its replies with test-only encoders (`Messages.h` has no KDC side encoders).

using namespace DB;
using namespace DB::Kerberos;
using namespace DB::Kerberos::ASN1;

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
    extern const int NETWORK_ERROR;
}

namespace
{

constexpr Int32 AES128 = static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96);
constexpr Int32 AES256 = static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96);
constexpr Int32 AES128_SHA2 = static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA256_128);
constexpr Int32 AES256_SHA2 = static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA384_192);

/// Test-only DER encoders and decoders of the KDC side.

void writePrincipalName(Writer & writer, const PrincipalName & name)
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

PrincipalName readPrincipalName(Reader & reader)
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

void writeEncryptionKey(Writer & writer, const EncryptionKey & key)
{
    writer.writeSequence([&](Writer & sequence)
    {
        sequence.writeContext(0, [&](Writer & field) { field.writeInteger(key.type); });
        sequence.writeContext(1, [&](Writer & field) { field.writeOctetString(key.value); });
    });
}

void writeEncryptedData(Writer & writer, const EncryptedData & data)
{
    writer.writeSequence([&](Writer & sequence)
    {
        sequence.writeContext(0, [&](Writer & field) { field.writeInteger(data.encryption_type); });
        if (data.key_version)
            sequence.writeContext(1, [&](Writer & field) { field.writeUInt32(*data.key_version); });
        sequence.writeContext(2, [&](Writer & field) { field.writeOctetString(data.cipher); });
    });
}

EncryptedData decodeEncryptedData(std::string_view der)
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

String encodeEncTicketPart(const EncTicketPart & part)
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

String encodeEncKDCReplyPart(const EncKDCReplyPart & part, UInt32 application_number)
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

String encodeKDCReply(Int32 message_type, const PrincipalName & client, std::string_view ticket_der, const EncryptedData & encrypted_part)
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

String encodeKRBError(Int32 error_code, const PrincipalName & server, std::optional<String> data = {})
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

String encodeMethodData(const VectorWithMemoryTracking<std::pair<Int32, String>> & methods)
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

String encodeETypeInfo2(const VectorWithMemoryTracking<Int32> & types)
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

DecodedRequest decodeKDCRequest(std::string_view der)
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

String frame(std::string_view message)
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

        UInt32 flags = TicketFlag::INITIAL;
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

        if (request.body.options & KDCOption::RENEW)
        {
            if (!(ticket.flags & TicketFlag::RENEWABLE) || !(ap_request.ticket.server == server))
                return encodeKRBError(ErrorCode::KDC_ERR_BADOPTION, server);
            return issue(MessageType::TGS_REP, ticket.client, server, ticket_key->second, request.body, ticket.flags, ticket.key,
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
        UInt32 flags = ticket.flags & ~(TicketFlag::INITIAL | TicketFlag::PRE_AUTHENT);
        return issue(MessageType::TGS_REP, ticket.client, issued, server_key->second, request.body, flags, ticket.key,
            KeyUsage::TGS_REP_ENCRYPTED_PART_SESSION_KEY, {}, ticket.auth_time, ticket.renew_till);
    }

    std::mutex mutex;
    std::map<String, VectorWithMemoryTracking<ClientKey>> client_keys;
    std::map<String, EncryptionKey> service_keys;
    std::map<String, String> referrals;
};

/// Keytab bytes in the format `0x0502`.
String makeKeytab(const VectorWithMemoryTracking<std::pair<PrincipalName, std::pair<EncryptionKey, UInt32>>> & entries)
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

String makeConfig(const VectorWithMemoryTracking<std::pair<String, VectorWithMemoryTracking<UInt16>>> & realms, const String & extra = "")
{
    String text = "[libdefaults]\n default_realm = " + realms.front().first + "\n ticket_lifetime = 10h\n renew_lifetime = 7d\n" + extra
        + "[realms]\n";
    for (const auto & [name, ports] : realms)
    {
        text += " " + name + " = {\n";
        for (UInt16 port : ports)
            text += "  kdc = 127.0.0.1:" + std::to_string(port) + "\n";
        text += " }\n";
    }
    return text;
}

/// A port on which nothing listens (taken from a socket that is closed again).
UInt16 closedPort()
{
    Poco::Net::ServerSocket socket(Poco::Net::SocketAddress("127.0.0.1", 0));
    UInt16 port = socket.address().port();
    socket.close();
    return port;
}

template <typename F>
String expectKerberosError(F && f, int code = ErrorCodes::KERBEROS_ERROR)
{
    try
    {
        f();
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), code) << e.message();
        return e.message();
    }
    ADD_FAILURE() << "no exception";
    return {};
}

/// One realm `TEST.LOCAL` with a fake KDC, a client `alice` with AES keys and a service `svc/host`.
class KerberosKDCClientTest : public ::testing::Test
{
protected:
    void SetUp() override
    {
        alice = PrincipalName::parse("alice@TEST.LOCAL");
        service = PrincipalName::parse("svc/host@TEST.LOCAL");
        service.type = NameType::SRV_HST;
        alice_aes256 = generateRandomKey(AES256);
        alice_aes128 = generateRandomKey(AES128);
        realm.addClientKey(alice, alice_aes256);
        realm.addClientKey(alice, alice_aes128);
        realm.addServiceKey(service, generateRandomKey(AES128_SHA2));
        keytab = Keytab::parse(makeKeytab({{alice, {alice_aes256, 1}}, {alice, {alice_aes128, 1}}}));
        server = std::make_unique<FakeKDCServer>([this](std::string_view request) { return realm.handle(request); });
        config = Config::parse(makeConfig({{"TEST.LOCAL", {server->getPort()}}}));
    }

    KDCClient makeClient(KDCTransportSettings settings = {}) const
    {
        return KDCClient(config, std::make_shared<KDCTCPTransport>(config, settings));
    }

    FakeRealm realm{"TEST.LOCAL"};
    PrincipalName alice;
    PrincipalName service;
    EncryptionKey alice_aes256;
    EncryptionKey alice_aes128;
    Keytab keytab;
    std::unique_ptr<FakeKDCServer> server;
    std::shared_ptr<const Config> config;
};

}

TEST_F(KerberosKDCClientTest, PreauthenticationRequiredThenSuccess)
{
    realm.etype_info_types = {AES128, AES256};
    Credential tgt = makeClient().getInitialCredential(keytab, alice);
    EXPECT_EQ(realm.requests.size(), 2);
    EXPECT_EQ(realm.preauthentication_type_used, AES128);
    EXPECT_EQ(tgt.client, alice);
    EXPECT_EQ(tgt.server, PrincipalName::ticketGrantingService("TEST.LOCAL", "TEST.LOCAL"));
    EXPECT_TRUE(tgt.ticket_flags & TicketFlag::PRE_AUTHENT);
    EXPECT_TRUE(tgt.ticket_flags & TicketFlag::RENEWABLE);
    EXPECT_GT(tgt.renew_till, tgt.end_time);
    EXPECT_GT(tgt.end_time, currentTime().seconds);
    EXPECT_EQ(tgt.session_key.type, AES256);
    EXPECT_FALSE(tgt.ticket.empty());

    DecodedRequest first = decodeKDCRequest(realm.requests.at(0));
    EXPECT_TRUE(first.preauthentication_data.empty());
    EXPECT_EQ(first.body.encryption_types, (VectorWithMemoryTracking<Int32>{AES256, AES128, AES256_SHA2, AES128_SHA2}));
    EXPECT_NE(first.body.nonce, decodeKDCRequest(realm.requests.at(1)).body.nonce);
    EXPECT_LT(first.body.nonce, 0x80000000U);
}

TEST_F(KerberosKDCClientTest, PreauthenticationWithoutETypeInfo)
{
    realm.etype_info_types.clear();
    makeClient().getInitialCredential(keytab, alice);
    EXPECT_EQ(realm.preauthentication_type_used, AES256);
}

TEST_F(KerberosKDCClientTest, DirectSuccess)
{
    realm.require_preauthentication = false;
    InitialCredentialOptions options;
    options.lifetime = 600;
    options.renew_lifetime = 0;
    Credential tgt = makeClient().getInitialCredential(keytab, alice, options);
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_FALSE(tgt.ticket_flags & TicketFlag::RENEWABLE);
    EXPECT_LE(tgt.end_time, currentTime().seconds + 600);
    EXPECT_FALSE(decodeKDCRequest(realm.requests.at(0)).body.options & KDCOption::RENEWABLE);
}

TEST_F(KerberosKDCClientTest, KeytabOrderAndOnlyKeyTypes)
{
    /// The keytab has only aes128: it comes first in the request.
    Keytab only_aes128 = Keytab::parse(makeKeytab({{alice, {alice_aes128, 1}}}));
    realm.etype_info_types = {AES256, AES128};
    Credential tgt = makeClient().getInitialCredential(only_aes128, alice);
    EXPECT_EQ(realm.preauthentication_type_used, AES128);
    EXPECT_EQ(decodeKDCRequest(realm.requests.at(0)).body.encryption_types.front(), AES128);
    EXPECT_EQ(tgt.session_key.type, AES128);
}

TEST_F(KerberosKDCClientTest, NoSuitableKey)
{
    EncryptionKey rc4{23, String(16, 'x')};
    Keytab rc4_keytab = Keytab::parse(makeKeytab({{alice, {rc4, 1}}}));
    String message = expectKerberosError([&] { makeClient().getInitialCredential(rc4_keytab, alice); });
    EXPECT_NE(message.find("Keytab contains no suitable keys for alice@TEST.LOCAL"), String::npos) << message;
    EXPECT_NE(message.find("arcfour-hmac"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());
}

TEST_F(KerberosKDCClientTest, WrongKey)
{
    Keytab wrong = Keytab::parse(makeKeytab({{alice, {generateRandomKey(AES256), 1}}}));
    String message = expectKerberosError([&] { makeClient().getInitialCredential(wrong, alice); });
    EXPECT_NE(message.find("Preauthentication failed"), String::npos) << message;
    EXPECT_EQ(realm.requests.size(), 2);
}

TEST_F(KerberosKDCClientTest, WrongKeyWithoutPreauthentication)
{
    realm.require_preauthentication = false;
    Keytab wrong = Keytab::parse(makeKeytab({{alice, {generateRandomKey(AES256), 1}}}));
    String message = expectKerberosError([&] { makeClient().getInitialCredential(wrong, alice); });
    EXPECT_NE(message.find("Decrypt integrity check failed"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, UnknownClient)
{
    PrincipalName bob = PrincipalName::parse("bob@TEST.LOCAL");
    Keytab bob_keytab = Keytab::parse(makeKeytab({{bob, {generateRandomKey(AES256), 1}}}));
    String message = expectKerberosError([&] { makeClient().getInitialCredential(bob_keytab, bob); });
    EXPECT_NE(message.find("Client not found in Kerberos database"), String::npos) << message;
    EXPECT_NE(message.find("error code 6"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, ErrorMapping)
{
    realm.force_error = ErrorCode::KRB_AP_ERR_SKEW;
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("Clock skew too great"), String::npos) << message;

    /// PREAUTH_REQUIRED twice: only one retry.
    realm.force_error = ErrorCode::KDC_ERR_PREAUTH_REQUIRED;
    realm.requests.clear();
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_EQ(realm.requests.size(), 1) << message;
}

TEST_F(KerberosKDCClientTest, PreauthenticationRequiredWithoutMethodData)
{
    realm.raw_response = [&](std::string_view) { return Response{frame(encodeKRBError(ErrorCode::KDC_ERR_PREAUTH_REQUIRED, service)), false}; };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("no METHOD-DATA"), String::npos) << message;

    realm.raw_response = [&](std::string_view)
    {
        return Response{frame(encodeKRBError(ErrorCode::KDC_ERR_PREAUTH_REQUIRED, service, encodeMethodData({{136, "x"}}))), false};
    };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("does not offer encrypted timestamp"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, WrongNonce)
{
    realm.tamper = [](ReplyParts & parts) { parts.part.nonce ^= 1; };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("nonce"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, WrongClientName)
{
    realm.tamper = [](ReplyParts & parts) { parts.client = PrincipalName::parse("mallory@TEST.LOCAL"); };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("mallory"), String::npos) << message;

    realm.tamper = [](ReplyParts & parts) { parts.client.realm = "EVIL.LOCAL"; };
    expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
}

TEST_F(KerberosKDCClientTest, WrongServerName)
{
    realm.tamper = [](ReplyParts & parts)
    {
        parts.part.server = PrincipalName::ticketGrantingService("EVIL.LOCAL", "TEST.LOCAL");
        parts.ticket_server = parts.part.server;
    };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("instead of krbtgt/TEST.LOCAL@TEST.LOCAL"), String::npos) << message;

    /// The ticket and the encrypted part disagree.
    realm.tamper = [](ReplyParts & parts) { parts.ticket_server = PrincipalName::parse("other/x@TEST.LOCAL"); };
    expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
}

TEST_F(KerberosKDCClientTest, UnsupportedSessionKey)
{
    realm.tamper = [](ReplyParts & parts) { parts.part.key = EncryptionKey{23, String(16, 'k')}; };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("arcfour-hmac"), String::npos) << message;

    /// A supported type that was not requested.
    config = Config::parse(makeConfig({{"TEST.LOCAL", {server->getPort()}}}, " permitted_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96\n"));
    realm.tamper = [](ReplyParts & parts) { parts.part.key = generateRandomKey(AES128_SHA2); };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("was not requested"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, BadTimes)
{
    realm.tamper = [](ReplyParts & parts) { parts.part.start_time = currentTime().seconds + 3600; };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("Clock skew too great"), String::npos) << message;

    realm.tamper = [](ReplyParts & parts) { parts.part.end_time = currentTime().seconds - 10; };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("already ended"), String::npos) << message;

    realm.tamper = [](ReplyParts & parts) { parts.part.end_time += 100000; };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("later than requested"), String::npos) << message;

    realm.tamper = [](ReplyParts & parts) { parts.part.flags |= TicketFlag::INVALID; };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("invalid"), String::npos) << message;

    realm.tamper = [](ReplyParts & parts) { parts.part.addresses.push_back(HostAddress{2, String("\x7f\x00\x00\x01", 4)}); };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("bound to client addresses"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, GarbageReplies)
{
    realm.raw_response = [](std::string_view) { return Response{frame("\x30\x03\x02\x01"), false}; };
    expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });

    realm.raw_response = [](std::string_view) { return Response{frame(String(100, '\x6b')), false}; };
    expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });

    /// A valid DER message of the wrong type.
    realm.raw_response = [](std::string_view) { return Response{frame(encodeAPReply(EncryptedData{AES256, {}, "x"})), false}; };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("instead of AS-REP"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, BadFraming)
{
    /// Truncated: the length says 100, 10 bytes come.
    realm.raw_response = [](std::string_view) { return Response{frame(String(100, 'x')).substr(0, 14), false}; };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("Cannot contact any KDC for realm 'TEST.LOCAL'"), String::npos) << message;
    EXPECT_NE(message.find("closed the connection"), String::npos) << message;

    /// Oversized: refused before reading or allocating.
    realm.raw_response = [](std::string_view) { return Response{String("\x00\x20\x00\x00", 4), false}; };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("more than the limit"), String::npos) << message;

    realm.raw_response = [](std::string_view) { return Response{String("\x80\x00\x00\x01x", 5), false}; };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("reserved high bit"), String::npos) << message;

    realm.raw_response = [](std::string_view) { return Response{String("\x00\x00\x00\x00", 4), false}; };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("empty reply"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, ConnectionRefusedThenSecondKDC)
{
    config = Config::parse(makeConfig({{"TEST.LOCAL", {closedPort(), server->getPort()}}}));
    Credential tgt = makeClient().getInitialCredential(keytab, alice);
    EXPECT_EQ(tgt.client, alice);

    config = Config::parse(makeConfig({{"TEST.LOCAL", {closedPort()}}}));
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("Cannot contact any KDC for realm 'TEST.LOCAL'"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, Timeout)
{
    realm.raw_response = [](std::string_view) { return Response{{}, true}; };
    KDCTransportSettings settings;
    settings.exchange_timeout = Poco::Timespan(0, 300000);
    Stopwatch watch;
    String message = expectKerberosError([&] { makeClient(settings).getInitialCredential(keytab, alice); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("Timeout"), String::npos) << message;
    EXPECT_LT(watch.elapsedSeconds(), 5);
}

TEST_F(KerberosKDCClientTest, NoKDCForRealm)
{
    config = Config::parse("[libdefaults]\n default_realm = TEST.LOCAL\n");
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("Cannot find KDC for realm \"TEST.LOCAL\""), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, ServiceTicket)
{
    KDCClient client = makeClient();
    Credential tgt = client.getInitialCredential(keytab, alice);
    ServiceTicket result = client.getServiceTicket(tgt, service);
    EXPECT_TRUE(result.cross_realm_tickets.empty());
    EXPECT_EQ(result.ticket.server, service);
    EXPECT_EQ(result.ticket.client, alice);
    EXPECT_LE(result.ticket.end_time, tgt.end_time);
    DecodedRequest request = decodeKDCRequest(realm.requests.back());
    EXPECT_EQ(request.message_type, MessageType::TGS_REQ);
    EXPECT_FALSE(request.body.options & KDCOption::CANONICALIZE);
    EXPECT_EQ(request.body.till, tgt.end_time);

    /// Unknown service and expired ticket map to the MIT texts.
    String message = expectKerberosError([&] { client.getServiceTicket(tgt, PrincipalName::parse("nosuch/host@TEST.LOCAL")); });
    EXPECT_NE(message.find("Server not found in Kerberos database"), String::npos) << message;
    realm.force_error = ErrorCode::KRB_AP_ERR_TKT_EXPIRED;
    message = expectKerberosError([&] { client.getServiceTicket(tgt, service); });
    EXPECT_NE(message.find("Ticket expired"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, ServiceTicketTampered)
{
    KDCClient client = makeClient();
    Credential tgt = client.getInitialCredential(keytab, alice);

    realm.tamper = [](ReplyParts & parts) { parts.part.nonce += 1; };
    expectKerberosError([&] { client.getServiceTicket(tgt, service); });

    realm.tamper = [](ReplyParts & parts)
    {
        parts.part.server = PrincipalName::parse("svc/other@TEST.LOCAL");
        parts.ticket_server = parts.part.server;
    };
    String message = expectKerberosError([&] { client.getServiceTicket(tgt, service); });
    EXPECT_NE(message.find("not the requested"), String::npos) << message;

    /// A referral when the realm is explicit is not followed.
    realm.tamper = [](ReplyParts & parts)
    {
        parts.part.server = PrincipalName::ticketGrantingService("OTHER.LOCAL", "TEST.LOCAL");
        parts.ticket_server = parts.part.server;
    };
    message = expectKerberosError([&] { client.getServiceTicket(tgt, service); });
    EXPECT_NE(message.find("not the requested"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, Renewal)
{
    KDCClient client = makeClient();
    Credential tgt = client.getInitialCredential(keytab, alice);
    Credential renewed = client.renewCredential(tgt);
    EXPECT_EQ(renewed.server, tgt.server);
    EXPECT_EQ(renewed.client, alice);
    EXPECT_EQ(renewed.renew_till, tgt.renew_till);
    EXPECT_NE(renewed.session_key.value, tgt.session_key.value);
    DecodedRequest request = decodeKDCRequest(realm.requests.back());
    EXPECT_TRUE(request.body.options & KDCOption::RENEW);
    EXPECT_TRUE(request.body.options & KDCOption::RENEWABLE);
    EXPECT_EQ(request.body.till, tgt.renew_till);
    EXPECT_TRUE(renewed.ticket_flags & TicketFlag::RENEWABLE);

    InitialCredentialOptions options;
    options.renew_lifetime = 0;
    Credential not_renewable = client.getInitialCredential(keytab, alice, options);
    String message = expectKerberosError([&] { client.renewCredential(not_renewable); });
    EXPECT_NE(message.find("not renewable"), String::npos) << message;

    Credential past = tgt;
    past.renew_till = currentTime().seconds - 1;
    message = expectKerberosError([&] { client.renewCredential(past); });
    EXPECT_NE(message.find("Ticket expired"), String::npos) << message;

    realm.tamper = [](ReplyParts & parts) { parts.part.renew_till = *parts.part.renew_till + 1000; };
    message = expectKerberosError([&] { client.renewCredential(tgt); });
    EXPECT_NE(message.find("renewable for longer"), String::npos) << message;
}

namespace
{

/// Several realms, each with its own fake KDC; `R0` is the realm of `alice`.
class KerberosKDCReferralTest : public ::testing::Test
{
protected:
    void createRealms(size_t count)
    {
        for (size_t i = 0; i < count; ++i)
        {
            realms.push_back(std::make_unique<FakeRealm>("R" + std::to_string(i)));
            FakeRealm * realm = realms.back().get();
            servers.push_back(std::make_unique<FakeKDCServer>([realm](std::string_view request) { return realm->handle(request); }));
        }
        VectorWithMemoryTracking<std::pair<String, VectorWithMemoryTracking<UInt16>>> entries;
        for (size_t i = 0; i < count; ++i)
            entries.emplace_back(realms[i]->realm, VectorWithMemoryTracking<UInt16>{servers[i]->getPort()});
        config = Config::parse(makeConfig(entries));
        alice = PrincipalName::parse("alice@R0");
        EncryptionKey key = generateRandomKey(AES256);
        realms[0]->addClientKey(alice, key);
        keytab = Keytab::parse(makeKeytab({{alice, {key, 1}}}));
    }

    /// `from` trusts `to`: the KDC of `from` can issue `krbtgt/to@from`.
    void trust(size_t from, size_t to)
    {
        PrincipalName name = PrincipalName::ticketGrantingService(realms[to]->realm, realms[from]->realm);
        EncryptionKey key = generateRandomKey(AES256_SHA2);
        realms[from]->addServiceKey(name, key);
        realms[to]->addServiceKey(name, key);
    }

    PrincipalName addService(size_t index)
    {
        PrincipalName name = PrincipalName::parse("svc/host@" + realms[index]->realm);
        name.type = NameType::SRV_HST;
        realms[index]->addServiceKey(name, generateRandomKey(AES128));
        return name;
    }

    Credential getTGT() const { return KDCClient(config).getInitialCredential(keytab, alice); }

    VectorWithMemoryTracking<std::unique_ptr<FakeRealm>> realms;
    VectorWithMemoryTracking<std::unique_ptr<FakeKDCServer>> servers;
    std::shared_ptr<const Config> config;
    PrincipalName alice;
    Keytab keytab;
};

PrincipalName withoutRealm(PrincipalName name)
{
    name.realm.clear();
    return name;
}

}

TEST_F(KerberosKDCReferralTest, ReferralChain)
{
    createRealms(3);
    trust(0, 1);
    trust(1, 2);
    PrincipalName service = addService(2);
    realms[0]->addReferral("svc/host", "R1");
    realms[1]->addReferral("svc/host", "R2");

    ServiceTicket result = KDCClient(config).getServiceTicket(getTGT(), withoutRealm(service));
    EXPECT_EQ(result.ticket.server, service);
    ASSERT_EQ(result.cross_realm_tickets.size(), 2);
    EXPECT_EQ(result.cross_realm_tickets[0].server, PrincipalName::ticketGrantingService("R1", "R0"));
    EXPECT_EQ(result.cross_realm_tickets[1].server, PrincipalName::ticketGrantingService("R2", "R1"));
    DecodedRequest last = decodeKDCRequest(realms[2]->requests.back());
    EXPECT_TRUE(last.body.options & KDCOption::CANONICALIZE);
    EXPECT_EQ(last.body.realm, "R2");
}

TEST_F(KerberosKDCReferralTest, ExplicitRealmWithPath)
{
    createRealms(3);
    trust(0, 1);
    trust(1, 2);
    PrincipalName service = addService(2);
    /// R0 does not trust R2 directly: it sends the client to R1 on the way.
    realms[0]->addReferral("krbtgt/R2", "R1");

    ServiceTicket result = KDCClient(config).getServiceTicket(getTGT(), service);
    EXPECT_EQ(result.ticket.server, service);
    ASSERT_EQ(result.cross_realm_tickets.size(), 2);
    EXPECT_EQ(result.cross_realm_tickets[1].server, PrincipalName::ticketGrantingService("R2", "R1"));
    DecodedRequest first = decodeKDCRequest(realms[1]->requests.front());
    EXPECT_EQ(*first.body.server, PrincipalName::ticketGrantingService("R2", "R1"));
    EXPECT_FALSE(first.body.options & KDCOption::CANONICALIZE);
}

TEST_F(KerberosKDCReferralTest, ReferralLoop)
{
    createRealms(2);
    trust(0, 1);
    trust(1, 0);
    realms[0]->addReferral("svc/host", "R1");
    realms[1]->addReferral("svc/host", "R0");
    PrincipalName service = PrincipalName::parse("svc/host");
    service.realm.clear();
    String message = expectKerberosError([&] { KDCClient(config).getServiceTicket(getTGT(), service); });
    EXPECT_NE(message.find("Referral loop"), String::npos) << message;
}

TEST_F(KerberosKDCReferralTest, HopLimit)
{
    size_t count = KDCClient::MAX_REALM_HOPS + 2;
    createRealms(count);
    for (size_t i = 0; i + 1 < count; ++i)
    {
        trust(i, i + 1);
        realms[i]->addReferral("svc/host", realms[i + 1]->realm);
    }
    addService(count - 1);
    PrincipalName service = PrincipalName::parse("svc/host");
    service.realm.clear();
    String message = expectKerberosError([&] { KDCClient(config).getServiceTicket(getTGT(), service); });
    EXPECT_NE(message.find("Too many referrals"), String::npos) << message;
    EXPECT_TRUE(realms[count - 1]->requests.empty());

    /// One realm less is within the limit.
    PrincipalName reachable = addService(count - 2);
    ServiceTicket result = KDCClient(config).getServiceTicket(getTGT(), withoutRealm(reachable));
    EXPECT_EQ(result.ticket.server, reachable);
    EXPECT_EQ(result.cross_realm_tickets.size(), KDCClient::MAX_REALM_HOPS);
}

TEST_F(KerberosKDCReferralTest, HostBasedServicePrincipal)
{
    auto mapping = Config::parse("[libdefaults]\n default_realm = R0\n[domain_realm]\n .other.example = R1\n");
    PrincipalName name = makeHostBasedServicePrincipal(*mapping, "kafka", "Broker.Other.Example");
    EXPECT_EQ(name.toString(), "kafka/broker.other.example@R1");
    EXPECT_EQ(name.type, NameType::SRV_HST);
    EXPECT_EQ(makeHostBasedServicePrincipal(*mapping, "kafka", "broker").realm, "");
}

namespace
{

class KerberosKDCCacheTest : public KerberosKDCClientTest
{
protected:
    void SetUp() override
    {
        KerberosKDCClientTest::SetUp();
        directory = std::filesystem::temp_directory_path() / ("kerberos_kdc_cache_test_" + std::to_string(getpid()) + "_"
            + ::testing::UnitTest::GetInstance()->current_test_info()->name());
        std::filesystem::create_directories(directory);
        cache_name = "FILE:" + (directory / "ccache").string();
        CredentialCacheContents contents;
        contents.default_principal = alice;
        contents.credentials.push_back(makeClient().getInitialCredential(keytab, alice));
        storeCredentialCache(cache_name, contents);
        realm.requests.clear();
    }

    void TearDown() override { std::filesystem::remove_all(directory); }

    std::filesystem::path directory;
    String cache_name;
};

}

TEST_F(KerberosKDCCacheTest, MissThenHit)
{
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    EXPECT_EQ(first.server, service);
    EXPECT_EQ(realm.requests.size(), 1);

    auto contents = loadCredentialCache(cache_name);
    ASSERT_TRUE(contents);
    EXPECT_EQ(contents->credentials.size(), 2);
    ASSERT_TRUE(contents->findCredential(service));

    Credential second = getServiceTicketUsingCache(client, cache_name, service);
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_EQ(second.session_key.value, first.session_key.value);

    /// Without realm, the cached ticket of the realm of the client is found.
    getServiceTicketUsingCache(client, cache_name, withoutRealm(service));
    EXPECT_EQ(realm.requests.size(), 1);
}

TEST_F(KerberosKDCCacheTest, ExpiredServiceTicket)
{
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    auto contents = loadCredentialCache(cache_name);
    for (auto & credential : contents->credentials)
        if (credential.server == service)
            credential.end_time = currentTime().seconds - 1;
    storeCredentialCache(cache_name, *contents);

    Credential second = getServiceTicketUsingCache(client, cache_name, service);
    EXPECT_EQ(realm.requests.size(), 2);
    EXPECT_NE(second.session_key.value, first.session_key.value);
    EXPECT_EQ(loadCredentialCache(cache_name)->credentials.size(), 2);
}

TEST_F(KerberosKDCCacheTest, ExpiredTicketGrantingTicket)
{
    auto contents = loadCredentialCache(cache_name);
    contents->credentials.front().end_time = currentTime().seconds - 1;
    storeCredentialCache(cache_name, *contents);
    String message = expectKerberosError([&] { getServiceTicketUsingCache(makeClient(), cache_name, service); });
    EXPECT_NE(message.find("Ticket expired"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());
}

TEST_F(KerberosKDCCacheTest, Errors)
{
    PrincipalName bob = PrincipalName::parse("bob@TEST.LOCAL");
    String message = expectKerberosError([&] { getServiceTicketUsingCache(makeClient(), cache_name, service, &bob); });
    EXPECT_NE(message.find("Principal in credential cache does not match desired name"), String::npos) << message;

    message = expectKerberosError([&] { getServiceTicketUsingCache(makeClient(), "FILE:" + (directory / "none").string(), service); });
    EXPECT_NE(message.find("No credentials cache found"), String::npos) << message;

    CredentialCacheContents empty;
    empty.default_principal = alice;
    storeCredentialCache(cache_name, empty);
    message = expectKerberosError([&] { getServiceTicketUsingCache(makeClient(), cache_name, service); });
    EXPECT_NE(message.find("Matching credential not found"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());
}

TEST_F(KerberosKDCCacheTest, NotWritableCacheKeepsTicketsInMemory)
{
    if (::geteuid() == 0)
        GTEST_SKIP() << "root ignores directory permissions";
    /// The directory of the cache becomes read only, so the temporary file of the store cannot be created.
    String file_cache = "FILE:" + (directory / "sub" / "ccache").string();
    std::filesystem::create_directories(directory / "sub");
    storeCredentialCache(file_cache, *loadCredentialCache(cache_name));
    std::filesystem::permissions(directory / "sub", std::filesystem::perms::owner_read | std::filesystem::perms::owner_exec);
    /// The ticket is used, as MIT does, and kept in the process, so the KDC is asked only once.
    Credential first = getServiceTicketUsingCache(makeClient(), file_cache, service);
    EXPECT_EQ(realm.requests.size(), 1);
    Credential second = getServiceTicketUsingCache(makeClient(), file_cache, service);
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_EQ(second.session_key.value, first.session_key.value);
    EXPECT_EQ(loadCredentialCache(file_cache)->credentials.size(), 1);
    std::filesystem::permissions(directory / "sub", std::filesystem::perms::owner_all);
}

TEST_F(KerberosKDCCacheTest, NotWritableCacheRefusedTicketIsNotReturnedAgain)
{
    if (::geteuid() == 0)
        GTEST_SKIP() << "root ignores directory permissions";
    const auto read_only = std::filesystem::perms::owner_read | std::filesystem::perms::owner_exec;
    String file_cache = "FILE:" + (directory / "sub" / "ccache").string();
    std::filesystem::create_directories(directory / "sub");
    storeCredentialCache(file_cache, *loadCredentialCache(cache_name));
    Credential on_disk = getServiceTicketUsingCache(makeClient(), file_cache, service);
    std::filesystem::permissions(directory / "sub", read_only);
    realm.requests.clear();

    /// The server refused the ticket of the cache: the new one stays in memory and wins from now on.
    Credential replaced = getServiceTicketUsingCache(makeClient(), file_cache, service, nullptr, CachedServiceTicket::Replace, &on_disk.ticket);
    EXPECT_NE(replaced.session_key.value, on_disk.session_key.value);
    EXPECT_EQ(getServiceTicketUsingCache(makeClient(), file_cache, service).session_key.value, replaced.session_key.value);
    EXPECT_EQ(realm.requests.size(), 1);

    /// A refused ticket of the process is not returned again either.
    Credential again = getServiceTicketUsingCache(makeClient(), file_cache, service, nullptr, CachedServiceTicket::Replace, &replaced.ticket);
    EXPECT_NE(again.session_key.value, replaced.session_key.value);
    EXPECT_EQ(getServiceTicketUsingCache(makeClient(), file_cache, service).session_key.value, again.session_key.value);
    EXPECT_EQ(realm.requests.size(), 2);

    /// When the cache can be written again, the new ticket replaces the refused tickets of the service there.
    std::filesystem::permissions(directory / "sub", std::filesystem::perms::owner_all);
    Credential stored = getServiceTicketUsingCache(makeClient(), file_cache, service, nullptr, CachedServiceTicket::Replace, &again.ticket);
    EXPECT_EQ(realm.requests.size(), 3);
    auto contents = loadCredentialCache(file_cache);
    ASSERT_TRUE(contents);
    EXPECT_EQ(std::count_if(contents->credentials.begin(), contents->credentials.end(),
        [&](const Credential & credential) { return credential.server == service; }), 1);
    EXPECT_EQ(contents->findCredential(service)->session_key.value, stored.session_key.value);
    EXPECT_EQ(getServiceTicketUsingCache(makeClient(), file_cache, service).session_key.value, stored.session_key.value);
    EXPECT_EQ(realm.requests.size(), 3);
}

TEST_F(KerberosKDCCacheTest, ReplaceRemovesOnlyTheRefusedTicket)
{
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    /// MIT appends, so the cache may have another ticket for the service, here one that lasts longer than a new one.
    Credential duplicate = client.getServiceTicket(*loadCredentialCache(cache_name)->findTicketGrantingTicket(), service).ticket;
    duplicate.end_time += 3600;
    updateCredentialCache(cache_name, [&](std::optional<CredentialCacheContents> & current)
    {
        current->credentials.push_back(duplicate);
        return true;
    });
    EXPECT_EQ(getServiceTicketUsingCache(client, cache_name, service).session_key.value, duplicate.session_key.value);
    realm.requests.clear();

    /// The server refused it: the other ticket, which no server refused, is used without asking the KDC.
    Credential other = getServiceTicketUsingCache(client, cache_name, service, nullptr, CachedServiceTicket::Replace, &duplicate.ticket);
    EXPECT_EQ(other.session_key.value, first.session_key.value);
    EXPECT_TRUE(realm.requests.empty());

    /// That one is refused too: a new ticket replaces both refused tickets in the cache.
    Credential replaced = getServiceTicketUsingCache(client, cache_name, service, nullptr, CachedServiceTicket::Replace, &first.ticket);
    EXPECT_EQ(realm.requests.size(), 1);
    auto contents = loadCredentialCache(cache_name);
    ASSERT_TRUE(contents);
    EXPECT_EQ(std::count_if(contents->credentials.begin(), contents->credentials.end(),
        [&](const Credential & credential) { return credential.server == service; }), 1);
    EXPECT_EQ(getServiceTicketUsingCache(client, cache_name, service).session_key.value, replaced.session_key.value);
    EXPECT_EQ(realm.requests.size(), 1);
}

TEST_F(KerberosKDCCacheTest, ConcurrentRetryReusesTheReplacement)
{
    KDCClient client = makeClient();
    Credential refused = getServiceTicketUsingCache(client, cache_name, service);
    realm.requests.clear();
    /// Two connections were refused the same ticket. The first retry gets a new one; the second one finds it and uses it,
    /// it is not refused because the server never saw it.
    Credential first_retry = getServiceTicketUsingCache(client, cache_name, service, nullptr, CachedServiceTicket::Replace, &refused.ticket);
    EXPECT_EQ(realm.requests.size(), 1);
    Credential second_retry = getServiceTicketUsingCache(client, cache_name, service, nullptr, CachedServiceTicket::Replace, &refused.ticket);
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_EQ(second_retry.session_key.value, first_retry.session_key.value);
    EXPECT_EQ(getServiceTicketUsingCache(client, cache_name, service).session_key.value, first_retry.session_key.value);
    EXPECT_EQ(realm.requests.size(), 1);
}

TEST_F(KerberosKDCCacheTest, UserToUserEntryIsKept)
{
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    /// Another reader of the cache has a user to user ticket for the same names, issued later than ours.
    updateCredentialCache(cache_name, [&](std::optional<CredentialCacheContents> & current)
    {
        Credential user_to_user = first;
        user_to_user.is_user_to_user = true;
        user_to_user.start_time += 100;
        user_to_user.ticket += "u2u";
        std::erase_if(current->credentials, [&](const Credential & credential) { return credential.server == service; });
        current->credentials.push_back(user_to_user);
        return true;
    });
    realm.requests.clear();

    /// It is not used, and neither the new ticket nor a `Replace` overwrites or removes it.
    Credential ordinary = getServiceTicketUsingCache(client, cache_name, service);
    EXPECT_EQ(realm.requests.size(), 1);
    getServiceTicketUsingCache(client, cache_name, service, nullptr, CachedServiceTicket::Replace, &ordinary.ticket);
    EXPECT_EQ(realm.requests.size(), 2);
    auto contents = loadCredentialCache(cache_name);
    ASSERT_TRUE(contents);
    EXPECT_EQ(std::count_if(contents->credentials.begin(), contents->credentials.end(),
        [&](const Credential & credential) { return credential.server == service && credential.is_user_to_user; }), 1);
    EXPECT_EQ(std::count_if(contents->credentials.begin(), contents->credentials.end(),
        [&](const Credential & credential) { return credential.server == service && !credential.is_user_to_user; }), 1);
}

TEST_F(KerberosKDCCacheTest, TicketsKeptInMemoryAreStoredByTheNextWrite)
{
    if (::geteuid() == 0)
        GTEST_SKIP() << "root ignores directory permissions";
    PrincipalName other_service = PrincipalName::parse("svc/other@TEST.LOCAL");
    other_service.type = NameType::SRV_HST;
    realm.addServiceKey(other_service, generateRandomKey(AES128_SHA2));
    String file_cache = "FILE:" + (directory / "sub" / "ccache").string();
    std::filesystem::create_directories(directory / "sub");
    storeCredentialCache(file_cache, *loadCredentialCache(cache_name));
    std::filesystem::permissions(directory / "sub", std::filesystem::perms::owner_read | std::filesystem::perms::owner_exec);
    Credential in_memory = getServiceTicketUsingCache(makeClient(), file_cache, service);
    std::filesystem::permissions(directory / "sub", std::filesystem::perms::owner_all);

    /// The write for another service stores the ticket kept in memory too, so it is not asked from the KDC again.
    getServiceTicketUsingCache(makeClient(), file_cache, other_service);
    EXPECT_EQ(realm.requests.size(), 2);
    auto contents = loadCredentialCache(file_cache);
    ASSERT_TRUE(contents);
    ASSERT_TRUE(contents->findCredential(service));
    EXPECT_EQ(contents->findCredential(service)->session_key.value, in_memory.session_key.value);
    EXPECT_EQ(getServiceTicketUsingCache(makeClient(), file_cache, service).session_key.value, in_memory.session_key.value);
    EXPECT_EQ(realm.requests.size(), 2);
}

TEST_F(KerberosKDCClientTest, MixedKeyVersionsAskForTheTypesOfTheNewestKeyFirst)
{
    /// A partly rotated keytab: the AES256 key is of the old version 1, the KDC has version 2 of both types.
    PrincipalName bob = PrincipalName::parse("bob@TEST.LOCAL");
    EncryptionKey new_aes256 = generateRandomKey(AES256);
    EncryptionKey new_aes128 = generateRandomKey(AES128);
    realm.addClientKey(bob, new_aes256, 2);
    realm.addClientKey(bob, new_aes128, 2);
    realm.require_preauthentication = false;
    Keytab rotated = Keytab::parse(makeKeytab({{bob, {generateRandomKey(AES256), 1}}, {bob, {new_aes128, 2}}}));

    /// As MIT, the type of the key of the highest version comes first, so the KDC answers with a key we have.
    Credential tgt = makeClient().getInitialCredential(rotated, bob);
    EXPECT_EQ(tgt.client, bob);
    DecodedRequest request = decodeKDCRequest(realm.requests.at(0));
    EXPECT_EQ(request.body.encryption_types, (VectorWithMemoryTracking<Int32>{AES128, AES256, AES256_SHA2, AES128_SHA2}));
}

namespace
{

/// Sets an environment variable for the lifetime of the object.
struct ScopedEnvironmentVariable
{
    ScopedEnvironmentVariable(const char * name_, const String & value) : name(name_)
    {
        if (const char * old = clickhouseGetEnv(name_))
            saved = old;
        ::setenv(name_, value.c_str(), 1); // NOLINT(concurrency-mt-unsafe)
    }

    ~ScopedEnvironmentVariable()
    {
        if (saved)
            ::setenv(name, saved->c_str(), 1); // NOLINT(concurrency-mt-unsafe)
        else
            unsetEnvironmentVariable(name);
    }

    const char * name;
    std::optional<String> saved;
};

}

TEST_F(KerberosKDCCacheTest, KerberosInitReplacesPostdatedTicketGrantingTicket)
{
    /// `kinit -s` left a postdated ticket granting ticket that is not valid yet; it must not win over a usable new one.
    const Int64 now = currentTime().seconds;
    updateCredentialCache(cache_name, [&](std::optional<CredentialCacheContents> & current)
    {
        Credential & postdated = current->credentials.front();
        postdated.start_time = now + 3600;
        postdated.end_time = now + 7200;
        postdated.ticket_flags = TicketFlag::INVALID;
        return true;
    });
    const auto config_path = directory / "krb5.conf";
    const auto keytab_path = directory / "keytab";
    {
        std::ofstream config_file(config_path);
        config_file << makeConfig({{"TEST.LOCAL", {server->getPort()}}});
        std::ofstream keytab_file(keytab_path, std::ios::binary);
        keytab_file << makeKeytab({{alice, {alice_aes256, 1}}, {alice, {alice_aes128, 1}}});
    }
    ScopedEnvironmentVariable environment("KRB5_CONFIG", config_path.string());

    kerberosInit(keytab_path.string(), "alice@TEST.LOCAL", cache_name);
    EXPECT_EQ(realm.requests.size(), 2);
    auto contents = loadCredentialCache(cache_name);
    ASSERT_TRUE(contents);
    const Credential * tgt = contents->findTicketGrantingTicket();
    ASSERT_TRUE(tgt);
    EXPECT_LE(tgt->start_time, currentTime().seconds);
    EXPECT_TRUE(isCredentialUsable(*tgt, currentTime().seconds, 300));
    /// The service ticket is obtained with it.
    getServiceTicketUsingCache(makeClient(), cache_name, service);
}

TEST_F(KerberosKDCCacheTest, TicketOfAnotherRealmDoesNotMatchUnknownRealm)
{
    /// A ticket with the name of the service, but of another realm than that of the client.
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    auto contents = loadCredentialCache(cache_name);
    for (auto & credential : contents->credentials)
        if (credential.server == service)
            credential.server.realm = "OTHER.REALM";
    storeCredentialCache(cache_name, *contents);
    realm.requests.clear();

    Credential second = getServiceTicketUsingCache(client, cache_name, withoutRealm(service));
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_EQ(second.server, service);
    /// The ticket of the realm of the client is found by the name without realm.
    getServiceTicketUsingCache(client, cache_name, withoutRealm(service));
    EXPECT_EQ(realm.requests.size(), 1);
}

TEST_F(KerberosKDCCacheTest, ReplaceCachedTicket)
{
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    Credential second = getServiceTicketUsingCache(client, cache_name, service, nullptr, CachedServiceTicket::Replace, &first.ticket);
    EXPECT_EQ(realm.requests.size(), 2);
    EXPECT_NE(second.session_key.value, first.session_key.value);
    auto contents = loadCredentialCache(cache_name);
    ASSERT_TRUE(contents);
    EXPECT_EQ(contents->credentials.size(), 2);
    EXPECT_EQ(contents->findCredential(service)->session_key.value, second.session_key.value);
    /// The next call uses the new ticket.
    EXPECT_EQ(getServiceTicketUsingCache(client, cache_name, service).session_key.value, second.session_key.value);
    EXPECT_EQ(realm.requests.size(), 2);
}

TEST_F(KerberosKDCCacheTest, UnusableCachedTickets)
{
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    auto contents = loadCredentialCache(cache_name);
    for (auto & credential : contents->credentials)
        if (credential.server == service)
            credential.is_user_to_user = true;
    storeCredentialCache(cache_name, *contents);
    realm.requests.clear();
    /// A user to user ticket is not used, a new one is obtained.
    getServiceTicketUsingCache(client, cache_name, service);
    EXPECT_EQ(realm.requests.size(), 1);

    Int64 now = currentTime().seconds;
    EXPECT_TRUE(isCredentialUsable(first, now, 300));
    EXPECT_FALSE(isCredentialUsable(first, now, 300, {first.session_key.type == AES256 ? AES128 : AES256}));
    Credential user_to_user = first;
    user_to_user.is_user_to_user = true;
    EXPECT_FALSE(isCredentialUsable(user_to_user, now, 300));
}

TEST_F(KerberosKDCClientTest, FastCookieIsEchoed)
{
    /// Shared with the thread of the fake KDC, which may outlive the locals of the test body.
    auto second_request_holder = std::make_shared<String>();
    realm.raw_response = [this, second_request_holder](std::string_view request) -> Response
    {
        if (realm.requests.size() == 1)
        {
            String methods = encodeMethodData({{PreauthenticationType::ENC_TIMESTAMP, ""}, {PreauthenticationType::FX_COOKIE, "kdc-state"}});
            return Response{frame(encodeKRBError(ErrorCode::KDC_ERR_PREAUTH_REQUIRED, PrincipalName::ticketGrantingService("TEST.LOCAL", "TEST.LOCAL"), methods)), false};
        }
        *second_request_holder = String(request);
        return Response{frame(encodeKRBError(ErrorCode::KDC_ERR_PREAUTH_FAILED, PrincipalName::ticketGrantingService("TEST.LOCAL", "TEST.LOCAL"))), false};
    };
    expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    DecodedRequest decoded = decodeKDCRequest(*second_request_holder);
    bool cookie_found = false;
    for (const auto & data : decoded.preauthentication_data)
        if (data.type == PreauthenticationType::FX_COOKIE && data.value == "kdc-state")
            cookie_found = true;
    EXPECT_TRUE(cookie_found);
}

TEST_F(KerberosKDCClientTest, UnavailableKDCIsSkipped)
{
    FakeKDCServer unavailable([](std::string_view)
    {
        return Response{frame(encodeKRBError(ErrorCode::KDC_ERR_SVC_UNAVAILABLE, PrincipalName::ticketGrantingService("TEST.LOCAL", "TEST.LOCAL"))), false};
    });
    config = Config::parse(makeConfig({{"TEST.LOCAL", {unavailable.getPort(), server->getPort()}}}));
    Credential tgt = makeClient().getInitialCredential(keytab, alice);
    EXPECT_EQ(tgt.client, alice);

    config = Config::parse(makeConfig({{"TEST.LOCAL", {unavailable.getPort()}}}));
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("the service is unavailable"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, PassedDeadline)
{
    KDCTCPTransport transport(config);
    /// A passed deadline is an unreachable KDC, as a refused connection, so that callers tolerate both alike.
    String message = expectKerberosError([&] { transport.exchangeBefore("TEST.LOCAL", "request", clock_gettime_ns() - 1); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("timeout exceeded"), String::npos) << message;
    try
    {
        transport.exchangeBefore("TEST.LOCAL", "request", clock_gettime_ns() - 1);
        ADD_FAILURE() << "No exception";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_TRUE(isKDCUnreachableError(e));
    }
    EXPECT_TRUE(realm.requests.empty());
}

TEST_F(KerberosKDCClientTest, LocalSocketErrorFailsTheAddress)
{
    KDCTCPTransport transport(config);
    /// No descriptor is left, so the socket of the connection gets `EMFILE`, which Poco throws as `Poco::IOException`
    /// rather than `Poco::Net::NetException`. It must be the failure of this address, as a refused connection.
    int lowest_free = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
    ASSERT_GE(lowest_free, 0);
    ::close(lowest_free);
    struct rlimit saved;
    ASSERT_EQ(::getrlimit(RLIMIT_NOFILE, &saved), 0);
    struct rlimit lowered = saved;
    lowered.rlim_cur = static_cast<rlim_t>(lowest_free);
    ASSERT_EQ(::setrlimit(RLIMIT_NOFILE, &lowered), 0);
    std::optional<String> message;
    bool unreachable = false;
    try
    {
        transport.exchangeBefore("TEST.LOCAL", "request", clock_gettime_ns() + 5'000'000'000);
    }
    catch (const DB::Exception & e)
    {
        message = e.message();
        unreachable = isKDCUnreachableError(e);
    }
    catch (...)
    {
        message = "other exception";
    }
    ASSERT_EQ(::setrlimit(RLIMIT_NOFILE, &saved), 0);
    ASSERT_TRUE(message);
    EXPECT_TRUE(unreachable) << *message;
    EXPECT_NE(message->find("Cannot contact any KDC for realm 'TEST.LOCAL'"), String::npos) << *message;
    EXPECT_NE(message->find("Too many open files"), String::npos) << *message;
    EXPECT_TRUE(realm.requests.empty());
}

TEST_F(KerberosKDCClientTest, LifetimeOverflow)
{
    InitialCredentialOptions options;
    options.lifetime = std::numeric_limits<Int64>::max();
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice, options); });
    EXPECT_NE(message.find("too long"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());
}

TEST(KerberosKDCClient, HostWithTrailingDot)
{
    auto config = Config::parse("[domain_realm]\n .example.com = EXAMPLE.COM\n");
    PrincipalName name = makeHostBasedServicePrincipal(*config, "kafka", "Broker.Example.Com.");
    EXPECT_EQ(name.toString(), "kafka/broker.example.com@EXAMPLE.COM");
}

TEST_F(KerberosKDCReferralTest, ReferralTicketIsCachedUnderRequestedName)
{
    createRealms(2);
    trust(0, 1);
    PrincipalName service = addService(1);
    realms[0]->addReferral("svc/host", "R1");

    std::filesystem::path directory = std::filesystem::temp_directory_path() / ("kerberos_referral_cache_test_" + std::to_string(getpid()));
    std::filesystem::create_directories(directory);
    String cache_name = "FILE:" + (directory / "ccache").string();
    CredentialCacheContents contents;
    contents.default_principal = alice;
    contents.credentials.push_back(getTGT());
    storeCredentialCache(cache_name, contents);

    KDCClient client(config);
    Credential first = getServiceTicketUsingCache(client, cache_name, withoutRealm(service));
    EXPECT_EQ(first.server, service);
    size_t requests = realms[0]->requests.size() + realms[1]->requests.size();

    /// As MIT: the ticket of R1 is also stored as `svc/host@`, and found by that name.
    auto stored = loadCredentialCache(cache_name);
    ASSERT_TRUE(stored);
    EXPECT_TRUE(stored->findCredential(withoutRealm(service)));
    Credential second = getServiceTicketUsingCache(client, cache_name, withoutRealm(service));
    EXPECT_EQ(second.session_key.value, first.session_key.value);
    EXPECT_EQ(realms[0]->requests.size() + realms[1]->requests.size(), requests);
    std::filesystem::remove_all(directory);
}

TEST_F(KerberosKDCReferralTest, ForeignRealmWithoutHomeTicketGrantingTicket)
{
    createRealms(2);
    trust(0, 1);
    PrincipalName service = addService(1);
    Credential cross_realm = KDCClient(config).getServiceTicket(getTGT(), service).cross_realm_tickets.at(0);

    std::filesystem::path directory = std::filesystem::temp_directory_path() / ("kerberos_foreign_realm_test_" + std::to_string(getpid()));
    std::filesystem::create_directories(directory);
    String cache_name = "FILE:" + (directory / "ccache").string();
    /// The cache has the ticket granting ticket of the realm of the service, but not the one of the home realm.
    CredentialCacheContents contents;
    contents.default_principal = alice;
    contents.credentials.push_back(cross_realm);
    storeCredentialCache(cache_name, contents);
    realms[0]->requests.clear();
    realms[1]->requests.clear();

    Credential ticket = getServiceTicketUsingCache(KDCClient(config), cache_name, service);
    EXPECT_EQ(ticket.server, service);
    EXPECT_TRUE(realms[0]->requests.empty());
    EXPECT_EQ(realms[1]->requests.size(), 1);
    /// The cached service ticket is returned without any ticket granting ticket.
    updateCredentialCache(cache_name, [&](std::optional<CredentialCacheContents> & current)
    {
        std::erase_if(current->credentials, [](const Credential & credential) { return credential.server.isTicketGrantingService(); });
        return true;
    });
    EXPECT_EQ(getServiceTicketUsingCache(KDCClient(config), cache_name, service).session_key.value, ticket.session_key.value);
    EXPECT_EQ(realms[1]->requests.size(), 1);
    std::filesystem::remove_all(directory);
}

TEST_F(KerberosKDCClientTest, KeyOfAnUnrequestedTypeDoesNotHideTheNewestRequestedKey)
{
    /// The newest key of the keytab, version 3, is of a type that is not requested. Of the requested types, AES128 has
    /// the newest key, version 2, which the KDC has too.
    PrincipalName bob = PrincipalName::parse("bob@TEST.LOCAL");
    EncryptionKey new_aes128 = generateRandomKey(AES128);
    realm.addClientKey(bob, generateRandomKey(AES256), 2);
    realm.addClientKey(bob, new_aes128, 2);
    realm.require_preauthentication = false;
    config = Config::parse(makeConfig({{"TEST.LOCAL", {server->getPort()}}},
        " default_tkt_enctypes = aes128-cts-hmac-sha256-128 aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96\n"));
    Keytab rotated = Keytab::parse(makeKeytab(
        {{bob, {generateRandomKey(AES256), 1}}, {bob, {new_aes128, 2}}, {bob, {generateRandomKey(AES256_SHA2), 3}}}));

    Credential tgt = makeClient().getInitialCredential(rotated, bob);
    EXPECT_EQ(tgt.client, bob);
    /// The type of the newest requested key first, then the type of an older key, then the type without a key.
    EXPECT_EQ(decodeKDCRequest(realm.requests.at(0)).body.encryption_types, (VectorWithMemoryTracking<Int32>{AES128, AES256, AES128_SHA2}));
}

TEST_F(KerberosKDCCacheTest, TicketKeptInMemoryStaysWhenTheCacheHasOneIssuedLater)
{
    if (::geteuid() == 0)
        GTEST_SKIP() << "root ignores directory permissions";
    PrincipalName other_service = PrincipalName::parse("svc/other@TEST.LOCAL");
    other_service.type = NameType::SRV_HST;
    realm.addServiceKey(other_service, generateRandomKey(AES128_SHA2));
    String file_cache = "FILE:" + (directory / "sub" / "ccache").string();
    std::filesystem::create_directories(directory / "sub");
    storeCredentialCache(file_cache, *loadCredentialCache(cache_name));
    std::filesystem::permissions(directory / "sub", std::filesystem::perms::owner_read | std::filesystem::perms::owner_exec);
    Credential in_memory = getServiceTicketUsingCache(makeClient(), file_cache, service);
    std::filesystem::permissions(directory / "sub", std::filesystem::perms::owner_all);

    /// Another writer stores a ticket for the service that was issued later, but ends earlier.
    Credential issued_later = makeClient().getServiceTicket(*loadCredentialCache(file_cache)->findTicketGrantingTicket(), service).ticket;
    issued_later.start_time = in_memory.start_time + 100;
    issued_later.end_time = in_memory.end_time - 100;
    updateCredentialCache(file_cache, [&](std::optional<CredentialCacheContents> & current)
    {
        current->credentials.push_back(issued_later);
        return true;
    });

    /// The write for another service does not store the ticket kept in memory, so it stays there and wins by its end time.
    getServiceTicketUsingCache(makeClient(), file_cache, other_service);
    EXPECT_EQ(realm.requests.size(), 3);
    EXPECT_EQ(getServiceTicketUsingCache(makeClient(), file_cache, service).session_key.value, in_memory.session_key.value);
    EXPECT_EQ(realm.requests.size(), 3);
}

#if defined(OS_LINUX)
TEST_F(KerberosKDCCacheTest, CacheThatIsAMountPointKeepsTicketsInMemory)
{
    /// A cache file mounted into a container is a mount point: `rename` cannot replace it and fails with `EBUSY`.
    /// The mount is made in a child process with its own user and mount namespaces; the fake KDC of this process serves it.
    const auto mounted = directory / "mounted";
    const auto source = directory / "source";
    std::filesystem::copy_file(directory / "ccache", source);
    std::filesystem::copy_file(directory / "ccache", mounted);
    const String mounted_cache = "FILE:" + mounted.string();
    const String uid_map = fmt::format("{} {} 1", ::geteuid(), ::geteuid());
    const String gid_map = fmt::format("{} {} 1", ::getegid(), ::getegid());
    constexpr int skipped = 77;

    const pid_t pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0)
    {
        auto write_file = [](const char * path, const String & text)
        {
            int fd = ::open(path, O_WRONLY | O_CLOEXEC);
            bool written = fd >= 0 && ::write(fd, text.data(), text.size()) == static_cast<ssize_t>(text.size());
            if (fd >= 0)
                ::close(fd);
            return written;
        };
        if (::unshare(CLONE_NEWUSER | CLONE_NEWNS) != 0 || !write_file("/proc/self/setgroups", "deny")
            || !write_file("/proc/self/uid_map", uid_map) || !write_file("/proc/self/gid_map", gid_map)
            || ::mount(source.c_str(), mounted.c_str(), nullptr, MS_BIND, nullptr) != 0)
            ::_exit(skipped);
        try
        {
            Credential first = getServiceTicketUsingCache(makeClient(), mounted_cache, service);
            Credential second = getServiceTicketUsingCache(makeClient(), mounted_cache, service);
            ::_exit(first.session_key.value == second.session_key.value ? 0 : 1);
        }
        catch (...)
        {
            ::fprintf(stderr, "%s\n", getCurrentExceptionMessage(false).c_str()); // NOLINT(cert-err33-c)
            ::_exit(2);
        }
    }

    int status = 0;
    ASSERT_EQ(::waitpid(pid, &status, 0), pid);
    ASSERT_TRUE(WIFEXITED(status));
    if (WEXITSTATUS(status) == skipped)
        GTEST_SKIP() << "user and mount namespaces are not available";
    EXPECT_EQ(WEXITSTATUS(status), 0);
    /// The ticket was used and kept in memory, so the KDC was asked once.
    EXPECT_EQ(realm.requests.size(), 1);
}
#endif

TEST_F(KerberosKDCReferralTest, UnusableForeignTicketGrantingTicketDoesNotHideAUsableOne)
{
    createRealms(2);
    trust(0, 1);
    PrincipalName service = addService(1);
    Credential cross_realm = KDCClient(config).getServiceTicket(getTGT(), service).cross_realm_tickets.at(0);
    /// A postdated duplicate that ends later, without the ticket granting ticket of the home realm.
    Credential postdated = cross_realm;
    postdated.ticket_flags |= TicketFlag::INVALID;
    postdated.end_time += 3600;

    std::filesystem::path directory = std::filesystem::temp_directory_path() / ("kerberos_unusable_foreign_test_" + std::to_string(getpid()));
    std::filesystem::create_directories(directory);
    String cache_name = "FILE:" + (directory / "ccache").string();
    CredentialCacheContents contents;
    contents.default_principal = alice;
    contents.credentials.push_back(postdated);
    contents.credentials.push_back(cross_realm);
    storeCredentialCache(cache_name, contents);
    realms[0]->requests.clear();
    realms[1]->requests.clear();

    Credential ticket = getServiceTicketUsingCache(KDCClient(config), cache_name, service);
    EXPECT_EQ(ticket.server, service);
    EXPECT_TRUE(realms[0]->requests.empty());
    EXPECT_EQ(realms[1]->requests.size(), 1);
    std::filesystem::remove_all(directory);
}

TEST_F(KerberosKDCCacheTest, KerberosInitReplacesPostdatedDuplicateTicketGrantingTicket)
{
    /// Before the usable ticket granting ticket, the cache has a postdated duplicate (`kinit -s`) issued later.
    const Int64 now = currentTime().seconds;
    const Credential usable = loadCredentialCache(cache_name)->credentials.front();
    Credential postdated = usable;
    postdated.start_time = now + 3600;
    postdated.end_time = now + 7200;
    postdated.ticket_flags = TicketFlag::INVALID;
    postdated.ticket += "postdated";
    updateCredentialCache(cache_name, [&](std::optional<CredentialCacheContents> & current)
    {
        current->credentials.insert(current->credentials.begin(), postdated);
        return true;
    });
    const auto config_path = directory / "krb5.conf";
    const auto keytab_path = directory / "keytab";
    {
        std::ofstream config_file(config_path);
        config_file << makeConfig({{"TEST.LOCAL", {server->getPort()}}});
        std::ofstream keytab_file(keytab_path, std::ios::binary);
        keytab_file << makeKeytab({{alice, {alice_aes256, 1}}, {alice, {alice_aes128, 1}}});
    }
    ScopedEnvironmentVariable environment("KRB5_CONFIG", config_path.string());

    /// The new ticket granting ticket replaces both.
    kerberosInit(keytab_path.string(), "alice@TEST.LOCAL", cache_name, /* force= */ true);
    auto contents = loadCredentialCache(cache_name);
    ASSERT_TRUE(contents);
    VectorWithMemoryTracking<const Credential *> ticket_granting_tickets;
    for (const auto & credential : contents->credentials)
    {
        if (credential.server.isTicketGrantingService())
            ticket_granting_tickets.push_back(&credential);
    }
    ASSERT_EQ(ticket_granting_tickets.size(), 1);
    EXPECT_NE(ticket_granting_tickets.front()->ticket, postdated.ticket);
    EXPECT_NE(ticket_granting_tickets.front()->ticket, usable.ticket);
    EXPECT_TRUE(isCredentialUsable(*ticket_granting_tickets.front(), currentTime().seconds, 300));
}
