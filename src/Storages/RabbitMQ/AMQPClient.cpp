#include <Storages/RabbitMQ/AMQPClient.h>

#include <Common/DNSResolver.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/unaligned.h>

#include "config.h"

#if USE_SSL
#include <Poco/Net/Context.h>
#include <Poco/Net/SecureStreamSocket.h>
#include <Poco/Net/SecureStreamSocketImpl.h>
#include <Common/Crypto/X509Certificate.h>
#include <Common/OpenSSLHelpers.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>
#endif

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>

#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_CONNECT_RABBITMQ;
    extern const int INCORRECT_DATA;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNEXPECTED_PACKET_FROM_SERVER;
}

namespace AMQP
{

namespace
{

constexpr UInt8 FRAME_METHOD = 1;
constexpr UInt8 FRAME_HEADER = 2;
constexpr UInt8 FRAME_BODY = 3;
constexpr UInt8 FRAME_HEARTBEAT = 8;
constexpr UInt8 FRAME_END = 0xCE;

/// The type, the channel, and the size of the payload.
constexpr size_t FRAME_HEADER_SIZE = 7;
/// The header and the end octet.
constexpr size_t FRAME_OVERHEAD = FRAME_HEADER_SIZE + 1;

/// The maximum frame size proposed by the broker is clamped to this range. The lower bound is the minimum of the protocol.
/// The upper bound limits the memory for one frame: a broker could propose up to 4 GiB.
constexpr UInt32 MIN_FRAME_SIZE = 4096;
constexpr UInt32 MAX_FRAME_SIZE = 128 * 1024 * 1024;

/// How many frames one call processes at most after its deadline, while frames keep arriving (e.g. a flood of heartbeats).
constexpr size_t MAX_FRAMES_AFTER_DEADLINE = 10000;

/// Buffered output is sent once it reaches this size, and a larger buffer is released after it is sent.
constexpr size_t OUTPUT_BUFFER_SIZE = 1024 * 1024;

/// RabbitMQ does not accept messages larger than 512 MiB.
constexpr UInt64 MAX_MESSAGE_SIZE = 512 * 1024 * 1024;

/// The only channel of a connection.
constexpr UInt16 CHANNEL = 1;

namespace Class
{
    constexpr UInt16 CONNECTION = 10;
    constexpr UInt16 CHANNEL = 20;
    constexpr UInt16 EXCHANGE = 40;
    constexpr UInt16 QUEUE = 50;
    constexpr UInt16 BASIC = 60;
    constexpr UInt16 CONFIRM = 85;
}

namespace ConnectionMethod
{
    constexpr UInt16 START = 10;
    constexpr UInt16 START_OK = 11;
    constexpr UInt16 TUNE = 30;
    constexpr UInt16 TUNE_OK = 31;
    constexpr UInt16 OPEN = 40;
    constexpr UInt16 OPEN_OK = 41;
    constexpr UInt16 CLOSE = 50;
    constexpr UInt16 CLOSE_OK = 51;
    constexpr UInt16 BLOCKED = 60;
    constexpr UInt16 UNBLOCKED = 61;
}

namespace ChannelMethod
{
    constexpr UInt16 OPEN = 10;
    constexpr UInt16 OPEN_OK = 11;
    constexpr UInt16 FLOW = 20;
    constexpr UInt16 FLOW_OK = 21;
    constexpr UInt16 CLOSE = 40;
    constexpr UInt16 CLOSE_OK = 41;
}

namespace ExchangeMethod
{
    constexpr UInt16 DECLARE = 10;
    constexpr UInt16 DECLARE_OK = 11;
    constexpr UInt16 DELETE = 20;
    constexpr UInt16 DELETE_OK = 21;
    constexpr UInt16 BIND = 30;
    constexpr UInt16 BIND_OK = 31;
}

namespace QueueMethod
{
    constexpr UInt16 DECLARE = 10;
    constexpr UInt16 DECLARE_OK = 11;
    constexpr UInt16 BIND = 20;
    constexpr UInt16 BIND_OK = 21;
    constexpr UInt16 DELETE = 40;
    constexpr UInt16 DELETE_OK = 41;
}

namespace BasicMethod
{
    constexpr UInt16 QOS = 10;
    constexpr UInt16 QOS_OK = 11;
    constexpr UInt16 CONSUME = 20;
    constexpr UInt16 CONSUME_OK = 21;
    constexpr UInt16 CANCEL = 30;
    constexpr UInt16 PUBLISH = 40;
    constexpr UInt16 RETURN = 50;
    constexpr UInt16 DELIVER = 60;
    constexpr UInt16 ACK = 80;
    constexpr UInt16 REJECT = 90;
    constexpr UInt16 NACK = 120;
}

namespace ConfirmMethod
{
    constexpr UInt16 SELECT = 10;
    constexpr UInt16 SELECT_OK = 11;
}

/// The flags of the basic properties in the content header, from the most significant bit.
namespace Property
{
    constexpr UInt16 CONTENT_TYPE = 1 << 15;
    constexpr UInt16 CONTENT_ENCODING = 1 << 14;
    constexpr UInt16 HEADERS = 1 << 13;
    constexpr UInt16 DELIVERY_MODE = 1 << 12;
    constexpr UInt16 PRIORITY = 1 << 11;
    constexpr UInt16 CORRELATION_ID = 1 << 10;
    constexpr UInt16 REPLY_TO = 1 << 9;
    constexpr UInt16 EXPIRATION = 1 << 8;
    constexpr UInt16 MESSAGE_ID = 1 << 7;
    constexpr UInt16 TIMESTAMP = 1 << 6;
    /// The rest (type, user id, app id, cluster id) are not used.
    /// Another word of flags follows.
    constexpr UInt16 CONTINUATION = 1;
}

void writeOctet(String & out, UInt8 value)
{
    out.push_back(static_cast<char>(value));
}

void writeShort(String & out, UInt16 value)
{
    char buf[sizeof(value)];
    unalignedStoreBigEndian<UInt16>(buf, value);
    out.append(buf, sizeof(buf));
}

void writeLong(String & out, UInt32 value)
{
    char buf[sizeof(value)];
    unalignedStoreBigEndian<UInt32>(buf, value);
    out.append(buf, sizeof(buf));
}

void writeLongLong(String & out, UInt64 value)
{
    char buf[sizeof(value)];
    unalignedStoreBigEndian<UInt64>(buf, value);
    out.append(buf, sizeof(buf));
}

void writeShortString(String & out, std::string_view value)
{
    if (value.size() > 255)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The AMQP name '{}' is longer than 255 bytes", value);
    writeOctet(out, static_cast<UInt8>(value.size()));
    out.append(value);
}

void writeLongString(String & out, std::string_view value)
{
    if (value.size() > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The AMQP string of size {} is too long", value.size());
    writeLong(out, static_cast<UInt32>(value.size()));
    out.append(value);
}

void writeTable(String & out, const FieldTable & table)
{
    writeLongString(out, table.data());
}

/// Reads the arguments of a method or the content header. Every read is checked against the end of the data.
class Reader
{
public:
    explicit Reader(std::string_view data_) : data(data_) {}

    UInt8 readOctet() { return static_cast<UInt8>(take(1)[0]); }
    UInt16 readShort() { return unalignedLoadBigEndian<UInt16>(take(2).data()); }
    UInt32 readLong() { return unalignedLoadBigEndian<UInt32>(take(4).data()); }
    UInt64 readLongLong() { return unalignedLoadBigEndian<UInt64>(take(8).data()); }
    String readShortString() { return String(take(readOctet())); }
    String readLongString() { return String(readLongStringView()); }
    std::string_view readLongStringView() { return take(readLong()); }
    void skipShortString() { take(readOctet()); }
    void skipLongString() { take(readLong()); }
    void skip(size_t size) { take(size); }
    [[nodiscard]] bool atEnd() const { return pos == data.size(); }

private:
    std::string_view take(size_t size)
    {
        if (data.size() - pos < size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Truncated AMQP frame from RabbitMQ: {} more bytes expected, {} left", size, data.size() - pos);
        auto result = data.substr(pos, size);
        pos += size;
        return result;
    }

    std::string_view data;
    size_t pos = 0;
};

/// A lost peer is detected by the kernel, also while the connection is not used: AMQP heartbeats are disabled.
/// After a minute of silence it is probed every 10 seconds, and declared dead after 6 unanswered probes.
void enableKeepAlive(Poco::Net::StreamSocket & socket)
{
    socket.setKeepAlive(true);
#if defined(TCP_KEEPIDLE)
    socket.impl()->setOption(IPPROTO_TCP, TCP_KEEPIDLE, 60);
    socket.impl()->setOption(IPPROTO_TCP, TCP_KEEPINTVL, 10);
    socket.impl()->setOption(IPPROTO_TCP, TCP_KEEPCNT, 6);
#endif
}

#if USE_SSL
X509Certificate::List readCertificates(const String & pem, const char * setting)
{
    try
    {
        return X509Certificate::fromBuffer(pem);
    }
    catch (const Exception & e)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read the certificates of `{}`: {}", setting, e.message());
    }
}

/// The contents go to the context with OpenSSL: `Poco::Net::Context` loads only files.
void loadPEMContents(SSL_CTX * ssl_context, const TLSSettings & tls)
{
    if (!tls.ca_pem.empty())
    {
        X509_STORE * store = SSL_CTX_get_cert_store(ssl_context);
        for (const auto & certificate : readCertificates(tls.ca_pem, "rabbitmq_ca_pem"))
            if (X509_STORE_add_cert(store, static_cast<X509 *>(certificate)) != 1)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot add a certificate of `rabbitmq_ca_pem`: {}", getOpenSSLErrors());
    }

    if (!tls.client_cert_pem.empty())
    {
        /// The certificates after the first one are its chain.
        const auto certificates = readCertificates(tls.client_cert_pem, "rabbitmq_client_cert_pem");
        if (SSL_CTX_use_certificate(ssl_context, static_cast<X509 *>(certificates.front())) != 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot use the certificate of `rabbitmq_client_cert_pem`: {}", getOpenSSLErrors());
        for (size_t i = 1; i < certificates.size(); ++i)
            if (SSL_CTX_add1_chain_cert(ssl_context, static_cast<X509 *>(certificates[i])) != 1)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot use the chain of `rabbitmq_client_cert_pem`: {}", getOpenSSLErrors());
    }

    if (!tls.client_key_pem.empty())
    {
        using BIOPtr = std::unique_ptr<BIO, decltype(&BIO_free)>;
        using KeyPtr = std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)>;
        const BIOPtr bio(BIO_new_mem_buf(tls.client_key_pem.data(), static_cast<int>(tls.client_key_pem.size())), BIO_free);
        /// An encrypted key fails instead of asking for a passphrase on the terminal.
        auto no_passphrase = [](char *, int, int, void *) { return -1; };
        const KeyPtr key(bio ? PEM_read_bio_PrivateKey(bio.get(), nullptr, no_passphrase, nullptr) : nullptr, EVP_PKEY_free);
        if (!key)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read the private key of `rabbitmq_client_key_pem`: {}", getOpenSSLErrors());
        if (SSL_CTX_use_PrivateKey(ssl_context, key.get()) != 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot use the private key of `rabbitmq_client_key_pem`: {}", getOpenSSLErrors());
    }

    if (tls.hasClientCertificate() && SSL_CTX_check_private_key(ssl_context) != 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The client key does not match the client certificate: {}", getOpenSSLErrors());
}

/// Without a CA the certificate of the broker is not verified. With one, only that CA is trusted.
Poco::Net::Context::Ptr makeTLSContext(const TLSSettings & tls)
{
    if (!tls.hasCA() && !tls.hasClientCertificate())
    {
        static Poco::Net::Context::Ptr context = new Poco::Net::Context(Poco::Net::Context::CLIENT_USE, "", Poco::Net::Context::VERIFY_NONE);
        return context;
    }

    Poco::Net::Context::Params params;
    params.verificationMode = tls.hasCA() ? Poco::Net::Context::VERIFY_STRICT : Poco::Net::Context::VERIFY_NONE;
    params.caLocation = tls.ca_file;
    params.certificateFile = tls.client_cert_file;
    params.privateKeyFile = tls.client_key_file;
    Poco::Net::Context::Ptr context = new Poco::Net::Context(Poco::Net::Context::CLIENT_USE, params);
    loadPEMContents(context->sslContext(), tls);
    return context;
}
#endif

String formatReply(Reader & reader)
{
    const UInt16 code = reader.readShort();
    const String text = reader.readShortString();
    const UInt16 class_id = reader.readShort();
    const UInt16 method_id = reader.readShort();
    if (class_id || method_id)
        return fmt::format("{} {} (in reply to method {}.{})", code, text, class_id, method_id);
    return fmt::format("{} {}", code, text);
}

template <typename T>
void writeFloatValue(T value, WriteBuffer & out, bool json)
{
    if (json && !std::isfinite(value))
        writeCString("null", out);
    else
        writeFloatText(value, out);
}

/// The value is `integer * 10^-scale`: exactly `scale` fractional digits.
void writeDecimalValue(UInt8 scale, Int32 integer, WriteBuffer & out)
{
    if (integer < 0)
        writeChar('-', out);
    String digits = toString(static_cast<UInt64>(integer < 0 ? -static_cast<Int64>(integer) : integer));
    if (digits.size() <= scale)
        digits.insert(0, scale + 1 - digits.size(), '0');
    const size_t whole = digits.size() - scale;
    out.write(digits.data(), whole);
    if (scale)
    {
        writeChar('.', out);
        out.write(digits.data() + whole, scale);
    }
}

const FormatSettings & jsonSettings()
{
    static const FormatSettings settings;
    return settings;
}

/// Writes a value that is not a table or an array, as text, or as JSON inside a table or an array.
/// The value types of RabbitMQ: https://www.rabbitmq.com/amqp-0-9-1-errata#section_3
void writeScalarValue(char type, Reader & reader, std::string_view field_name, WriteBuffer & out, bool json)
{
    switch (type)
    {
        case 't': writeString(reader.readOctet() ? "true" : "false", out); break;
        case 'b': writeIntText(static_cast<Int8>(reader.readOctet()), out); break;
        case 'B': writeIntText(reader.readOctet(), out); break;
        case 's': writeIntText(static_cast<Int16>(reader.readShort()), out); break;
        case 'u': writeIntText(reader.readShort(), out); break;
        case 'I': writeIntText(static_cast<Int32>(reader.readLong()), out); break;
        case 'i': writeIntText(reader.readLong(), out); break;
        /// RabbitMQ also accepts `L`, the tag of the AMQP 0-9-1 specification for a signed 64-bit integer.
        case 'l':
        case 'L': writeIntText(static_cast<Int64>(reader.readLongLong()), out); break;
        case 'T': writeIntText(reader.readLongLong(), out); break;
        case 'f': writeFloatValue(std::bit_cast<Float32>(reader.readLong()), out, json); break;
        case 'd': writeFloatValue(std::bit_cast<Float64>(reader.readLongLong()), out, json); break;
        case 'D':
        {
            const UInt8 scale = reader.readOctet();
            writeDecimalValue(scale, static_cast<Int32>(reader.readLong()), out);
            break;
        }
        case 'S':
        case 'x':
        {
            const auto value = reader.readLongStringView();
            if (json)
                writeJSONString(value, out, jsonSettings());
            else
                writeString(value, out);
            break;
        }
        case 'V':
            if (json)
                writeCString("null", out);
            break;
        default:
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown type '{}' of the field {} in an AMQP field table from RabbitMQ",
                type, field_name);
    }
}

/// Writes a table (`F`) or an array (`A`) as JSON. Iterative: a header can nest as deeply as a frame allows.
void writeNestedValue(char type, std::string_view data, std::string_view field_name, WriteBuffer & out)
{
    struct Level
    {
        Reader reader;
        bool is_table;
        bool first = true;
    };

    VectorWithMemoryTracking<Level> levels;
    levels.push_back(Level{Reader(data), type == 'F'});
    writeChar(type == 'F' ? '{' : '[', out);
    while (!levels.empty())
    {
        Level & level = levels.back();
        if (level.reader.atEnd())
        {
            writeChar(level.is_table ? '}' : ']', out);
            levels.pop_back();
            continue;
        }
        if (!level.first)
            writeChar(',', out);
        level.first = false;
        if (level.is_table)
        {
            writeJSONString(level.reader.readShortString(), out, jsonSettings());
            writeChar(':', out);
        }
        const char value_type = static_cast<char>(level.reader.readOctet());
        if (value_type == 'F' || value_type == 'A')
        {
            /// `level` is invalidated by `push_back`.
            Reader nested(level.reader.readLongStringView());
            writeChar(value_type == 'F' ? '{' : '[', out);
            levels.push_back(Level{nested, value_type == 'F'});
        }
        else
            writeScalarValue(value_type, level.reader, field_name, out, true);
    }
}

/// Writes the next value of a field table as text: a table or an array as JSON.
void writeFieldValue(Reader & reader, std::string_view field_name, WriteBuffer & out)
{
    const char type = static_cast<char>(reader.readOctet());
    if (type == 'F' || type == 'A')
        writeNestedValue(type, reader.readLongStringView(), field_name, out);
    else
        writeScalarValue(type, reader, field_name, out, false);
}

}


void validateTLSSettings([[maybe_unused]] const TLSSettings & tls)
{
#if USE_SSL
    try
    {
        makeTLSContext(tls);
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot load the TLS certificates of RabbitMQ: {}", e.displayText());
    }
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "TLS connections to RabbitMQ are disabled, because ClickHouse was built without SSL support");
#endif
}


Address Address::parse(std::string_view uri)
{
    Address address;
    if (uri.starts_with("amqps://"))
    {
        address.secure = true;
        address.port = 5671;
        uri.remove_prefix(8);
    }
    else if (uri.starts_with("amqp://"))
    {
        uri.remove_prefix(7);
    }
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The RabbitMQ address must start with `amqp://` or `amqps://`");

    if (auto at = uri.find('@'); at != std::string_view::npos)
    {
        /// `user@host` means an empty password.
        const std::string_view login = uri.substr(0, at);
        const auto colon = login.find(':');
        address.user = String(login.substr(0, colon));
        if (colon != std::string_view::npos)
            address.password = SecretString(login.substr(colon + 1));
        uri.remove_prefix(at + 1);
    }
    else
    {
        /// The default account of RabbitMQ, as the library used before assumed.
        address.user = "guest";
        address.password = SecretString("guest");
    }

    std::string_view host_port = uri;
    if (auto slash = uri.find('/'); slash != std::string_view::npos)
    {
        host_port = uri.substr(0, slash);
        std::string_view vhost = uri.substr(slash + 1);
        vhost = vhost.substr(0, vhost.find('?'));
        if (!vhost.empty())
            address.vhost = String(vhost);
    }
    else
    {
        host_port = host_port.substr(0, host_port.find('?'));
    }

    /// An IPv6 address is in brackets: `[::1]:5672`.
    std::string_view host = host_port;
    std::string_view port_part;
    bool has_port = false;
    if (host_port.starts_with('['))
    {
        const auto bracket = host_port.find(']');
        if (bracket == std::string_view::npos)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid IPv6 address in the RabbitMQ address");
        host = host_port.substr(1, bracket - 1);
        if (bracket + 1 < host_port.size())
        {
            if (host_port[bracket + 1] != ':')
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid RabbitMQ address");
            port_part = host_port.substr(bracket + 2);
            has_port = true;
        }
    }
    else if (auto colon = host_port.find(':'); colon != std::string_view::npos)
    {
        host = host_port.substr(0, colon);
        port_part = host_port.substr(colon + 1);
        has_port = true;
    }

    if (has_port)
    {
        const std::string_view port = port_part;
        UInt64 value = 0;
        if (port.empty() || port.size() > 5 || !std::all_of(port.begin(), port.end(), isNumericASCII))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid port '{}' in the RabbitMQ address", port);
        for (char c : port)
            value = value * 10 + (c - '0');
        if (value == 0 || value > std::numeric_limits<UInt16>::max())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid port '{}' in the RabbitMQ address", port);
        address.port = static_cast<UInt16>(value);
    }

    if (host.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No host in the RabbitMQ address");
    address.host = String(host);
    return address;
}


std::string_view exchangeTypeName(ExchangeType type)
{
    switch (type)
    {
        case ExchangeType::Fanout: return "fanout";
        case ExchangeType::Direct: return "direct";
        case ExchangeType::Topic: return "topic";
        case ExchangeType::Headers: return "headers";
        case ExchangeType::ConsistentHash: return "x-consistent-hash";
    }
    UNREACHABLE();
}


std::optional<Int64> findIntegerField(std::string_view table, std::string_view name)
{
    /// The value types of RabbitMQ: https://www.rabbitmq.com/amqp-0-9-1-errata#section_3
    Reader reader(table);
    while (!reader.atEnd())
    {
        const String field_name = reader.readShortString();
        const char type = static_cast<char>(reader.readOctet());
        std::optional<Int64> value;
        switch (type)
        {
            case 'b': value = static_cast<Int8>(reader.readOctet()); break;
            case 'B': value = reader.readOctet(); break;
            case 's': value = static_cast<Int16>(reader.readShort()); break;
            case 'u': value = reader.readShort(); break;
            case 'I': value = static_cast<Int32>(reader.readLong()); break;
            case 'i': value = reader.readLong(); break;
            case 'l': value = static_cast<Int64>(reader.readLongLong()); break;
            case 't': reader.skip(1); break;
            case 'f': reader.skip(4); break;
            case 'd': reader.skip(8); break;
            case 'T': reader.skip(8); break;
            case 'D': reader.skip(5); break;
            case 'V': break;
            /// A long string, a byte array, an array and a table are prefixed with their size in bytes.
            case 'S': case 'x': case 'A': case 'F': reader.skipLongString(); break;
            default:
                throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown type '{}' of the field {} in an AMQP field table from RabbitMQ",
                    type, field_name);
        }

        if (field_name == name)
        {
            if (!value)
                throw Exception(ErrorCodes::INCORRECT_DATA, "The field {} in an AMQP field table from RabbitMQ has the type '{}', "
                    "not an integer", field_name, type);
            return value;
        }
    }
    return std::nullopt;
}


VectorWithMemoryTracking<std::pair<String, String>> decodeFieldTable(std::string_view table)
{
    VectorWithMemoryTracking<std::pair<String, String>> fields;
    Reader reader(table);
    while (!reader.atEnd())
    {
        String name = reader.readShortString();
        WriteBufferFromOwnString value;
        writeFieldValue(reader, name, value);
        fields.emplace_back(std::move(name), std::move(value.str()));
    }
    return fields;
}


void FieldTable::addName(std::string_view name)
{
    writeShortString(encoded, name);
}

void FieldTable::addString(std::string_view name, std::string_view value)
{
    addName(name);
    writeOctet(encoded, 'S');
    writeLongString(encoded, value);
}

void FieldTable::addInteger(std::string_view name, Int64 value)
{
    addName(name);
    writeOctet(encoded, 'l');
    writeLongLong(encoded, static_cast<UInt64>(value));
}

void FieldTable::addBool(std::string_view name, bool value)
{
    addName(name);
    writeOctet(encoded, 't');
    writeOctet(encoded, value ? 1 : 0);
}

void FieldTable::addTable(std::string_view name, const FieldTable & value)
{
    addName(name);
    writeOctet(encoded, 'F');
    writeTable(encoded, value);
}


Connection::Connection(const ConnectionSettings & settings_, LoggerPtr log_)
    : settings(settings_)
    , log(std::move(log_))
    , address_for_log(fmt::format("{}:{}", settings.address.host, settings.address.port))
{
    try
    {
#if USE_SSL
        Poco::Net::Context::Ptr tls_context;
        if (settings.address.secure)
            tls_context = makeTLSContext(settings.tls);
#endif

        auto make_socket = [&]() -> std::unique_ptr<Poco::Net::StreamSocket>
        {
            if (settings.address.secure)
            {
#if USE_SSL
                auto secure_socket = std::make_unique<Poco::Net::SecureStreamSocket>(tls_context);
                secure_socket->setPeerHostName(settings.address.host);
                /// The handshake is done explicitly after connecting.
                secure_socket->setLazyHandshake(true);
                return secure_socket;
#else
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "TLS connections to RabbitMQ are disabled, because ClickHouse was built without SSL support");
#endif
            }
            return std::make_unique<Poco::Net::StreamSocket>();
        };

        const auto addresses = DNSResolver::instance().resolveAddressList(settings.address.host, settings.address.port);
        if (addresses.empty())
            throw Exception(ErrorCodes::CANNOT_CONNECT_RABBITMQ, "Cannot resolve the host {}", settings.address.host);
        for (size_t i = 0; i < addresses.size(); ++i)
        {
            try
            {
                /// A new socket for every address: a socket that failed to connect keeps the address family of that attempt.
                socket = make_socket();
                socket->connect(addresses[i], settings.connect_timeout);
                enableKeepAlive(*socket);
                break;
            }
            catch (...)
            {
                if (i + 1 == addresses.size())
                    throw;
            }
        }

        socket->setReceiveTimeout(settings.request_timeout);
        socket->setSendTimeout(settings.request_timeout);
        socket->setNoDelay(true);

#if USE_SSL
        if (auto * secure_socket = dynamic_cast<Poco::Net::SecureStreamSocket *>(socket.get()))
        {
            /// The handshake is bounded by the socket timeouts. Everything after it waits with `poll` against deadlines.
            secure_socket->completeHandshake();

            if (settings.tls.hasCA())
            {
                /// The explicit handshake does not check the host name, and the verification callback of Poco lets the global handler
                /// of invalid certificates ignore an untrusted chain, so both are checked here.
                const auto * impl = static_cast<const Poco::Net::SecureStreamSocketImpl *>(secure_socket->impl());
                if (const auto result = SSL_get_verify_result(impl->ssl()); result != X509_V_OK)
                    throw Exception(ErrorCodes::CANNOT_CONNECT_RABBITMQ, "The certificate of the broker cannot be verified: {}", X509_verify_cert_error_string(result));
                secure_socket->verifyPeerCertificate();
            }
        }
#endif
        socket->setBlocking(false);

        handshake();
        openChannel();
    }
    catch (const Exception & e)
    {
        output.clear();
        throw Exception(ErrorCodes::CANNOT_CONNECT_RABBITMQ, "Cannot connect to RabbitMQ {}: {}", address_for_log, e.message());
    }
    catch (...)
    {
        output.clear();
        throw Exception(ErrorCodes::CANNOT_CONNECT_RABBITMQ, "Cannot connect to RabbitMQ {}: {}", address_for_log, getCurrentExceptionMessage(false));
    }

    LOG_TRACE(log, "Connected to RabbitMQ {} (maximum frame size {})", address_for_log, frame_max);
}

Connection::~Connection() = default;

void Connection::fail(const String & message)
{
    if (error.empty())
        error = message;
    throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "RabbitMQ {}: {}", address_for_log, message);
}

void Connection::checkUsable() const
{
    if (!error.empty())
        throw Exception(ErrorCodes::CANNOT_CONNECT_RABBITMQ, "The connection to RabbitMQ {} is not usable: {}", address_for_log, error);
}

bool Connection::isUsable()
{
    if (!error.empty())
        return false;

    /// Reads what is already there: the closing of the connection by the broker or the end of the stream.
    try
    {
        processIncoming(Poco::Timespan(0));
    }
    catch (...)
    {
        if (error.empty())
            error = getCurrentExceptionMessage(false);
    }
    return error.empty();
}

void Connection::sendFrame(UInt8 type, UInt16 channel, std::string_view payload)
{
    char header[FRAME_HEADER_SIZE];
    header[0] = static_cast<char>(type);
    unalignedStoreBigEndian<UInt16>(header + 1, channel);
    unalignedStoreBigEndian<UInt32>(header + 3, static_cast<UInt32>(payload.size()));

    writeRaw(header, FRAME_HEADER_SIZE);
    writeRaw(payload.data(), payload.size());
    const char end = static_cast<char>(FRAME_END);
    writeRaw(&end, 1);

    if (output.size() >= OUTPUT_BUFFER_SIZE)
        flushOutput();
}

void Connection::sendMethod(UInt16 channel, UInt16 class_id, UInt16 method_id, std::string_view arguments)
{
    String payload;
    payload.reserve(4 + arguments.size());
    writeShort(payload, class_id);
    writeShort(payload, method_id);
    payload.append(arguments);
    sendFrame(FRAME_METHOD, channel, payload);
}

std::optional<Connection::Frame> Connection::receiveFrame(Poco::Timespan timeout)
{
    if (!waitForInput(Clock::now() + std::chrono::microseconds(std::max<Int64>(timeout.totalMicroseconds(), 0))))
        return {};
    return receiveFrameOrThrow();
}

void Connection::writeRaw(const char * data, size_t size)
{
    output.append(data, size);
}

void Connection::flushOutput()
{
    const auto deadline = Clock::now() + std::chrono::microseconds(settings.request_timeout.totalMicroseconds());
    size_t pos = 0;
    while (pos < output.size())
    {
        const int rc = socket->sendBytes(output.data() + pos, static_cast<int>(std::min<size_t>(output.size() - pos, 1 << 20)));
        if (rc > 0)
        {
            pos += rc;
            continue;
        }

        /// Would block. TLS may need to read before it can write (renegotiation); a plain socket returns -1 for `EAGAIN`.
        int mode = Poco::Net::Socket::SELECT_WRITE;
#if USE_SSL
        if (socket->secure() && rc == Poco::Net::SecureStreamSocket::ERR_SSL_WANT_READ)
            mode = Poco::Net::Socket::SELECT_READ;
#endif
        const auto remaining = std::chrono::duration_cast<std::chrono::microseconds>(deadline - Clock::now()).count();
        if (remaining <= 0 || !socket->poll(Poco::Timespan(remaining), mode | Poco::Net::Socket::SELECT_ERROR))
        {
            if (error.empty())
                error = "timeout while writing to the socket";
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded while writing to RabbitMQ {}", address_for_log);
        }
    }

    /// A connection can stay in the pool of idle producer connections for long, so it does not keep a large buffer.
    if (output.capacity() > 2 * OUTPUT_BUFFER_SIZE)
        String().swap(output);
    else
        output.clear();
}

bool Connection::waitForInput(Clock::time_point deadline)
{
    static constexpr size_t READ_SIZE = 65536;
    while (input_pos == input.size())
    {
        input.resize(READ_SIZE);
        input_pos = 0;
        const int rc = socket->receiveBytes(input.data(), static_cast<int>(READ_SIZE));
        input.resize(rc > 0 ? rc : 0);
        if (rc > 0)
            return true;
        if (rc == 0)
            fail("the broker closed the connection");

        /// Would block: nothing complete has arrived yet (with TLS, possibly a part of a record).
        int mode = Poco::Net::Socket::SELECT_READ;
#if USE_SSL
        if (rc == Poco::Net::SecureStreamSocket::ERR_SSL_WANT_WRITE)
            mode = Poco::Net::Socket::SELECT_WRITE;
#endif
        const auto remaining = std::chrono::duration_cast<std::chrono::microseconds>(deadline - Clock::now()).count();
        if (remaining <= 0 || !socket->poll(Poco::Timespan(remaining), mode | Poco::Net::Socket::SELECT_ERROR))
            return false;
    }
    return true;
}

void Connection::readExact(char * to, size_t size, Clock::time_point deadline)
{
    while (size)
    {
        /// Checked also while input is available: a peer that keeps sending must not extend the deadline.
        if (Clock::now() >= deadline || !waitForInput(deadline))
        {
            if (error.empty())
                error = "timeout while reading a frame";
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded while reading a frame from RabbitMQ {}", address_for_log);
        }
        const size_t bytes = std::min(size, input.size() - input_pos);
        memcpy(to, input.data() + input_pos, bytes);
        input_pos += bytes;
        to += bytes;
        size -= bytes;
    }
}

Connection::Frame Connection::receiveFrameOrThrow()
{
    return receiveFrameOrThrow(Clock::now() + std::chrono::microseconds(settings.request_timeout.totalMicroseconds()));
}

Connection::Frame Connection::receiveFrameOrThrow(Clock::time_point deadline)
{
    char header[FRAME_HEADER_SIZE];
    readExact(header, FRAME_HEADER_SIZE, deadline);

    Frame frame;
    frame.type = static_cast<UInt8>(header[0]);
    frame.channel = unalignedLoadBigEndian<UInt16>(header + 1);
    const UInt32 size = unalignedLoadBigEndian<UInt32>(header + 3);

    if (size > frame_max - FRAME_OVERHEAD)
        fail(fmt::format("frame size exceeded: the frame has a payload of {} bytes, the maximum frame size is {}", size, frame_max));

    frame.payload.resize(size);
    readExact(frame.payload.data(), size, deadline);

    char end = 0;
    readExact(&end, 1, deadline);
    if (static_cast<UInt8>(end) != FRAME_END)
        fail(fmt::format("invalid frame end octet 0x{:02x}", static_cast<UInt32>(static_cast<UInt8>(end))));

    return frame;
}

void Connection::readDeliveryContent(Delivery & delivery)
{
    /// The content header and the body frames follow the method. Heartbeats may come in between, but do not
    /// extend the time for the next part of the content: a broker that sends only heartbeats can not stall the reading.
    const auto content_timeout = std::chrono::microseconds(settings.request_timeout.totalMicroseconds());
    auto deadline = Clock::now() + content_timeout;

    Frame header;
    do
        header = receiveFrameOrThrow(deadline);
    while (header.type == FRAME_HEARTBEAT);

    if (header.type != FRAME_HEADER || header.channel != CHANNEL)
        fail(fmt::format("expected a content header, got a frame of type {} on channel {}", static_cast<UInt32>(header.type), header.channel));

    Reader reader(header.payload);
    reader.readShort(); /// class id
    reader.readShort(); /// weight
    const UInt64 body_size = reader.readLongLong();
    if (body_size > MAX_MESSAGE_SIZE)
        fail(fmt::format("the message of size {} is larger than the maximum {}", body_size, MAX_MESSAGE_SIZE));

    const UInt16 flags = reader.readShort();
    /// No properties are defined in the following words of flags.
    for (UInt16 more = flags; more & Property::CONTINUATION;)
        more = reader.readShort();

    if (flags & Property::CONTENT_TYPE)
        reader.skipShortString();
    if (flags & Property::CONTENT_ENCODING)
        reader.skipShortString();
    if (flags & Property::HEADERS)
        delivery.headers = reader.readLongString();
    if (flags & Property::DELIVERY_MODE)
        reader.readOctet();
    if (flags & Property::PRIORITY)
        reader.readOctet();
    if (flags & Property::CORRELATION_ID)
        reader.skipShortString();
    if (flags & Property::REPLY_TO)
        reader.skipShortString();
    if (flags & Property::EXPIRATION)
        reader.skipShortString();
    if (flags & Property::MESSAGE_ID)
        delivery.message_id = reader.readShortString();
    if (flags & Property::TIMESTAMP)
        delivery.timestamp = reader.readLongLong();
    /// The remaining properties (type, user id, app id, cluster id) are not used.

    /// The size is checked above, but the data is reserved only as it arrives.
    delivery.body.reserve(std::min<UInt64>(body_size, frame_max));
    while (delivery.body.size() < body_size)
    {
        deadline = Clock::now() + content_timeout;
        Frame body = receiveFrameOrThrow(deadline);
        while (body.type == FRAME_HEARTBEAT)
            body = receiveFrameOrThrow(deadline);
        if (body.type != FRAME_BODY || body.channel != CHANNEL)
            fail(fmt::format("expected a content body, got a frame of type {} on channel {}", static_cast<UInt32>(body.type), body.channel));
        /// An empty body frame would extend the deadline without any progress.
        if (body.payload.empty())
            fail("an empty content body frame");
        if (body.payload.size() > body_size - delivery.body.size())
            fail("the content body is larger than declared in the content header");
        delivery.body.append(body.payload);
    }
}

std::optional<Connection::Method> Connection::processFrame(Frame frame)
{
    if (frame.type == FRAME_HEARTBEAT)
        return {};

    if (frame.type != FRAME_METHOD)
        fail(fmt::format("unexpected frame of type {} on channel {}", static_cast<UInt32>(frame.type), frame.channel));

    Reader reader(frame.payload);
    Method method;
    method.class_id = reader.readShort();
    method.method_id = reader.readShort();
    frame.payload.erase(0, 4);
    method.arguments = std::move(frame.payload);
    Reader args(method.arguments);

    if (frame.channel == 0)
    {
        if (method.class_id == Class::CONNECTION && method.method_id == ConnectionMethod::CLOSE)
        {
            const String reason = formatReply(args);
            sendMethod(0, Class::CONNECTION, ConnectionMethod::CLOSE_OK, {});
            flushOutput();
            fail(fmt::format("the broker closed the connection: {}", reason));
        }
        if (method.class_id == Class::CONNECTION
            && (method.method_id == ConnectionMethod::BLOCKED || method.method_id == ConnectionMethod::UNBLOCKED))
            return {};
        return method;
    }

    if (frame.channel != CHANNEL)
        fail(fmt::format("a frame on the unknown channel {}", frame.channel));

    if (method.class_id == Class::BASIC)
    {
        switch (method.method_id)
        {
            case BasicMethod::DELIVER:
            {
                Delivery delivery;
                delivery.consumer_tag = args.readShortString();
                delivery.delivery_tag = args.readLongLong();
                delivery.redelivered = args.readOctet() & 1;
                readDeliveryContent(delivery);
                deliveries.push_back(std::move(delivery));
                return {};
            }
            case BasicMethod::ACK:
            case BasicMethod::NACK:
            {
                Confirm confirm;
                confirm.delivery_tag = args.readLongLong();
                confirm.multiple = args.readOctet() & 1;
                confirm.ack = method.method_id == BasicMethod::ACK;
                confirms.push_back(confirm);
                return {};
            }
            case BasicMethod::RETURN:
            {
                /// Not expected, as messages are published without the `mandatory` flag. The content is skipped.
                Delivery returned;
                readDeliveryContent(returned);
                return {};
            }
            case BasicMethod::CANCEL:
                fail("the broker cancelled the consumer, probably the queue was deleted");
            default:
                break;
        }
    }

    if (method.class_id == Class::CHANNEL && method.method_id == ChannelMethod::CLOSE)
    {
        channel_close_code = Reader(args).readShort();
        channel_close_reason = formatReply(args);
        sendMethod(CHANNEL, Class::CHANNEL, ChannelMethod::CLOSE_OK, {});
        flushOutput();
        fail(fmt::format("the broker closed the channel: {}", channel_close_reason));
    }

    if (method.class_id == Class::CHANNEL && method.method_id == ChannelMethod::FLOW)
    {
        String reply;
        writeOctet(reply, args.readOctet());
        sendMethod(CHANNEL, Class::CHANNEL, ChannelMethod::FLOW_OK, reply);
        flushOutput();
        return {};
    }

    return method;
}

bool Connection::processIncoming(Poco::Timespan timeout)
{
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(timeout.totalMicroseconds());
    size_t frames_after_deadline = 0;
    while (true)
    {
        const auto wait = std::max(deadline - std::chrono::steady_clock::now(), std::chrono::steady_clock::duration::zero());
        if (auto frame = receiveFrame(Poco::Timespan(std::chrono::duration_cast<std::chrono::microseconds>(wait).count())))
        {
            if (auto method = processFrame(std::move(*frame)))
                fail(fmt::format("unexpected method {}.{}", method->class_id, method->method_id));
            if (!deliveries.empty() || !confirms.empty())
                return true;
            /// Frames that are already there are read after the deadline too (to notice the closing of the connection
            /// behind heartbeats), but a bounded number: a peer that keeps sending heartbeats must not hold the call.
            if (std::chrono::steady_clock::now() >= deadline)
            {
                ++frames_after_deadline;
                if (frames_after_deadline > MAX_FRAMES_AFTER_DEADLINE)
                    return false;
            }
            continue;
        }

        if (std::chrono::steady_clock::now() >= deadline)
            return false;
    }
}

Connection::Method Connection::waitForReply(UInt16 channel, UInt16 class_id, UInt16 reply_method_id)
{
    flushOutput();

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(settings.request_timeout.totalMicroseconds());
    while (true)
    {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline)
        {
            if (error.empty())
                error = "timeout";
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Timeout exceeded while waiting for a reply from RabbitMQ {}", address_for_log);
        }

        const auto wait = deadline - now;
        auto frame = receiveFrame(Poco::Timespan(std::chrono::duration_cast<std::chrono::microseconds>(wait).count()));
        if (!frame)
            continue;

        const UInt16 frame_channel = frame->channel;
        auto method = processFrame(std::move(*frame));
        if (!method)
            continue;

        if (frame_channel != channel || method->class_id != class_id || method->method_id != reply_method_id)
            fail(fmt::format("unexpected method {}.{} on channel {}, expected {}.{}",
                method->class_id, method->method_id, frame_channel, class_id, reply_method_id));
        return std::move(*method);
    }
}

Connection::Method Connection::call(UInt16 class_id, UInt16 method_id, std::string_view arguments, UInt16 reply_method_id)
{
    checkUsable();
    try
    {
        sendMethod(CHANNEL, class_id, method_id, arguments);
        return waitForReply(CHANNEL, class_id, reply_method_id);
    }
    catch (...)
    {
        if (error.empty())
            error = getCurrentExceptionMessage(false);
        throw;
    }
}

void Connection::handshake()
{
    writeRaw("AMQP\x00\x00\x09\x01", 8);

    {
        auto start = waitForReply(0, Class::CONNECTION, ConnectionMethod::START);
        Reader reader(start.arguments);
        const UInt8 major = reader.readOctet();
        const UInt8 minor = reader.readOctet();
        if (major != 0 || minor != 9)
            fail(fmt::format("unsupported protocol version {}.{}", static_cast<UInt32>(major), static_cast<UInt32>(minor)));
        reader.skipLongString(); /// server properties
        const String mechanisms = reader.readLongString();
        if (!mechanisms.contains("PLAIN"))
            fail(fmt::format("the broker does not support the PLAIN authentication, its mechanisms are: {}", mechanisms));
    }

    {
        FieldTable capabilities;
        capabilities.addBool("publisher_confirms", true);
        capabilities.addBool("basic.nack", true);
        capabilities.addBool("consumer_cancel_notify", true);
        /// The broker closes the connection with an explanation instead of just dropping it on wrong credentials.
        capabilities.addBool("authentication_failure_close", true);

        FieldTable client_properties;
        client_properties.addString("product", "ClickHouse");
        client_properties.addTable("capabilities", capabilities);

        String response;
        response.push_back('\0');
        response.append(settings.address.user);
        response.push_back('\0');
        response.append(std::string_view(settings.address.password));

        String arguments;
        writeTable(arguments, client_properties);
        writeShortString(arguments, "PLAIN");
        writeLongString(arguments, response);
        writeShortString(arguments, "en_US");
        sendMethod(0, Class::CONNECTION, ConnectionMethod::START_OK, arguments);
    }

    {
        auto tune = waitForReply(0, Class::CONNECTION, ConnectionMethod::TUNE);
        Reader reader(tune.arguments);
        reader.readShort(); /// channel max
        const UInt32 proposed_frame_max = reader.readLong();

        /// 0 means no limit, but a frame must fit into memory.
        frame_max = std::clamp(proposed_frame_max, MIN_FRAME_SIZE, MAX_FRAME_SIZE);

        String arguments;
        writeShort(arguments, 1); /// channel max: one channel is used.
        writeLong(arguments, frame_max);
        /// Heartbeats are disabled: without a thread of its own the client cannot send them while it is not used,
        /// and the broker would close the connection of a consumer whose block a slow materialized view processes.
        writeShort(arguments, 0);
        sendMethod(0, Class::CONNECTION, ConnectionMethod::TUNE_OK, arguments);
    }

    {
        String arguments;
        writeShortString(arguments, settings.address.vhost);
        writeShortString(arguments, ""); /// reserved
        writeOctet(arguments, 0); /// reserved
        sendMethod(0, Class::CONNECTION, ConnectionMethod::OPEN, arguments);
        waitForReply(0, Class::CONNECTION, ConnectionMethod::OPEN_OK);
    }
}

void Connection::openChannel()
{
    String arguments;
    writeShortString(arguments, ""); /// reserved
    sendMethod(CHANNEL, Class::CHANNEL, ChannelMethod::OPEN, arguments);
    waitForReply(CHANNEL, Class::CHANNEL, ChannelMethod::OPEN_OK);
}

void Connection::close(Poco::Timespan timeout)
{
    if (error.empty())
    {
        try
        {
            String arguments;
            writeShort(arguments, 200);
            writeShortString(arguments, "");
            writeShort(arguments, 0);
            writeShort(arguments, 0);
            sendMethod(0, Class::CONNECTION, ConnectionMethod::CLOSE, arguments);
            flushOutput();

            /// Everything else that the broker sends before the reply is not needed anymore.
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::microseconds(timeout.totalMicroseconds());
            while (true)
            {
                const auto remaining = deadline - std::chrono::steady_clock::now();
                if (remaining <= std::chrono::steady_clock::duration::zero())
                {
                    LOG_DEBUG(log, "Timeout exceeded while closing the connection to RabbitMQ {}", address_for_log);
                    break;
                }

                auto frame = receiveFrame(Poco::Timespan(std::chrono::duration_cast<std::chrono::microseconds>(remaining).count()));
                if (!frame || frame->type != FRAME_METHOD || frame->channel != 0 || frame->payload.size() < 4)
                    continue;

                const UInt16 class_id = unalignedLoadBigEndian<UInt16>(frame->payload.data());
                const UInt16 method_id = unalignedLoadBigEndian<UInt16>(frame->payload.data() + 2);
                if (class_id == Class::CONNECTION && method_id == ConnectionMethod::CLOSE_OK)
                    break;
                if (class_id == Class::CONNECTION && method_id == ConnectionMethod::CLOSE)
                {
                    /// The broker is closing the connection at the same time.
                    sendMethod(0, Class::CONNECTION, ConnectionMethod::CLOSE_OK, {});
                    flushOutput();
                    break;
                }
            }
        }
        catch (...)
        {
            LOG_DEBUG(log, "Error while closing the connection to RabbitMQ {}: {}", address_for_log, getCurrentExceptionMessage(false));
        }
        error = "the connection is closed";
    }

    output.clear();
    try
    {
        socket->close();
    }
    catch (...)
    {
        LOG_DEBUG(log, "Error while closing the socket of RabbitMQ {}: {}", address_for_log, getCurrentExceptionMessage(false));
    }
}

void Connection::declareExchange(const String & name, ExchangeType type, bool durable, bool auto_delete, const FieldTable & arguments)
{
    String args;
    writeShort(args, 0); /// reserved
    writeShortString(args, name);
    writeShortString(args, exchangeTypeName(type));
    /// passive, durable, auto-delete, internal, no-wait
    writeOctet(args, static_cast<UInt8>((durable ? 2 : 0) | (auto_delete ? 4 : 0)));
    writeTable(args, arguments);
    call(Class::EXCHANGE, ExchangeMethod::DECLARE, args, ExchangeMethod::DECLARE_OK);
}

void Connection::deleteExchange(const String & name)
{
    String args;
    writeShort(args, 0); /// reserved
    writeShortString(args, name);
    writeOctet(args, 0); /// if-unused, no-wait
    call(Class::EXCHANGE, ExchangeMethod::DELETE, args, ExchangeMethod::DELETE_OK);
}

void Connection::bindExchange(const String & source, const String & destination, const String & routing_key, const FieldTable & arguments)
{
    String args;
    writeShort(args, 0); /// reserved
    writeShortString(args, destination);
    writeShortString(args, source);
    writeShortString(args, routing_key);
    writeOctet(args, 0); /// no-wait
    writeTable(args, arguments);
    call(Class::EXCHANGE, ExchangeMethod::BIND, args, ExchangeMethod::BIND_OK);
}

Connection::QueueInfo Connection::declareQueue(const String & name, bool durable, const FieldTable & arguments)
{
    String args;
    writeShort(args, 0); /// reserved
    writeShortString(args, name);
    /// passive, durable, exclusive, auto-delete, no-wait
    writeOctet(args, durable ? 2 : 0);
    writeTable(args, arguments);
    auto reply = call(Class::QUEUE, QueueMethod::DECLARE, args, QueueMethod::DECLARE_OK);

    Reader reader(reply.arguments);
    QueueInfo info;
    info.name = reader.readShortString();
    info.message_count = reader.readLong();
    info.consumer_count = reader.readLong();
    return info;
}

void Connection::bindQueue(const String & queue, const String & exchange, const String & routing_key)
{
    String args;
    writeShort(args, 0); /// reserved
    writeShortString(args, queue);
    writeShortString(args, exchange);
    writeShortString(args, routing_key);
    writeOctet(args, 0); /// no-wait
    writeTable(args, {});
    call(Class::QUEUE, QueueMethod::BIND, args, QueueMethod::BIND_OK);
}

UInt32 Connection::deleteQueue(const String & name, bool if_unused)
{
    String args;
    writeShort(args, 0); /// reserved
    writeShortString(args, name);
    /// if-unused, if-empty, no-wait
    writeOctet(args, if_unused ? 1 : 0);
    auto reply = call(Class::QUEUE, QueueMethod::DELETE, args, QueueMethod::DELETE_OK);
    return Reader(reply.arguments).readLong();
}

void Connection::qos(UInt16 prefetch_count)
{
    String args;
    writeLong(args, 0); /// prefetch-size: no limit
    writeShort(args, prefetch_count);
    writeOctet(args, 0); /// global: per consumer
    call(Class::BASIC, BasicMethod::QOS, args, BasicMethod::QOS_OK);
}

String Connection::consume(const String & queue, const FieldTable & arguments)
{
    String args;
    writeShort(args, 0); /// reserved
    writeShortString(args, queue);
    writeShortString(args, ""); /// consumer tag, generated by the broker
    writeOctet(args, 0); /// no-local, no-ack, exclusive, no-wait
    writeTable(args, arguments);
    auto reply = call(Class::BASIC, BasicMethod::CONSUME, args, BasicMethod::CONSUME_OK);
    return Reader(reply.arguments).readShortString();
}

void Connection::ack(UInt64 delivery_tag, bool multiple)
{
    checkUsable();
    try
    {
        String args;
        writeLongLong(args, delivery_tag);
        writeOctet(args, multiple ? 1 : 0);
        sendMethod(CHANNEL, Class::BASIC, BasicMethod::ACK, args);
        flushOutput();
    }
    catch (...)
    {
        if (error.empty())
            error = getCurrentExceptionMessage(false);
        throw;
    }
}

void Connection::nack(UInt64 delivery_tag, bool multiple, bool requeue)
{
    checkUsable();
    try
    {
        String args;
        writeLongLong(args, delivery_tag);
        writeOctet(args, static_cast<UInt8>((multiple ? 1 : 0) | (requeue ? 2 : 0)));
        sendMethod(CHANNEL, Class::BASIC, BasicMethod::NACK, args);
        flushOutput();
    }
    catch (...)
    {
        if (error.empty())
            error = getCurrentExceptionMessage(false);
        throw;
    }
}

void Connection::reject(UInt64 delivery_tag, bool requeue)
{
    checkUsable();
    try
    {
        String args;
        writeLongLong(args, delivery_tag);
        writeOctet(args, requeue ? 1 : 0);
        sendMethod(CHANNEL, Class::BASIC, BasicMethod::REJECT, args);
        flushOutput();
    }
    catch (...)
    {
        if (error.empty())
            error = getCurrentExceptionMessage(false);
        throw;
    }
}

std::optional<Delivery> Connection::receiveDelivery(Poco::Timespan timeout)
{
    if (deliveries.empty())
    {
        checkUsable();
        try
        {
            processIncoming(timeout);
        }
        catch (...)
        {
            if (error.empty())
                error = getCurrentExceptionMessage(false);
            throw;
        }
    }

    if (deliveries.empty())
        return {};

    auto delivery = std::move(deliveries.front());
    deliveries.pop_front();
    return delivery;
}

void Connection::receiveAvailable(size_t max_deliveries, size_t max_bytes)
{
    checkUsable();
    try
    {
        size_t bytes = 0;
        for (const auto & delivery : deliveries)
            bytes += delivery.body.size() + delivery.headers.size();

        /// Bounded by frames as well: frames other than deliveries (e.g. heartbeats) do not count as deliveries.
        size_t frames = 0;
        while (deliveries.size() < max_deliveries && bytes < max_bytes && frames < max_deliveries + MAX_FRAMES_AFTER_DEADLINE
               && waitForInput(Clock::now()))
        {
            ++frames;
            const size_t num_deliveries = deliveries.size();
            if (auto method = processFrame(receiveFrameOrThrow()))
                fail(fmt::format("unexpected method {}.{}", method->class_id, method->method_id));
            if (deliveries.size() > num_deliveries)
                bytes += deliveries.back().body.size() + deliveries.back().headers.size();
        }
    }
    catch (...)
    {
        if (error.empty())
            error = getCurrentExceptionMessage(false);
        throw;
    }
}

void Connection::confirmSelect()
{
    String args;
    writeOctet(args, 0); /// no-wait
    call(Class::CONFIRM, ConfirmMethod::SELECT, args, ConfirmMethod::SELECT_OK);
}

void Connection::publish(const String & exchange, const String & routing_key, std::string_view body, const MessageProperties & properties)
{
    checkUsable();

    /// Everything is encoded before anything is sent: an argument that cannot be encoded (e.g. a routing key longer than
    /// 255 bytes) throws `BAD_ARGUMENTS` and leaves the connection usable, so that the caller does not reconnect for it.
    String args;
    writeShort(args, 0); /// reserved
    writeShortString(args, exchange);
    writeShortString(args, routing_key);
    writeOctet(args, 0); /// mandatory, immediate

    UInt16 flags = 0;
    if (!properties.headers.empty())
        flags |= Property::HEADERS;
    if (properties.delivery_mode)
        flags |= Property::DELIVERY_MODE;
    if (!properties.message_id.empty())
        flags |= Property::MESSAGE_ID;

    String header;
    writeShort(header, Class::BASIC);
    writeShort(header, 0); /// weight
    writeLongLong(header, body.size());
    writeShort(header, flags);
    /// In the order of the flags.
    if (flags & Property::HEADERS)
        writeTable(header, properties.headers);
    if (flags & Property::DELIVERY_MODE)
        writeOctet(header, properties.delivery_mode);
    if (flags & Property::MESSAGE_ID)
        writeShortString(header, properties.message_id);

    /// Also the limit that received messages have.
    if (body.size() > MAX_MESSAGE_SIZE)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The message of {} bytes is larger than the maximum of {} bytes of a RabbitMQ message",
            body.size(), MAX_MESSAGE_SIZE);

    /// Only the body can be split into several frames: the method and the content header (with the headers of the
    /// message) must fit into one, otherwise the broker closes the connection, and publishing again would fail the same way.
    const size_t max_frame_payload = frame_max - FRAME_OVERHEAD;
    if (args.size() + 4 > max_frame_payload || header.size() > max_frame_payload)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The properties of the message ({} bytes, e.g. its headers) or the routing arguments ({} bytes) do not fit into "
            "the maximum frame size {} of the connection to RabbitMQ",
            header.size(), args.size(), frame_max);

    try
    {
        sendMethod(CHANNEL, Class::BASIC, BasicMethod::PUBLISH, args);
        sendFrame(FRAME_HEADER, CHANNEL, header);

        const size_t max_body_frame = frame_max - FRAME_OVERHEAD;
        for (size_t offset = 0; offset < body.size(); offset += max_body_frame)
            sendFrame(FRAME_BODY, CHANNEL, body.substr(offset, max_body_frame));
    }
    catch (...)
    {
        if (error.empty())
            error = getCurrentExceptionMessage(false);
        throw;
    }
}

void Connection::flush()
{
    checkUsable();
    try
    {
        flushOutput();
    }
    catch (...)
    {
        if (error.empty())
            error = getCurrentExceptionMessage(false);
        throw;
    }
}

VectorWithMemoryTracking<Confirm> Connection::receiveConfirms(Poco::Timespan timeout)
{
    if (confirms.empty())
    {
        checkUsable();
        try
        {
            processIncoming(timeout);
        }
        catch (...)
        {
            if (error.empty())
                error = getCurrentExceptionMessage(false);
            throw;
        }
    }

    return std::exchange(confirms, {});
}

}

}
