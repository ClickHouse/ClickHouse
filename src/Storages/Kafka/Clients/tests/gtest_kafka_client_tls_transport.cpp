#include "config.h"

#if USE_SSL

#include <Storages/Kafka/Clients/Net/TLSTransport.h>

#include <gtest/gtest.h>

#include <Poco/Net/Context.h>
#include <Poco/Net/SecureServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>
#include <Poco/TemporaryFile.h>

#include <openssl/ssl.h>

#include <chrono>
#include <fstream>
#include <optional>
#include <thread>
#include <vector>

using namespace DB::Kafka;
using namespace DB::Kafka::Net;
using namespace std::chrono_literals;

namespace
{

/// Self-signed RSA-2048 certificate for CN=127.0.0.1 with
/// subjectAltName=IP:127.0.0.1,IP:2001:db8::1,DNS:broker.example.com, valid for 36500 days.
/// The address of the documentation range and the name are there for the tests of the name that the
/// certificate is checked against; nothing listens on them. Issued once, for the key below, with:
///   openssl req -x509 -key key.pem -out cert.pem -days 36500 -subj "/CN=127.0.0.1"
///       -addext "subjectAltName=IP:127.0.0.1,IP:2001:db8::1,DNS:broker.example.com"
/// (the key itself: `openssl req -x509 -newkey rsa:2048 -keyout key.pem -nodes`)
constexpr const char * server_certificate_pem = R"(-----BEGIN CERTIFICATE-----
MIIDRDCCAiygAwIBAgIUTvkA/oqAw2ZlP7KtfiUQwpActN4wDQYJKoZIhvcNAQEL
BQAwFDESMBAGA1UEAwwJMTI3LjAuMC4xMCAXDTI2MTIwNDA5MDU0OVoYDzIxMjYx
MTEwMDkwNTQ5WjAUMRIwEAYDVQQDDAkxMjcuMC4wLjEwggEiMA0GCSqGSIb3DQEB
AQUAA4IBDwAwggEKAoIBAQC0mJpTESLcI+jm03As01wBDj1/KxONdqDRu5b2Ua7w
OMEmuGhku0VQHQdpWeftGGn3n+Zz8AqG2Rknu86T86oT0L6hhXr4LRvjpfyN7cpm
+TF3JiXr0s+BPhIzD+zZtSf9Exq6Sm00q22cdpfowRgAdknY/tiCGU1car/87rtI
LDFZ8yGSkoIKBItyCSXcGgrNd0qVDBXLw8D0qoPx+2vkfdYpwrpy9zJ1BhwTvabg
Hw/44woDU8Ee8Rpg1TRRe/1ksuMX4yIgCspH/r23ovUpR2p4X6Tr0+R98alIZy/Q
R8guxFcQmwGLSeU7VS7+wy5nzCr3ui3miiNySIMJ+x13AgMBAAGjgYswgYgwHQYD
VR0OBBYEFOJzTBidjNsz2bh8nP/JpY0DS+mAMB8GA1UdIwQYMBaAFOJzTBidjNsz
2bh8nP/JpY0DS+mAMA8GA1UdEwEB/wQFMAMBAf8wNQYDVR0RBC4wLIcEfwAAAYcQ
IAENuAAAAAAAAAAAAAAAAYISYnJva2VyLmV4YW1wbGUuY29tMA0GCSqGSIb3DQEB
CwUAA4IBAQCA+J7zB7kbvO1SgGqRO0bR5kTimpKa912JMObZmoplDQ/6h+MdJBXF
W/ZeFItnZHaan5x0leaJc6OuZrG4fb8HgWzdBn5rWvePJZda5+D7XTw8Yu7MWxQy
jfcOKWKcKsOCUNcmbmE7Qs9a3kFMEsnF1n1e+S83owHlIV6ti3VN+P6+PUWoQ91l
zYHgKL4EcdLp8b7CfRL+uQL597+gzB+UwJfibJ/G5fzipxj4zCPgnGLPUKipFzXu
43OEzx7fGVaWc+Mh8xQf4QQlLQwTMJ1f+7Sw5zGUupRkL7R9EAShpep5DhMY2Xy3
yrVEveOgXqnHs9XxnpWxiD8NiQ8klMsr
-----END CERTIFICATE-----
)";

constexpr const char * server_key_pem = R"(-----BEGIN PRIVATE KEY-----
MIIEvgIBADANBgkqhkiG9w0BAQEFAASCBKgwggSkAgEAAoIBAQC0mJpTESLcI+jm
03As01wBDj1/KxONdqDRu5b2Ua7wOMEmuGhku0VQHQdpWeftGGn3n+Zz8AqG2Rkn
u86T86oT0L6hhXr4LRvjpfyN7cpm+TF3JiXr0s+BPhIzD+zZtSf9Exq6Sm00q22c
dpfowRgAdknY/tiCGU1car/87rtILDFZ8yGSkoIKBItyCSXcGgrNd0qVDBXLw8D0
qoPx+2vkfdYpwrpy9zJ1BhwTvabgHw/44woDU8Ee8Rpg1TRRe/1ksuMX4yIgCspH
/r23ovUpR2p4X6Tr0+R98alIZy/QR8guxFcQmwGLSeU7VS7+wy5nzCr3ui3miiNy
SIMJ+x13AgMBAAECggEADOTiYTDq22sy8JwYY72ZfDfPOzpQ9JDg4uibsC2H1H3w
3c9dIL1gMbFI5gQ1yMStTYacoRrP3ZiNhmaPKsVtwhQYMEHD/wkqzGz9pF0zI3lX
nJ6xfBi6mQsx/cmoIFPMrZyEvtfxMR6rk6LCA4EZ3MU/+N7FMuYUkxcfawiD1Z9h
r4R9hvt3DitByYyQ3715SmVKQz0DxNdKopWhs8RiVmCZ6FFpb1PIkpfselADLRnp
SQNNQs+WZ7A7/7lONALTbKrtZB+MCizkQJNbS5q/1CWk07YXrklfPpj7dTULaKWS
ztDwVDyYcSKSNhgQETaG25Cys5YXY1S33mlfg1JIcQKBgQC2og9V/CkFV12QIA/3
vn0HMKEHGtpU4tUOTFYoPmbz5w1h/ogEm7QAlu7eHa4LrlRgZigWg4jX4odK07Ii
grp+70sE+qLDbIgjzxONtMbP+H31jAORMVa0JuKweZdkPWanBLORvmiQjDRMpAg8
2lpyPJAk0o72XPnp5UXpYkxaRwKBgQD9JRB2yaF2jcdKbJIcDbXChfapbdCITSsE
guk/HJLwsdLOz31TKpV50+yHA6Xg7RII38a57/59yZrI41XKT5kC/Hw1J/NkbwQ1
fNVrdynBg3ccDch7nxN8ewuvrUF35tMd85jDpuSmwVVn+Lv44kbwMZGYU1HFZaYw
djW/58KLUQKBgEOlDu0YMtFppJwHZCKtCX4qQtpw1cFvKt7a42aQhm18fPZ44kRi
r28weFUIxThKX7I85EhCe+MKYnYSpv4lUZJGa5DyjGq5vksVHfb0qFbLgUv7ii6z
CZw8cuZOgwZ7v5PJKAGpdu1jINPqRarUbX+2cuVQn+ccVOyPIS/qWsFtAoGBALDz
Xq3aRc5sTrmcaQnJH5upLwHCLHmKj55osAiYvbIYa0Z7TZx78N6nH/hEuYgfz3J6
khxZQWjGKzdvigGQYGHxAhXaJk23OJb2+uxS8NI/RlxK2jBnwyRJkqKrlk7s//g4
1jk1iTFzhXLXMPZJndK6o45593fnlSLdDrdlltzxAoGBAK4FruOGhkHjtvSrfV+v
bItkrToTdkhxG2D9QIFCy/XUAALSfUSm3Dr/7i/nVFC56bwl2xKA96YSITYwMPY0
I2o4hbAhU0JcVZ2kWKJrn7LoWQMg3SiJ6QAC7lvbyH6ld1iFy5n+SumvDuag3Bf1
2v2FnWrjI8s7jEQTzF6UYvJA
-----END PRIVATE KEY-----
)";

/// The same key protected with the passphrase `secret`. Generated with:
///   openssl pkcs8 -topk8 -in key.pem -passout pass:secret -v2 aes-256-cbc
constexpr const char * encrypted_server_key_pem = R"(-----BEGIN ENCRYPTED PRIVATE KEY-----
MIIFNTBfBgkqhkiG9w0BBQ0wUjAxBgkqhkiG9w0BBQwwJAQQ3aehkkFITVq0yJSX
bOCRvQICCAAwDAYIKoZIhvcNAgkFADAdBglghkgBZQMEASoEEFcQc/r4cZGUvtCB
tUb5lpwEggTQ/7AiJhn8q1ef74ouaM9Fr6s/w2vqsAK78gat/f4D2C8rm/xoLClo
msnI8kxFDwoBXElizLQPl864cwK5EhPQZBiM+qfRYT52kukXHKopQHHpvnw2j+9J
p6iiBnUWw0fJMRQM5PxH1+txDK4UXSvmqvU6U0dpu9yyVu6NV4qgVYhJ4b9iJ6mk
4uqnQxjz2f1EHNis11dOWwlgeayXnvKUO+IN5mIQ2vmMR84ClvOkITLYJHJnHxja
jsQda7OHlIBj8GxzJekWx5liiRg9Kg+U/cqEeH6U28CUx9UKRFPRHxGVcdvbzhp7
U6iCQMbkNdA6+XZDbqV/I1akv7wgOVniThZfVlaF/DVYAWKT+kEcLWC5aAL99Vkb
wyYsuHf+4zu9ukLbv00yHgjvNwXnx6ys3P3T3zFP3D/2L6HnY9TtJ3hjXRHDJ6Id
OIwRDLDYWINZNtkebf1lW5YJ8fQTKJVJXGHPVYNF/+Qb4+fmSWZiG0FG7w8Vzfrb
Mlku4IZ3K98iNxMbwLRiY3gKE0JEsGNy3QT+1yOuLY2pOu9t45CU/ls4lhIU0xhb
tsQqA22OlIJwWj+AAjMAkFu3C7paeXnvBQw2z2X+CXRXf2w5YQWMuhP56byrcCCi
K4sfpufc5ar2933/4fm24UdXmmfpcL5LtFM0kGyW4lcGanYZPaDXDkqLDSB29bGy
UyyvQ7qi3u05xNtDxcjmcAMzYbg0yVjpyul7ElyyB3tJI2hjbQOSDcGBtVqQQud4
UaVKUECAaz03vHe6dZi3KouEeY9Ds+sNjj+hygvb6+6O+Mu2wyY0VdXrSjIbWpMB
g6T5MtSNYLoCKOSVTzKbXoDQw2haNv9QXwVoD/zxkR2bGpAngpIhZsxu8Pf6kl1d
JKPnJut18f7mhDOeHsIt1olDcJKOo7JnqCSIzonfpn95BRaevXzlzCczWIhXelXe
GiK8RZyOaosQK8iu1gLlcpXydVsgnsqXtNVjuFZjVQzLThr5kJ71bB5x6sNyNlBI
X7Ld2cszJAZ8sSNrwb10w7gRcuVjBA317Hh11cXGEEkjXnY932avPnmOwZK/s3uY
7Jwji9cFkPaH0GhhwXluxzw3qY6p8NqetnIMm6J89Ypje/jhaV0T6zfHb7wvHMRS
1vFu0OSHYTxYTTb7XQXkxkd2njx+uAE4tmUyrZq6tIjgmj7wOYrlHEoEfKhyA7M8
PeZoomalDFyc6SHr8K/eGn7iIzw9jGkunpFAY11LjRwNwlwgxww9BA47bBXCSrpL
UElq1g+lUB5wl4mkZaLDcPqyV66J0Xx4cNRSGjCAuggUjmMd0uH1u+BH1zLbdJUw
RZFGHkzsVY1bq8CgZLEfo5Qk0horFbJ3ku7XkY7jv/fzHgOALcAHlHUJlAKJ42mh
Dwshd1/qCUqt+7DSyHgU/92lqpZUgEQbAej9G3IhU6E37fXiLPwwTsLZe1/pzqjS
eXhQWwQInULt+oF8jADUbiV0sqD2PFqGVr/5jUBolLk79RkFt83JB86xC/Pgi15f
Zl6oaBTrrDQqFRq4520wkGVwM1cWb1xLJkJyXtIC/tMC9mRy0ZuvThaom/OkSUgX
qvwrcr8UIXR725YxuXh0H9sY2iaEtm2VCjlASrJ7aYtyobjA+w21oB0=
-----END ENCRYPTED PRIVATE KEY-----
)";

}

/// Thread-own TLS echo server on an ephemeral loopback port, with the
/// self-signed certificate above written to temporary PEM files.
class KafkaClientTLSTransport : public ::testing::Test
{
protected:
    void SetUp() override
    {
        writeFile(cert_file.path(), server_certificate_pem);
        writeFile(key_file.path(), server_key_pem);

        Poco::Net::Context::Params params;
        params.certificateFile = cert_file.path();
        params.privateKeyFile = key_file.path();
        params.verificationMode = Poco::Net::Context::VERIFY_NONE;
        server_context = new Poco::Net::Context(Poco::Net::Context::SERVER_USE, params);
        /// No TLS 1.3 session tickets: their post-handshake bytes would make
        /// the readable() assertions racy (the raw fd would show data that is
        /// not application data).
        SSL_CTX_set_num_tickets(server_context->sslContext(), 0);

        server.emplace(Poco::Net::SocketAddress("127.0.0.1", 0), /*backlog*/ 64, server_context);
    }

    /// Makes the server ask for a certificate of the client and refuse a client without it.
    /// The certificate of the server is the only trusted one.
    void requireClientCertificate()
    {
        Poco::Net::Context::Params params;
        params.certificateFile = cert_file.path();
        params.privateKeyFile = key_file.path();
        params.caLocation = cert_file.path();
        params.verificationMode = Poco::Net::Context::VERIFY_STRICT;
        server_context = new Poco::Net::Context(Poco::Net::Context::SERVER_USE, params);
        SSL_CTX_set_num_tickets(server_context->sslContext(), 0);
        server.emplace(Poco::Net::SocketAddress("127.0.0.1", 0), /*backlog*/ 64, server_context);
    }

    /// Sends five bytes and expects them back.
    void expectEcho(TLSTransport & transport, const String & host = "127.0.0.1")
    {
        transport.connect(host, port(), Deadline::after(5s));
        EXPECT_TRUE(transport.isOpen());
        transport.writeAll("hello", Deadline::after(5s));
        char buf[5];
        size_t got = 0;
        while (got < 5)
            got += transport.readSome(buf + got, 5 - got, Deadline::after(5s));
        EXPECT_EQ(String(buf, 5), "hello");
        transport.close();
    }

    static void writeFile(const String & path, const char * content)
    {
        std::ofstream out(path, std::ios::trunc);
        out << content;
        ASSERT_TRUE(out.good());
    }

    [[nodiscard]] UInt16 port() const { return server->address().port(); }

    /// The client TLSConfig that trusts the self-signed server certificate.
    [[nodiscard]] TLSConfig trustedConfig() const
    {
        TLSConfig tls;
        tls.ca_location = cert_file.path();
        tls.verify = true;
        return tls;
    }

    /// Accepts one connection and echoes exactly `n` bytes. The server-side
    /// handshake runs inside the first receiveBytes; a client that aborts it
    /// must only end the thread, not the test, hence the try/catch.
    std::thread echoThread(size_t n)
    {
        return std::thread(
            [this, n]
            {
                try
                {
                    Poco::Net::StreamSocket peer = server->acceptConnection();
                    std::vector<char> buf(n);
                    size_t got = 0;
                    while (got < n)
                    {
                        const int rc = peer.receiveBytes(buf.data() + got, static_cast<int>(n - got));
                        if (rc <= 0)
                            return;
                        got += static_cast<size_t>(rc);
                    }
                    size_t sent = 0;
                    while (sent < n)
                    {
                        const int rc = peer.sendBytes(buf.data() + sent, static_cast<int>(n - sent));
                        if (rc <= 0)
                            return;
                        sent += static_cast<size_t>(rc);
                    }
                }
                catch (...) /// NOLINT(bugprone-empty-catch)
                {
                    /// Ok: the client may abort the exchange at any point; the test server thread just exits.
                }
            });
    }

    /// Makes the server remember the server names (SNI) of the handshakes. A handshake runs in the thread of
    /// `echoThread`, so the names are read after that thread is joined.
    void recordServerNames()
    {
        int (*remember)(SSL *, int *, void *) = [](SSL * ssl, int *, void * fixture) -> int
        {
            if (const char * name = SSL_get_servername(ssl, TLSEXT_NAMETYPE_host_name))
                static_cast<KafkaClientTLSTransport *>(fixture)->server_names.emplace_back(name);
            return SSL_TLSEXT_ERR_OK;
        };
        /// The macro of OpenSSL passes the callback through a pointer to a function of another type.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wcast-function-type-strict"
        SSL_CTX_set_tlsext_servername_callback(server_context->sslContext(), remember);
#pragma clang diagnostic pop
        SSL_CTX_set_tlsext_servername_arg(server_context->sslContext(), this);
    }

    /// A transport that connects to the server of the test whatever the host is: the name of the peer is
    /// made of the host, and the hosts of these tests have no address here.
    class TransportOfAnyHost : public TLSTransport
    {
    public:
        TransportOfAnyHost(TLSConfig tls, Poco::Net::SocketAddress address_)
            : TLSTransport(nullptr, std::move(tls))
            , address(std::move(address_))
        {
        }

    protected:
        std::vector<Poco::Net::SocketAddress> resolve(const String &, UInt16) override { return {address}; }

    private:
        const Poco::Net::SocketAddress address;
    };

    /// Whether a client that trusts the certificate and checks the name connects to the server as `host`.
    bool connectsAs(const String & host)
    {
        auto echo = echoThread(1);
        TransportOfAnyHost transport(trustedConfig(), server->address());
        bool connected = false;
        try
        {
            transport.connect(host, port(), Deadline::after(5s));
            connected = true;
        }
        catch (const DB::Kafka::Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Connection) << e.message();
        }
        transport.close();
        echo.join();
        return connected;
    }

    Poco::TemporaryFile cert_file;
    Poco::TemporaryFile key_file;
    Poco::Net::Context::Ptr server_context;
    std::optional<Poco::Net::SecureServerSocket> server;
    std::vector<String> server_names;
};

TEST_F(KafkaClientTLSTransport, RoundTripWithVerification)
{
    auto echo = echoThread(5);

    TLSTransport transport(nullptr, trustedConfig());
    transport.connect("127.0.0.1", port(), Deadline::after(5s));
    EXPECT_TRUE(transport.isOpen());

    transport.writeAll("hello", Deadline::after(5s));
    char buf[5];
    size_t got = 0;
    while (got < 5)
        got += transport.readSome(buf + got, 5 - got, Deadline::after(5s));
    EXPECT_EQ(String(buf, 5), "hello");

    echo.join();
    transport.close();
    EXPECT_FALSE(transport.isOpen());
}

TEST_F(KafkaClientTLSTransport, RejectsUnknownCertificate)
{
    auto echo = echoThread(1);

    /// Defaults: verify = true, empty ca_location = the system store, which
    /// does not contain the self-signed server certificate.
    TLSConfig tls;
    TLSTransport transport(nullptr, tls);
    try
    {
        transport.connect("127.0.0.1", port(), Deadline::after(5s));
        FAIL() << "expected a TLS verification failure";
    }
    catch (const DB::Kafka::Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Connection);
    }
    EXPECT_FALSE(transport.isOpen());

    echo.join();
}

TEST_F(KafkaClientTLSTransport, NoVerificationConnects)
{
    auto echo = echoThread(4);

    TLSConfig tls;
    tls.verify = false;
    TLSTransport transport(nullptr, tls);
    transport.connect("127.0.0.1", port(), Deadline::after(5s));
    EXPECT_TRUE(transport.isOpen());

    transport.writeAll("ping", Deadline::after(5s));
    char buf[4];
    size_t got = 0;
    while (got < 4)
        got += transport.readSome(buf + got, 4 - got, Deadline::after(5s));
    EXPECT_EQ(String(buf, 4), "ping");

    echo.join();
    transport.close();
}

TEST_F(KafkaClientTLSTransport, ReadableSeesSSLBufferedData)
{
    /// Trigger byte, then a single two-byte TLS record in response: after the
    /// first byte is consumed, the second stays decrypted inside OpenSSL
    /// (SSL_pending) and never shows on the raw fd.
    std::thread responder(
        [this]
        {
            try
            {
                Poco::Net::StreamSocket peer = server->acceptConnection();
                char trigger = 0;
                int got = 0;
                while (got < 1)
                {
                    const int rc = peer.receiveBytes(&trigger, 1);
                    if (rc <= 0)
                        return;
                    got += rc;
                }
                peer.sendBytes("ab", 2);
            }
            catch (...) /// NOLINT(bugprone-empty-catch)
            {
                /// Ok: the client may abort the exchange at any point; the test server thread just exits.
            }
        });

    TLSTransport transport(nullptr, trustedConfig());
    transport.connect("127.0.0.1", port(), Deadline::after(5s));
    EXPECT_FALSE(transport.readable());

    transport.writeAll("x", Deadline::after(5s));

    /// Bounded wait for the response record to reach the socket.
    const auto arrival = Deadline::after(5s);
    while (!transport.readable() && !arrival.expired())
        std::this_thread::sleep_for(1ms);
    EXPECT_TRUE(transport.readable());

    char byte = 0;
    ASSERT_EQ(transport.readSome(&byte, 1, Deadline::after(5s)), 1u);
    EXPECT_EQ(byte, 'a');

    /// The second byte came in the same TLS record, so it is buffered inside
    /// OpenSSL now; readable() must still see it although the kernel buffer
    /// no longer holds it.
    EXPECT_TRUE(transport.readable());
    ASSERT_EQ(transport.readSome(&byte, 1, Deadline::after(5s)), 1u);
    EXPECT_EQ(byte, 'b');

    responder.join();
    transport.close();
}

TEST_F(KafkaClientTLSTransport, TrustsTheCertificatesOfAPEMText)
{
    auto echo = echoThread(5);

    TLSConfig tls;
    tls.ca_pem = server_certificate_pem;
    TLSTransport transport(nullptr, tls);
    expectEcho(transport);

    echo.join();
}

TEST_F(KafkaClientTLSTransport, RejectsAPEMTextWithoutCertificates)
{
    for (const char * text : {"not a certificate", "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n"})
    {
        TLSConfig tls;
        tls.ca_pem = text;
        try
        {
            TLSTransport transport(nullptr, tls);
            transport.connect("127.0.0.1", port(), Deadline::after(5s));
            FAIL() << "expected a configuration error";
        }
        catch (const DB::Kafka::Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Config) << e.message();
        }
    }
}

TEST_F(KafkaClientTLSTransport, TheHostNameCheckCanBeTurnedOffAlone)
{
    /// The certificate is issued for 127.0.0.1, and the server is at another address.
    server.emplace(Poco::Net::SocketAddress("127.0.0.2", 0), /*backlog*/ 64, server_context);

    {
        auto echo = echoThread(1);
        TLSTransport transport(nullptr, trustedConfig());
        try
        {
            transport.connect("127.0.0.2", port(), Deadline::after(5s));
            FAIL() << "expected a mismatch of the host name";
        }
        catch (const DB::Kafka::Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Connection) << e.message();
        }
        echo.join();
    }

    {
        auto echo = echoThread(5);
        TLSConfig tls = trustedConfig();
        tls.verify_hostname = false;
        TLSTransport transport(nullptr, tls);
        expectEcho(transport, "127.0.0.2");
        echo.join();
    }

    {
        /// The chain is still verified: the system store does not have the certificate.
        auto echo = echoThread(1);
        TLSConfig tls;
        tls.verify_hostname = false;
        TLSTransport transport(nullptr, tls);
        try
        {
            transport.connect("127.0.0.2", port(), Deadline::after(5s));
            FAIL() << "expected a TLS verification failure";
        }
        catch (const DB::Kafka::Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Connection) << e.message();
        }
        echo.join();
    }
}

TEST_F(KafkaClientTLSTransport, ClientCertificateAndKeyFromPEMTexts)
{
    requireClientCertificate();

    {
        /// The server refuses a client without a certificate. With TLS 1.3 the client
        /// learns about it only when it reads.
        auto echo = echoThread(5);
        TLSTransport transport(nullptr, trustedConfig());
        EXPECT_THROW(expectEcho(transport), DB::Kafka::Exception);
        echo.join();
    }

    for (const bool with_passphrase : {false, true})
    {
        auto echo = echoThread(5);
        TLSConfig tls;
        tls.ca_pem = server_certificate_pem;
        tls.certificate_pem = server_certificate_pem;
        tls.key_pem = with_passphrase ? encrypted_server_key_pem : server_key_pem;
        if (with_passphrase)
            tls.key_password = "secret";
        TLSTransport transport(nullptr, tls);
        expectEcho(transport);
        echo.join();
    }

    {
        /// A text can be combined with a file.
        auto echo = echoThread(5);
        TLSConfig tls = trustedConfig();
        tls.certificate_location = cert_file.path();
        tls.key_pem = server_key_pem;
        TLSTransport transport(nullptr, tls);
        expectEcho(transport);
        echo.join();
    }
}

TEST_F(KafkaClientTLSTransport, RejectsABrokenClientCertificateOrKey)
{
    const auto expect_config_error = [&](const TLSConfig & tls)
    {
        try
        {
            TLSTransport transport(nullptr, tls);
            transport.connect("127.0.0.1", port(), Deadline::after(5s));
            FAIL() << "expected a configuration error";
        }
        catch (const DB::Kafka::Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Config) << e.message();
        }
    };

    TLSConfig valid = trustedConfig();
    valid.certificate_pem = server_certificate_pem;
    valid.key_pem = server_key_pem;

    {
        TLSConfig tls = valid;
        tls.certificate_pem = "not a certificate";
        expect_config_error(tls);
    }
    {
        TLSConfig tls = valid;
        tls.key_pem = "not a key";
        expect_config_error(tls);
    }
    {
        /// The passphrase is wrong.
        TLSConfig tls = valid;
        tls.key_pem = encrypted_server_key_pem;
        tls.key_password = "wrong";
        expect_config_error(tls);
    }
    {
        /// The passphrase is missing.
        TLSConfig tls = valid;
        tls.key_pem = encrypted_server_key_pem;
        expect_config_error(tls);
    }
    {
        /// The same thing as a file and as a text.
        TLSConfig tls = valid;
        tls.certificate_location = cert_file.path();
        expect_config_error(tls);
    }
    {
        TLSConfig tls = valid;
        tls.key_location = key_file.path();
        expect_config_error(tls);
    }
    {
        /// A passphrase without a key.
        TLSConfig tls = trustedConfig();
        tls.key_password = "secret";
        expect_config_error(tls);
    }
}

TEST_F(KafkaClientTLSTransport, AnIPv6LiteralIsCheckedAgainstTheAddressesOfTheCertificate)
{
    /// The certificate has the address 2001:db8::1. The brackets are how a list of brokers writes it before a
    /// port, and the zone names an interface of the client: neither is a part of the address in the certificate.
    for (const char * host : {"2001:db8::1", "[2001:db8::1]", "2001:db8::1%eth0", "[2001:db8::1%eth0]"})
        EXPECT_TRUE(connectsAs(host)) << host;

    /// It is the host that is checked, not the address of the socket, which the certificate has too.
    for (const char * host : {"2001:db8::2", "[2001:db8::2]", "127.0.0.2"})
        EXPECT_FALSE(connectsAs(host)) << host;
}

TEST_F(KafkaClientTLSTransport, ALiteralAddressIsNotSentAsTheServerName)
{
    recordServerNames();

    for (const char * host : {"127.0.0.1", "2001:db8::1", "[2001:db8::1]"})
        EXPECT_TRUE(connectsAs(host)) << host;
    EXPECT_EQ(server_names, std::vector<String>{});

    EXPECT_TRUE(connectsAs("broker.example.com"));
    EXPECT_EQ(server_names, std::vector<String>{"broker.example.com"});
}

TEST_F(KafkaClientTLSTransport, TheDotAtTheEndOfANameIsNotAPartOfTheNameOfThePeer)
{
    recordServerNames();

    /// The name of the certificate is `broker.example.com`, and a server name has no dot at the end.
    EXPECT_TRUE(connectsAs("broker.example.com."));
    EXPECT_EQ(server_names, std::vector<String>{"broker.example.com"});

    EXPECT_FALSE(connectsAs("other.example.com."));
}

#endif
