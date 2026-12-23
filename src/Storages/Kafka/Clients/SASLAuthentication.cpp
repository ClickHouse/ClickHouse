#include <Storages/Kafka/Clients/SASLAuthentication.h>

#include <Storages/Kafka/Clients/Error.h>

#include "config.h"

#include <Common/Base64.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/getRandomASCIIString.h>

#if USE_SSL
#include <openssl/evp.h>
#include <openssl/hmac.h>
#endif

#if USE_SSL
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/KDCClient.h>
#endif

#include <algorithm>
#include <charconv>
#include <type_traits>
#include <utility>
#include <variant>

namespace DB::Kafka
{

namespace
{

/// PLAIN (RFC 4616): a single message, a single round trip.
class PlainMechanism : public SASLMechanism
{
public:
    explicit PlainMechanism(SASLPlainConfig config_) : config(std::move(config_)) { }

    [[nodiscard]] const char * name() const override { return "PLAIN"; }

    /// message = [authzid] UTF8NUL authcid UTF8NUL passwd
    Bytes firstMessage() override
    {
        Bytes message;
        message.reserve(config.authorization_id.size() + config.username.size() + config.password.size() + 2);
        message += config.authorization_id;
        message += '\0';
        message += config.username;
        message += '\0';
        message += config.password;
        return message;
    }

    /// The server's successful response carries no data to verify.
    std::optional<Bytes> nextMessage(const Bytes &) override { return std::nullopt; }

private:
    const SASLPlainConfig config;
};

#if USE_SSL

/// RFC 5802 section 5.1: '=' and ',' inside a saslname are escaped.
String saslName(const String & username)
{
    String escaped;
    escaped.reserve(username.size());
    for (const char c : username)
    {
        if (c == '=')
            escaped += "=3D";
        else if (c == ',')
            escaped += "=2C";
        else
            escaped += c;
    }
    return escaped;
}

String hmacSign(const EVP_MD * md, const String & key, const String & data)
{
    String result(EVP_MAX_MD_SIZE, '\0');
    unsigned int size = 0;
    if (!HMAC(
            md,
            key.data(),
            static_cast<int>(key.size()),
            reinterpret_cast<const unsigned char *>(data.data()),
            data.size(),
            reinterpret_cast<unsigned char *>(result.data()),
            &size))
        throw Exception(ErrorKind::NotSupported, "OpenSSL HMAC computation failed");
    result.resize(size);
    return result;
}

String digestOf(const EVP_MD * md, const String & data)
{
    String result(EVP_MAX_MD_SIZE, '\0');
    unsigned int size = 0;
    if (!EVP_Digest(data.data(), data.size(), reinterpret_cast<unsigned char *>(result.data()), &size, md, nullptr))
        throw Exception(ErrorKind::NotSupported, "OpenSSL digest computation failed");
    result.resize(size);
    return result;
}

/// Splits a SCRAM message into single-letter attribute/value pairs
/// ("r=abc,i=4096" -> {{'r', "abc"}, {'i', "4096"}}). Values never contain
/// commas by the RFC 5802 grammar, so splitting on commas is exact.
/// The attributes are as many as the server says: an attribute takes several times as many bytes in the list
/// as in the message, so the list is one that the limit of memory refuses.
VectorWithMemoryTracking<std::pair<char, String>> parseSCRAMAttributes(const String & message)
{
    VectorWithMemoryTracking<std::pair<char, String>> attributes;
    size_t pos = 0;
    while (pos <= message.size())
    {
        size_t comma = message.find(',', pos);
        if (comma == String::npos)
            comma = message.size();
        /// An attribute is one letter, '=', and a possibly empty value.
        if (comma < pos + 2 || message[pos + 1] != '=')
            throw Exception(ErrorKind::Protocol, "Malformed SCRAM attribute in server message '{}'", message);
        attributes.emplace_back(message[pos], message.substr(pos + 2, comma - pos - 2));
        pos = comma + 1;
    }
    return attributes;
}

/// SCRAM (RFC 5802; the SHA-256/512 parameters come from RFC 7677).
/// Three client messages at most: client-first, client-final, done.
class SCRAMMechanism : public SASLMechanism
{
public:
    SCRAMMechanism(SASLSCRAMConfig config_, String client_nonce_)
        : config(std::move(config_))
        , client_nonce(std::move(client_nonce_))
    {
    }

    [[nodiscard]] const char * name() const override
    {
        return config.algorithm == SASLSCRAMConfig::Algorithm::SHA256 ? "SCRAM-SHA-256" : "SCRAM-SHA-512";
    }

    Bytes firstMessage() override
    {
        /// "n,," is the GS2 header: no channel binding, no authorization id.
        client_first_bare = "n=" + saslName(config.username) + ",r=" + client_nonce;
        return "n,," + client_first_bare;
    }

    std::optional<Bytes> nextMessage(const Bytes & server_response) override
    {
        switch (state)
        {
            case State::AwaitServerFirst:
                state = State::AwaitServerFinal;
                return respondToServerFirst(server_response);
            case State::AwaitServerFinal:
                state = State::Done;
                verifyServerFinal(server_response);
                return std::nullopt;
            case State::Done:
                break;
        }
        throw Exception(ErrorKind::Protocol, "Unexpected extra SCRAM server message");
    }

private:
    enum class State : UInt8
    {
        AwaitServerFirst,
        AwaitServerFinal,
        Done,
    };

    [[nodiscard]] const EVP_MD * messageDigest() const
    {
        return config.algorithm == SASLSCRAMConfig::Algorithm::SHA256 ? EVP_sha256() : EVP_sha512();
    }

    /// server-first-message = "r=" nonce ",s=" base64-salt ",i=" posit-number
    /// ["," extensions]; extensions after i are ignored per the RFC.
    Bytes respondToServerFirst(const String & server_first)
    {
        const auto attributes = parseSCRAMAttributes(server_first);
        if (attributes.size() < 3 || attributes[0].first != 'r' || attributes[1].first != 's' || attributes[2].first != 'i')
            throw Exception(
                ErrorKind::Protocol,
                "Malformed SCRAM server-first message '{}': expected the attributes r, s, i",
                server_first);

        const String & server_nonce = attributes[0].second;
        if (!server_nonce.starts_with(client_nonce))
            throw Exception(ErrorKind::Protocol, "Server nonce does not extend the client nonce");

        const String salt = DB::base64Decode(attributes[1].second);

        const String & iterations_text = attributes[2].second;
        UInt64 iterations = 0;
        const auto [parse_end, parse_error]
            = std::from_chars(iterations_text.data(), iterations_text.data() + iterations_text.size(), iterations);
        if (parse_error != std::errc() || parse_end != iterations_text.data() + iterations_text.size() || iterations == 0)
            throw Exception(ErrorKind::Protocol, "Invalid SCRAM iteration count '{}'", iterations_text);
        /// A hostile server could stall the client with an absurd PBKDF2 cost.
        if (iterations > 10'000'000)
            throw Exception(ErrorKind::Protocol, "SCRAM iteration count {} is unreasonably large", iterations);

        const EVP_MD * md = messageDigest();
        const auto digest_size = static_cast<size_t>(EVP_MD_size(md));

        String salted_password(digest_size, '\0');
        if (!PKCS5_PBKDF2_HMAC(
                config.password.data(),
                static_cast<int>(config.password.size()),
                reinterpret_cast<const unsigned char *>(salt.data()),
                static_cast<int>(salt.size()),
                static_cast<int>(iterations),
                md,
                static_cast<int>(digest_size),
                reinterpret_cast<unsigned char *>(salted_password.data())))
            throw Exception(ErrorKind::NotSupported, "OpenSSL PBKDF2 computation failed");

        const String client_key = hmacSign(md, salted_password, "Client Key");
        const String stored_key = digestOf(md, client_key);

        /// "biws" = base64("n,,"): the GS2 header echoed in the channel-binding attribute.
        const String client_final_without_proof = "c=biws,r=" + server_nonce;
        const String auth_message = client_first_bare + "," + server_first + "," + client_final_without_proof;

        const String client_signature = hmacSign(md, stored_key, auth_message);
        String client_proof = client_key;
        for (size_t i = 0; i < client_proof.size(); ++i)
            client_proof[i] = static_cast<char>(client_proof[i] ^ client_signature[i]);

        const String server_key = hmacSign(md, salted_password, "Server Key");
        expected_server_signature = hmacSign(md, server_key, auth_message);

        return client_final_without_proof + ",p=" + DB::base64Encode(client_proof);
    }

    /// server-final-message = ("e=" server-error-value / "v=" base64-signature)
    /// ["," extensions]; only the first attribute matters.
    void verifyServerFinal(const String & server_final)
    {
        const size_t comma = server_final.find(',');
        const size_t value_size = comma == String::npos ? String::npos : comma - 2;

        if (server_final.starts_with("e="))
            throw Exception(ErrorKind::Protocol, "SCRAM authentication failed: {}", server_final.substr(2, value_size));
        if (!server_final.starts_with("v="))
            throw Exception(ErrorKind::Protocol, "Malformed SCRAM server-final message '{}'", server_final);

        const String server_signature = DB::base64Decode(server_final.substr(2, value_size));

        /// Constant-time comparison: accumulate the differences over every byte
        /// instead of returning at the first mismatch.
        UInt8 difference = server_signature.size() == expected_server_signature.size() ? 0 : 1;
        const size_t common_size = std::min(server_signature.size(), expected_server_signature.size());
        for (size_t i = 0; i < common_size; ++i)
            difference |= static_cast<UInt8>(server_signature[i]) ^ static_cast<UInt8>(expected_server_signature[i]);
        if (difference != 0)
            throw Exception(
                ErrorKind::Protocol,
                "Server signature mismatch — the broker does not know the password or the exchange was tampered with");
    }

    const SASLSCRAMConfig config;
    const String client_nonce;
    State state = State::AwaitServerFirst;
    /// client-first-message-bare, kept for the AuthMessage.
    String client_first_bare;
    /// HMAC(ServerKey, AuthMessage), computed in round one and checked in round two.
    String expected_server_signature;
};

#endif

/// OAUTHBEARER (RFC 7628): the token goes out in the first message; on failure
/// the server sends a JSON error challenge, the client answers with a single
/// 0x01 byte, and the server fails the authentication with an error code
/// (which the connection layer reports as an ErrorKind::Broker exception).
class OAuthBearerMechanism : public SASLMechanism
{
public:
    explicit OAuthBearerMechanism(SASLOAuthBearerConfig config_) : config(std::move(config_))
    {
        for (const auto & [key, value] : config.extensions)
            checkExtension(key, value);
    }

    const char * name() const override { return "OAUTHBEARER"; }

    Bytes firstMessage() override
    {
        if (!config.token_provider)
            throw Exception(ErrorKind::Config, "SASL/OAUTHBEARER requires a token provider");
        const OAuthToken token = config.token_provider();
        if (token.value.empty())
            throw Exception(ErrorKind::Config, "The OAUTHBEARER token provider returned an empty token");
        /// GS2 header, then the key/value pairs (the token, then the extensions), each of them
        /// ended by 0x01, and one more 0x01 at the end.
        Bytes message = "n,,\x01" "auth=Bearer " + token.value + "\x01";
        for (const auto & [key, value] : config.extensions)
        {
            message += key;
            message += '=';
            message += value;
            message += '\x01';
        }
        message += '\x01';
        return message;
    }

    std::optional<Bytes> nextMessage(const Bytes & server_response) override
    {
        /// After the dummy response the server must fail the authentication
        /// with an error code, not keep talking.
        if (error_challenge)
            throw Exception(
                ErrorKind::Protocol, "Unexpected OAUTHBEARER server message after the error challenge: {}", *error_challenge);
        if (server_response.empty())
            return std::nullopt;
        /// A non-empty response is the JSON error challenge.
        error_challenge = server_response;
        return Bytes(1, '\x01');
    }

private:
    /// The rules of RFC 7628 for a key and a value of the message; `auth` is the key of the token.
    /// Anything else would let an extension change the structure of the message.
    static void checkExtension(const String & key, const String & value)
    {
        const auto is_letter = [](char c) { return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z'); };
        if (key.empty() || key == "auth" || !std::ranges::all_of(key, is_letter))
            throw Exception(
                ErrorKind::Config,
                "A name of an OAUTHBEARER extension must consist of Latin letters and must not be `auth`, got `{}`",
                key);

        const auto is_allowed = [](char c) { return (c >= '\x21' && c <= '\x7E') || c == ' ' || c == '\t' || c == '\r' || c == '\n'; };
        if (!std::ranges::all_of(value, is_allowed))
            throw Exception(
                ErrorKind::Config,
                "The value of the OAUTHBEARER extension `{}` must consist of printable ASCII characters, spaces, tabs and line breaks",
                key);
    }

    const SASLOAuthBearerConfig config;
    std::optional<String> error_challenge;
};

#if USE_SSL

/// The service ticket for `service/broker_host` from the default credential cache, as a GSS-API initiator gets it.
/// The cache is the one of the keytab login of the principal (`kerberosInit`), else the default cache, which the tools
/// of the OS (`kinit`) fill.
GSSAPITicket getServiceTicketFromCache(const SASLGSSAPIConfig & config, const String & broker_host)
{
    const auto kerberos_config = Kerberos::Config::load();
    /// `cache_name` is set only to the keytab login cache of the configured principal, never from the configuration.
    const String cache = Kerberos::resolveCredentialCacheName(config.cache_name, *kerberos_config, Kerberos::KeytabLoginCache::ALLOW);
    /// The realm of the host comes from `[domain_realm]`; without an entry the KDC of the client's realm is asked and
    /// its referrals are followed.
    const Kerberos::PrincipalName service = Kerberos::makeHostBasedServicePrincipal(*kerberos_config, config.service_name, broker_host);
    std::optional<Kerberos::PrincipalName> client;
    if (!config.principal.empty())
    {
        /// The default realm is needed only for a principal without one.
        client = Kerberos::PrincipalName::parse(config.principal);
        if (client->realm.empty())
            client->realm = kerberos_config->getDefaultRealm();
    }
    const Kerberos::KDCClient kdc_client(kerberos_config);
    return GSSAPITicket{
        .credential = Kerberos::getServiceTicketUsingCache(kdc_client, cache, service, client ? &*client : nullptr),
        .permitted_encryption_types = kerberos_config->getPermittedEncryptionTypes(),
    };
}

/// GSSAPI/Kerberos (RFC 4752) over SASLHandshake/SASLAuthenticate:
///  1. the AP-REQ and AP-REP tokens establish the context (mutual authentication);
///  2. the server sends a wrapped security-layer offer (1 byte of layer bits +
///     3 bytes of max message size);
///  3. the client answers with a wrapped choice, no security layer (the
///     Kafka SASL framing never uses one), and the broker reports success.
class GSSAPIMechanism : public SASLMechanism
{
public:
    GSSAPIMechanism(SASLGSSAPIConfig config_, String broker_host_, GSSAPITicketProvider get_ticket_)
        : config(std::move(config_))
        , broker_host(std::move(broker_host_))
        , get_ticket(std::move(get_ticket_))
    {
    }

    [[nodiscard]] const char * name() const override { return "GSSAPI"; }

    Bytes firstMessage() override
    {
        if (broker_host.empty())
            throw Exception(ErrorKind::Config, "SASL/GSSAPI requires the broker host name for the service principal");
        if (context)
            throw Exception(ErrorKind::Protocol, "The GSSAPI exchange with {}@{} has already started", config.service_name, broker_host);
        return translateErrors("handshake", [&]
        {
            GSSAPITicket ticket = get_ticket();
            context.emplace(
                std::move(ticket.credential), Kerberos::GSSFlag::MUTUAL | Kerberos::GSSFlag::SEQUENCE, std::move(ticket.permitted_encryption_types));
            return step({});
        });
    }

    std::optional<Bytes> nextMessage(const Bytes & server_response) override
    {
        if (!context)
            throw Exception(ErrorKind::Protocol, "The GSSAPI exchange with {}@{} has not started", config.service_name, broker_host);
        switch (state)
        {
            case State::Negotiating:
                return translateErrors("handshake", [&] { return step(server_response); });
            case State::SecurityLayer:
                return translateErrors("security-layer negotiation", [&] { return negotiateSecurityLayer(server_response); });
            case State::Done:
                if (!server_response.empty())
                    throw Exception(ErrorKind::Protocol, "Unexpected GSSAPI server message after the security-layer exchange");
                return std::nullopt;
        }
    }

private:
    enum class State : UInt8
    {
        Negotiating,
        SecurityLayer,
        Done,
    };

    /// Kerberos errors (`KERBEROS_ERROR`, `NETWORK_ERROR` of the KDC, cache files) become connection errors of the
    /// broker that name the service; the errors of this class keep their kind.
    template <typename F>
    Bytes translateErrors(const char * action, F && function)
    {
        try
        {
            return function();
        }
        catch (const Exception &)
        {
            throw;
        }
        catch (const DB::Exception & e)
        {
            throw Exception(
                ErrorKind::Connection, "GSSAPI {} for {}@{} failed: {}", action, config.service_name, broker_host, e.message());
        }
    }

    /// One context establishment step. Returns the token to send; an empty
    /// token is only valid when the context completed (the driver then sends
    /// an empty SASLAuthenticate to receive the security-layer offer).
    Bytes step(const Bytes & input)
    {
        Bytes out = context->step(input);
        if (context->isComplete())
            state = State::SecurityLayer;
        else if (out.empty())
        {
            /// The SASL framing cannot make progress without a token.
            throw Exception(ErrorKind::Protocol, "GSSAPI continuation without a token from {}@{}", config.service_name, broker_host);
        }
        return out;
    }

    Bytes negotiateSecurityLayer(const Bytes & server_response)
    {
        if (server_response.empty())
            throw Exception(ErrorKind::Protocol, "Expected the GSSAPI security-layer offer, got an empty message");

        /// The offer may be integrity protected only or also encrypted; both are fine.
        const String offer = context->unwrap(server_response).message;

        /// Byte 0: bitmask of offered layers (0x01 = none, 0x02 = integrity,
        /// 0x04 = confidentiality); bytes 1-3: max wrapped message size.
        if (offer.size() != 4)
            throw Exception(ErrorKind::Protocol, "GSSAPI security-layer offer must have 4 bytes, got {}", offer.size());
        if ((static_cast<UInt8>(offer[0]) & 0x01) == 0)
            throw Exception(
                ErrorKind::NotSupported,
                "The broker requires a SASL security layer (integrity or confidentiality), which is not supported");

        /// Choose no security layer, max message size 0, no authorization identity. Integrity protected, as MIT does.
        Bytes choice = context->wrap(std::string_view("\x01\x00\x00\x00", 4), /* confidential = */ false);
        state = State::Done;
        return choice;
    }

    const SASLGSSAPIConfig config;
    const String broker_host;
    const GSSAPITicketProvider get_ticket;
    State state = State::Negotiating;
    std::optional<Kerberos::GSSKerberosInitiator> context;
};

#endif

}

#if USE_SSL

std::unique_ptr<SASLMechanism> createSCRAMMechanism(const SASLSCRAMConfig & config, String client_nonce)
{
    return std::make_unique<SCRAMMechanism>(config, std::move(client_nonce));
}

std::unique_ptr<SASLMechanism> createGSSAPIMechanism(const SASLGSSAPIConfig & config, String broker_host, GSSAPITicketProvider get_ticket)
{
    return std::make_unique<GSSAPIMechanism>(config, std::move(broker_host), std::move(get_ticket));
}

#else

std::unique_ptr<SASLMechanism> createSCRAMMechanism(const SASLSCRAMConfig & config, String /*client_nonce*/)
{
    throw Exception(
        ErrorKind::NotSupported,
        "SCRAM-SHA-{} requires a build with SSL support",
        config.algorithm == SASLSCRAMConfig::Algorithm::SHA256 ? 256 : 512);
}

#endif

std::unique_ptr<SASLMechanism> createSASLMechanism(const SASLConfig & config, [[maybe_unused]] const String & broker_host)
{
    return std::visit(
        /// The host name is used only by GSSAPI, which is absent from a build without SSL.
        [&](const auto & mechanism_config) -> std::unique_ptr<SASLMechanism>
        {
            using T = std::decay_t<decltype(mechanism_config)>;
            if constexpr (std::is_same_v<T, SASLPlainConfig>)
                return std::make_unique<PlainMechanism>(mechanism_config);
            else if constexpr (std::is_same_v<T, SASLSCRAMConfig>)
                return createSCRAMMechanism(mechanism_config, DB::getRandomASCIIString(24));
            else if constexpr (std::is_same_v<T, SASLGSSAPIConfig>)
            {
#if USE_SSL
                return createGSSAPIMechanism(
                    mechanism_config,
                    broker_host,
                    [mechanism_config, broker_host] { return getServiceTicketFromCache(mechanism_config, broker_host); });
#else
                throw Exception(ErrorKind::NotSupported, "SASL/GSSAPI requires a build with SSL support");
#endif
            }
            else
                return std::make_unique<OAuthBearerMechanism>(mechanism_config);
        },
        config);
}

void checkSASLMechanismSupported(const SASLConfig & config)
{
    std::visit(
        []([[maybe_unused]] const auto & mechanism_config)
        {
            using T = std::decay_t<decltype(mechanism_config)>;
            if constexpr (std::is_same_v<T, SASLSCRAMConfig>)
            {
#if !USE_SSL
                throw Exception(
                    ErrorKind::NotSupported,
                    "SCRAM-SHA-{} requires a build with SSL support",
                    mechanism_config.algorithm == SASLSCRAMConfig::Algorithm::SHA256 ? 256 : 512);
#endif
            }
            else if constexpr (std::is_same_v<T, SASLOAuthBearerConfig>)
            {
                if (!mechanism_config.token_provider)
                    throw Exception(ErrorKind::Config, "SASL/OAUTHBEARER requires a token provider");
            }
            else if constexpr (std::is_same_v<T, SASLGSSAPIConfig>)
            {
#if USE_SSL
                if (mechanism_config.service_name.empty())
                    throw Exception(ErrorKind::Config, "The SASL/GSSAPI service name must not be empty");
#else
                throw Exception(ErrorKind::NotSupported, "SASL/GSSAPI requires a build with SSL support");
#endif
            }
        },
        config);
}

}
