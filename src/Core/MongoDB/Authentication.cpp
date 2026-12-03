#include <Core/MongoDB/Authentication.h>

#include <Core/MongoDB/Connection.h>
#include <Core/MongoDB/SASLPrep.h>
#include <Core/MongoDB/URI.h>

#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/StringUtils.h>

#include "config.h"

#if USE_SSL
#    include <Common/OpenSSLHelpers.h>
#    include <openssl/crypto.h>
#    include <openssl/evp.h>
#    include <openssl/hmac.h>
#    include <openssl/rand.h>
#endif

#include <charconv>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int MONGODB_CANNOT_AUTHENTICATE;
    extern const int MONGODB_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int OPENSSL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

}

namespace DB::MongoDB
{

namespace
{

/// The server normally finishes the conversation in two steps; the limit is for a server that never does.
constexpr size_t max_sasl_steps = 10;

std::string_view getMechanismName(ScramHash hash)
{
    return hash == ScramHash::SHA256 ? "SCRAM-SHA-256" : "SCRAM-SHA-1";
}

#if USE_SSL

/// A server cannot make the client spend an unbounded amount of time on the key derivation.
constexpr UInt64 min_scram_iterations = 4096;
constexpr UInt64 max_scram_iterations = 10'000'000;

constexpr size_t scram_nonce_size = 24;

/// Decodes base64 strictly: `base64Decode` stops at the first wrong character and returns what it has got.
bool tryDecodeBase64(std::string_view encoded, String & decoded)
{
    if (encoded.size() % 4 != 0)
        return false;

    size_t padding = 0;
    for (size_t i = 0; i < encoded.size(); ++i)
    {
        const char c = encoded[i];
        if (c == '=')
        {
            /// Only at the end, at most two.
            if (i + 2 < encoded.size())
                return false;
            ++padding;
        }
        else if (padding != 0 || !(isAlphaNumericASCII(c) || c == '+' || c == '/'))
            return false;
    }

    decoded = base64Decode(String(encoded));
    return true;
}

/// The value of an attribute of a SCRAM message (`r=...,s=...,i=...`), or an empty string.
std::string_view getScramAttribute(std::string_view message, char name)
{
    while (!message.empty())
    {
        const size_t comma = message.find(',');
        const std::string_view attribute = message.substr(0, comma);
        if (attribute.size() >= 2 && attribute[0] == name && attribute[1] == '=')
            return attribute.substr(2);
        if (comma == std::string_view::npos)
            break;
        message.remove_prefix(comma + 1);
    }
    return {};
}

const EVP_MD * getDigest(ScramHash hash)
{
    return hash == ScramHash::SHA256 ? EVP_sha256() : EVP_sha1();
}

String computeDigest(const EVP_MD * digest, std::string_view data)
{
    unsigned char result[EVP_MAX_MD_SIZE];
    unsigned int result_size = 0;
    if (EVP_Digest(data.data(), data.size(), result, &result_size, digest, nullptr) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot compute a digest for the MongoDB authentication: {}", getOpenSSLErrors());
    return String(reinterpret_cast<const char *>(result), result_size);
}

String computeHMAC(const EVP_MD * digest, std::string_view key, std::string_view data)
{
    unsigned char result[EVP_MAX_MD_SIZE];
    unsigned int result_size = 0;
    if (!HMAC(digest, key.data(), static_cast<int>(key.size()), reinterpret_cast<const unsigned char *>(data.data()), data.size(), result, &result_size))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot compute an HMAC for the MongoDB authentication: {}", getOpenSSLErrors());
    return String(reinterpret_cast<const char *>(result), result_size);
}

String deriveSaltedPassword(const EVP_MD * digest, std::string_view password, std::string_view salt, UInt64 iterations)
{
    String result(EVP_MD_get_size(digest), '\0');
    if (PKCS5_PBKDF2_HMAC(
            password.data(), static_cast<int>(password.size()),
            reinterpret_cast<const unsigned char *>(salt.data()), static_cast<int>(salt.size()),
            static_cast<int>(iterations), digest,
            static_cast<int>(result.size()), reinterpret_cast<unsigned char *>(result.data())) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot derive a key for the MongoDB authentication: {}", getOpenSSLErrors());
    return result;
}

String generateNonce()
{
    unsigned char bytes[scram_nonce_size];
    if (RAND_bytes(bytes, sizeof(bytes)) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot generate a nonce for the MongoDB authentication: {}", getOpenSSLErrors());
    return base64Encode(String(reinterpret_cast<const char *>(bytes), sizeof(bytes)));
}

#endif

/// The messages of the authentication conversation are short. The official driver has the same limit.
constexpr size_t max_sasl_payload_size = 4096;

std::string_view getPayload(const BSON::Document & reply)
{
    const auto payload = reply.find("payload");
    if (!payload || payload->type() != BSONType::BINARY)
        throw Exception(ErrorCodes::MONGODB_ERROR, "the server did not send the payload of the authentication conversation");

    const std::string_view data = payload->getBinary().data;
    if (data.size() > max_sasl_payload_size)
        throw Exception(
            ErrorCodes::MONGODB_ERROR, "the server sent {} bytes in the authentication conversation, which is more than {}",
            data.size(), max_sasl_payload_size);
    return data;
}

bool isDone(const BSON::Document & reply)
{
    const auto done = reply.find("done");
    return done && done->isTrue();
}

void authenticateScram(Connection & connection, const URI & uri, ScramHash hash)
{
    const String username = uri.username.value_or("");
    const String password = uri.password.value_or("");
    const String database = uri.getAuthSource();

    ScramClient client(hash, username, prepareScramPassword(hash, username, password));

    BSON::Document reply = connection.runCommand(
        database,
        BSON::DocumentBuilder()
            .addInt32("saslStart", 1)
            .addString("mechanism", getMechanismName(hash))
            .addBinary("payload", client.getClientFirstMessage())
            .addInt32("autoAuthorize", 1)
            /// Lets the server finish in two steps instead of three.
            .addDocument("options", BSON::DocumentBuilder().addBool("skipEmptyExchange", true).build())
            .build());

    /// The server identifies the conversation by a 32-bit integer, and the official driver accepts nothing else.
    const Int32 conversation_id = reply.at("conversationId").getInt32();

    const String client_final_message = client.getClientFinalMessage(getPayload(reply));
    reply = connection.runCommand(
        database,
        BSON::DocumentBuilder()
            .addInt32("saslContinue", 1)
            .addInt32("conversationId", conversation_id)
            .addBinary("payload", client_final_message)
            .build());

    client.checkServerFinalMessage(getPayload(reply));

    for (size_t step = 0; !isDone(reply); ++step)
    {
        if (step == max_sasl_steps)
            throw Exception(ErrorCodes::MONGODB_ERROR, "the server does not finish the authentication conversation");

        reply = connection.runCommand(
            database,
            BSON::DocumentBuilder().addInt32("saslContinue", 1).addInt32("conversationId", conversation_id).addBinary("payload", "").build());
    }
}

void authenticatePlain(Connection & connection, const URI & uri)
{
    /// The authorization identity (empty), the user, the password.
    String payload;
    payload += '\0';
    payload += uri.username.value_or("");
    payload += '\0';
    payload += uri.password.value_or("");

    /// The users of this mechanism are kept outside of MongoDB, usually in LDAP, and a server accepts
    /// the mechanism only on the `$external` database. So the conversation is always there, whatever
    /// the database and the `authSource` of the connection string are, as it was with the official driver:
    /// a connection string like `mongodb://user:password@host/db?authMechanism=PLAIN` has to keep working.
    connection.runCommand(
        "$external",
        BSON::DocumentBuilder().addInt32("saslStart", 1).addString("mechanism", "PLAIN").addBinary("payload", payload).addInt32("autoAuthorize", 1).build());
}

void authenticateX509(Connection & connection, const URI & uri)
{
    /// The server takes the user from the certificate that the client presented in the TLS handshake.
    BSON::DocumentBuilder command;
    command.addInt32("authenticate", 1);
    command.addString("mechanism", "MONGODB-X509");
    if (uri.username && !uri.username->empty())
        command.addString("user", *uri.username);
    connection.runCommand("$external", command.build());
}

}


#if USE_SSL

ScramClient::ScramClient(ScramHash hash_, const String & username, const String & prepared_password_, String client_nonce_)
    : hash(hash_), prepared_password(prepared_password_), client_nonce(std::move(client_nonce_))
{
    if (client_nonce.empty())
        client_nonce = generateNonce();

    /// The separators of the message are escaped in the name.
    String escaped_username;
    for (char c : username)
    {
        if (c == '=')
            escaped_username += "=3D";
        else if (c == ',')
            escaped_username += "=2C";
        else
            escaped_username += c;
    }

    /// No channel binding, no authorization identity.
    client_first_message = "n,,n=" + escaped_username + ",r=" + client_nonce;
}

String ScramClient::getClientFinalMessage(std::string_view server_first_message)
{
    if (const auto error = getScramAttribute(server_first_message, 'e'); !error.empty())
        throw Exception(ErrorCodes::MONGODB_ERROR, "the server reports the SCRAM error '{}'", error);
    /// An extension that the client must understand, and this one understands none.
    if (server_first_message.starts_with("m="))
        throw Exception(ErrorCodes::MONGODB_ERROR, "the server requires an unsupported SCRAM extension");

    const std::string_view nonce = getScramAttribute(server_first_message, 'r');
    const std::string_view salt_base64 = getScramAttribute(server_first_message, 's');
    const std::string_view iterations_text = getScramAttribute(server_first_message, 'i');

    /// The nonce of the server continues the nonce of the client.
    if (!nonce.starts_with(client_nonce) || nonce.size() == client_nonce.size())
        throw Exception(ErrorCodes::MONGODB_ERROR, "the server sent an invalid SCRAM nonce");

    String salt;
    if (!tryDecodeBase64(salt_base64, salt))
        throw Exception(ErrorCodes::MONGODB_ERROR, "the server sent an invalid SCRAM salt");
    if (salt.empty())
        throw Exception(ErrorCodes::MONGODB_ERROR, "the server sent an empty SCRAM salt");

    UInt64 iterations = 0;
    const auto [end, ec] = std::from_chars(iterations_text.data(), iterations_text.data() + iterations_text.size(), iterations);
    if (ec != std::errc() || end != iterations_text.data() + iterations_text.size())
        throw Exception(ErrorCodes::MONGODB_ERROR, "the server sent an invalid SCRAM iteration count");
    if (iterations < min_scram_iterations || iterations > max_scram_iterations)
        throw Exception(
            ErrorCodes::MONGODB_ERROR,
            "the server sent the SCRAM iteration count {}, which is not between {} and {}",
            iterations, min_scram_iterations, max_scram_iterations);

    const EVP_MD * digest = getDigest(hash);

    /// `biws` is the base64 of the header `n,,` of the first message.
    const String client_final_message_without_proof = fmt::format("c=biws,r={}", nonce);
    const String auth_message = fmt::format("{},{},{}", std::string_view(client_first_message).substr(3), server_first_message, client_final_message_without_proof);

    const String salted_password = deriveSaltedPassword(digest, prepared_password, salt, iterations);
    const String client_key = computeHMAC(digest, salted_password, "Client Key");
    const String stored_key = computeDigest(digest, client_key);
    const String client_signature = computeHMAC(digest, stored_key, auth_message);

    String client_proof = client_key;
    for (size_t i = 0; i < client_proof.size(); ++i)
        client_proof[i] ^= client_signature[i];

    const String server_key = computeHMAC(digest, salted_password, "Server Key");
    server_signature = computeHMAC(digest, server_key, auth_message);

    return fmt::format("{},p={}", client_final_message_without_proof, base64Encode(client_proof));
}

void ScramClient::checkServerFinalMessage(std::string_view server_final_message) const
{
    if (const auto error = getScramAttribute(server_final_message, 'e'); !error.empty())
        throw Exception(ErrorCodes::MONGODB_ERROR, "the server reports the SCRAM error '{}'", error);

    String received_signature;
    if (!tryDecodeBase64(getScramAttribute(server_final_message, 'v'), received_signature))
        throw Exception(ErrorCodes::MONGODB_ERROR, "the server sent an invalid SCRAM signature");

    if (server_signature.empty() || received_signature.size() != server_signature.size()
        || CRYPTO_memcmp(received_signature.data(), server_signature.data(), server_signature.size()) != 0)
        throw Exception(ErrorCodes::MONGODB_ERROR, "the server did not prove that it knows the password");
}

String prepareScramPassword(ScramHash hash, const String & username, const String & password)
{
    if (hash == ScramHash::SHA256)
        return saslPrep(password);

    const String digest = computeDigest(EVP_md5(), username + ":mongo:" + password);
    return hexString(digest.data(), digest.size());
}

#else

ScramClient::ScramClient(ScramHash hash_, const String &, const String &, String) : hash(hash_)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "SCRAM authentication in MongoDB is disabled, because ClickHouse was built without SSL support");
}

String ScramClient::getClientFinalMessage(std::string_view)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "SCRAM authentication in MongoDB is disabled, because ClickHouse was built without SSL support");
}

void ScramClient::checkServerFinalMessage(std::string_view) const
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "SCRAM authentication in MongoDB is disabled, because ClickHouse was built without SSL support");
}

String prepareScramPassword(ScramHash, const String &, const String &)
{
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "SCRAM authentication in MongoDB is disabled, because ClickHouse was built without SSL support");
}

#endif


void authenticate(Connection & connection, const URI & uri)
{
    /// Without a given mechanism, the strongest of the two that the server has for the user.
    String mechanism = uri.auth_mechanism;
    if (mechanism.empty())
    {
        const auto & supported = connection.getDescription().sasl_supported_mechanisms;
        const bool has_sha256 = std::find(supported.begin(), supported.end(), "SCRAM-SHA-256") != supported.end();
        mechanism = has_sha256 ? "SCRAM-SHA-256" : "SCRAM-SHA-1";
    }

    try
    {
        if (mechanism == "SCRAM-SHA-256")
            authenticateScram(connection, uri, ScramHash::SHA256);
        else if (mechanism == "SCRAM-SHA-1")
            authenticateScram(connection, uri, ScramHash::SHA1);
        else if (mechanism == "PLAIN")
            authenticatePlain(connection, uri);
        else if (mechanism == "MONGODB-X509")
            authenticateX509(connection, uri);
        else
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The MongoDB authentication mechanism {} is not supported", mechanism);
    }
    catch (const Exception & e)
    {
        /// The server refused, or its replies are not what the conversation expects.
        if (e.code() != ErrorCodes::MONGODB_ERROR && e.code() != ErrorCodes::INCORRECT_DATA)
            throw;

        throw Exception(
            ErrorCodes::MONGODB_CANNOT_AUTHENTICATE,
            "Cannot authenticate on MongoDB server {} with the mechanism {}: {}",
            connection.getDescription().address.toString(), mechanism, e.message());
    }
}

}
