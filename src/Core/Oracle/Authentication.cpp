#include <Core/Oracle/Authentication.h>

#if USE_SSL

#include <Core/Oracle/Protocol.h>
#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/StringUtils.h>

#include <openssl/evp.h>
#include <openssl/rand.h>

#include <memory>

namespace DB
{

namespace ErrorCodes
{
    extern const int AUTHENTICATION_FAILED;
    extern const int INCORRECT_DATA;
    extern const int OPENSSL_ERROR;
}

namespace Oracle
{

namespace
{

constexpr size_t AES_BLOCK_SIZE = 16;
constexpr size_t SALT_SIZE = 16;

/// The sizes of a part of the session key: of the one that is mixed with MD5, and of the one that is an input of PBKDF2.
constexpr size_t MIXED_SESSION_KEY_PART_SIZE = 48;
constexpr size_t DERIVED_SESSION_KEY_PART_SIZE = 32;

/// The numbers of iterations come from the server: do not let it make the client compute for hours.
constexpr UInt64 MAX_ITERATIONS = 10'000'000;

using CipherContextPtr = std::unique_ptr<EVP_CIPHER_CTX, decltype(&EVP_CIPHER_CTX_free)>;

const EVP_CIPHER * getCipher(size_t key_size)
{
    switch (key_size)
    {
        case 16: return EVP_aes_128_cbc();
        case 24: return EVP_aes_192_cbc();
        case 32: return EVP_aes_256_cbc();
        default:
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected size of a key in Oracle authentication: {} bytes", key_size);
    }
}

/// AES in the CBC mode with the zero initialization vector, as the protocol requires.
/// Every encrypted value starts with random bytes, which play the role of the initialization vector.
String encrypt(std::string_view key, std::string_view plain_text)
{
    static const unsigned char zero_iv[AES_BLOCK_SIZE] = {};

    CipherContextPtr context(EVP_CIPHER_CTX_new(), &EVP_CIPHER_CTX_free);
    if (!context
        || EVP_EncryptInit_ex(context.get(), getCipher(key.size()), nullptr, reinterpret_cast<const unsigned char *>(key.data()), zero_iv) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot initialize encryption: {}", getOpenSSLErrors());

    String res;
    res.resize(plain_text.size() + AES_BLOCK_SIZE);
    int size = 0;
    int final_size = 0;
    if (EVP_EncryptUpdate(
            context.get(),
            reinterpret_cast<unsigned char *>(res.data()),
            &size,
            reinterpret_cast<const unsigned char *>(plain_text.data()),
            static_cast<int>(plain_text.size())) != 1
        || EVP_EncryptFinal_ex(context.get(), reinterpret_cast<unsigned char *>(res.data()) + size, &final_size) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot encrypt: {}", getOpenSSLErrors());

    res.resize(size + final_size);
    return res;
}

/// The values to decrypt are whole blocks without padding.
String decrypt(std::string_view key, std::string_view cipher_text)
{
    static const unsigned char zero_iv[AES_BLOCK_SIZE] = {};

    if (cipher_text.empty() || cipher_text.size() % AES_BLOCK_SIZE != 0)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Unexpected size of an encrypted value in Oracle authentication: {} bytes", cipher_text.size());

    CipherContextPtr context(EVP_CIPHER_CTX_new(), &EVP_CIPHER_CTX_free);
    if (!context
        || EVP_DecryptInit_ex(context.get(), getCipher(key.size()), nullptr, reinterpret_cast<const unsigned char *>(key.data()), zero_iv) != 1
        || EVP_CIPHER_CTX_set_padding(context.get(), 0) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot initialize decryption: {}", getOpenSSLErrors());

    String res;
    res.resize(cipher_text.size() + AES_BLOCK_SIZE);
    int size = 0;
    int final_size = 0;
    if (EVP_DecryptUpdate(
            context.get(),
            reinterpret_cast<unsigned char *>(res.data()),
            &size,
            reinterpret_cast<const unsigned char *>(cipher_text.data()),
            static_cast<int>(cipher_text.size())) != 1
        || EVP_DecryptFinal_ex(context.get(), reinterpret_cast<unsigned char *>(res.data()) + size, &final_size) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot decrypt: {}", getOpenSSLErrors());

    res.resize(size + final_size);
    return res;
}

String digest(const EVP_MD * algorithm, std::string_view first, std::string_view second = {})
{
    using DigestContextPtr = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
    DigestContextPtr context(EVP_MD_CTX_new(), &EVP_MD_CTX_free);

    String res;
    res.resize(EVP_MAX_MD_SIZE);
    unsigned int size = 0;
    if (!context
        || EVP_DigestInit_ex(context.get(), algorithm, nullptr) != 1
        || EVP_DigestUpdate(context.get(), first.data(), first.size()) != 1
        || EVP_DigestUpdate(context.get(), second.data(), second.size()) != 1
        || EVP_DigestFinal_ex(context.get(), reinterpret_cast<unsigned char *>(res.data()), &size) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot calculate a digest: {}", getOpenSSLErrors());

    res.resize(size);
    return res;
}

String deriveKey(std::string_view secret, std::string_view salt, UInt64 iterations, size_t size)
{
    if (iterations == 0 || iterations > MAX_ITERATIONS)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Unexpected number of iterations of key derivation in Oracle authentication: {}", iterations);

    String res;
    res.resize(size);
    if (PKCS5_PBKDF2_HMAC(
            secret.data(),
            static_cast<int>(secret.size()),
            reinterpret_cast<const unsigned char *>(salt.data()),
            static_cast<int>(salt.size()),
            static_cast<int>(iterations),
            EVP_sha512(),
            static_cast<int>(size),
            reinterpret_cast<unsigned char *>(res.data())) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot derive a key: {}", getOpenSSLErrors());
    return res;
}

String randomBytes(size_t size)
{
    String res;
    res.resize(size);
    if (RAND_bytes(reinterpret_cast<unsigned char *>(res.data()), static_cast<int>(size)) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot generate random bytes: {}", getOpenSSLErrors());
    return res;
}

String encodeHex(std::string_view bytes)
{
    String res;
    res.resize(bytes.size() * 2);
    encodeHexStringUpper(reinterpret_cast<uint8_t *>(res.data()), reinterpret_cast<const uint8_t *>(bytes.data()), bytes.size());
    return res;
}

}

String decodeHex(std::string_view hex)
{
    if (hex.size() % 2 != 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid hexadecimal value in Oracle authentication");
    for (char c : hex)
        if (!isHexDigit(c))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid hexadecimal value in Oracle authentication");

    String res;
    res.resize(hex.size() / 2);
    for (size_t i = 0; i < res.size(); ++i)
        res[i] = static_cast<char>(unhex2(hex.data() + 2 * i));
    return res;
}

AuthenticationResponse computeAuthenticationResponse(const AuthenticationChallenge & challenge, std::string_view password)
{
    const bool is_12c = challenge.verifier_type == VERIFIER_TYPE_12C;
    if (!is_12c && challenge.verifier_type != VERIFIER_TYPE_11G_1 && challenge.verifier_type != VERIFIER_TYPE_11G_2)
        throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
            "The Oracle server uses a password verifier of an unsupported type 0x{:x}. "
            "Only the 11g and 12c verifiers are supported (the user must have a password version 11G or 12C)",
            challenge.verifier_type);

    /// The verifier decides the size of the key that encrypts the parts of the session key and of the session key itself.
    const size_t key_size = is_12c ? 32 : 24;

    /// The size of the parts of the session key decides how the session key is made of them, and it does not follow
    /// from the verifier: the old servers send parts of 48 bytes, which are mixed with MD5, and the servers of today
    /// send parts of 32 bytes and derive the session key with PBKDF2, also for a user that has only the 11g verifier.
    const size_t session_key_part_size = challenge.server_session_key.size();
    if (session_key_part_size != DERIVED_SESSION_KEY_PART_SIZE && session_key_part_size != MIXED_SESSION_KEY_PART_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Unexpected size of the session key of the Oracle server: {} bytes", session_key_part_size);
    const bool is_session_key_derived = session_key_part_size == DERIVED_SESSION_KEY_PART_SIZE;

    if (is_session_key_derived && challenge.session_key_derivation_salt.empty())
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "The Oracle server did not send the parameters of the derivation of the session key");

    /// The key that the server has derived from its copy of the verifier.
    String password_key;
    String verifier_key;
    if (is_12c)
    {
        password_key = deriveKey(password, challenge.verifier_data + "AUTH_PBKDF2_SPEEDY_KEY", challenge.verifier_iterations, 64);
        verifier_key = digest(EVP_sha512(), password_key, challenge.verifier_data).substr(0, key_size);
    }
    else
    {
        verifier_key = digest(EVP_sha1(), password, challenge.verifier_data);
        verifier_key.resize(key_size, '\0');
    }

    const String server_part = decrypt(verifier_key, challenge.server_session_key);
    const String client_part = randomBytes(session_key_part_size);

    AuthenticationResponse res;
    res.client_session_key = encodeHex(encrypt(verifier_key, client_part).substr(0, session_key_part_size));

    if (is_session_key_derived)
    {
        const String combined = encodeHex(client_part.substr(0, key_size) + server_part.substr(0, key_size));
        res.session_key = deriveKey(combined, challenge.session_key_derivation_salt, challenge.session_key_derivation_iterations, key_size);
    }
    else
    {
        static constexpr size_t mixed_size = 24;
        String mixed(mixed_size, '\0');
        for (size_t i = 0; i < mixed_size; ++i)
            mixed[i] = static_cast<char>(server_part[i + 16] ^ client_part[i + 16]);
        const std::string_view mixed_view(mixed);
        res.session_key = (digest(EVP_md5(), mixed_view.substr(0, 16)) + digest(EVP_md5(), mixed_view.substr(16))).substr(0, key_size);
    }

    /// Lets the server skip the slow derivation of the key of the 12c verifier next time.
    if (is_12c)
        res.speedy_key = encodeHex(encrypt(res.session_key, randomBytes(SALT_SIZE) + password_key).substr(0, 80));

    res.encrypted_password = encodeHex(encrypt(res.session_key, randomBytes(SALT_SIZE) + String(password)));
    return res;
}

bool verifyServerResponse(std::string_view session_key, std::string_view server_response)
{
    static constexpr std::string_view expected = "SERVER_TO_CLIENT";

    if (server_response.size() < SALT_SIZE + expected.size() || server_response.size() % AES_BLOCK_SIZE != 0)
        return false;
    const String plain_text = decrypt(session_key, server_response);
    return std::string_view(plain_text).substr(SALT_SIZE, expected.size()) == expected;
}

}

}

#endif
