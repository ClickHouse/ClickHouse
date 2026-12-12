#include <mysqlxx/Authentication.h>
#include <mysqlxx/Exception.h>
#include <mysqlxx/Protocol.h>

#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/rsa.h>

#include <array>
#include <memory>


namespace mysqlxx::Authentication
{

namespace
{

template <size_t size>
using Digest = std::array<unsigned char, size>;

constexpr size_t sha1_size = 20;
constexpr size_t sha256_size = 32;

template <size_t size>
Digest<size> hash(const EVP_MD * algorithm, std::string_view first, std::string_view second = {})
{
    Digest<size> res{};
    unsigned res_size = 0;

    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    if (!context
        || EVP_DigestInit_ex(context.get(), algorithm, nullptr) != 1
        || EVP_DigestUpdate(context.get(), first.data(), first.size()) != 1
        || EVP_DigestUpdate(context.get(), second.data(), second.size()) != 1
        || EVP_DigestFinal_ex(context.get(), res.data(), &res_size) != 1
        || res_size != size)
        throw Exception("Cannot compute a hash of the password", CR_AUTH_PLUGIN_ERR);

    return res;
}

template <size_t size>
std::string_view toView(const Digest<size> & digest)
{
    return {reinterpret_cast<const char *>(digest.data()), digest.size()};
}

template <size_t size>
std::string combine(const Digest<size> & left, const Digest<size> & right)
{
    std::string res(size, '\0');
    for (size_t i = 0; i < size; ++i)
        res[i] = static_cast<char>(left[i] ^ right[i]);
    return res;
}

}


bool isSupported(std::string_view method)
{
    return method == NATIVE_PASSWORD || method == CACHING_SHA2_PASSWORD || method == SHA256_PASSWORD;
}

std::string scrambleNativePassword(std::string_view password, std::string_view scramble)
{
    if (password.empty())
        return {};

    const auto password_hash = hash<sha1_size>(EVP_sha1(), password);
    const auto double_hash = hash<sha1_size>(EVP_sha1(), toView(password_hash));
    return combine(password_hash, hash<sha1_size>(EVP_sha1(), scramble, toView(double_hash)));
}

std::string scrambleCachingSHA2Password(std::string_view password, std::string_view scramble)
{
    if (password.empty())
        return {};

    const auto password_hash = hash<sha256_size>(EVP_sha256(), password);
    const auto double_hash = hash<sha256_size>(EVP_sha256(), toView(password_hash));
    return combine(password_hash, hash<sha256_size>(EVP_sha256(), toView(double_hash), scramble));
}

std::string encryptPassword(std::string_view password, std::string_view scramble, std::string_view public_key)
{
    if (scramble.empty())
        throw Exception("The server did not send the data to encrypt the password with", CR_AUTH_PLUGIN_ERR);

    /// The terminating zero byte is a part of what is encrypted.
    std::string plain(password);
    plain.push_back('\0');
    for (size_t i = 0; i < plain.size(); ++i)
        plain[i] = static_cast<char>(plain[i] ^ scramble[i % scramble.size()]);

    std::unique_ptr<BIO, decltype(&BIO_free)> bio(BIO_new_mem_buf(public_key.data(), static_cast<int>(public_key.size())), BIO_free);
    std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> key(
        bio ? PEM_read_bio_PUBKEY(bio.get(), nullptr, nullptr, nullptr) : nullptr, EVP_PKEY_free);
    if (!key)
        throw Exception("Couldn't read RSA public key from server", CR_AUTH_PLUGIN_ERR);

    std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> context(EVP_PKEY_CTX_new(key.get(), nullptr), EVP_PKEY_CTX_free);
    size_t encrypted_size = 0;
    if (!context
        || EVP_PKEY_encrypt_init(context.get()) <= 0
        || EVP_PKEY_CTX_set_rsa_padding(context.get(), RSA_PKCS1_OAEP_PADDING) <= 0
        || EVP_PKEY_encrypt(
               context.get(), nullptr, &encrypted_size, reinterpret_cast<const unsigned char *>(plain.data()), plain.size()) <= 0)
        throw Exception("Cannot encrypt the password with the RSA public key of the server", CR_AUTH_PLUGIN_ERR);

    std::string res(encrypted_size, '\0');
    if (EVP_PKEY_encrypt(
            context.get(),
            reinterpret_cast<unsigned char *>(res.data()),
            &encrypted_size,
            reinterpret_cast<const unsigned char *>(plain.data()),
            plain.size()) <= 0)
        throw Exception("Cannot encrypt the password with the RSA public key of the server", CR_AUTH_PLUGIN_ERR);

    res.resize(encrypted_size);
    return res;
}

}
