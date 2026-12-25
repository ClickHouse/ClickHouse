#include "config.h"

#if USE_SSL
#include <Common/OpenSSLHelpers.h>

#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/Crypto/KeyPair.h>

#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/sha.h>
#include <openssl/kdf.h>
#include <openssl/core_names.h>
#include <openssl/obj_mac.h>
#include <openssl/pem.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include <base/scope_guard.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int OPENSSL_ERROR;
    extern const int BAD_ARGUMENTS;
}

std::string encodeSHA256(std::string_view text)
{
    return encodeSHA256(text.data(), text.size());
}

std::string encodeSHA256(const void * text, size_t size)
{
    std::string out;
    out.resize(SHA256_DIGEST_LENGTH);
    encodeSHA256(text, size, reinterpret_cast<unsigned char *>(out.data()));
    return out;
}

std::vector<uint8_t> encodeSHA256(std::span<const uint8_t> data)
{
    std::vector<uint8_t> hash(SHA256_DIGEST_LENGTH);
    encodeSHA256(data.data(), data.size(), hash.data());
    return hash;
}

void encodeSHA256(std::string_view text, unsigned char * out)
{
    encodeSHA256(text.data(), text.size(), out);
}

void encodeSHA256(const void * text, size_t size, unsigned char * out)
{
    auto ctx = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>(EVP_MD_CTX_new(), EVP_MD_CTX_free);
    if (!ctx)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MD_CTX_new failed: {}", getOpenSSLErrors());

    if (!EVP_DigestInit(ctx.get(), EVP_sha256()))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestInit failed: {}", getOpenSSLErrors());

    if (!EVP_DigestUpdate(ctx.get(), text, size))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestUpdate failed: {}", getOpenSSLErrors());

    if (!EVP_DigestFinal(ctx.get(), out, nullptr))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestFinal failed: {}", getOpenSSLErrors());
}

MessageDigest::MessageDigest(const EVP_MD * md)
    : ctx(EVP_MD_CTX_new(), EVP_MD_CTX_free)
{
    if (!ctx)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MD_CTX_new failed: {}", getOpenSSLErrors());

    if (EVP_DigestInit_ex(ctx.get(), md, nullptr) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestInit_ex failed: {}", getOpenSSLErrors());
}

void MessageDigest::update(const void * data, size_t size)
{
    if (EVP_DigestUpdate(ctx.get(), data, size) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestUpdate failed: {}", getOpenSSLErrors());
}

std::string MessageDigest::finalize()
{
    unsigned char digest[EVP_MAX_MD_SIZE];
    unsigned int size = 0;
    if (EVP_DigestFinal_ex(ctx.get(), digest, &size) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestFinal_ex failed: {}", getOpenSSLErrors());
    return std::string(reinterpret_cast<const char *>(digest), size);
}

void MessageDigest::finalize(unsigned char * out)
{
    if (EVP_DigestFinal_ex(ctx.get(), out, nullptr) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_DigestFinal_ex failed: {}", getOpenSSLErrors());
}

std::string encodeSHA1(std::string_view text)
{
    MessageDigest digest(EVP_sha1());
    digest.update(text);
    return digest.finalize();
}

void encodeSHA1(const void * text, size_t size, unsigned char * out)
{
    MessageDigest digest(EVP_sha1());
    digest.update(text, size);
    digest.finalize(out);
}

std::string rsaSHA256Sign(EVP_PKEY * pkey, const std::string & data)
{
    auto ctx = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>(EVP_MD_CTX_new(), EVP_MD_CTX_free);

    if (!ctx)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "{}", getOpenSSLErrors());

    if (EVP_DigestSignInit(ctx.get(), nullptr, EVP_sha256(), nullptr, pkey) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "{}", getOpenSSLErrors());

    if (EVP_DigestSignUpdate(ctx.get(), data.data(), data.size()) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "{}", getOpenSSLErrors());

    size_t signature_length = 0;
    if (EVP_DigestSignFinal(ctx.get(), nullptr, &signature_length) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "{}", getOpenSSLErrors());

    std::string signature(signature_length, 0);
    if (EVP_DigestSignFinal(ctx.get(), reinterpret_cast<unsigned char *>(signature.data()), &signature_length) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "{}", getOpenSSLErrors());

    signature.resize(signature_length);

    return signature;
}

static bool genericSHA256Verify(EVP_PKEY * pkey, const std::string & data, const std::string & signature)
{
    auto ctx = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>(EVP_MD_CTX_new(), EVP_MD_CTX_free);

    if (!ctx)
        throw DB::Exception(DB::ErrorCodes::OPENSSL_ERROR, "{}", getOpenSSLErrors());

    if (EVP_DigestVerifyInit(ctx.get(), nullptr, EVP_sha256(), nullptr, pkey) != 1)
        throw DB::Exception(DB::ErrorCodes::OPENSSL_ERROR, "{}", getOpenSSLErrors());

    if (EVP_DigestVerifyUpdate(ctx.get(), data.data(), data.size()) != 1)
        throw DB::Exception(DB::ErrorCodes::OPENSSL_ERROR, "{}", getOpenSSLErrors());

    int result = EVP_DigestVerifyFinal(
        ctx.get(),
        reinterpret_cast<const unsigned char*>(signature.data()),
        static_cast<int>(signature.size())
    );

    return result == 1;
}

bool rsaSHA256Verify(EVP_PKEY * pkey, const std::string & data, const std::string & signature)
{
    return genericSHA256Verify(pkey, data, signature);
}

bool ecdsaP256Verify(EVP_PKEY * pkey, const std::string & data, const std::string & signature)
{
    return genericSHA256Verify(pkey, data, signature);
}

std::vector<uint8_t, NoDumpAllocator<uint8_t>> hmacSHA256(std::span<const uint8_t> key, const std::string & data)
{
    std::vector<uint8_t, NoDumpAllocator<uint8_t>> result(EVP_MAX_MD_SIZE);
    size_t out_len = 0;

    EVP_MAC_ptr mac(EVP_MAC_fetch(nullptr, "HMAC", nullptr), &EVP_MAC_free);
    if (!mac)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_fetch failed: {}", getOpenSSLErrors());

    EVP_MAC_CTX_ptr ctx(EVP_MAC_CTX_new(mac.get()), &EVP_MAC_CTX_free);
    if (!ctx)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_CTX_new failed: {}", getOpenSSLErrors());

    OSSL_PARAM params[] = {
        OSSL_PARAM_utf8_string(OSSL_MAC_PARAM_DIGEST, const_cast<char*>("SHA256"), 0),
        OSSL_PARAM_END
    };

    if (!EVP_MAC_init(ctx.get(), key.data(), key.size(), params))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_init failed: {}", getOpenSSLErrors());

    if (!EVP_MAC_update(ctx.get(), reinterpret_cast<const unsigned char*>(data.data()), data.size()))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_update failed: {}", getOpenSSLErrors());

    if (!EVP_MAC_final(ctx.get(), result.data(), &out_len, result.size()))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_final failed: {}", getOpenSSLErrors());

    result.resize(out_len);
    return result;
}

std::vector<uint8_t, NoDumpAllocator<uint8_t>> pbkdf2SHA256(std::string_view password, const std::vector<uint8_t>& salt, int iterations)
{

    EVP_KDF_ptr kdf(EVP_KDF_fetch(nullptr, "PBKDF2", nullptr), &EVP_KDF_free);
    if (!kdf)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_KDF_fetch failed");

    EVP_KDF_CTX_ptr ctx(EVP_KDF_CTX_new(kdf.get()), &EVP_KDF_CTX_free);
    if (!ctx)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_KDF_CTX_new failed");

    std::vector<uint8_t, NoDumpAllocator<uint8_t>> derived_key(SHA256_DIGEST_LENGTH);

    OSSL_PARAM params[] = {
        OSSL_PARAM_construct_utf8_string("digest", const_cast<char*>("SHA256"), 0),
        OSSL_PARAM_construct_octet_string("salt", const_cast<uint8_t*>(salt.data()), salt.size()),
        OSSL_PARAM_construct_int("iter", &iterations),
        OSSL_PARAM_construct_octet_string("pass", const_cast<char*>(password.data()), password.size()),
        OSSL_PARAM_construct_end()
    };

    if (EVP_KDF_derive(ctx.get(), derived_key.data(), derived_key.size(), params) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_KDF_derive failed");

    return derived_key;
}

std::string generateCSR(const std::vector<std::string> & domain_names, EVP_PKEY * key)
{
    if (domain_names.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No domain names provided");

    if (!key)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No private key provided");

    /// Create X509 object and set subject name
    X509_REQ_ptr req(X509_REQ_new(), X509_REQ_free);
    if (!req)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Error creating X509_REQ: {}", getOpenSSLErrors());

    /// Owned by X509_REQ, does not need to be freed.
    X509_NAME * subject_name = X509_REQ_get_subject_name(req.get());
    if (!subject_name)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Error getting subject name from X509_REQ: {}", getOpenSSLErrors());

    if (!X509_NAME_add_entry_by_NID(
        /*name=*/ subject_name,
        /*nid=*/ NID_commonName,
        /*type=*/ MBSTRING_ASC,
        /*bytes=*/ reinterpret_cast<const unsigned char *>(domain_names.front().c_str()),
        /*len=*/ -1,
        /*loc=*/ -1,
        /*set=*/ 0
    ))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Error adding CN to X509_NAME: {}", getOpenSSLErrors());

    /// Add Subject Alternative Names
    std::string san_entries;
    for (const auto & domain_name: domain_names)
    {
        if (!domain_name.empty())
            san_entries += "DNS:" + domain_name + ",";
    }
    if (!san_entries.empty() && san_entries.back() == ',')
        san_entries.pop_back();

    /// Add Subject Alternative Name extension.
    /// Everything in this stack and the stack itself will be freed by smart pointer.
    X509_EXTENSIONS_ptr extensions(sk_X509_EXTENSION_new_null());
    if (!extensions)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Unable to create extensions stack for Subject Alternative Name {}", getOpenSSLErrors());

    auto * san_extension = X509V3_EXT_conf_nid(nullptr, nullptr, NID_subject_alt_name, san_entries.c_str());
    if (!san_extension)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Unable to create Subject Alternative Name extension {}", getOpenSSLErrors());

    if (!OPENSSL_sk_push(
        reinterpret_cast<OPENSSL_STACK *>(extensions.get()),
        reinterpret_cast<void *>(san_extension)
    ))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Unable to add Subject Alternative Name to extensions {}", getOpenSSLErrors());

    // And tie it to the X509
    if (!X509_REQ_add_extensions(req.get(), extensions.get()))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Unable to add Subject Alternative Names to CSR {}", getOpenSSLErrors());

    if (!X509_REQ_set_pubkey(req.get(), key))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Failure in X509_REQ_set_pubkey: {}", getOpenSSLErrors());

    if (!X509_REQ_sign(req.get(), key, EVP_sha256()))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Failure in X509_REQ_sign: {}", getOpenSSLErrors());

    /// And our CSR is ready
    BIO_ptr req_bio(BIO_new(BIO_s_mem()), BIO_free);
    if (!req_bio)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "BIO_new failed: {}", getOpenSSLErrors());
    if (i2d_X509_REQ_bio(req_bio.get(), req.get()) < 0)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Failure in i2d_X509_REQ_bio: {}", getOpenSSLErrors());

    /// Convert CSR to string
    size_t csr_len = BIO_ctrl_pending(req_bio.get());
    if (csr_len == 0)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Failure in BIO_ctrl_pending: {}", getOpenSSLErrors());

    std::string csr(csr_len, '\0');
    if (BIO_read(req_bio.get(), csr.data(), static_cast<int>(csr_len)) != static_cast<int>(csr_len))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "Failure in BIO_read: {}", getOpenSSLErrors());

    csr = base64Encode(csr, /*url_encoding*/ true, /*no_padding*/ true);

    return csr;
}

String getOpenSSLErrors()
{
    /// Not `ERR_print_errors_cb`: it starts each line with the thread id, which is the address of the thread.
    String res;
    const char * data = nullptr;
    int flags = 0;
    while (auto code = ERR_get_error_all(nullptr, nullptr, nullptr, &data, &flags))
    {
        char buf[256];
        ERR_error_string_n(code, buf, sizeof(buf));
        if (!res.empty())
            res += ", ";
        res += buf;
        if ((flags & ERR_TXT_STRING) && data && *data)
        {
            res += ':';
            res += data;
        }
    }
    return res;
}

TLSConnectionParameters getTLSConnectionParameters(SSL * ssl)
{
    if (!ssl || !SSL_is_init_finished(ssl))
        return {};

    TLSConnectionParameters res;
    res.version = SSL_get_version(ssl);
    if (const SSL_CIPHER * cipher = SSL_get_current_cipher(ssl))
        res.cipher = SSL_CIPHER_get_name(cipher);
    if (const char * group = SSL_get0_group_name(ssl))
        res.group = group;
    return res;
}

}
#endif
