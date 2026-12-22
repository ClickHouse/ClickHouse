#pragma once

#include "config.h"

#include <Common/Exception.h>
#include <Common/NoDumpAllocator.h>

namespace DB
{

/// TLS protocol version, cipher suite and key exchange group negotiated on a connection, in the notation
/// of OpenSSL, for example "TLSv1.3", "TLS_AES_128_GCM_SHA256" and "X25519MLKEM768". All empty for a
/// connection without TLS.
struct TLSConnectionParameters
{
    String version;
    String cipher;
    /// Empty if no group was used, for example with a key exchange that is not based on (EC)DHE.
    String group;
};

}

#if USE_SSL

#include <base/types.h>
#include <openssl/evp.h>
#include <openssl/kdf.h>
#include <openssl/stack.h>
#include <openssl/x509.h>
#include <span>


namespace DB
{

struct X509ExtensionStackDeleter
{
    void operator()(X509_EXTENSIONS * ptr) const
    {
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wused-but-marked-unused"
        sk_X509_EXTENSION_pop_free(ptr, X509_EXTENSION_free);
#pragma clang diagnostic pop
    }
};

using BIO_ptr = std::unique_ptr<BIO, decltype(&BIO_free)>;
using EVP_KDF_CTX_ptr = std::unique_ptr<EVP_KDF_CTX, decltype(&EVP_KDF_CTX_free)>;
using EVP_KDF_ptr = std::unique_ptr<EVP_KDF, decltype(&EVP_KDF_free)>;
using EVP_MAC_CTX_ptr = std::unique_ptr<EVP_MAC_CTX, decltype(&EVP_MAC_CTX_free)>;
using EVP_MAC_ptr = std::unique_ptr<EVP_MAC, decltype(&EVP_MAC_free)>;
using X509_EXTENSIONS_ptr = std::unique_ptr<X509_EXTENSIONS, X509ExtensionStackDeleter>;
using X509_REQ_ptr = std::unique_ptr<X509_REQ, decltype(&X509_REQ_free)>;


/// Encodes `text` and returns it.
std::string encodeSHA256(std::string_view text);
std::string encodeSHA256(const void * text, size_t size);
std::vector<uint8_t> encodeSHA256(std::span<const uint8_t> data);

/// `out` must be at least 32 bytes long.
void encodeSHA256(std::string_view text, unsigned char * out);
void encodeSHA256(const void * text, size_t size, unsigned char * out);

/// Computes a message digest, such as `EVP_sha1`, of data that comes in several pieces.
class MessageDigest
{
public:
    explicit MessageDigest(const EVP_MD * md);

    void update(const void * data, size_t size);
    void update(std::string_view data) { update(data.data(), data.size()); }

    /// Returns the digest. The object must not be used after that.
    std::string finalize();
    /// Writes the digest to `out`, which must be at least as long as the digest. The object must not be used after that.
    void finalize(unsigned char * out);

private:
    std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> ctx;
};

/// Returns the SHA-1 digest of `text`, 20 bytes long.
std::string encodeSHA1(std::string_view text);
/// `out` must be at least 20 bytes long.
void encodeSHA1(const void * text, size_t size, unsigned char * out);

std::vector<uint8_t, NoDumpAllocator<uint8_t>> hmacSHA256(std::span<const uint8_t> key, const std::string & data);
std::vector<uint8_t, NoDumpAllocator<uint8_t>> pbkdf2SHA256(std::string_view password, const std::vector<uint8_t>& salt, int iterations);

std::string rsaSHA256Sign(EVP_PKEY * pkey, const std::string & data);
bool rsaSHA256Verify(EVP_PKEY * pkey, const std::string & data, const std::string & signature);
bool ecdsaP256Verify(EVP_PKEY * pkey, const std::string & data, const std::string & signature);

/// Generate Certificate Signing Request with given `subject(s)` and private key.
std::string generateCSR(const std::vector<std::string> &, EVP_PKEY * pkey);

/// Returns concatenation of error strings for all errors that OpenSSL has recorded, emptying the error queue.
String getOpenSSLErrors();

/// Returns the parameters of `ssl`, or empty ones if `ssl` is null or its handshake has not completed.
/// The caller must ensure the connection is not used concurrently.
TLSConnectionParameters getTLSConnectionParameters(SSL * ssl);

}
#endif
