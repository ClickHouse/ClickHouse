#pragma once

#include "config.h"


#if USE_SSL
#    include <openssl/evp.h>
#    include <openssl/pem.h>
#    include <openssl/rsa.h>
#    include <openssl/bio.h>
#    include <Common/OpenSSLHelpers.h>
#endif

#include <Common/VectorWithMemoryTracking.h>

#include <memory>


namespace DB
{

#if USE_SSL

class KeyPair
{
    using BIO_ptr = std::unique_ptr<BIO, decltype(&BIO_free)>;
    using BIGNUM_ptr = std::unique_ptr<BIGNUM, decltype(&BN_free)>;

public:
    explicit KeyPair(EVP_PKEY * key_);
    explicit operator EVP_PKEY *() const;

    KeyPair(const KeyPair &) = delete;
    KeyPair & operator=(const KeyPair &) = delete;

    KeyPair(KeyPair && other) noexcept;
    KeyPair & operator=(KeyPair && other) noexcept;

    ~KeyPair();

    static KeyPair fromFile(const std::string & path, const std::string & password = "");
    static KeyPair fromPEMString(const std::string & pem, const std::string & password = "");
    static KeyPair fromPEMString(const std::string_view & pem, const std::string & password = "");
    static KeyPair fromBIO(BIO_ptr bio, const std::string & password = "");

    static KeyPair fromBuffer(const std::string & buffer, const std::string & password = "");  // FIXME

    static KeyPair generateRSA(uint32_t bits = 2048, uint32_t exponent = RSA_F4);

    /// Returns keys in PEM format.
    [[nodiscard]] std::string publicKey() const;
    [[nodiscard]] std::string privateKey() const;

    [[nodiscard]] VectorWithMemoryTracking<unsigned char> modulus() const;
    [[nodiscard]] VectorWithMemoryTracking<unsigned char> encryptionExponent() const;

private:
    EVP_PKEY * key;
};

#endif
}
