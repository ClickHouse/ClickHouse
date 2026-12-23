#pragma once

#include <Common/Kerberos/Types.h>

#include <string_view>

/// Cryptographic profiles of RFC 3961 for the encryption types of RFC 3962 (17, 18) and RFC 8009 (19, 20).
/// Every function throws for an unsupported encryption type or a key of the wrong length.
namespace DB::Kerberos
{

/// Key usage numbers (RFC 4120, section 7.5.1, and RFC 4121, section 2).
namespace KeyUsage
{
    constexpr Int32 AS_REQ_PA_ENC_TIMESTAMP = 1;
    constexpr Int32 TICKET = 2;
    constexpr Int32 AS_REP_ENCRYPTED_PART = 3;
    constexpr Int32 TGS_REQ_AUTHENTICATOR_CHECKSUM = 6;
    constexpr Int32 TGS_REQ_AUTHENTICATOR = 7;
    constexpr Int32 TGS_REP_ENCRYPTED_PART_SESSION_KEY = 8;
    constexpr Int32 TGS_REP_ENCRYPTED_PART_SUBKEY = 9;
    constexpr Int32 AP_REQ_AUTHENTICATOR_CHECKSUM = 10;
    constexpr Int32 AP_REQ_AUTHENTICATOR = 11;
    constexpr Int32 AP_REP_ENCRYPTED_PART = 12;
    constexpr Int32 GSS_ACCEPTOR_SEAL = 22;
    constexpr Int32 GSS_ACCEPTOR_SIGN = 23;
    constexpr Int32 GSS_INITIATOR_SEAL = 24;
    constexpr Int32 GSS_INITIATOR_SIGN = 25;
}

/// Checksum types of the mandatory keyed checksums (RFC 3962, RFC 8009).
namespace ChecksumType
{
    constexpr Int32 HMAC_SHA1_96_AES128 = 15;
    constexpr Int32 HMAC_SHA1_96_AES256 = 16;
    constexpr Int32 HMAC_SHA256_128_AES128 = 19;
    constexpr Int32 HMAC_SHA384_192_AES256 = 20;
}

/// Throws if `enctype` is not one of the supported types.
void checkEncryptionType(Int32 enctype);

/// Throws if the type of `key` is unsupported or its length is wrong.
void checkKey(const EncryptionKey & key);

/// Length of the key in bytes: 16 or 32.
size_t keySize(Int32 enctype);

/// Length of the random prefix of every ciphertext: 16 for all supported types.
size_t confounderSize(Int32 enctype);

/// Length of the keyed checksum and of the integrity tag of a ciphertext: 12, 16 or 24.
size_t checksumSize(Int32 enctype);

/// The mandatory checksum type of the encryption type (15, 16, 19 or 20).
Int32 checksumType(Int32 enctype);

/// Length of the ciphertext for a plaintext of `plaintext_size` bytes (there is no padding).
size_t ciphertextSize(Int32 enctype, size_t plaintext_size);

/// Bytes that `encrypt` adds to the plaintext: the confounder and the integrity tag.
size_t encryptionOverhead(Int32 enctype);

/// The largest plaintext that `encrypt` and `decrypt` accept, to bound their scratch memory (about three times the size).
constexpr size_t MAX_CRYPTO_MESSAGE_SIZE = 256 * 1024 * 1024;

/// `usage` is a key usage number of `KeyUsage`. Any value is accepted, 0 too: the test vectors of RFC 3961 use it.
/// Encrypts with a random confounder from the OpenSSL random generator.
String encrypt(const EncryptionKey & key, Int32 usage, std::string_view plaintext);

/// Encrypts with the given confounder of `confounderSize` bytes. Only for known answer tests.
String encryptWithConfounder(const EncryptionKey & key, Int32 usage, std::string_view plaintext, std::string_view confounder);

/// Checks the integrity tag in constant time before anything else is done with the plaintext.
/// Throws `KERBEROS_ERROR` with the same message for every kind of bad ciphertext.
String decrypt(const EncryptionKey & key, Int32 usage, std::string_view ciphertext);

/// The mandatory keyed checksum of the type of `key`.
String checksum(const EncryptionKey & key, Int32 usage, std::string_view data);

/// Compares in constant time. A checksum of a wrong length is not valid.
bool verifyChecksum(const EncryptionKey & key, Int32 usage, std::string_view data, std::string_view expected_checksum);

/// A new random key, for session subkeys.
EncryptionKey generateRandomKey(Int32 enctype);

/// Bytes from the OpenSSL random generator.
String randomBytes(size_t size);

}
