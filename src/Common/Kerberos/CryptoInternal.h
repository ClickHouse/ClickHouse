#pragma once

#include <Common/Kerberos/Types.h>

#include <string_view>

/// Building blocks of `Crypto.cpp`, exposed only for the test vectors.
namespace DB::Kerberos::CryptoInternal
{

/// The n-fold operation of RFC 3961, section 5.1. Both sizes are in bytes.
String nfold(std::string_view input, size_t output_size);

/// Purpose bytes of derived keys (RFC 3961, section 5.3).
constexpr UInt8 CHECKSUM_KEY = 0x99;
constexpr UInt8 ENCRYPTION_KEY = 0xAA;
constexpr UInt8 INTEGRITY_KEY = 0x55;

/// The key of the given usage and purpose: `DK` of RFC 3961 for 17 and 18, `KDF-HMAC-SHA2` of RFC 8009 for 19 and 20.
String deriveKey(const EncryptionKey & key, Int32 usage, UInt8 purpose);

/// AES in CBC mode with ciphertext stealing (RFC 3962, section 5) and a zero initial vector.
/// The input has at least one block. The key is 16 or 32 bytes.
String encryptCTS(std::string_view key, std::string_view plaintext);
String decryptCTS(std::string_view key, std::string_view ciphertext);

}
