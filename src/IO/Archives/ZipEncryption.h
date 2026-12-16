#pragma once

#include "config.h"

#include <base/types.h>
#include <memory>


namespace DB
{
class ReadBuffer;
class WriteBuffer;

/** The encryption of the entries of zip archives.
  *
  * The data errors are reported as exceptions with the code `CANNOT_UNPACK_ARCHIVE` and a message without
  * the name of the archive: `ZipArchiveReader` adds it.
  */
namespace ZipEncryption
{

/** The traditional encryption of PKWARE ("ZipCrypto"): a stream cipher with 96 bits of state, which is broken
  * by a known-plaintext attack. It is supported only for reading, because many tools still write it by default.
  *
  * The data of an entry is prefixed by a header of 12 encrypted random bytes, the last of them is `check_byte`:
  * the most significant byte of the CRC-32 of the data or, if the entry has a data descriptor, of its modification time.
  */
constexpr size_t PKWARE_HEADER_SIZE = 12;

/// Reads and checks the header right away: throws "Wrong password" if `check_byte` does not match,
/// which detects a wrong password with the probability of 255/256.
std::unique_ptr<ReadBuffer> createPKWAREDecryptingReadBuffer(std::unique_ptr<ReadBuffer> in, const String & password, UInt8 check_byte);

#if USE_SSL

/** The AES encryption of WinZip (AE-1 and AE-2), https://www.winzip.com/en/support/aes-encryption/
  *
  * The data of an entry is: a salt, a password verifier of 2 bytes, the data encrypted with AES in the CTR mode,
  * and an authentication code of 10 bytes (HMAC-SHA1 of the encrypted data, truncated).
  * The keys are derived from the password and the salt by PBKDF2-HMAC-SHA1 with 1000 iterations.
  *
  * `strength` is 1, 2 or 3 for the keys of 128, 192 and 256 bits.
  */
constexpr UInt8 AES_STRENGTH_128 = 1;
constexpr UInt8 AES_STRENGTH_256 = 3;

/// The longest password that WinZip allows.
constexpr size_t AES_MAX_PASSWORD_SIZE = 128;

/// How many bytes the encryption adds to the data: the salt, the password verifier and the authentication code.
size_t getAESOverhead(UInt8 strength);

/** `encrypted_size` is the size of everything the encryption has written, with the overhead.
  * The salt and the password verifier are read right away: throws "Wrong password" if the verifier does not match
  * (it detects a wrong password with the probability of 65535/65536).
  * The authentication code is verified as soon as the last byte of the encrypted data is read from `in`,
  * before the decrypted bytes of that portion are returned.
  */
std::unique_ptr<ReadBuffer> createAESDecryptingReadBuffer(
    std::unique_ptr<ReadBuffer> in, UInt64 encrypted_size, UInt8 strength, const String & password);

/// Writes the salt and the password verifier right away, and the authentication code on finalization.
std::unique_ptr<WriteBuffer> createAESEncryptingWriteBuffer(std::unique_ptr<WriteBuffer> out, UInt8 strength, const String & password);

#endif

}

}
