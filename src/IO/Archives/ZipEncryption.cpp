#include <IO/Archives/ZipEncryption.h>

#include <IO/BufferWithOwnMemory.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferDecorator.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <base/unaligned.h>

#include <array>
#include <optional>
#include <span>

#if USE_SSL
#    include <Common/OpenSSLHelpers.h>
#    include <openssl/core_names.h>
#    include <openssl/crypto.h>
#    include <openssl/evp.h>
#    include <openssl/params.h>
#    include <openssl/rand.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PACK_ARCHIVE;
    extern const int CANNOT_UNPACK_ARCHIVE;
    extern const int LOGICAL_ERROR;
    extern const int OPENSSL_ERROR;
}

namespace ZipEncryption
{

namespace
{

/// The encrypted data goes through a buffer of this size. It is next to a compressing or a decompressing buffer,
/// which has a large buffer of its own.
constexpr size_t BUFFER_SIZE = 65536;

/// The table of CRC-32 (the polynomial 0xEDB88320, reflected) for one byte: the cipher of PKWARE is built on it.
constexpr std::array<UInt32, 256> CRC32_TABLE = []
{
    std::array<UInt32, 256> table{};
    for (UInt32 i = 0; i < 256; ++i)
    {
        UInt32 value = i;
        for (size_t bit = 0; bit < 8; ++bit)
            value = (value >> 1) ^ ((value & 1) ? 0xEDB88320 : 0);
        table[i] = value;
    }
    return table;
}();

/// The stream cipher of the traditional encryption of PKWARE (APPNOTE.TXT, section 6.1).
class PKWARECipher
{
public:
    explicit PKWARECipher(std::string_view password)
    {
        for (char c : password)
            updateKeys(static_cast<UInt8>(c));
    }

    void decrypt(char * data, size_t size)
    {
        for (size_t i = 0; i < size; ++i)
        {
            /// Only the lower 16 bits of the key take part: the product fits into 32 bits.
            const UInt32 temp = (key2 & 0xFFFF) | 2;
            const UInt8 plain = static_cast<UInt8>(data[i]) ^ static_cast<UInt8>((temp * (temp ^ 1)) >> 8);
            updateKeys(plain);
            data[i] = static_cast<char>(plain);
        }
    }

private:
    void updateKeys(UInt8 byte)
    {
        key0 = CRC32_TABLE[(key0 ^ byte) & 0xFF] ^ (key0 >> 8);
        /// The arithmetic is modulo 2^32.
        key1 = static_cast<UInt32>((static_cast<UInt64>(key1) + (key0 & 0xFF)) * 134775813 + 1);
        key2 = CRC32_TABLE[(key2 ^ (key1 >> 24)) & 0xFF] ^ (key2 >> 8);
    }

    UInt32 key0 = 0x12345678;
    UInt32 key1 = 0x23456789;
    UInt32 key2 = 0x34567890;
};

class PKWAREDecryptingReadBuffer : public BufferWithOwnMemory<ReadBuffer>
{
public:
    PKWAREDecryptingReadBuffer(std::unique_ptr<ReadBuffer> in_, const String & password, UInt8 check_byte)
        : BufferWithOwnMemory<ReadBuffer>(BUFFER_SIZE), in(std::move(in_)), cipher(password)
    {
        char header[PKWARE_HEADER_SIZE];
        if (in->read(header, sizeof(header)) != sizeof(header))
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "The encrypted data is shorter than the encryption header");

        cipher.decrypt(header, sizeof(header));
        if (static_cast<UInt8>(header[sizeof(header) - 1]) != check_byte)
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Wrong password");
    }

private:
    bool nextImpl() override
    {
        const size_t size = in->read(internal_buffer.begin(), internal_buffer.size());
        if (!size)
            return false;

        cipher.decrypt(internal_buffer.begin(), size);
        setWorkingBufferFromInternal();
        working_buffer.resize(size);
        return true;
    }

    std::unique_ptr<ReadBuffer> in;
    PKWARECipher cipher;
};


#if USE_SSL

constexpr size_t AES_BLOCK_SIZE = 16;
constexpr size_t AES_MAX_KEY_SIZE = 32;
constexpr size_t AES_MAX_SALT_SIZE = 16;
constexpr size_t AES_PASSWORD_VERIFIER_SIZE = 2;
constexpr size_t AES_AUTHENTICATION_CODE_SIZE = 10;
constexpr int AES_KEY_DERIVATION_ITERATIONS = 1000;
constexpr size_t SHA1_SIZE = 20;

void checkAESStrength(UInt8 strength)
{
    if (strength < AES_STRENGTH_128 || strength > AES_STRENGTH_256)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected strength of the AES encryption of a zip archive: {}", static_cast<UInt32>(strength));
}

/// 8, 12 or 16 bytes.
size_t getAESSaltSize(UInt8 strength)
{
    return 4 * static_cast<size_t>(strength) + 4;
}

/// 16, 24 or 32 bytes.
size_t getAESKeySize(UInt8 strength)
{
    return 8 * static_cast<size_t>(strength) + 8;
}

/// The keys derived from the password and the salt: the encryption key, the authentication key and the password verifier.
class AESKeys
{
public:
    AESKeys(std::string_view password, std::span<const uint8_t> salt, UInt8 strength)
        : key_size(getAESKeySize(strength))
    {
        if (PKCS5_PBKDF2_HMAC(
                password.data(), static_cast<int>(password.size()),
                salt.data(), static_cast<int>(salt.size()),
                AES_KEY_DERIVATION_ITERATIONS, EVP_sha1(),
                static_cast<int>(2 * key_size + AES_PASSWORD_VERIFIER_SIZE), material) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot derive the keys of a zip archive from the password: {}", getOpenSSLErrors());
    }

    ~AESKeys() { OPENSSL_cleanse(material, sizeof(material)); }

    [[nodiscard]] std::span<const uint8_t> getEncryptionKey() const { return {material, key_size}; }
    [[nodiscard]] std::span<const uint8_t> getAuthenticationKey() const { return {material + key_size, key_size}; }
    [[nodiscard]] std::span<const uint8_t> getPasswordVerifier() const { return {material + 2 * key_size, AES_PASSWORD_VERIFIER_SIZE}; }

private:
    const size_t key_size;
    uint8_t material[2 * AES_MAX_KEY_SIZE + AES_PASSWORD_VERIFIER_SIZE] = {};
};

/** AES in the CTR mode as WinZip does it: the counter is a little-endian number that takes a whole block,
  * it starts from 1, and there is no nonce (the key is unique for every entry thanks to the salt).
  * It differs from the CTR mode of OpenSSL, which has a big-endian counter, so the key stream is made here:
  * the counter blocks are encrypted in the ECB mode, many at once.
  */
class AESCounterMode
{
public:
    explicit AESCounterMode(std::span<const uint8_t> key)
        : context(EVP_CIPHER_CTX_new(), &EVP_CIPHER_CTX_free)
    {
        const EVP_CIPHER * cipher = nullptr;
        switch (key.size())
        {
            case 16: cipher = EVP_aes_128_ecb(); break;
            case 24: cipher = EVP_aes_192_ecb(); break;
            case 32: cipher = EVP_aes_256_ecb(); break;
            default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of an AES key: {}", key.size());
        }

        if (!context
            || EVP_EncryptInit_ex(context.get(), cipher, nullptr, key.data(), nullptr) != 1
            || EVP_CIPHER_CTX_set_padding(context.get(), 0) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot initialize the AES encryption of a zip archive: {}", getOpenSSLErrors());
    }

    ~AESCounterMode() { OPENSSL_cleanse(key_stream, sizeof(key_stream)); }

    /// Encrypts or decrypts the data in place: it is the same operation.
    void apply(char * data, size_t size)
    {
        while (size)
        {
            if (key_stream_pos == sizeof(key_stream))
                generateKeyStream();

            const size_t part = std::min(size, sizeof(key_stream) - key_stream_pos);
            const uint8_t * keys = key_stream + key_stream_pos;
            for (size_t i = 0; i < part; ++i)
                data[i] = static_cast<char>(static_cast<uint8_t>(data[i]) ^ keys[i]);

            data += part;
            size -= part;
            key_stream_pos += part;
        }
    }

private:
    void generateKeyStream()
    {
        uint8_t counters[sizeof(key_stream)] = {};
        for (size_t offset = 0; offset < sizeof(counters); offset += AES_BLOCK_SIZE)
        {
            ++counter;
            unalignedStoreLittleEndian<UInt64>(counters + offset, counter);
        }

        int encrypted_size = 0;
        if (EVP_EncryptUpdate(context.get(), key_stream, &encrypted_size, counters, sizeof(counters)) != 1
            || encrypted_size != static_cast<int>(sizeof(key_stream)))
            throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot encrypt with AES: {}", getOpenSSLErrors());

        key_stream_pos = 0;
    }

    std::unique_ptr<EVP_CIPHER_CTX, decltype(&EVP_CIPHER_CTX_free)> context;
    /// The lower 64 bits of the counter. The upper ones stay zero: 2^64 blocks is more than can be written.
    UInt64 counter = 0;
    uint8_t key_stream[256 * AES_BLOCK_SIZE] = {};
    size_t key_stream_pos = sizeof(key_stream);
};

/// HMAC-SHA1 of data that comes in pieces.
class AuthenticationCode
{
public:
    explicit AuthenticationCode(std::span<const uint8_t> key)
        : mac(EVP_MAC_fetch(nullptr, "HMAC", nullptr), &EVP_MAC_free)
        , context(mac ? EVP_MAC_CTX_new(mac.get()) : nullptr, &EVP_MAC_CTX_free)
    {
        char digest_name[] = "SHA1";
        const OSSL_PARAM params[] = {OSSL_PARAM_utf8_string(OSSL_MAC_PARAM_DIGEST, digest_name, 0), OSSL_PARAM_END};

        if (!context || EVP_MAC_init(context.get(), key.data(), key.size(), params) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot initialize the authentication code of a zip archive: {}", getOpenSSLErrors());
    }

    void update(const char * data, size_t size)
    {
        if (EVP_MAC_update(context.get(), reinterpret_cast<const unsigned char *>(data), size) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot calculate the authentication code of a zip archive: {}", getOpenSSLErrors());
    }

    /// Returns the code truncated to the size that is stored in the archive. The object must not be used after that.
    std::array<uint8_t, AES_AUTHENTICATION_CODE_SIZE> finalize()
    {
        uint8_t code[SHA1_SIZE];
        size_t code_size = 0;
        if (EVP_MAC_final(context.get(), code, &code_size, sizeof(code)) != 1 || code_size != sizeof(code))
            throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot calculate the authentication code of a zip archive: {}", getOpenSSLErrors());

        std::array<uint8_t, AES_AUTHENTICATION_CODE_SIZE> result{};
        memcpy(result.data(), code, result.size());
        return result;
    }

private:
    EVP_MAC_ptr mac;
    EVP_MAC_CTX_ptr context;
};

class AESDecryptingReadBuffer : public BufferWithOwnMemory<ReadBuffer>
{
public:
    AESDecryptingReadBuffer(std::unique_ptr<ReadBuffer> in_, UInt64 encrypted_size, UInt8 strength, const String & password)
        : BufferWithOwnMemory<ReadBuffer>(BUFFER_SIZE), in(std::move(in_))
    {
        checkAESStrength(strength);

        if (password.size() > AES_MAX_PASSWORD_SIZE)
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE,
                "The password is too long: the AES encryption of zip archives allows at most {} bytes", AES_MAX_PASSWORD_SIZE);

        if (encrypted_size < getAESOverhead(strength))
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE,
                "The encrypted data is shorter than the encryption header and the authentication code");
        remaining_size = encrypted_size - getAESOverhead(strength);

        uint8_t salt[AES_MAX_SALT_SIZE];
        const size_t salt_size = getAESSaltSize(strength);
        uint8_t password_verifier[AES_PASSWORD_VERIFIER_SIZE];
        if (in->read(reinterpret_cast<char *>(salt), salt_size) != salt_size
            || in->read(reinterpret_cast<char *>(password_verifier), sizeof(password_verifier)) != sizeof(password_verifier))
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Unexpected end of the encrypted data");

        const AESKeys keys(password, {salt, salt_size}, strength);
        if (!constantTimeEquals(std::span<const uint8_t>(password_verifier), keys.getPasswordVerifier()))
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Wrong password");

        cipher.emplace(keys.getEncryptionKey());
        authentication_code.emplace(keys.getAuthenticationKey());
    }

private:
    bool nextImpl() override
    {
        if (!remaining_size)
        {
            /// Empty data: nothing was read yet, but the authentication code is there.
            verifyAuthenticationCode();
            return false;
        }

        const size_t size = in->read(internal_buffer.begin(), std::min<UInt64>(internal_buffer.size(), remaining_size));
        if (!size)
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Unexpected end of the encrypted data");
        remaining_size -= size;

        /// The code authenticates the encrypted data.
        authentication_code->update(internal_buffer.begin(), size);
        cipher->apply(internal_buffer.begin(), size);

        /// The last bytes are not given out before they are found authentic.
        if (!remaining_size)
            verifyAuthenticationCode();

        setWorkingBufferFromInternal();
        working_buffer.resize(size);
        return true;
    }

    void verifyAuthenticationCode()
    {
        if (is_verified)
            return;

        uint8_t expected_code[AES_AUTHENTICATION_CODE_SIZE];
        if (in->read(reinterpret_cast<char *>(expected_code), sizeof(expected_code)) != sizeof(expected_code))
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE, "Unexpected end of the encrypted data");

        const auto code = authentication_code->finalize();
        if (!constantTimeEquals(std::span<const uint8_t>(expected_code), std::span<const uint8_t>(code)))
            throw Exception(ErrorCodes::CANNOT_UNPACK_ARCHIVE,
                "The authentication code of the encrypted data does not match: the data is corrupted or tampered with");

        is_verified = true;
    }

    std::unique_ptr<ReadBuffer> in;
    std::optional<AESCounterMode> cipher;
    std::optional<AuthenticationCode> authentication_code;
    /// How much of the encrypted data is not read yet, without the authentication code.
    UInt64 remaining_size = 0;
    bool is_verified = false;
};

class AESEncryptingWriteBuffer : public WriteBufferWithOwnMemoryDecorator
{
public:
    AESEncryptingWriteBuffer(std::unique_ptr<WriteBuffer> out_, UInt8 strength, const String & password)
        : WriteBufferWithOwnMemoryDecorator(std::move(out_), BUFFER_SIZE)
    {
        checkAESStrength(strength);

        if (password.size() > AES_MAX_PASSWORD_SIZE)
            throw Exception(ErrorCodes::CANNOT_PACK_ARCHIVE,
                "The password is too long: the AES encryption of zip archives allows at most {} bytes", AES_MAX_PASSWORD_SIZE);

        uint8_t salt[AES_MAX_SALT_SIZE];
        const size_t salt_size = getAESSaltSize(strength);
        if (RAND_bytes(salt, static_cast<int>(salt_size)) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot generate a salt for the encryption of a zip archive: {}", getOpenSSLErrors());

        const AESKeys keys(password, {salt, salt_size}, strength);
        cipher.emplace(keys.getEncryptionKey());
        authentication_code.emplace(keys.getAuthenticationKey());

        out->write(reinterpret_cast<const char *>(salt), salt_size);
        const auto password_verifier = keys.getPasswordVerifier();
        out->write(reinterpret_cast<const char *>(password_verifier.data()), password_verifier.size());
    }

private:
    void nextImpl() override
    {
        /// After the authentication code is written, there is nothing to add: it happens only on cancellation.
        if (!offset() || is_finished)
            return;

        cipher->apply(working_buffer.begin(), offset());
        authentication_code->update(working_buffer.begin(), offset());
        out->write(working_buffer.begin(), offset());
    }

    void finalFlushBefore() override
    {
        next();

        if (is_finished)
            return;
        is_finished = true;

        const auto code = authentication_code->finalize();
        out->write(reinterpret_cast<const char *>(code.data()), code.size());
    }

    std::optional<AESCounterMode> cipher;
    std::optional<AuthenticationCode> authentication_code;
    bool is_finished = false;
};

#endif

}


std::unique_ptr<ReadBuffer> createPKWAREDecryptingReadBuffer(std::unique_ptr<ReadBuffer> in, const String & password, UInt8 check_byte)
{
    return std::make_unique<PKWAREDecryptingReadBuffer>(std::move(in), password, check_byte);
}

#if USE_SSL

size_t getAESOverhead(UInt8 strength)
{
    checkAESStrength(strength);
    return getAESSaltSize(strength) + AES_PASSWORD_VERIFIER_SIZE + AES_AUTHENTICATION_CODE_SIZE;
}

std::unique_ptr<ReadBuffer> createAESDecryptingReadBuffer(
    std::unique_ptr<ReadBuffer> in, UInt64 encrypted_size, UInt8 strength, const String & password)
{
    return std::make_unique<AESDecryptingReadBuffer>(std::move(in), encrypted_size, strength, password);
}

std::unique_ptr<WriteBuffer> createAESEncryptingWriteBuffer(std::unique_ptr<WriteBuffer> out, UInt8 strength, const String & password)
{
    return std::make_unique<AESEncryptingWriteBuffer>(std::move(out), strength, password);
}

#endif

}

}
