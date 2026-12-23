#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/CryptoInternal.h>

#include <Common/Exception.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/scope_guard.h>
#include <base/unaligned.h>

#include <openssl/core_names.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/params.h>
#include <openssl/rand.h>

#include <array>
#include <cstring>
#include <initializer_list>
#include <limits>
#include <memory>
#include <numeric>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int KERBEROS_ERROR;
    extern const int LOGICAL_ERROR;
    extern const int OPENSSL_ERROR;
}

}

namespace DB::Kerberos
{

namespace
{

constexpr size_t BLOCK_SIZE = 16;
constexpr size_t CONFOUNDER_SIZE = BLOCK_SIZE;

struct Profile
{
    Int32 enctype;
    size_t key_size;
    Int32 checksum_type;
    /// Also the size of the integrity tag of a ciphertext.
    size_t checksum_size;
    /// RFC 8009 (encrypt then MAC, `KDF-HMAC-SHA2`) rather than RFC 3962 (MAC of the plaintext, `DK`).
    bool is_rfc8009;
    const char * digest_name;
    size_t checksum_key_size;
    size_t encryption_key_size;
    size_t integrity_key_size;
};

constexpr std::array<Profile, 4> profiles = {{
    {17, 16, ChecksumType::HMAC_SHA1_96_AES128, 12, false, "SHA1", 16, 16, 16},
    {18, 32, ChecksumType::HMAC_SHA1_96_AES256, 12, false, "SHA1", 32, 32, 32},
    {19, 16, ChecksumType::HMAC_SHA256_128_AES128, 16, true, "SHA256", 16, 16, 16},
    {20, 32, ChecksumType::HMAC_SHA384_192_AES256, 24, true, "SHA384", 24, 32, 24},
}};

const Profile & getProfile(Int32 enctype)
{
    for (const auto & profile : profiles)
    {
        if (profile.enctype == enctype)
            return profile;
    }
    throw Exception(ErrorCodes::KERBEROS_ERROR, "Unsupported encryption type {}", encryptionTypeName(enctype));
}

const Profile & getProfile(const EncryptionKey & key)
{
    const Profile & profile = getProfile(key.type);
    if (key.value.size() != profile.key_size)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "Key of encryption type {} has {} bytes, expected {}",
            encryptionTypeName(key.type),
            key.value.size(),
            profile.key_size);
    return profile;
}

/// Key material or a MAC on the stack, wiped on destruction.
class SecretBuffer
{
public:
    SecretBuffer() = default;
    SecretBuffer(const SecretBuffer &) = delete;
    SecretBuffer & operator=(const SecretBuffer &) = delete;
    ~SecretBuffer() { OPENSSL_cleanse(bytes.data(), bytes.size()); }

    unsigned char * data() { return bytes.data(); }
    size_t size() const { return length; }
    static constexpr size_t capacity() { return EVP_MAX_MD_SIZE; }

    void resize(size_t new_size)
    {
        if (new_size > bytes.size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Secret buffer of {} bytes is too small for {} bytes", bytes.size(), new_size);
        length = new_size;
    }

    std::string_view view() const { return {reinterpret_cast<const char *>(bytes.data()), length}; }

private:
    std::array<unsigned char, EVP_MAX_MD_SIZE> bytes{};
    size_t length = 0;
};

void wipe(String & data)
{
    if (!data.empty())
        OPENSSL_cleanse(data.data(), data.size());
}

const unsigned char * bytesOf(std::string_view data)
{
    return reinterpret_cast<const unsigned char *>(data.data());
}

enum class CipherMode : uint8_t
{
    CBC,
    ECB,
};

const EVP_CIPHER * getCipher(size_t key_size, CipherMode mode)
{
    if (key_size == 16)
        return mode == CipherMode::CBC ? EVP_aes_128_cbc() : EVP_aes_128_ecb();
    if (key_size == 32)
        return mode == CipherMode::CBC ? EVP_aes_256_cbc() : EVP_aes_256_ecb();
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "AES key has {} bytes, expected 16 or 32", key_size);
}

/// AES over whole blocks without padding, with a zero initial vector in CBC mode.
void runCipher(CipherMode mode, bool encrypt, std::string_view key, const unsigned char * input, size_t size, unsigned char * output)
{
    if (size % BLOCK_SIZE != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "AES input of {} bytes is not a multiple of the block size", size);
    if (size > static_cast<size_t>(std::numeric_limits<int>::max()))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Kerberos message of {} bytes is too large", size);

    const EVP_CIPHER * cipher = getCipher(key.size(), mode);
    std::unique_ptr<EVP_CIPHER_CTX, decltype(&EVP_CIPHER_CTX_free)> context(EVP_CIPHER_CTX_new(), &EVP_CIPHER_CTX_free);
    if (!context)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_CIPHER_CTX_new failed: {}", getOpenSSLErrors());

    const std::array<unsigned char, BLOCK_SIZE> zero_iv{};
    const unsigned char * iv = mode == CipherMode::CBC ? zero_iv.data() : nullptr;
    if (EVP_CipherInit_ex(context.get(), cipher, nullptr, bytesOf(key), iv, encrypt ? 1 : 0) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_CipherInit_ex failed: {}", getOpenSSLErrors());
    if (EVP_CIPHER_CTX_set_padding(context.get(), 0) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_CIPHER_CTX_set_padding failed: {}", getOpenSSLErrors());

    int output_size = 0;
    if (EVP_CipherUpdate(context.get(), output, &output_size, input, static_cast<int>(size)) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_CipherUpdate failed: {}", getOpenSSLErrors());
    int final_size = 0;
    if (EVP_CipherFinal_ex(context.get(), output + output_size, &final_size) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_CipherFinal_ex failed: {}", getOpenSSLErrors());
    if (static_cast<size_t>(output_size) + static_cast<size_t>(final_size) != size)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "AES produced {} bytes instead of {}", output_size + final_size, size);
}

/// HMAC of the concatenation of `parts`, the full output of the digest.
void hmac(const char * digest_name, std::string_view key, std::initializer_list<std::string_view> parts, SecretBuffer & output)
{
    EVP_MAC_ptr mac(EVP_MAC_fetch(nullptr, "HMAC", nullptr), &EVP_MAC_free);
    if (!mac)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_fetch failed: {}", getOpenSSLErrors());
    EVP_MAC_CTX_ptr context(EVP_MAC_CTX_new(mac.get()), &EVP_MAC_CTX_free);
    if (!context)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_CTX_new failed: {}", getOpenSSLErrors());

    OSSL_PARAM params[] = {
        OSSL_PARAM_utf8_string(OSSL_MAC_PARAM_DIGEST, const_cast<char *>(digest_name), 0),
        OSSL_PARAM_END,
    };
    if (EVP_MAC_init(context.get(), bytesOf(key), key.size(), params) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_init failed: {}", getOpenSSLErrors());
    for (std::string_view part : parts)
    {
        if (!part.empty() && EVP_MAC_update(context.get(), bytesOf(part), part.size()) != 1)
            throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_update failed: {}", getOpenSSLErrors());
    }
    size_t output_size = 0;
    if (EVP_MAC_final(context.get(), output.data(), &output_size, SecretBuffer::capacity()) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_final failed: {}", getOpenSSLErrors());
    output.resize(output_size);
}

/// `usage` as four big-endian bytes followed by the purpose byte (RFC 3961, section 5.3, and RFC 8009, section 5).
std::array<char, 5> usageConstant(Int32 usage, UInt8 purpose)
{
    std::array<char, 5> constant{};
    unalignedStoreBigEndian<UInt32>(constant.data(), static_cast<UInt32>(usage));
    constant[4] = static_cast<char>(purpose);
    return constant;
}

/// `DK(key, constant)` of RFC 3961 with AES: `DR` iterates the encryption of the folded constant. `random-to-key` is the identity.
void deriveRFC3961(std::string_view key, std::string_view constant, size_t output_size, SecretBuffer & output)
{
    output.resize(output_size);
    const String folded = CryptoInternal::nfold(constant, BLOCK_SIZE);
    std::array<unsigned char, BLOCK_SIZE> block{};
    std::memcpy(block.data(), folded.data(), BLOCK_SIZE);
    SCOPE_EXIT(OPENSSL_cleanse(block.data(), block.size()));

    for (size_t produced = 0; produced < output_size; produced += BLOCK_SIZE)
    {
        /// The encryption of one block with a zero initial vector is the plain block cipher.
        runCipher(CipherMode::ECB, true, key, block.data(), BLOCK_SIZE, block.data());
        std::memcpy(output.data() + produced, block.data(), std::min(BLOCK_SIZE, output_size - produced));
    }
}

/// `KDF-HMAC-SHA2(key, label, k)` of RFC 8009, section 3: one round of the counter mode KDF of SP 800-108.
void deriveRFC8009(const char * digest_name, std::string_view key, std::string_view label, size_t output_size, SecretBuffer & output)
{
    std::array<char, 4> counter{};
    unalignedStoreBigEndian<UInt32>(counter.data(), 1);
    const char separator = 0;
    std::array<char, 4> output_bits{};
    unalignedStoreBigEndian<UInt32>(output_bits.data(), static_cast<UInt32>(output_size * 8));

    hmac(digest_name, key, {{counter.data(), counter.size()}, label, {&separator, 1}, {output_bits.data(), output_bits.size()}}, output);
    if (output.size() < output_size)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "HMAC of {} bytes is shorter than the derived key of {} bytes", output.size(), output_size);
    output.resize(output_size);
}

void deriveKeyInto(const Profile & profile, const EncryptionKey & key, Int32 usage, UInt8 purpose, SecretBuffer & output)
{
    size_t output_size = 0;
    switch (purpose)
    {
        case CryptoInternal::CHECKSUM_KEY: output_size = profile.checksum_key_size; break;
        case CryptoInternal::ENCRYPTION_KEY: output_size = profile.encryption_key_size; break;
        case CryptoInternal::INTEGRITY_KEY: output_size = profile.integrity_key_size; break;
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown purpose {} of a derived key", static_cast<UInt32>(purpose));
    }

    const auto constant = usageConstant(usage, purpose);
    const std::string_view constant_view(constant.data(), constant.size());
    if (profile.is_rfc8009)
        deriveRFC8009(profile.digest_name, key.value, constant_view, output_size, output);
    else
        deriveRFC3961(key.value, constant_view, output_size, output);
}

void computeChecksum(const Profile & profile, const EncryptionKey & key, Int32 usage, std::string_view data, SecretBuffer & output)
{
    SecretBuffer checksum_key;
    deriveKeyInto(profile, key, usage, CryptoInternal::CHECKSUM_KEY, checksum_key);
    hmac(profile.digest_name, checksum_key.view(), {data}, output);
    output.resize(profile.checksum_size);
}

[[noreturn]] void throwBadCiphertext()
{
    throw Exception(ErrorCodes::KERBEROS_ERROR, "Kerberos decryption failed: integrity check failed");
}

}

namespace CryptoInternal
{

String nfold(std::string_view input, size_t output_size)
{
    /// Callers fold constants of 5 bytes to one block; the bounds keep `std::lcm` and the loop small.
    constexpr size_t max_nfold_size = 64;
    if (input.empty() || output_size == 0 || input.size() > max_nfold_size || output_size > max_nfold_size)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "n-fold of {} bytes to {} bytes is not supported", input.size(), output_size);

    const size_t input_size = input.size();
    const size_t input_bits = input_size * 8;
    const size_t total_size = std::lcm(input_size, output_size);

    /// The input repeated to `total_size` bytes, copy number `k` rotated right by `13 * k` bits,
    /// cut into pieces of `output_size` bytes that are added up with ones' complement addition.
    VectorWithMemoryTracking<UInt32> sums(output_size, 0);
    for (size_t position = 0; position < total_size; ++position)
    {
        const size_t rotation = (13 * (position / input_size)) % input_bits;
        const size_t first_bit = 8 * (position % input_size);
        UInt32 byte = 0;
        for (size_t bit = 0; bit < 8; ++bit)
        {
            const size_t source_bit = (first_bit + bit + input_bits - rotation) % input_bits;
            const UInt32 value = (static_cast<UInt8>(input[source_bit / 8]) >> (7 - source_bit % 8)) & 1;
            byte |= value << (7 - bit);
        }
        sums[position % output_size] += byte;
    }

    /// The carry out of the most significant byte is added to the least significant one.
    UInt32 carry = 0;
    do
    {
        for (size_t i = output_size; i > 0; --i)
        {
            sums[i - 1] += carry;
            carry = sums[i - 1] >> 8;
            sums[i - 1] &= 0xFF;
        }
    } while (carry != 0);

    String result(output_size, '\0');
    for (size_t i = 0; i < output_size; ++i)
        result[i] = static_cast<char>(sums[i]);
    return result;
}

String deriveKey(const EncryptionKey & key, Int32 usage, UInt8 purpose)
{
    const Profile & profile = getProfile(key);
    SecretBuffer derived;
    deriveKeyInto(profile, key, usage, purpose, derived);
    return String(derived.view());
}

/// CBC with ciphertext stealing, the variant that always swaps the last two blocks. With a zero padded last block
/// the last block of CBC is the encryption of the stolen bytes, so plain CBC followed by a swap and a cut is enough.
String encryptCTS(std::string_view key, std::string_view plaintext)
{
    const size_t size = plaintext.size();
    if (size < BLOCK_SIZE)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Ciphertext stealing needs at least one block, got {} bytes", size);

    const size_t blocks = (size + BLOCK_SIZE - 1) / BLOCK_SIZE;
    String padded(blocks * BLOCK_SIZE, '\0');
    SCOPE_EXIT(wipe(padded));
    std::memcpy(padded.data(), plaintext.data(), size);

    String encrypted(blocks * BLOCK_SIZE, '\0');
    runCipher(CipherMode::CBC, true, key, bytesOf(padded), padded.size(), reinterpret_cast<unsigned char *>(encrypted.data()));
    if (blocks == 1)
        return encrypted;

    const size_t last_size = size - (blocks - 1) * BLOCK_SIZE;
    const size_t penultimate_offset = (blocks - 2) * BLOCK_SIZE;
    const size_t last_offset = (blocks - 1) * BLOCK_SIZE;

    String result;
    result.reserve(size);
    result.append(encrypted, 0, penultimate_offset);
    result.append(encrypted, last_offset, BLOCK_SIZE);
    result.append(encrypted, penultimate_offset, last_size);
    return result;
}

String decryptCTS(std::string_view key, std::string_view ciphertext)
{
    const size_t size = ciphertext.size();
    if (size < BLOCK_SIZE)
        throwBadCiphertext();

    const size_t blocks = (size + BLOCK_SIZE - 1) / BLOCK_SIZE;
    if (blocks == 1)
    {
        String result(BLOCK_SIZE, '\0');
        runCipher(CipherMode::CBC, false, key, bytesOf(ciphertext), BLOCK_SIZE, reinterpret_cast<unsigned char *>(result.data()));
        return result;
    }

    const size_t last_size = size - (blocks - 1) * BLOCK_SIZE;
    const size_t penultimate_offset = (blocks - 2) * BLOCK_SIZE;
    const size_t last_offset = (blocks - 1) * BLOCK_SIZE;

    /// The full block before the cut one is the CBC encryption of the last plaintext block. Decrypted, it is the last
    /// plaintext block, zero padded, xor the CBC block before it, whose tail was cut and is recovered from here.
    std::array<unsigned char, BLOCK_SIZE> last_decrypted{};
    SCOPE_EXIT(OPENSSL_cleanse(last_decrypted.data(), last_decrypted.size()));
    runCipher(CipherMode::ECB, false, key, bytesOf(ciphertext) + penultimate_offset, BLOCK_SIZE, last_decrypted.data());

    String chained(last_offset, '\0');
    std::memcpy(chained.data(), ciphertext.data(), penultimate_offset);
    std::memcpy(chained.data() + penultimate_offset, ciphertext.data() + last_offset, last_size);
    std::memcpy(chained.data() + penultimate_offset + last_size, last_decrypted.data() + last_size, BLOCK_SIZE - last_size);

    String result(size, '\0');
    runCipher(CipherMode::CBC, false, key, bytesOf(chained), chained.size(), reinterpret_cast<unsigned char *>(result.data()));
    for (size_t i = 0; i < last_size; ++i)
        result[last_offset + i] = static_cast<char>(last_decrypted[i] ^ static_cast<UInt8>(chained[penultimate_offset + i]));
    return result;
}

}

void checkEncryptionType(Int32 enctype)
{
    getProfile(enctype);
}

void checkKey(const EncryptionKey & key)
{
    getProfile(key);
}

size_t keySize(Int32 enctype)
{
    return getProfile(enctype).key_size;
}

size_t confounderSize(Int32 enctype)
{
    getProfile(enctype);
    return CONFOUNDER_SIZE;
}

size_t checksumSize(Int32 enctype)
{
    return getProfile(enctype).checksum_size;
}

Int32 checksumType(Int32 enctype)
{
    return getProfile(enctype).checksum_type;
}

size_t encryptionOverhead(Int32 enctype)
{
    return CONFOUNDER_SIZE + getProfile(enctype).checksum_size;
}

size_t ciphertextSize(Int32 enctype, size_t plaintext_size)
{
    const size_t overhead = encryptionOverhead(enctype);
    if (plaintext_size > std::numeric_limits<size_t>::max() - overhead)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Plaintext of {} bytes is too large", plaintext_size);
    return plaintext_size + overhead;
}

String encryptWithConfounder(const EncryptionKey & key, Int32 usage, std::string_view plaintext, std::string_view confounder)
{
    const Profile & profile = getProfile(key);
    if (confounder.size() != CONFOUNDER_SIZE)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Confounder has {} bytes, expected {}", confounder.size(), CONFOUNDER_SIZE);
    if (plaintext.size() > MAX_CRYPTO_MESSAGE_SIZE)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR, "Plaintext of {} bytes is larger than the limit of {} bytes", plaintext.size(), MAX_CRYPTO_MESSAGE_SIZE);
    ciphertextSize(key.type, plaintext.size());

    SecretBuffer encryption_key;
    SecretBuffer integrity_key;
    deriveKeyInto(profile, key, usage, CryptoInternal::ENCRYPTION_KEY, encryption_key);
    deriveKeyInto(profile, key, usage, CryptoInternal::INTEGRITY_KEY, integrity_key);

    String data;
    SCOPE_EXIT(wipe(data));
    data.reserve(confounder.size() + plaintext.size());
    data.append(confounder);
    data.append(plaintext);

    String result = CryptoInternal::encryptCTS(encryption_key.view(), data);

    SecretBuffer tag;
    if (profile.is_rfc8009)
    {
        /// Encrypt then MAC over the initial vector (always zero here) and the ciphertext.
        const std::array<char, BLOCK_SIZE> zero_iv{};
        hmac(profile.digest_name, integrity_key.view(), {{zero_iv.data(), zero_iv.size()}, result}, tag);
    }
    else
    {
        /// MAC of the confounder and the plaintext.
        hmac(profile.digest_name, integrity_key.view(), {data}, tag);
    }
    tag.resize(profile.checksum_size);
    result.append(tag.view());
    return result;
}

String encrypt(const EncryptionKey & key, Int32 usage, std::string_view plaintext)
{
    getProfile(key);
    String confounder = randomBytes(CONFOUNDER_SIZE);
    SCOPE_EXIT(wipe(confounder));
    return encryptWithConfounder(key, usage, plaintext, confounder);
}

String decrypt(const EncryptionKey & key, Int32 usage, std::string_view ciphertext)
{
    const Profile & profile = getProfile(key);
    if (ciphertext.size() < CONFOUNDER_SIZE + profile.checksum_size)
        throwBadCiphertext();
    if (ciphertext.size() > MAX_CRYPTO_MESSAGE_SIZE + CONFOUNDER_SIZE + profile.checksum_size)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR, "Ciphertext of {} bytes is larger than the limit of {} bytes", ciphertext.size(), MAX_CRYPTO_MESSAGE_SIZE);

    const std::string_view encrypted = ciphertext.substr(0, ciphertext.size() - profile.checksum_size);
    const std::string_view expected_tag = ciphertext.substr(encrypted.size());

    SecretBuffer encryption_key;
    SecretBuffer integrity_key;
    deriveKeyInto(profile, key, usage, CryptoInternal::ENCRYPTION_KEY, encryption_key);
    deriveKeyInto(profile, key, usage, CryptoInternal::INTEGRITY_KEY, integrity_key);

    SecretBuffer tag;
    if (profile.is_rfc8009)
    {
        const std::array<char, BLOCK_SIZE> zero_iv{};
        hmac(profile.digest_name, integrity_key.view(), {{zero_iv.data(), zero_iv.size()}, encrypted}, tag);
        if (CRYPTO_memcmp(tag.data(), expected_tag.data(), profile.checksum_size) != 0)
            throwBadCiphertext();
    }

    /// Initialized directly from the returned value, so no temporary with a copy of the plaintext is left behind.
    String data = CryptoInternal::decryptCTS(encryption_key.view(), encrypted);
    SCOPE_EXIT(wipe(data));
    if (!profile.is_rfc8009)
    {
        /// The MAC covers the plaintext, so decrypt first, but release nothing before the check.
        hmac(profile.digest_name, integrity_key.view(), {data}, tag);
        if (CRYPTO_memcmp(tag.data(), expected_tag.data(), profile.checksum_size) != 0)
            throwBadCiphertext();
    }

    return data.substr(CONFOUNDER_SIZE);
}

String checksum(const EncryptionKey & key, Int32 usage, std::string_view data)
{
    const Profile & profile = getProfile(key);
    SecretBuffer result;
    computeChecksum(profile, key, usage, data, result);
    return String(result.view());
}

bool verifyChecksum(const EncryptionKey & key, Int32 usage, std::string_view data, std::string_view expected_checksum)
{
    const Profile & profile = getProfile(key);
    if (expected_checksum.size() != profile.checksum_size)
        return false;
    SecretBuffer computed;
    computeChecksum(profile, key, usage, data, computed);
    return CRYPTO_memcmp(computed.data(), expected_checksum.data(), profile.checksum_size) == 0;
}

EncryptionKey generateRandomKey(Int32 enctype)
{
    return EncryptionKey{.type = enctype, .value = randomBytes(keySize(enctype))};
}

String randomBytes(size_t size)
{
    if (size > static_cast<size_t>(std::numeric_limits<int>::max()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Too many random bytes requested: {}", size);
    String result(size, '\0');
    if (size != 0 && RAND_bytes(reinterpret_cast<unsigned char *>(result.data()), static_cast<int>(size)) != 1)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "RAND_bytes failed: {}", getOpenSSLErrors());
    return result;
}

}
