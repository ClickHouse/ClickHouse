#include <array>
#include <optional>
#include <string_view>
#include <Access/Common/OneTimePassword.h>
#include <Common/Exception.h>
#include <Common/ErrorCodes.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>
#include <fmt/format.h>
#include <Poco/String.h>

#include "config.h"

#if USE_SSL
#include <Common/Base32.h>
#include <Common/NoDumpAllocator.h>
#include <Common/OpenSSLHelpers.h>
#include <base/scope_guard.h>
#include <openssl/core_names.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/params.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int OPENSSL_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

/// Checks if the secret contains only valid base32 characters.
/// The secret may contain spaces, which are ignored and lower-case characters, which are converted to upper-case.
static String normalizeOneTimePasswordSecret(const String & secret)
{
    static const UInt8 b32_alphabet[] = u8"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
    static const UInt8 b32_lower_alphabet[] = u8"abcdefghijklmnopqrstuvwxyz";

    constexpr static UInt8 CHAR_IS_VALID = 1;
    constexpr static UInt8 CHAR_IS_LOWER = 2;
    std::array<UInt8, 128> table = {};
    for (const auto * p = b32_alphabet; *p; p++)
        table[*p] = CHAR_IS_VALID;
    for (const auto * p = b32_lower_alphabet; *p; p++)
        table[*p] = CHAR_IS_LOWER;

    String result = secret;
    size_t i = 0;
    size_t n = 0;
    for (; i < secret.size(); ++i)
    {
        if (secret[i] == ' ' || secret[i] == '=')
            continue;
        size_t idx = static_cast<UInt8>(secret[i]);
        if (idx >= table.size() || table[idx] == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid character in base32 secret: '{}'", secret[i]);
        if (table[idx] == CHAR_IS_VALID)
            result[n] = secret[i];
        if (table[idx] == CHAR_IS_LOWER)
            result[n] = static_cast<char>(std::toupper(secret[i]));
        ++n;
    }
    result.resize(n);

    if (result.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty secret for one-time password");
    return result;
}

static std::string_view toString(OneTimePasswordParams::Algorithm algorithm)
{
    switch (algorithm)
    {
        case OneTimePasswordParams::Algorithm::SHA1: return "SHA1";
        case OneTimePasswordParams::Algorithm::SHA256: return "SHA256";
        case OneTimePasswordParams::Algorithm::SHA512: return "SHA512";
    }
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown algorithm for one-time password: {}", static_cast<UInt32>(algorithm));
}

static OneTimePasswordParams::Algorithm hashingAlgorithmFromString(const String & algorithm_name)
{
    for (auto alg : {OneTimePasswordParams::Algorithm::SHA1, OneTimePasswordParams::Algorithm::SHA256, OneTimePasswordParams::Algorithm::SHA512})
    {
        if (Poco::toUpper(algorithm_name) == toString(alg))
            return alg;
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown algorithm for one-time password: '{}'", algorithm_name);
}

OneTimePasswordParams::OneTimePasswordParams(std::optional<Int32> num_digits_, std::optional<Int32> period_, std::optional<String> algorithm_name_)
{
    if (num_digits_.has_value())
        num_digits = num_digits_.value();
    if (period_.has_value())
        period = period_.value();
    if (algorithm_name_.has_value())
        algorithm = hashingAlgorithmFromString(algorithm_name_.value());

    if (num_digits < 4 || 10 < num_digits)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid number of digits for one-time password: {}", num_digits);
    if (period <= 0 || 120 < period)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid period for one-time password: {}", period);
}

std::string_view OneTimePasswordParams::getAlgorithmName() const { return toString(algorithm); }


OneTimePasswordSecret::OneTimePasswordSecret(const String & key_, OneTimePasswordParams params_)
    : key(normalizeOneTimePasswordSecret(key_)), params(params_)
{
}

String getOneTimePasswordSecretLink(const OneTimePasswordSecret & secret)
{
    constexpr auto issuer_name = "ClickHouse";
    if (secret.params == OneTimePasswordParams{})
        return fmt::format("otpauth://totp/ClickHouse?issuer={}&secret={}", issuer_name, secret.key);

    return fmt::format("otpauth://totp/ClickHouse?issuer={}&secret={}&digits={}&period={}&algorithm={}",
        issuer_name, secret.key, secret.params.num_digits, secret.params.period, toString(secret.params.algorithm));
}

#if USE_SSL

using OneTimePasswordKey = std::vector<UInt8, NoDumpAllocator<UInt8>>;

/// Decodes a secret normalized by `normalizeOneTimePasswordSecret`, so it contains only upper-case base32 characters and no padding.
/// The secret does not have to be padded to a multiple of 8 characters: the bits at the end that do not make a whole byte are dropped.
static OneTimePasswordKey decodeOneTimePasswordSecret(std::string_view secret)
{
    OneTimePasswordKey key;
    /// No reallocation, which would leave a copy of the key in the freed memory.
    key.reserve(secret.size() * 5 / 8);

    UInt32 buffer = 0;
    int bits = 0;
    for (char c : secret)
    {
        const UInt8 value = Base32Rfc4648::decodeChar(static_cast<UInt8>(c));
        if (value >= 32)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid character in a normalized secret for one-time password");

        buffer = (buffer << 5) | value;
        bits += 5;
        if (bits >= 8)
        {
            bits -= 8;
            key.push_back(static_cast<UInt8>(buffer >> bits));
            buffer &= (1U << bits) - 1;
        }
    }
    return key;
}

/// HOTP value (RFC 4226, Section 5.3) of `counter`, with the hash algorithm of TOTP (RFC 6238, Section 1.2).
static String getOneTimePassword(const OneTimePasswordKey & key, UInt64 counter, const OneTimePasswordParams & params)
{
    EVP_MAC_ptr mac(EVP_MAC_fetch(nullptr, "HMAC", nullptr), &EVP_MAC_free);
    if (!mac)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_fetch failed: {}", getOpenSSLErrors());

    EVP_MAC_CTX_ptr ctx(EVP_MAC_CTX_new(mac.get()), &EVP_MAC_CTX_free);
    if (!ctx)
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_CTX_new failed: {}", getOpenSSLErrors());

    /// The names of the algorithms are string literals, so they are null-terminated.
    OSSL_PARAM mac_params[] = {
        OSSL_PARAM_utf8_string(OSSL_MAC_PARAM_DIGEST, const_cast<char *>(toString(params.algorithm).data()), 0),
        OSSL_PARAM_END
    };

    /// A null key means that no key is set, and HMAC fails without a key. A secret of one base32 character makes a key of zero length,
    /// which is valid, so a pointer that is not null is passed for it.
    static constexpr UInt8 empty_key = 0;
    const UInt8 * key_data = key.empty() ? &empty_key : key.data();
    if (!EVP_MAC_init(ctx.get(), reinterpret_cast<const unsigned char *>(key_data), key.size(), mac_params))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_init failed: {}", getOpenSSLErrors());

    /// The counter is hashed as 8 bytes in big-endian order (RFC 4226, Section 5.2).
    std::array<UInt8, 8> message{};
    for (size_t i = 0; i < message.size(); ++i)
        message[i] = static_cast<UInt8>(counter >> (56 - 8 * i));

    if (!EVP_MAC_update(ctx.get(), reinterpret_cast<const unsigned char *>(message.data()), message.size()))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_update failed: {}", getOpenSSLErrors());

    std::array<UInt8, EVP_MAX_MD_SIZE> digest{};
    SCOPE_EXIT(OPENSSL_cleanse(digest.data(), digest.size()));
    size_t digest_size = 0;
    if (!EVP_MAC_final(ctx.get(), reinterpret_cast<unsigned char *>(digest.data()), &digest_size, digest.size()))
        throw Exception(ErrorCodes::OPENSSL_ERROR, "EVP_MAC_final failed: {}", getOpenSSLErrors());

    /// Dynamic truncation (RFC 4226, Section 5.3). The smallest digest, of SHA1, has 20 bytes, so the 4 bytes at the offset always fit.
    if (digest_size < 20)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of HMAC digest for one-time password: {}", digest_size);
    const size_t offset = static_cast<size_t>(digest[digest_size - 1] & 0x0F);
    const UInt32 binary_code = (static_cast<UInt32>(digest[offset] & 0x7F) << 24)
        | (static_cast<UInt32>(digest[offset + 1]) << 16)
        | (static_cast<UInt32>(digest[offset + 2]) << 8)
        | static_cast<UInt32>(digest[offset + 3]);

    UInt64 modulo = 1;
    for (Int32 i = 0; i < params.num_digits; ++i)
        modulo *= 10;

    return fmt::format("{:0{}}", binary_code % modulo, params.num_digits);
}

#endif


std::optional<Int64> findOneTimePasswordTimeStep(std::string_view password, const OneTimePasswordSecret & secret, UInt64 current_time [[maybe_unused]])
{
    if (password.size() != static_cast<size_t>(secret.params.num_digits)
     || !std::all_of(password.begin(), password.end(), isNumericASCII))
        return {};

#if USE_SSL
    auto key = decodeOneTimePasswordSecret(secret.key);
    SCOPE_EXIT({
        if (!key.empty())
            OPENSSL_cleanse(key.data(), key.size());
    });

    std::optional<Int64> result;
    for (int delta : {0, -1, 1})
    {
        /// The previous step is before the current time, so the time of the step is computed in signed arithmetic.
        const Int64 step_time = static_cast<Int64>(current_time) + delta * secret.params.period;
        if (step_time < 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid time for one-time password: {}", step_time);

        auto candidate_pass = getOneTimePassword(key, static_cast<UInt64>(step_time / secret.params.period), secret.params);
        bool matched = constantTimeEquals(password, candidate_pass);
        /// No early return to avoid leaking which window matched
        if (matched && !result.has_value())
            result = static_cast<Int64>(current_time / secret.params.period) + delta;
    }
    return result;
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "One-time password support is disabled, because ClickHouse was built without openssl library");
#endif
}

bool checkOneTimePassword(std::string_view password, const OneTimePasswordSecret & secret)
{
    return findOneTimePasswordTimeStep(password, secret, static_cast<UInt64>(std::time(nullptr))).has_value();
}

}
