#include "config.h"

#include <Access/AuthenticationData.h>
#include <Access/Common/OneTimePassword.h>
#include <Common/Exception.h>

#if USE_SSL
#    include <Common/Crypto/Bcrypt.h>
#    include <openssl/evp.h>
#    include <openssl/hmac.h>
#endif

#include <cstdlib>
#include <optional>
#include <string>
#include <string_view>
#include <vector>


/** Checks the verification of passwords that runs before a user is authenticated: bcrypt hashes and the codes of
  * time-based one-time passwords. The first byte of the input chooses the mode:
  * 0. bcrypt: a setting (variant, work factor and salt) and a password. The work factor is replaced by 04, so the fuzzer
  *    checks the parsing and the key schedule rather than the cost. The hash must be computed if and only if the setting
  *    is valid, it must match the password, and it must not depend on what follows the first zero byte or the first
  *    72 bytes of the password.
  * 1. A stored bcrypt hash, as given to `bcrypt_hash` in `CREATE USER`, and a password. A hash accepted by the validation
  *    must have a work factor and must not be rejected as malformed when a password is checked against it.
  * 2. TOTP: the parameters, the time, a code and a secret. The code computed by a reference implementation of RFC 4226
  *    and RFC 6238 for the time must be accepted, and any accepted code must belong to the time step of the time or to
  *    an adjacent one.
  */

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

#if USE_SSL
namespace
{

using namespace DB;

/// Work factors greater than this are skipped when the fuzzer computes a hash, to keep it fast.
constexpr int max_fuzzed_work_factor = 5;
/// The variant, the work factor and the salt: `$2a$05$` and 22 characters.
constexpr size_t setting_size = 29;

void checkBcryptRoundTrip(std::string_view input)
{
    if (input.size() < setting_size)
        return;

    std::string setting(input.substr(0, setting_size));
    const std::string_view password = input.substr(setting_size);

    setting[4] = '0';
    setting[5] = '4';

    const bool valid = Bcrypt::isValidHash(setting);
    const auto computed = Bcrypt::hashPassword(password, setting);
    if (valid != computed.has_value())
        abort();
    if (valid != Bcrypt::getWorkFactor(setting).has_value())
        abort();
    if (!computed)
        return;

    const std::string_view hash_view(computed->data(), computed->size());
    if (Bcrypt::getWorkFactor(hash_view) != 4)
        abort();

    const auto matches = Bcrypt::checkPassword(password, hash_view);
    if (!matches || !*matches)
        abort();

    /// Only the bytes before the first zero byte, and of them only the first 72, are hashed.
    std::string_view significant = password.substr(0, password.find('\0'));
    significant = significant.substr(0, Bcrypt::MAX_PASSWORD_SIZE);
    const auto significant_matches = Bcrypt::checkPassword(significant, hash_view);
    if (!significant_matches || !*significant_matches)
        abort();

    /// A password that differs in a significant byte must not match. With `$2x$` it can, because of the emulated sign
    /// extension bug.
    if (!significant.empty() && setting[2] != 'x')
    {
        std::string other(significant);
        other.back() = static_cast<char>(other.back() == 'a' ? 'b' : 'a');
        const auto other_matches = Bcrypt::checkPassword(other, hash_view);
        if (!other_matches || *other_matches)
            abort();
    }
}

void checkStoredBcryptHash(std::string_view input)
{
    if (input.empty())
        return;

    const size_t hash_size = std::min<size_t>(static_cast<UInt8>(input[0]) % 66, input.size() - 1);
    const std::string_view stored = input.substr(1, hash_size);
    const std::string_view password = input.substr(1 + hash_size);

    AuthenticationData auth_data(AuthenticationType::BCRYPT_PASSWORD);
    try
    {
        auth_data.setPasswordHashBinary(AuthenticationData::Util::stringToDigest(stored), /* second_factor */ {}, /* validate */ true);
    }
    catch (const Exception &)
    {
        /// Malformed hashes are rejected with `BAD_ARGUMENTS`.
        return;
    }

    /// The hash is stored padded with zero bytes to 64 bytes, and it is checked in this form.
    const auto & digest = auth_data.getPasswordHashBinary();
    if (digest.size() != 64)
        abort();
    const std::string_view stored_padded(reinterpret_cast<const char *>(digest.data()), digest.size());

    const auto work_factor = Bcrypt::getWorkFactor(stored_padded);
    if (!work_factor || *work_factor < Bcrypt::MIN_WORK_FACTOR || *work_factor > Bcrypt::MAX_WORK_FACTOR)
        abort();

    if (*work_factor > max_fuzzed_work_factor)
        return;

    if (!Bcrypt::checkPassword(password, stored_padded).has_value())
        abort();
}

/// Reference decoding of a secret, independent of `OneTimePasswordSecret`: spaces and padding are ignored, letters are
/// case-insensitive, and the bits at the end that do not make a whole byte are dropped. Returns `std::nullopt` if the
/// secret has an invalid character or no characters.
std::optional<std::vector<UInt8>> decodeReferenceSecret(std::string_view secret)
{
    std::vector<UInt8> key;
    UInt32 buffer = 0;
    int bits = 0;
    size_t num_chars = 0;
    for (char c : secret)
    {
        UInt32 value = 0;
        if (c == ' ' || c == '=')
            continue;
        if (c >= 'A' && c <= 'Z')
            value = static_cast<UInt32>(c - 'A');
        else if (c >= 'a' && c <= 'z')
            value = static_cast<UInt32>(c - 'a');
        else if (c >= '2' && c <= '7')
            value = static_cast<UInt32>(c - '2' + 26);
        else
            return std::nullopt;

        ++num_chars;
        buffer = (buffer << 5) | value;
        bits += 5;
        if (bits >= 8)
        {
            bits -= 8;
            key.push_back(static_cast<UInt8>(buffer >> bits));
            buffer &= (1U << bits) - 1;
        }
    }
    if (num_chars == 0)
        return std::nullopt;
    return key;
}

/// Reference HOTP (RFC 4226, Section 5.3) with the hash function of TOTP (RFC 6238, Section 1.2).
std::string referenceOneTimePassword(const std::vector<UInt8> & key, UInt64 counter, const OneTimePasswordParams & params)
{
    const EVP_MD * md = nullptr;
    switch (params.algorithm)
    {
        case OneTimePasswordParams::Algorithm::SHA1: md = EVP_sha1(); break;
        case OneTimePasswordParams::Algorithm::SHA256: md = EVP_sha256(); break;
        case OneTimePasswordParams::Algorithm::SHA512: md = EVP_sha512(); break;
    }

    /// `UInt8` is `char8_t`, so the buffers passed to OpenSSL are `unsigned char`.
    unsigned char message[8];
    for (size_t i = 0; i < 8; ++i)
        message[i] = static_cast<unsigned char>(counter >> (56 - 8 * i));

    static constexpr UInt8 empty_key = 0;
    unsigned char digest[EVP_MAX_MD_SIZE];
    unsigned int digest_size = 0;
    if (!HMAC(md, key.empty() ? &empty_key : key.data(), static_cast<int>(key.size()), message, sizeof(message), digest, &digest_size))
        abort();

    const size_t offset = static_cast<size_t>(digest[digest_size - 1] & 0x0F);
    const UInt32 binary_code = (static_cast<UInt32>(digest[offset] & 0x7F) << 24) | (static_cast<UInt32>(digest[offset + 1]) << 16)
        | (static_cast<UInt32>(digest[offset + 2]) << 8) | static_cast<UInt32>(digest[offset + 3]);

    UInt64 modulo = 1;
    for (Int32 i = 0; i < params.num_digits; ++i)
        modulo *= 10;

    std::string code = std::to_string(binary_code % modulo);
    code.insert(0, static_cast<size_t>(params.num_digits) - code.size(), '0');
    return code;
}

void checkOneTimePassword(std::string_view input)
{
    /// Digits, period, algorithm, 5 bytes of the time and the length of the code.
    if (input.size() < 9)
        return;

    const auto * bytes = reinterpret_cast<const UInt8 *>(input.data());
    /// Values outside the valid ranges are included, so the validation of the parameters is checked as well.
    const Int32 num_digits = bytes[0] % 13;
    const Int32 period = bytes[1] % 125;
    static constexpr std::string_view algorithms[] = {"SHA1", "sha256", "Sha512", "MD5", ""};
    const std::string algorithm(algorithms[bytes[2] % std::size(algorithms)]);
    /// The time is a wall clock time, so it is at most 2^40 seconds (about the year 36800) in this check.
    UInt64 current_time = 0;
    for (size_t i = 0; i < 5; ++i)
        current_time = (current_time << 8) | bytes[3 + i];
    const size_t code_size = std::min<size_t>(bytes[8] % 16, input.size() - 9);
    const std::string_view code = input.substr(9, code_size);
    const std::string secret_string(input.substr(9 + code_size));

    std::optional<OneTimePasswordSecret> secret;
    try
    {
        secret.emplace(secret_string, OneTimePasswordParams(num_digits, period, algorithm));
    }
    catch (const Exception &) // NOLINT(bugprone-empty-catch) Ok: invalid parameters and secrets are rejected with `BAD_ARGUMENTS`.
    {
    }

    const bool valid_params = num_digits >= 4 && num_digits <= 10 && period >= 1 && period <= 120 && bytes[2] % std::size(algorithms) < 3;
    const auto reference_key = decodeReferenceSecret(secret_string);
    if (secret.has_value() != (valid_params && reference_key.has_value()))
        abort();
    if (!secret)
        return;

    /// The previous time step must not be before the epoch.
    if (current_time < static_cast<UInt64>(period))
        return;

    const Int64 current_step = static_cast<Int64>(current_time / static_cast<UInt64>(period));

    const auto found = findOneTimePasswordTimeStep(code, *secret, current_time);
    if (found && (*found < current_step - 1 || *found > current_step + 1))
        abort();
    if (found && (code.size() != static_cast<size_t>(num_digits)))
        abort();

    for (int delta : {0, -1, 1})
    {
        const std::string expected = referenceOneTimePassword(*reference_key, static_cast<UInt64>(current_step + delta), secret->params);
        const auto expected_found = findOneTimePasswordTimeStep(expected, *secret, current_time);
        if (!expected_found)
            abort();
        /// The steps are tried in the order 0, -1, 1, so a code may also match an earlier one by chance.
        if (delta == 0 && *expected_found != current_step)
            abort();
        if (*expected_found < current_step - 1 || *expected_found > current_step + 1)
            abort();
    }
}

}
#endif

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
#if USE_SSL
    if (size < 1)
        return 0;

    /// Exceptions other than the expected rejections of invalid input, which are caught in the checks, are reported by libFuzzer.
    const std::string_view input(reinterpret_cast<const char *>(data) + 1, size - 1);
    switch (data[0] % 3)
    {
        case 0:
            checkBcryptRoundTrip(input);
            break;
        case 1:
            checkStoredBcryptHash(input);
            break;
        case 2:
            checkOneTimePassword(input);
            break;
    }
#else
    (void)data;
    (void)size;
#endif
    return 0;
}
