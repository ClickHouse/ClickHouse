#pragma once

#include "config.h"

#if USE_SSL

#include <array>
#include <optional>
#include <string_view>


namespace DB::Bcrypt
{

/// bcrypt password hashing (EksBlowfish), compatible with Openwall `crypt_blowfish` and OpenBSD `bcrypt`.
///
/// A hash is `$2a$`, two decimal digits of the work factor (the binary logarithm of the number of iterations), `$`,
/// 22 characters of the salt and 31 characters of the hash value, in the base64 alphabet of bcrypt.
/// The variants `$2a$`, `$2b$`, `$2x$` and `$2y$` differ only in how they treat bytes with the high bit set, exactly as in
/// `crypt_blowfish`: `$2x$` emulates its old sign extension bug, `$2a$` adds a countermeasure against collisions with `$2x$`,
/// `$2b$` and `$2y$` are the correct algorithm.
///
/// A password and a hash end at their first zero byte, as in the C interface of `crypt_blowfish`, and only the first
/// 72 bytes of a password matter. This keeps the hashes made by earlier versions of ClickHouse valid.

constexpr size_t HASH_SIZE = 60;
constexpr size_t MAX_PASSWORD_SIZE = 72;
constexpr int MIN_WORK_FACTOR = 4;
constexpr int MAX_WORK_FACTOR = 31;

using Hash = std::array<char, HASH_SIZE>;

/// Hashes `password` as a `$2a$` hash with a random salt.
Hash hashPassword(std::string_view password, int work_factor);

/// Hashes `password` with the variant, the work factor and the salt from the first 29 characters of `setting`,
/// which can be a whole hash. Returns `std::nullopt` if they are malformed.
std::optional<Hash> hashPassword(std::string_view password, std::string_view setting);

/// Returns whether the variant, the work factor and the salt of `hash` are well-formed. It does not compute anything.
bool isValidHash(std::string_view hash);

/// Returns the work factor of `hash` if its variant, work factor and salt are well-formed, otherwise `std::nullopt`.
std::optional<int> getWorkFactor(std::string_view hash);

/// Returns whether `password` matches `hash`, comparing in constant time, or `std::nullopt` if `hash` is malformed.
std::optional<bool> checkPassword(std::string_view password, std::string_view hash);

}

#endif
