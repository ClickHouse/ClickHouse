#pragma once

#include <base/types.h>

#include <array>
#include <cstddef>


namespace DB
{

/// Universally Unique Lexicographically Sortable Identifier, https://github.com/ulid/spec
///
/// 128 bits: a 48-bit big-endian Unix timestamp in milliseconds, then 80 random bits.
/// The text form is 26 characters of Crockford's base32, the most significant first.
namespace ULID
{

inline constexpr size_t TEXT_LENGTH = 26;
inline constexpr size_t BINARY_LENGTH = 16;

using Binary = std::array<UInt8, BINARY_LENGTH>;

/// Writes `TEXT_LENGTH` characters in upper case.
void encode(const Binary & ulid, char * out);

/// Reads `TEXT_LENGTH` characters. Letters are case-insensitive, and `I`, `L` and `O` are read as `1`, `1` and `0`.
/// Returns false if a character is not in the alphabet, or the value does not fit into 128 bits
/// (the first character is greater than `7`).
bool decode(const char * in, Binary & ulid);

/// Generates ULIDs in increasing order: within the same millisecond, the random part of
/// the previous one is incremented instead of being generated anew, as the specification suggests.
class Generator
{
public:
    void generate(char * out);

private:
    Binary last{};
    UInt64 last_timestamp_ms = 0;
};

}

}
