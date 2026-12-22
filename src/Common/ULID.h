#pragma once

#include <base/types.h>

#include <pcg_random.hpp>

#include <array>
#include <cstddef>
#include <span>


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
///
/// The clock is read once for every `clock_read_interval` ULIDs, not for each one: they take far less than
/// the 1 ms resolution of the timestamp to generate, and reading the clock would take most of the time.
///
/// Each generator draws its random parts from its own `pcg64` seeded by `randomSeed`, which mixes in OS entropy
/// where the OS provides it, as `generateUUIDv4` does: the values of one block do not reveal those of another one.
class Generator
{
public:
    Generator();

    /// Fills the output with consecutive ULIDs. Its size must be a multiple of `TEXT_LENGTH`.
    void generate(std::span<UInt8> output);

private:
    static constexpr size_t clock_read_interval = 16;

    void next(UInt64 timestamp_ms);

    pcg64 rng;
    /// The 48-bit timestamp and the high 16 bits of the random part.
    UInt64 high = 0;
    /// The low 64 bits of the random part.
    UInt64 low = 0;
    UInt64 last_timestamp_ms = 0;
};

}

}
