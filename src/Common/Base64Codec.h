#pragma once

#include <base/types.h>

#include <cstddef>
#include <optional>

namespace DB::Base64
{

enum class Variant : UInt8
{
    /// RFC 4648 section 4 alphabet with `+` and `/`. Encoding pads with `=`, decoding requires a complete padded final chunk.
    Normal,
    /// RFC 4648 section 5 alphabet with `-` and `_`. Encoding omits padding, decoding accepts both alphabets and optional padding.
    URL,
};

constexpr size_t encodedSize(size_t size, Variant variant)
{
    if (variant == Variant::Normal)
        return (size + 2) / 3 * 4;
    return size / 3 * 4 + (size % 3 == 0 ? 0 : size % 3 + 1);
}

/// Upper bound of the decoded size of `size` input characters.
constexpr size_t maxDecodedSize(size_t size)
{
    return size / 4 * 3 + 2;
}

/// Writes exactly `encodedSize(size, variant)` characters to `dst` and returns that number.
size_t encode(const char * src, size_t size, char * dst, Variant variant);

/// Decodes `src` into `dst`, which must have room for `maxDecodedSize(size)` bytes, and returns the number of bytes written,
/// or `std::nullopt` if `src` is not valid base64. Spaces, tabs, line feeds, form feeds and carriage returns are ignored
/// anywhere in the input. Non-zero leftover bits of the final chunk are dropped.
std::optional<size_t> decode(const char * src, size_t size, char * dst, Variant variant);

/// Encodes the rows of a `String` column, given its `offsets` (with `offsets[-1] == 0`), or of a `FixedString(n)` column
/// if `offsets` is null, into `dst`, and writes the offsets of the results to `dst_offsets`. `dst` must have room for the
/// encoded rows. Reads up to 63 bytes after the last row and writes up to 63 bytes after the last result, which the
/// padding of `PaddedPODArray` allows.
void encodeRows(const char * chars, const UInt64 * offsets, size_t n, size_t count, char * dst, UInt64 * dst_offsets, Variant variant);

/// Decodes rows like `encodeRows` encodes them, into `dst`, which must have room for `maxDecodedSize` of every row.
/// Returns the number of the first row that is not valid base64, or `count`. With `empty_on_invalid` such a row is
/// decoded as an empty string instead.
size_t decodeRows(const char * chars, const UInt64 * offsets, size_t n, size_t count, char * dst, UInt64 * dst_offsets, Variant variant, bool empty_on_invalid);

}
