#pragma once

#include <cstddef>
#include <cstring>
#include <string>
#include <string_view>

#include <base/types.h>
#include <Common/CacheLine.h>

namespace CityHash_v1_0_2 { struct uint128; }

namespace wide
{
    template <size_t Bits, typename Signed>
    class integer;
}


/// Dispatching functions for hex encoding/decoding with multiarch support (implemented in Hex.cpp).
namespace DB
{

/// Encode an integer of num_bytes (8, 16, or 32) stored at `value` in native byte order to hex.
void encodeHexIntUpper(uint8_t * dst, const void * value, size_t num_bytes);
void encodeHexIntLower(uint8_t * dst, const void * value, size_t num_bytes);

/// Encode/decode a byte string to/from hex.
void encodeHexStringUpper(uint8_t * dst, const uint8_t * src, size_t size);
void encodeHexStringLower(uint8_t * dst, const uint8_t * src, size_t size);
void decodeHexString(uint8_t * dst, const uint8_t * src, size_t size);

/// Batch-decode multiple hex strings with a single arch dispatch.
void decodeHexStrings(
    uint8_t * dst,
    const uint8_t * src,
    const UInt64 * src_offsets,
    UInt64 * dst_offsets,
    size_t row_count);

/// Encode the in-memory representation of `CityHash_v1_0_2::uint128` (`low64` followed by `high64`,
/// each in native byte order) to 32 hex chars: `high64` first, then `low64`. On big-endian hosts
/// the scalar implementation reads both halves as native integers, which matches that layout.
void encodeHex16LEUpper(uint8_t * dst, const uint8_t * src);
void encodeHex16LELower(uint8_t * dst, const uint8_t * src);

}


namespace impl
{
    /// Maps 0..15 to 0..9A..F or 0..9a..f correspondingly.
    constexpr inline std::string_view hex_digit_to_char_uppercase_table = "0123456789ABCDEF";
    constexpr inline std::string_view hex_digit_to_char_lowercase_table = "0123456789abcdef";

    /// Maps 0..255 to 00..FF or 00..ff correspondingly.
    /// Cache-line aligned: an entry crossing a cache line costs a split load per access.
    alignas(DB::CH_CACHE_LINE_SIZE) constexpr inline char hex_byte_to_char_uppercase_table[] = //
        "000102030405060708090A0B0C0D0E0F"
        "101112131415161718191A1B1C1D1E1F"
        "202122232425262728292A2B2C2D2E2F"
        "303132333435363738393A3B3C3D3E3F"
        "404142434445464748494A4B4C4D4E4F"
        "505152535455565758595A5B5C5D5E5F"
        "606162636465666768696A6B6C6D6E6F"
        "707172737475767778797A7B7C7D7E7F"
        "808182838485868788898A8B8C8D8E8F"
        "909192939495969798999A9B9C9D9E9F"
        "A0A1A2A3A4A5A6A7A8A9AAABACADAEAF"
        "B0B1B2B3B4B5B6B7B8B9BABBBCBDBEBF"
        "C0C1C2C3C4C5C6C7C8C9CACBCCCDCECF"
        "D0D1D2D3D4D5D6D7D8D9DADBDCDDDEDF"
        "E0E1E2E3E4E5E6E7E8E9EAEBECEDEEEF"
        "F0F1F2F3F4F5F6F7F8F9FAFBFCFDFEFF";

    alignas(DB::CH_CACHE_LINE_SIZE) constexpr inline char hex_byte_to_char_lowercase_table[] = //
        "000102030405060708090a0b0c0d0e0f"
        "101112131415161718191a1b1c1d1e1f"
        "202122232425262728292a2b2c2d2e2f"
        "303132333435363738393a3b3c3d3e3f"
        "404142434445464748494a4b4c4d4e4f"
        "505152535455565758595a5b5c5d5e5f"
        "606162636465666768696a6b6c6d6e6f"
        "707172737475767778797a7b7c7d7e7f"
        "808182838485868788898a8b8c8d8e8f"
        "909192939495969798999a9b9c9d9e9f"
        "a0a1a2a3a4a5a6a7a8a9aaabacadaeaf"
        "b0b1b2b3b4b5b6b7b8b9babbbcbdbebf"
        "c0c1c2c3c4c5c6c7c8c9cacbcccdcecf"
        "d0d1d2d3d4d5d6d7d8d9dadbdcdddedf"
        "e0e1e2e3e4e5e6e7e8e9eaebecedeeef"
        "f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff";

    /// Maps 0..255 to 00000000..11111111 correspondingly.
    alignas(DB::CH_CACHE_LINE_SIZE) constexpr inline char bin_byte_to_char_table[] = //
        "0000000000000001000000100000001100000100000001010000011000000111"
        "0000100000001001000010100000101100001100000011010000111000001111"
        "0001000000010001000100100001001100010100000101010001011000010111"
        "0001100000011001000110100001101100011100000111010001111000011111"
        "0010000000100001001000100010001100100100001001010010011000100111"
        "0010100000101001001010100010101100101100001011010010111000101111"
        "0011000000110001001100100011001100110100001101010011011000110111"
        "0011100000111001001110100011101100111100001111010011111000111111"
        "0100000001000001010000100100001101000100010001010100011001000111"
        "0100100001001001010010100100101101001100010011010100111001001111"
        "0101000001010001010100100101001101010100010101010101011001010111"
        "0101100001011001010110100101101101011100010111010101111001011111"
        "0110000001100001011000100110001101100100011001010110011001100111"
        "0110100001101001011010100110101101101100011011010110111001101111"
        "0111000001110001011100100111001101110100011101010111011001110111"
        "0111100001111001011110100111101101111100011111010111111001111111"
        "1000000010000001100000101000001110000100100001011000011010000111"
        "1000100010001001100010101000101110001100100011011000111010001111"
        "1001000010010001100100101001001110010100100101011001011010010111"
        "1001100010011001100110101001101110011100100111011001111010011111"
        "1010000010100001101000101010001110100100101001011010011010100111"
        "1010100010101001101010101010101110101100101011011010111010101111"
        "1011000010110001101100101011001110110100101101011011011010110111"
        "1011100010111001101110101011101110111100101111011011111010111111"
        "1100000011000001110000101100001111000100110001011100011011000111"
        "1100100011001001110010101100101111001100110011011100111011001111"
        "1101000011010001110100101101001111010100110101011101011011010111"
        "1101100011011001110110101101101111011100110111011101111011011111"
        "1110000011100001111000101110001111100100111001011110011011100111"
        "1110100011101001111010101110101111101100111011011110111011101111"
        "1111000011110001111100101111001111110100111101011111011011110111"
        "1111100011111001111110101111101111111100111111011111111011111111";

    /// Maps 0..9, A..F, a..f to 0..15. Other chars are mapped to implementation specific value.
    constexpr inline std::string_view hex_char_to_digit_table
        = {"\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"
        "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"
        "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"
        "\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\xff\xff\xff\xff\xff\xff" //0-9
        "\xff\x0a\x0b\x0c\x0d\x0e\x0f\xff\xff\xff\xff\xff\xff\xff\xff\xff" //A-Z
        "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"
        "\xff\x0a\x0b\x0c\x0d\x0e\x0f\xff\xff\xff\xff\xff\xff\xff\xff\xff" //a-z
        "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"
        "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"
        "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"
        "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"
        "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"
        "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"
        "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"
        "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff"
        "\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff",
        256};

    /// Converts a hex digit '0'..'f' or '0'..'F' to its value 0..15.
    constexpr UInt8 unhexDigit(char c)
    {
        return hex_char_to_digit_table[static_cast<UInt8>(c)];
    }

    /// Converts an unsigned integer in the native endian to hexadecimal representation and back. Used as a base class for HexConversion<T>.
    template <typename TUInt, typename = void>
    struct HexConversionUInt
    {
        static const constexpr size_t num_hex_digits = sizeof(TUInt) * 2;

        template <bool Upper>
        static void hex(TUInt uint_, char * out)
        {
            constexpr auto num_bytes = sizeof(TUInt);
            auto * dst = reinterpret_cast<uint8_t *>(out);

            if constexpr (num_bytes <= 4)
            {
                const auto & table = Upper ? hex_byte_to_char_uppercase_table : hex_byte_to_char_lowercase_table;
                for (int i = static_cast<int>(num_bytes) - 1; i >= 0; --i)
                {
                    UInt8 byte = static_cast<UInt8>(uint_ >> (i * 8));
                    memcpy(dst, &table[static_cast<size_t>(byte) * 2], 2);
                    dst += 2;
                }
            }
            else if constexpr (num_bytes == 8 || num_bytes == 16 || num_bytes == 32)
            {
                if constexpr (Upper)
                    DB::encodeHexIntUpper(dst, &uint_, num_bytes);
                else
                    DB::encodeHexIntLower(dst, &uint_, num_bytes);
            }
            else
            {
                const auto & table = Upper ? hex_byte_to_char_uppercase_table : hex_byte_to_char_lowercase_table;
                for (int i = static_cast<int>(num_bytes) - 1; i >= 0; --i)
                {
                    UInt8 byte = static_cast<UInt8>(uint_ >> (i * 8));
                    memcpy(dst, &table[static_cast<size_t>(byte) * 2], 2);
                    dst += 2;
                }
            }
        }

        /// Note: unlike the SQL `unhex` function, this decoder is deliberately kept scalar and lookup-based.
        /// Its callers (`TracingContext::parseTraceparentHeader`, `FileCacheKey::fromKeyString`, `unhexChecksum`, ...)
        /// parse externally supplied strings of an exact length and validate nothing but that length, so the result
        /// for a non-hex character must stay deterministic and identical on every architecture: an invalid character
        /// contributes `0xff` from `unhexDigit`, exactly as it always did.
        static constexpr TUInt unhex(const char * data)
        {
            constexpr auto num_bytes = sizeof(TUInt);
            TUInt res{};
            if constexpr (num_bytes <= 8 || (num_bytes % 8) != 0)
            {
                for (size_t i = 0; i < num_bytes * 2; ++i, ++data)
                {
                    res = static_cast<TUInt>(res << 4);
                    res = static_cast<TUInt>(res + unhexDigit(*data));
                }
            }
            else
            {
                for (size_t i = 0; i < num_bytes / 8; ++i, data += 16)
                {
                    res <<= 64;
                    res += HexConversionUInt<UInt64>::unhex(data);
                }
            }
            return res;
        }
    };

    /// Helper template class to convert a value of any supported type to hexadecimal representation and back.
    template <typename T>
    struct HexConversion;

    template <typename TUInt>
    requires(std::is_integral_v<TUInt>)
    struct HexConversion<TUInt> : public HexConversionUInt<TUInt> {};

    template <size_t Bits, typename Signed>
    struct HexConversion<wide::integer<Bits, Signed>> : public HexConversionUInt<wide::integer<Bits, Signed>> {};

    template <typename CityHashUInt128> /// Partial specialization here allows not to include <city.h> in this header.
    requires(std::is_same_v<CityHashUInt128, typename CityHash_v1_0_2::uint128>)
    struct HexConversion<CityHashUInt128>
    {
        static const constexpr size_t num_hex_digits = 32;

        template <bool Upper>
        static void hex(const CityHashUInt128 & uint_, char * out)
        {
            static_assert(sizeof(CityHashUInt128) == 16);
            static_assert(offsetof(CityHashUInt128, low64) == 0 && offsetof(CityHashUInt128, high64) == 8);
            auto * dst = reinterpret_cast<uint8_t *>(out);
            const auto * input = reinterpret_cast<const uint8_t *>(&uint_);
            if constexpr (Upper)
                DB::encodeHex16LEUpper(dst, input);
            else
                DB::encodeHex16LELower(dst, input);
        }

        static CityHashUInt128 unhex(const char * data)
        {
            CityHashUInt128 res;
            res.high64 = HexConversion<UInt64>::unhex(data);
            res.low64 = HexConversion<UInt64>::unhex(data + 16);
            return res;
        }
    };
}

/// Produces a hexadecimal representation of an integer value with leading zeros (for checksums).
/// The function supports native integer types, wide::integer, CityHash_v1_0_2::uint128.
/// It can be used with signed types as well, however they are written as corresponding unsigned numbers
/// using two's complement (i.e. for example "-1" is written as "0xFF", not as "-0x01").
template <typename T>
void writeHexUIntUppercase(const T & value, char * out)
{
    impl::HexConversion<T>::template hex<true>(value, out);
}

template <typename T>
void writeHexUIntLowercase(const T & value, char * out)
{
    impl::HexConversion<T>::template hex<false>(value, out);
}

template <typename T>
std::string getHexUIntUppercase(const T & value)
{
    std::string res(impl::HexConversion<T>::num_hex_digits, '\0');
    writeHexUIntUppercase(value, res.data());
    return res;
}

template <typename T>
std::string getHexUIntLowercase(const T & value)
{
    std::string res(impl::HexConversion<T>::num_hex_digits, '\0');
    writeHexUIntLowercase(value, res.data());
    return res;
}

constexpr char hexDigitUppercase(unsigned char c)
{
    return impl::hex_digit_to_char_uppercase_table[c];
}

constexpr char hexDigitLowercase(unsigned char c)
{
    return impl::hex_digit_to_char_lowercase_table[c];
}

inline void writeHexByteUppercase(UInt8 byte, void * out)
{
    memcpy(out, &impl::hex_byte_to_char_uppercase_table[static_cast<size_t>(byte) * 2], 2);
}

inline void writeHexByteLowercase(UInt8 byte, void * out)
{
    memcpy(out, &impl::hex_byte_to_char_lowercase_table[static_cast<size_t>(byte) * 2], 2);
}

/// Converts a hex representation with leading zeros back to an integer value.
/// The function supports native integer types, wide::integer, CityHash_v1_0_2::uint128.
template <typename T>
constexpr T unhexUInt(const char * data)
{
    return impl::HexConversion<T>::unhex(data);
}

/// Converts a hexadecimal digit '0'..'f' or '0'..'F' to UInt8.
constexpr UInt8 unhex(char c)
{
    return impl::unhexDigit(c);
}

/// Converts two hexadecimal digits to UInt8.
constexpr UInt8 unhex2(const char * data)
{
    return static_cast<UInt8>((impl::unhexDigit(data[0]) << 4) | impl::unhexDigit(data[1]));
}

/// Converts four hexadecimal digits to UInt16.
constexpr UInt16 unhex4(const char * data)
{
    return static_cast<UInt16>(
        (static_cast<UInt16>(impl::unhexDigit(data[0])) << 12)
      | (static_cast<UInt16>(impl::unhexDigit(data[1])) << 8)
      | (static_cast<UInt16>(impl::unhexDigit(data[2])) << 4)
      | impl::unhexDigit(data[3]));
}

/// Produces a binary representation of a single byte.
inline void writeBinByte(UInt8 byte, void * out)
{
    memcpy(out, &impl::bin_byte_to_char_table[static_cast<size_t>(byte) * 8], 8);
}

/// Converts byte array to a hex string. Useful for debug logging.
inline std::string hexString(const void * data, size_t size)
{
    std::string s(size * 2, '\0');
    DB::encodeHexStringLower(reinterpret_cast<uint8_t *>(s.data()), reinterpret_cast<const uint8_t *>(data), size);
    return s;
}

/// Similar to the one above, but writes into the supplied output.
template <bool Lower>
inline void hexString(UInt8 * output, const void * data, size_t size)
{
    auto * dst = reinterpret_cast<uint8_t *>(output);
    const auto * src = reinterpret_cast<const uint8_t *>(data);
    if constexpr (Lower)
        DB::encodeHexStringLower(dst, src, size);
    else
        DB::encodeHexStringUpper(dst, src, size);
}

/// Converts an even sized hex string into binary representation.
inline void unHexString(UInt8 * output, const UInt8 * input, size_t raw_size)
{
    DB::decodeHexString(reinterpret_cast<uint8_t *>(output), reinterpret_cast<const uint8_t *>(input), raw_size);
}

/// Converts a hex string into binary representation, appending the bytes to `output`.
/// Returns false if `hex` has an odd length or a character other than [0-9a-fA-F],
/// which is the input that `boost::algorithm::unhex` rejects. `output` is unspecified then.
template <typename Container>
bool tryUnhexString(std::string_view hex, Container & output)
{
    auto is_hex_digit = [](char c) { return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F'); };
    if (hex.size() % 2 != 0)
        return false;
    for (size_t i = 0; i < hex.size(); i += 2)
    {
        if (!is_hex_digit(hex[i]) || !is_hex_digit(hex[i + 1]))
            return false;
        output.push_back(static_cast<typename Container::value_type>(unhex2(&hex[i])));
    }
    return true;
}
