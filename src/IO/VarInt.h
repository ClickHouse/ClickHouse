#pragma once

#include <base/types.h>
#include <base/defines.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>
#include <base/arithmeticOverflow.h>

#include <limits>
#include <type_traits>

namespace DB
{

/// Variable-Length Quantity (VLQ) Base-128 compression, also known as Variable Byte (VB) or Varint encoding.

[[noreturn]] void throwReadAfterEOF();

[[noreturn]] void throwVarUIntOutOfRange(UInt64 value, UInt64 max_value);

[[noreturn]] void throwVarIntOutOfRange(Int64 value, Int64 min_value, Int64 max_value);


/// The most bytes writeVarUInt emits for a UInt64: nine continuation bytes plus a final one.
constexpr size_t VAR_UINT_MAX_SIZE = 10;

inline void writeVarUInt(UInt64 x, WriteBuffer & ostr)
{
    while (x > 0x7F)
    {
        uint8_t byte = 0x80 | (x & 0x7F);

        ostr.nextIfAtEnd();
        *ostr.position() = byte;
        ++ostr.position();

        x >>= 7;
    }

    uint8_t final_byte = static_cast<uint8_t>(x);

    ostr.nextIfAtEnd();
    *ostr.position() = final_byte;
    ++ostr.position();
}

inline char * writeVarUInt(UInt64 x, char * ostr)
{
    while (x > 0x7F)
    {
        uint8_t byte = 0x80 | (x & 0x7F);

        *ostr = byte;
        ++ostr;

        x >>= 7;
    }

    uint8_t final_byte = static_cast<uint8_t>(x);

    *ostr = final_byte;
    ++ostr;

    return ostr;
}

inline UInt64 encodeZigZag(Int64 value)
{
    return (static_cast<UInt64>(value) << 1) ^ static_cast<UInt64>(value >> 63);
}

template <typename OutBuf>
inline void writeVarInt(Int64 x, OutBuf & ostr)
{
    writeVarUInt(encodeZigZag(x), ostr);
}

inline char * writeVarInt(Int64 x, char * ostr)
{
    return writeVarUInt(encodeZigZag(x), ostr);
}

namespace varint_impl
{

template <bool check_eof>
inline void ALWAYS_INLINE readVarUInt(UInt64 & x, ReadBuffer & istr)
{
    x = 0;
    /// The compiler may merge the two exits into one data-dependent exit, leaving only a maximum trip count of 10,
    /// which is above the default limit for unrolling by the maximum trip count. `unroll(full)` needs an exact trip count.
#pragma clang loop unroll_count(10)
    for (size_t i = 0; i < 10; ++i)
    {
        if constexpr (check_eof)
            if (istr.eof()) [[unlikely]]
                throwReadAfterEOF();

        UInt64 byte = static_cast<unsigned char>(*istr.position());
        ++istr.position();
        x |= (byte & 0x7F) << (7 * i);

        if (!(byte & 0x80))
            return;
    }
}

template <bool check_eof>
inline void ALWAYS_INLINE ignoreVarUInt(ReadBuffer & istr)
{
#pragma clang loop unroll_count(10)
    for (size_t i = 0; i < 10; ++i)
    {
        if constexpr (check_eof)
            if (istr.eof()) [[unlikely]]
                throwReadAfterEOF();

        UInt64 byte = static_cast<unsigned char>(*istr.position());
        ++istr.position();

        if (!(byte & 0x80))
            return;
    }
}

template <typename T>
inline void ALWAYS_INLINE checkVarUIntFits(UInt64 value)
{
    static_assert(std::is_integral_v<T>);

    constexpr UInt64 max_value = static_cast<UInt64>(std::numeric_limits<T>::max());
    if (value > max_value) [[unlikely]]
    {
        throwVarUIntOutOfRange(value, max_value);
    }
}

template <typename T>
inline void ALWAYS_INLINE checkVarIntFits(Int64 value)
{
    static_assert(std::is_integral_v<T> && std::is_signed_v<T>);

    constexpr Int64 min_value = static_cast<Int64>(std::numeric_limits<T>::min());
    constexpr Int64 max_value = static_cast<Int64>(std::numeric_limits<T>::max());
    if (value < min_value || value > max_value) [[unlikely]]
    {
        throwVarIntOutOfRange(value, min_value, max_value);
    }
}

}

inline void ALWAYS_INLINE readVarUInt(UInt64 & x, ReadBuffer & istr)
{
    if (istr.buffer().end() - istr.position() >= 10)
        varint_impl::readVarUInt<false>(x, istr);
    else
        varint_impl::readVarUInt<true>(x, istr);
}

/// Advances past a VarUInt without decoding it.
inline void ALWAYS_INLINE ignoreVarUInt(ReadBuffer & istr)
{
    if (istr.buffer().end() - istr.position() >= 10)
        varint_impl::ignoreVarUInt<false>(istr);
    else
        varint_impl::ignoreVarUInt<true>(istr);
}

inline const char * ALWAYS_INLINE readVarUInt(UInt64 & x, const char * istr, size_t size)
{
    const char * end = istr + size;

    x = 0;
#pragma clang loop unroll_count(10)
    for (size_t i = 0; i < 10; ++i)
    {
        if (istr == end) [[unlikely]]
            throwReadAfterEOF();

        UInt64 byte = static_cast<unsigned char>(*istr);
        ++istr;
        x |= (byte & 0x7F) << (7 * i);

        if (!(byte & 0x80))
            return istr;
    }

    return istr;
}

NO_SANITIZE_UNSIGNED_OVERFLOW
inline Int64 decodeZigZag(UInt64 n)
{
    return static_cast<Int64>((n >> 1) ^ -(n & 1));
}

inline UInt32 encodeZigZag32(Int32 value)
{
    return (static_cast<UInt32>(value) << 1) ^ static_cast<UInt32>(value >> 31);
}

inline Int32 decodeZigZag32(UInt32 n)
{
    return static_cast<Int32>((n >> 1) ^ common::negateIgnoreOverflow(n & 1));
}

template <typename InBuf>
inline void ALWAYS_INLINE readVarInt(Int64 & x, InBuf & istr)
{
    readVarUInt(*reinterpret_cast<UInt64*>(&x), istr);
    x = decodeZigZag(static_cast<UInt64>(x));
}

inline const char * ALWAYS_INLINE readVarInt(Int64 & x, const char * istr, size_t size)
{
    const char * res = readVarUInt(*reinterpret_cast<UInt64*>(&x), istr, size);
    x = decodeZigZag(static_cast<UInt64>(x));
    return res;
}

inline void ALWAYS_INLINE readVarUInt(UInt32 & x, ReadBuffer & istr)
{
    UInt64 tmp = 0;
    readVarUInt(tmp, istr);
    varint_impl::checkVarUIntFits<UInt32>(tmp);
    x = static_cast<UInt32>(tmp);
}

inline void ALWAYS_INLINE readVarInt(Int32 & x, ReadBuffer & istr)
{
    Int64 tmp = 0;
    readVarInt(tmp, istr);
    varint_impl::checkVarIntFits<Int32>(tmp);
    x = static_cast<Int32>(tmp);
}

inline void ALWAYS_INLINE readVarUInt(UInt16 & x, ReadBuffer & istr)
{
    UInt64 tmp = 0;
    readVarUInt(tmp, istr);
    varint_impl::checkVarUIntFits<UInt16>(tmp);
    x = static_cast<UInt16>(tmp);
}

inline void ALWAYS_INLINE readVarInt(Int16 & x, ReadBuffer & istr)
{
    Int64 tmp = 0;
    readVarInt(tmp, istr);
    varint_impl::checkVarIntFits<Int16>(tmp);
    x = static_cast<Int16>(tmp);
}

/// Only unsigned integral targets (including `bool`) are accepted, so a read through this template is always range-checked.
/// Signed values are written with `writeVarInt` and must be read with `readVarInt`.
template <typename T>
requires(std::is_integral_v<T> && std::is_unsigned_v<T> && !std::is_same_v<T, UInt64>)
inline void ALWAYS_INLINE readVarUInt(T & x, ReadBuffer & istr)
{
    UInt64 tmp = 0;
    readVarUInt(tmp, istr);
    varint_impl::checkVarUIntFits<T>(tmp);
    x = static_cast<T>(tmp);
}

inline size_t getLengthOfVarUInt(UInt64 x)
{
    return x < (1ULL << 7) ? 1
        : (x < (1ULL << 14) ? 2
        : (x < (1ULL << 21) ? 3
        : (x < (1ULL << 28) ? 4
        : (x < (1ULL << 35) ? 5
        : (x < (1ULL << 42) ? 6
        : (x < (1ULL << 49) ? 7
        : (x < (1ULL << 56) ? 8
        : (x < (1ULL << 63) ? 9
        : 10))))))));
}


inline size_t getLengthOfVarInt(Int64 x)
{
    return getLengthOfVarUInt(encodeZigZag(x));
}

}
