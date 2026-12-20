#pragma once

#include <Core/Defines.h>
#include <IO/WriteBuffer.h>
#include <base/itoa.h>


template <typename T> constexpr size_t max_int_width = 20;
template <> inline constexpr size_t max_int_width<UInt8> = 4;    /// 255, and `itoa` stores four bytes
template <> inline constexpr size_t max_int_width<Int8> = 5;     /// -128, and `itoa` stores four bytes after the sign
template <> inline constexpr size_t max_int_width<UInt16> = 5;   /// 65535
template <> inline constexpr size_t max_int_width<Int16> = 6;    /// -32768
template <> inline constexpr size_t max_int_width<UInt32> = 10;  /// 4294967295
template <> inline constexpr size_t max_int_width<Int32> = 11;   /// -2147483648
template <> inline constexpr size_t max_int_width<UInt64> = 20;  /// 18446744073709551615
template <> inline constexpr size_t max_int_width<Int64> = 20;   /// -9223372036854775808
template <> inline constexpr size_t max_int_width<UInt128> = 39; /// 340282366920938463463374607431768211455
template <> inline constexpr size_t max_int_width<Int128> = 40;  /// -170141183460469231731687303715884105728
template <> inline constexpr size_t max_int_width<UInt256> = 78; /// 115792089237316195423570985008687907853269984665640564039457584007913129639935
template <> inline constexpr size_t max_int_width<Int256> = 78;  /// -57896044618658097711785492504343953926634992332820282019728792003956564819968
template <> inline constexpr size_t max_int_width<UInt512> = 155; /// 13407807929942597099574024998205846127479365820592393377723561443721764030073546976801874298166903427690031858186486050853753882811946569946433649006084095
template <> inline constexpr size_t max_int_width<Int512> = 155;  /// -6703903964971298549787012499102923063739682910296196688861780721860882015036773488400937149083451713845015929093243025426876941405973284973216824503042048


namespace DB
{

/// Integers of up to 128 bits are passed by value, in registers. The 256- and 512-bit ones are passed by reference: by
/// value, they are copied to the stack at every call, and `itoa` takes them by reference anyway.
template <typename T>
using IntTextArgument = std::conditional_t<(sizeof(T) > 16), const T &, T>;

namespace detail
{
    template <typename T>
    void NO_INLINE writeUIntTextFallback(IntTextArgument<T> x, WriteBuffer & buf)
    {
        char tmp[max_int_width<T>];
        char * end = itoa(x, tmp);
        buf.write(tmp, end - tmp);
    }

    template <typename T>
    void writeIntTextImpl(IntTextArgument<T> x, WriteBuffer & buf)
    {
        if (likely(reinterpret_cast<uintptr_t>(buf.position()) + max_int_width<T> < reinterpret_cast<uintptr_t>(buf.buffer().end())))
            buf.position() = itoa(x, buf.position());
        else
            writeUIntTextFallback<T>(x, buf);
    }
}

template <typename T>
requires (sizeof(T) <= 16)
void writeIntText(T x, WriteBuffer & buf)
{
    detail::writeIntTextImpl<T>(x, buf);
}

template <typename T>
requires (sizeof(T) > 16)
void writeIntText(const T & x, WriteBuffer & buf)
{
    detail::writeIntTextImpl<T>(x, buf);
}

}
