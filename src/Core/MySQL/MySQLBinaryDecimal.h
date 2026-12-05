#pragma once

#include <string_view>

#include <base/types.h>
#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int MYSQL_REPLICATION_ERROR;
}

namespace MySQLReplication
{

/** The binary form of the values of `DECIMAL` of MySQL (in the binary log and inside of `JSON` values).
  *
  * The decimal digits are packed in groups of nine into four bytes in big endian, separately before and after
  * the decimal point; the digits which do not make a full group (the first ones of the integer part and the last ones
  * of the fraction) take as few bytes as needed. The highest bit of the first byte is inverted, and a negative
  * value has all its bits inverted, so that the values are ordered as strings of bytes.
  */

/// The number of bytes which is needed for the given number of decimal digits which is less than nine.
inline size_t getBinaryDecimalBytesForDigits(size_t digits)
{
    static constexpr UInt8 bytes_for_digits[] = {0, 1, 1, 2, 2, 3, 3, 4, 4, 4};
    return bytes_for_digits[digits];
}

inline size_t getBinaryDecimalSize(UInt32 precision, UInt32 scale)
{
    const size_t integer_digits = precision - scale;
    return (integer_digits / 9) * 4 + getBinaryDecimalBytesForDigits(integer_digits % 9)
        + (scale / 9) * 4 + getBinaryDecimalBytesForDigits(scale % 9);
}

/// The largest number of the digits of a column.
inline constexpr UInt32 max_binary_decimal_digits_of_column = 65;
/// The largest number of the digits which a value of the server can have: nine groups of nine digits.
/// A value inside a `JSON` value is such a value: the result of an expression or a literal, not a value of a column.
inline constexpr UInt32 max_binary_decimal_digits = 81;

inline constexpr UInt32 binary_decimal_powers_of_ten[] = {1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000, 1000000000};

/// Calls `on_group(group, digits, is_fraction)` for every group of up to nine digits of the value, from the most
/// significant one: the groups of the integer part (`precision - scale` digits), then the ones of the fraction.
/// Returns whether the value is negative. `data` must have `getBinaryDecimalSize` bytes.
template <typename OnGroup>
bool readBinaryDecimalGroups(std::string_view data, UInt32 precision, UInt32 scale, UInt32 max_precision, OnGroup && on_group)
{
    if (scale > precision || precision > max_precision || data.size() != getBinaryDecimalSize(precision, scale) || data.empty())
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "Invalid value of DECIMAL({}, {}) in the binary form: {} bytes", precision, scale, data.size());

    /// The sign is in the highest bit of the first byte: it is set for the non-negative values.
    const bool negative = !(static_cast<UInt8>(data[0]) & 0x80);
    const UInt8 mask = negative ? 0xFF : 0;

    /// A group of up to nine digits. The bytes can hold a larger number than the digits can make: with such groups
    /// (of a damaged value) the result would not be the number which has these digits.
    size_t pos = 0;
    auto read_group = [&](size_t digits) -> UInt32
    {
        UInt32 group = 0;
        for (size_t i = 0; i < getBinaryDecimalBytesForDigits(digits); ++i)
        {
            UInt8 byte = static_cast<UInt8>(data[pos]) ^ mask;
            if (pos == 0)
                byte ^= 0x80;
            group = (group << 8) | byte;
            ++pos;
        }
        if (group >= binary_decimal_powers_of_ten[digits])
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "Invalid value of DECIMAL({}, {}) in the binary form: a group of {} digits is {}", precision, scale, digits, group);
        return group;
    };

    const size_t integer_digits = precision - scale;

    if (const size_t digits = integer_digits % 9)
        on_group(read_group(digits), digits, false);
    for (size_t i = 0; i < integer_digits / 9; ++i)
        on_group(read_group(9), size_t(9), false);
    for (size_t i = 0; i < scale / 9; ++i)
        on_group(read_group(9), size_t(9), true);
    if (const size_t digits = scale % 9)
        on_group(read_group(digits), digits, true);

    return negative;
}

/// Returns the value of a column multiplied by 10^scale: the representation of a `Decimal` in ClickHouse.
/// `T` has to be wide enough for `precision` decimal digits. `data` must have `getBinaryDecimalSize` bytes.
template <typename T>
T readBinaryDecimal(std::string_view data, UInt32 precision, UInt32 scale)
{
    T res = 0;
    const bool negative = readBinaryDecimalGroups(data, precision, scale, max_binary_decimal_digits_of_column,
        [&](UInt32 group, size_t digits, bool)
        {
            res = res * static_cast<T>(binary_decimal_powers_of_ten[digits]) + static_cast<T>(group);
        });

    return negative ? -res : res;
}

}

}
