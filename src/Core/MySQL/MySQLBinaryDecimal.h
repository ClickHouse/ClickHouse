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

/// Returns the value multiplied by 10^scale: the representation of a `Decimal` in ClickHouse.
/// `T` has to be wide enough for `precision` decimal digits. `data` must have `getBinaryDecimalSize` bytes.
template <typename T>
T readBinaryDecimal(std::string_view data, UInt32 precision, UInt32 scale)
{
    if (scale > precision || precision > 65 || data.size() != getBinaryDecimalSize(precision, scale) || data.empty())
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "Invalid value of DECIMAL({}, {}) in the binary form: {} bytes", precision, scale, data.size());

    /// The sign is in the highest bit of the first byte: it is set for the non-negative values.
    const bool negative = !(static_cast<UInt8>(data[0]) & 0x80);
    const UInt8 mask = negative ? 0xFF : 0;

    size_t pos = 0;
    auto read_group = [&](size_t bytes) -> UInt32
    {
        UInt32 group = 0;
        for (size_t i = 0; i < bytes; ++i)
        {
            UInt8 byte = static_cast<UInt8>(data[pos]) ^ mask;
            if (pos == 0)
                byte ^= 0x80;
            group = (group << 8) | byte;
            ++pos;
        }
        return group;
    };

    static constexpr UInt32 powers_of_ten[] = {1, 10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000, 1000000000};

    const size_t integer_digits = precision - scale;
    T res = 0;

    if (const size_t digits = integer_digits % 9)
        res = static_cast<T>(read_group(getBinaryDecimalBytesForDigits(digits)));
    for (size_t i = 0; i < integer_digits / 9; ++i)
        res = res * static_cast<T>(powers_of_ten[9]) + static_cast<T>(read_group(4));
    for (size_t i = 0; i < scale / 9; ++i)
        res = res * static_cast<T>(powers_of_ten[9]) + static_cast<T>(read_group(4));
    if (const size_t digits = scale % 9)
        res = res * static_cast<T>(powers_of_ten[digits]) + static_cast<T>(read_group(getBinaryDecimalBytesForDigits(digits)));

    return negative ? -res : res;
}

}

}
