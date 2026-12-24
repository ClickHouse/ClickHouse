#pragma once

#include <base/types.h>

#include <string_view>

/** Encoding of the values of the Oracle data types, as they are sent in the rows of a result
  * and in the bind variables of a statement.
  */
namespace DB::Oracle
{

/** A value of the `NUMBER` type: a decimal floating point number with up to 40 significant digits.
  *
  * On the wire it is an exponent byte followed by the digits in base 100. For a positive number the exponent
  * byte is `193 + e` and every digit is stored as `digit + 1`, so that the value is
  * `d[0] * 100^e + d[1] * 100^(e - 1) + ...`. For a negative number the exponent byte is inverted, every digit
  * is stored as `101 - digit`, and the byte 102 is appended if there are fewer than 20 digits - this makes the
  * encoded numbers comparable as byte strings. Zero is the single byte 0x80.
  */
struct DecodedNumber
{
    static constexpr size_t MAX_DIGITS = 40;

    bool negative = false;
    bool infinite = false;

    /// Decimal digits without leading and trailing zeros, the most significant one first.
    /// The number is zero if there are no digits.
    UInt8 digits[MAX_DIGITS] = {};
    size_t num_digits = 0;

    /// The power of ten of the last digit: the value is `digits * 10^exponent`.
    Int32 exponent = 0;
};

DecodedNumber decodeNumber(std::string_view bytes);

constexpr size_t NUMBER_MAX_ENCODED_SIZE = 22;

/// Encodes a number given as decimal digits (the most significant one first, zeros at either side are
/// allowed) multiplied by `10^exponent`. Returns the number of bytes written to `out`, which must have room
/// for `NUMBER_MAX_ENCODED_SIZE` bytes. Throws if the number cannot be represented.
size_t encodeNumber(bool negative, std::string_view digits, Int32 exponent, char * out);

/// The date and time types: `DATE` (7 bytes), `TIMESTAMP` (7 or 11 bytes), `TIMESTAMP WITH TIME ZONE`
/// (13 bytes). The fields of the latter are in UTC.
struct DecodedDateTime
{
    Int32 year = 0;
    UInt8 month = 0;
    UInt8 day = 0;
    UInt8 hour = 0;
    UInt8 minute = 0;
    UInt8 second = 0;
    UInt32 nanosecond = 0;
};

DecodedDateTime decodeDateTime(std::string_view bytes);

constexpr size_t DATE_ENCODED_SIZE = 7;
constexpr size_t TIMESTAMP_ENCODED_SIZE = 11;

/// Writes 7 bytes if `with_fraction` is false and 11 bytes otherwise.
void encodeDateTime(const DecodedDateTime & value, bool with_fraction, char * out);

/// `BINARY_FLOAT` and `BINARY_DOUBLE`: IEEE 754 in big endian order, transformed so that the encoded
/// numbers are comparable as byte strings.
Float32 decodeBinaryFloat(std::string_view bytes);
Float64 decodeBinaryDouble(std::string_view bytes);
void encodeBinaryDouble(Float64 value, char * out);

/// `INTERVAL YEAR TO MONTH` as a number of months.
Int64 decodeIntervalYearToMonth(std::string_view bytes);

/// `INTERVAL DAY TO SECOND` as a number of nanoseconds. Throws if it does not fit into 64 bits.
Int64 decodeIntervalDayToSecond(std::string_view bytes);

/// The reverse. The buffers have `INTERVAL_YEAR_TO_MONTH_ENCODED_SIZE` and `INTERVAL_DAY_TO_SECOND_ENCODED_SIZE` bytes.
constexpr size_t INTERVAL_YEAR_TO_MONTH_ENCODED_SIZE = 5;
constexpr size_t INTERVAL_DAY_TO_SECOND_ENCODED_SIZE = 11;
void encodeIntervalYearToMonth(Int64 months, char * out);
void encodeIntervalDayToSecond(Int64 nanoseconds, char * out);

/// A physical `ROWID` in its usual text form of 18 characters.
String formatRowID(UInt32 object_id, UInt16 file_number, UInt32 block_number, UInt16 row_number);

/// A universal `ROWID` (`UROWID`), which is a physical or a logical one.
String formatUniversalRowID(std::string_view bytes);

/// UTF-16 in big endian order (the national character set AL16UTF16) to UTF-8. Unpaired surrogates and
/// a trailing odd byte are replaced with U+FFFD.
void appendUTF16BEAsUTF8(std::string_view bytes, String & out);

/// CESU-8 (the national character set `UTF8`) to UTF-8: a pair of surrogates becomes one character of four bytes.
/// An unpaired surrogate is replaced with U+FFFD. The other bytes are copied as they are.
void appendCESU8AsUTF8(std::string_view bytes, String & out);

}
