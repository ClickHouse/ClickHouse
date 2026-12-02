#pragma once

#include <memory>
#include <string_view>

#include <base/types.h>


namespace DB::MySQLReplication
{

/** Converts strings from a character set of MySQL to UTF-8.
  *
  * The binary log has the values of the character columns in the character sets of the columns,
  * while a query returns them in the character set of the connection. The strings in ClickHouse are in UTF-8,
  * so the values from the binary log are converted.
  *
  * The character sets which are subsets of UTF-8 need no conversion. `latin1` (which in MySQL is the Windows code page
  * 1252) and the fixed-width Unicode character sets are converted here; the others are converted by the ICU library,
  * if ClickHouse is built with it.
  */
class CharsetConverter
{
public:
    /// The strings in this character set are valid UTF-8 as they are: `utf8mb4`, `utf8mb3`, `ascii`.
    /// The same is assumed of `binary`: such strings are not text.
    static bool isCompatibleWithUTF8(std::string_view charset);

    /// Throws an exception if the conversion from the character set is not possible.
    explicit CharsetConverter(const String & charset_);
    ~CharsetConverter();

    /// Appends the string to `to`. The bytes which are not valid in the character set are replaced.
    void convert(std::string_view from, String & to);

    [[nodiscard]] const String & getCharset() const { return charset; }

private:
    enum class Method : UInt8
    {
        Latin1,
        UTF16BigEndian,
        UTF16LittleEndian,
        UTF32BigEndian,
        ICU,
    };

    struct ICUConverter;

    String charset;
    Method method = Method::ICU;
    std::unique_ptr<ICUConverter> icu;
};

}
