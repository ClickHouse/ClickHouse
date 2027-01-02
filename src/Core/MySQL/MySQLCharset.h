#pragma once

#include <memory>
#include <string_view>

#include <base/types.h>


namespace DB::MySQLReplication
{

/** Converts strings from a character set of MySQL to UTF-8.
  *
  * The strings in ClickHouse are in UTF-8. The value of a column of another character set is taken from MySQL
  * as it is kept there, in the bytes of the character set (from the binary log, and from a query which reads
  * the table), and is converted here: so a value is the same whichever way it has come.
  *
  * - The single-byte character sets are converted by the tables of the servers themselves (`MySQLCharsetTables.h`):
  *   the result is what a server sends to a client which reads in `utf8mb4`.
  * - So are the fixed-width Unicode character sets. A unit of `ucs2` is a character by itself, also when it is
  *   a surrogate (it is written in three bytes, and two surrogates are not one character); MariaDB keeps
  *   such characters in `utf32` too.
  * - The multi-byte character sets are converted by the ICU library, if ClickHouse is built with it. Its tables
  *   are not the ones of the servers for the characters outside of the standards (the areas of the vendors and
  *   of the users): for them the result can be another character than the one which a server sends.
  *
  * A byte or a character for which there is no character in Unicode is a question mark, as a server shows it;
  * the conversion tells about it, because such a value is not kept exactly.
  *
  * A value which a server does not keep (a surrogate without its pair in `utf16`, a number which is not
  * a character in `utf32`, a sequence of bytes which is not a character of a multi-byte character set)
  * is a damaged value: an exception.
  */
class CharsetConverter
{
public:
    /// The strings in this character set are UTF-8 as they are: `utf8mb4`, `utf8mb3`.
    /// The same is assumed of `binary`: such strings are not text.
    static bool isCompatibleWithUTF8(std::string_view charset);

    /// Throws an exception if the conversion from the character set is not possible.
    explicit CharsetConverter(const String & charset_);
    ~CharsetConverter();

    /// Appends the string to `to`. Throws an exception if the string is not a valid one in the character set.
    /// Returns false if the result is not exact: a character which Unicode does not have is written as a question mark.
    [[nodiscard]] bool convert(std::string_view from, String & to);

    /// The same for a value of a key, which identifies a row. Returns false also if the result does not identify
    /// the string: when another string of the character set has the same result (`armscii8` has the character `(`
    /// both in `0x28` and in `0xA5`). Of the strings with the same result, the one which is converted back from it
    /// is exact.
    [[nodiscard]] bool convertKey(std::string_view from, String & to);

    /// The same for a text which a server does not check: the text of a statement, which is in the character set
    /// of its client and can have any bytes inside its strings. What is not valid is replaced by the replacement
    /// character. Returns false if something was replaced: the text is not exactly what it was.
    [[nodiscard]] bool convertReplacingInvalid(std::string_view from, String & to);

    [[nodiscard]] const String & getCharset() const { return charset; }

private:
    enum class Method : UInt8
    {
        SingleByte,
        UCS2,
        UTF16BigEndian,
        UTF16LittleEndian,
        UTF32BigEndian,
        ICU,
    };

    struct ICUConverter;

    /// Returns false if something was replaced.
    bool convertImpl(std::string_view from, String & to, bool replace_invalid, bool check_identity);

    String charset;
    Method method = Method::ICU;
    /// `SingleByte`: the character of every byte.
    const UInt16 * single_byte_table = nullptr;
    /// `SingleByte`: the byte has the same character as a byte before it, which is the one the character is converted back to.
    bool is_other_byte_of_character[256] = {};
    std::unique_ptr<ICUConverter> icu;
};

}
