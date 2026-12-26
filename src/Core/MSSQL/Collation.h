#pragma once

#include <Columns/ColumnString.h>
#include <base/types.h>

#include <memory>


namespace DB::MSSQL
{

/// The collation of a character column as it is sent in the metadata of a result: five bytes.
struct Collation
{
    /// LCID in the lower 20 bits, then 8 bits of flags and 4 bits of the version.
    UInt32 info = 0;
    /// Non-zero for the legacy "SQL collations" (`SQL_Latin1_General_CP1_CI_AS` and the like).
    UInt8 sort_id = 0;

    [[nodiscard]] UInt32 getLCID() const { return info & 0xFFFFF; }
    [[nodiscard]] bool isUTF8() const { return (info & 0x04000000) != 0; }
};

constexpr UInt32 CODE_PAGE_UTF8 = 65001;

/// The Windows code page in which SQL Server stores `char`, `varchar` and `text` values of this collation.
/// Returns `CODE_PAGE_UTF8` for the UTF-8 collations of SQL Server 2019 and newer.
UInt32 getCodePage(const Collation & collation);

/// Converts strings from a Windows code page to UTF-8.
/// Not thread-safe: one instance is used by one reader.
class CodePageDecoder
{
public:
    explicit CodePageDecoder(UInt32 code_page_);
    ~CodePageDecoder();

    CodePageDecoder(const CodePageDecoder &) = delete;
    CodePageDecoder & operator=(const CodePageDecoder &) = delete;

    /// Appends the UTF-8 representation of `data` to `out`.
    void append(const char * data, size_t size, ColumnString::Chars & out);

    /// For a piece of a string that is followed by more of it: the size of its beginning that consists of whole characters,
    /// so it can be converted apart from the rest. It is the piece without its last byte, if that byte is the first one
    /// of a character of two bytes.
    [[nodiscard]] size_t getSizeOfWholeCharacters(const char * data, size_t size) const;

    [[nodiscard]] UInt32 getCodePage() const { return code_page; }

private:
    struct Impl;

    UInt32 code_page;
    /// The code points of the bytes from 0x80 for a single-byte code page.
    const UInt16 * single_byte_table = nullptr;
    /// The converter for a double-byte code page.
    std::unique_ptr<Impl> impl;
};

/// Appends the UTF-8 representation of a UTF-16LE string to `out`.
/// SQL Server does not validate `nchar` / `nvarchar` data, so a surrogate without its pair is possible:
/// it is replaced by U+FFFD. A trailing odd byte is dropped.
void appendUTF16AsUTF8(const char * data, size_t size_in_bytes, ColumnString::Chars & out);

/// For a piece of a UTF-16LE string that is followed by more of it: the size of its beginning that can be converted
/// apart from the rest. It is the piece without the byte of a code unit that is not complete, and without a high surrogate
/// at its end, whose pair may follow.
[[nodiscard]] size_t getSizeOfWholeUTF16Characters(const char * data, size_t size_in_bytes);

/// Appends the UTF-16LE representation of a UTF-8 string to `out`.
/// Throws if the string is not valid UTF-8 and `throw_on_invalid` is set; otherwise replaces invalid sequences by U+FFFD.
void appendUTF8AsUTF16(std::string_view utf8, PaddedPODArray<char> & out, bool throw_on_invalid);

}
