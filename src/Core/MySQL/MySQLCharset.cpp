#include <Core/MySQL/MySQLCharset.h>

#include "config.h"

#include <Common/Exception.h>
#include <Common/PODArray.h>

#if USE_ICU
#    include <unicode/ucnv.h>
#endif

/// The functions of ICU are macros which expand to their own names (`#define ucnv_open U_ICU_ENTRY_POINT_RENAME(ucnv_open)`),
/// so every call of them below is this warning in the builds which have it.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_CREATE_CHARSET_CONVERTER;
    extern const int CANNOT_CONVERT_CHARSET;
    extern const int SUPPORT_IS_DISABLED;
}

namespace MySQLReplication
{

namespace
{

void appendCodePoint(UInt32 code_point, String & to)
{
    /// The surrogates and the values out of the range of Unicode are not characters.
    if (code_point > 0x10FFFF || (code_point >= 0xD800 && code_point <= 0xDFFF))
        code_point = 0xFFFD;

    if (code_point < 0x80)
    {
        to += static_cast<char>(code_point);
    }
    else if (code_point < 0x800)
    {
        to += static_cast<char>(0xC0 | (code_point >> 6));
        to += static_cast<char>(0x80 | (code_point & 0x3F));
    }
    else if (code_point < 0x10000)
    {
        to += static_cast<char>(0xE0 | (code_point >> 12));
        to += static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
        to += static_cast<char>(0x80 | (code_point & 0x3F));
    }
    else
    {
        to += static_cast<char>(0xF0 | (code_point >> 18));
        to += static_cast<char>(0x80 | ((code_point >> 12) & 0x3F));
        to += static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
        to += static_cast<char>(0x80 | (code_point & 0x3F));
    }
}

/// The characters of the code page 1252 in the range 0x80..0x9F. The five bytes which are not assigned in it
/// are the control characters with the same codes in `latin1` of MySQL.
constexpr UInt16 latin1_high_control[32] =
{
    0x20AC, 0x0081, 0x201A, 0x0192, 0x201E, 0x2026, 0x2020, 0x2021, 0x02C6, 0x2030, 0x0160, 0x2039, 0x0152, 0x008D, 0x017D, 0x008F,
    0x0090, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014, 0x02DC, 0x2122, 0x0161, 0x203A, 0x0153, 0x009D, 0x017E, 0x0178,
};

/// Appends the units of UTF-16 as UTF-8.
template <typename ReadUnit>
void convertUTF16(size_t units, ReadUnit && read_unit, String & to)
{
    for (size_t i = 0; i < units; ++i)
    {
        UInt32 code_point = read_unit(i);
        if (code_point >= 0xD800 && code_point <= 0xDBFF && i + 1 < units)
        {
            const UInt32 low = read_unit(i + 1);
            if (low >= 0xDC00 && low <= 0xDFFF)
            {
                code_point = 0x10000 + ((code_point - 0xD800) << 10) + (low - 0xDC00);
                ++i;
            }
        }
        appendCodePoint(code_point, to);
    }
}

#if USE_ICU
/// The names of the character sets of MySQL in the ICU library, where they differ.
const char * getICUName(std::string_view charset)
{
    static constexpr std::pair<std::string_view, const char *> names[] =
    {
        {"big5", "Big5"},
        {"cp850", "ibm-850"},
        {"cp852", "ibm-852"},
        {"cp866", "ibm-866"},
        {"cp1250", "windows-1250"},
        {"cp1251", "windows-1251"},
        {"cp1256", "windows-1256"},
        {"cp1257", "windows-1257"},
        {"cp932", "windows-31j"},
        {"eucjpms", "EUC-JP"},
        {"euckr", "EUC-KR"},
        {"gb2312", "GB2312"},
        {"gbk", "GBK"},
        {"gb18030", "GB18030"},
        {"greek", "ISO-8859-7"},
        {"hebrew", "ISO-8859-8"},
        {"hp8", "hp-roman8"},
        {"koi8r", "KOI8-R"},
        {"koi8u", "KOI8-U"},
        {"latin2", "ISO-8859-2"},
        {"latin5", "ISO-8859-9"},
        {"latin7", "ISO-8859-13"},
        {"macce", "x-mac-ce"},
        {"macroman", "macintosh"},
        {"sjis", "Shift_JIS"},
        {"tis620", "TIS-620"},
        {"ujis", "EUC-JP"},
    };

    for (const auto & [name, icu_name] : names)
        if (name == charset)
            return icu_name;
    return nullptr;
}
#endif

}

#if USE_ICU
struct CharsetConverter::ICUConverter
{
    UConverter * impl = nullptr;
    PODArray<UChar> buffer;

    ~ICUConverter()
    {
        if (impl)
            ucnv_close(impl);
    }
};
#else
struct CharsetConverter::ICUConverter
{
};
#endif

bool CharsetConverter::isCompatibleWithUTF8(std::string_view charset)
{
    return charset.empty() || charset == "utf8mb4" || charset == "utf8mb3" || charset == "utf8" || charset == "ascii" || charset == "binary";
}

CharsetConverter::CharsetConverter(const String & charset_)
    : charset(charset_)
{
    if (charset == "latin1")
    {
        method = Method::Latin1;
    }
    else if (charset == "ucs2" || charset == "utf16")
    {
        method = Method::UTF16BigEndian;
    }
    else if (charset == "utf16le")
    {
        method = Method::UTF16LittleEndian;
    }
    else if (charset == "utf32")
    {
        method = Method::UTF32BigEndian;
    }
    else
    {
#if USE_ICU
        method = Method::ICU;
        icu = std::make_unique<ICUConverter>();

        const char * icu_name = getICUName(charset);
        UErrorCode status = U_ZERO_ERROR;
        icu->impl = ucnv_open(icu_name ? icu_name : charset.c_str(), &status);
        if (U_SUCCESS(status))
            ucnv_setToUCallBack(icu->impl, UCNV_TO_U_CALLBACK_SUBSTITUTE, nullptr, nullptr, nullptr, &status);

        if (!U_SUCCESS(status))
            throw Exception(ErrorCodes::CANNOT_CREATE_CHARSET_CONVERTER,
                "Cannot convert the strings from the character set {} of MySQL to UTF-8: {}", charset, String(u_errorName(status)));
#else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot convert the strings from the character set {} of MySQL to UTF-8: ClickHouse is built without the ICU library", charset);
#endif
    }
}

CharsetConverter::~CharsetConverter() = default;

void CharsetConverter::convert(std::string_view from, String & to)
{
    if (from.empty())
        return;

    const auto * data = reinterpret_cast<const UInt8 *>(from.data());

    /// A server writes whole units: a part of a unit at the end is a damaged value, and it is not dropped silently.
    auto check_units = [&](size_t unit_size)
    {
        if (from.size() % unit_size != 0)
            throw Exception(ErrorCodes::CANNOT_CONVERT_CHARSET,
                "Cannot convert a string from the character set {} of MySQL to UTF-8: its size {} is not a multiple of {}",
                charset, from.size(), unit_size);
    };

    switch (method)
    {
        case Method::Latin1:
        {
            for (size_t i = 0; i < from.size(); ++i)
            {
                const UInt8 byte = data[i];
                if (byte < 0x80)
                    to += static_cast<char>(byte);
                else if (byte < 0xA0)
                    appendCodePoint(latin1_high_control[byte - 0x80], to);
                else
                    appendCodePoint(byte, to);
            }
            return;
        }
        case Method::UTF16BigEndian:
        {
            check_units(2);
            convertUTF16(from.size() / 2, [&](size_t i) -> UInt32 { return (static_cast<UInt32>(data[2 * i]) << 8) | data[2 * i + 1]; }, to);
            return;
        }
        case Method::UTF16LittleEndian:
        {
            check_units(2);
            convertUTF16(from.size() / 2, [&](size_t i) -> UInt32 { return (static_cast<UInt32>(data[2 * i + 1]) << 8) | data[2 * i]; }, to);
            return;
        }
        case Method::UTF32BigEndian:
        {
            check_units(4);
            for (size_t i = 0; i + 4 <= from.size(); i += 4)
                appendCodePoint(
                    (static_cast<UInt32>(data[i]) << 24) | (static_cast<UInt32>(data[i + 1]) << 16)
                        | (static_cast<UInt32>(data[i + 2]) << 8) | data[i + 3],
                    to);
            return;
        }
        case Method::ICU:
        {
#if USE_ICU
            ucnv_reset(icu->impl);

            /// One byte gives at most one unit of UTF-16 (two for the characters which are not in the basic plane,
            /// but they take at least two bytes in any character set).
            icu->buffer.resize(from.size() + 1);

            UErrorCode status = U_ZERO_ERROR;
            const int32_t units = ucnv_toUChars(
                icu->impl, icu->buffer.data(), static_cast<int32_t>(icu->buffer.size()), from.data(), static_cast<int32_t>(from.size()), &status);

            if (!U_SUCCESS(status))
                throw Exception(ErrorCodes::CANNOT_CONVERT_CHARSET,
                    "Cannot convert a string from the character set {} of MySQL to UTF-8: {}", charset, String(u_errorName(status)));

            convertUTF16(static_cast<size_t>(units), [&](size_t i) -> UInt32 { return static_cast<UInt16>(icu->buffer[i]); }, to);
#endif
            return;
        }
    }
}

}

}

#pragma clang diagnostic pop
