#include <Core/MySQL/MySQLCharset.h>
#include <Core/MySQL/MySQLCharsetTables.h>

#include "config.h"

#include <Common/Exception.h>
#include <Common/PODArray.h>

#if USE_ICU
#    include <unicode/ucnv.h>
#    include <unicode/ucnv_cb.h>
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

bool isSurrogate(UInt32 code_point)
{
    return code_point >= 0xD800 && code_point <= 0xDFFF;
}

/// The code point is not more than 0x10FFFF. A surrogate is written as the other characters of its range are,
/// in three bytes: a server does so for the character sets in which a surrogate is a character.
void appendCodePoint(UInt32 code_point, String & to)
{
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

/// Appends the units of UTF-16 as UTF-8. A surrogate without its pair is not a character:
/// `on_lone_surrogate(unit)` tells what to do with it.
template <typename ReadUnit, typename OnLoneSurrogate>
void convertUTF16(size_t units, ReadUnit && read_unit, OnLoneSurrogate && on_lone_surrogate, String & to)
{
    for (size_t i = 0; i < units; ++i)
    {
        UInt32 code_point = read_unit(i);
        if (isSurrogate(code_point))
        {
            const bool is_high = code_point <= 0xDBFF;
            const UInt32 low = is_high && i + 1 < units ? read_unit(i + 1) : 0;
            if (low >= 0xDC00 && low <= 0xDFFF)
            {
                code_point = 0x10000 + ((code_point - 0xD800) << 10) + (low - 0xDC00);
                ++i;
            }
            else
            {
                on_lone_surrogate(code_point);
                continue;
            }
        }
        appendCodePoint(code_point, to);
    }
}

const UInt16 * findSingleByteTable(std::string_view charset)
{
    for (const auto & table : single_byte_charsets)
        if (table.name == charset)
            return table.code_points;
    return nullptr;
}

#if USE_ICU
/// The tables of the ICU library for the multi-byte character sets of MySQL: the ones which are the closest
/// to the tables of the servers (they were compared for every character of one and two bytes, and for the
/// characters of three bytes of `ujis` and `eucjpms`). `euckr` of MySQL is the extended one of Windows.
/// A server keeps nothing which these tables do not read, except one pair of bytes of `ujis` and `eucjpms`
/// (0x8E 0xA0). What remains different is in the areas of the vendors and of the users: for some characters
/// a server tells that Unicode does not have them, and the library has a character (often of the private use
/// area), or the two have different characters.
const char * getICUName(std::string_view charset)
{
    static constexpr std::pair<std::string_view, const char *> names[] =
    {
        {"big5", "Big5"},
        {"cp932", "windows-31j"},
        {"eucjpms", "ibm-954"},
        {"euckr", "windows-949"},
        {"gb2312", "GB2312"},
        {"gbk", "GBK"},
        {"gb18030", "GB18030"},
        {"sjis", "Shift_JIS"},
        {"ujis", "ibm-954"},
    };

    for (const auto & [name, icu_name] : names)
        if (name == charset)
            return icu_name;
    return nullptr;
}

struct ConversionContext
{
    bool replace_invalid = false;
    /// A character was written as a question mark or as the replacement character.
    bool is_replaced = false;
};

/// What the ICU library does with the bytes which it cannot convert.
void onUnconvertibleBytes(
    const void * context_ptr, UConverterToUnicodeArgs * args, const char *, int32_t, UConverterCallbackReason reason, UErrorCode * error)
{
    auto * context = static_cast<ConversionContext *>(const_cast<void *>(context_ptr));

    if (reason == UCNV_UNASSIGNED)
    {
        /// A character which the character set has and Unicode does not: a server keeps it and shows it as a question mark.
        *error = U_ZERO_ERROR;
        const UChar replacement = u'?';
        ucnv_cbToUWriteUChars(args, &replacement, 1, 0, error);
        context->is_replaced = true;
    }
    else if ((reason == UCNV_ILLEGAL || reason == UCNV_IRREGULAR) && context->replace_invalid)
    {
        *error = U_ZERO_ERROR;
        const UChar replacement = 0xFFFD;
        ucnv_cbToUWriteUChars(args, &replacement, 1, 0, error);
        context->is_replaced = true;
    }
    /// Otherwise the bytes are not a character, and a server does not keep such a value: the error is left,
    /// and it stops the conversion.
}
#endif

}

#if USE_ICU
struct CharsetConverter::ICUConverter
{
    UConverter * impl = nullptr;
    PODArray<UChar> buffer;
    /// The bytes which the characters are converted back to, to check that they identify the string.
    PODArray<char> bytes;
    ConversionContext context;

    /// The servers have the characters of ASCII for the bytes of ASCII in every multi-byte character set. Some tables
    /// of the library have other control characters for three of them (0x1A, 0x1C, 0x7F): for a character of ASCII
    /// which the library gives, the one which is meant.
    UInt8 ascii[128] = {};
    bool has_other_ascii = false;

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
    return charset.empty() || charset == "utf8mb4" || charset == "utf8mb3" || charset == "utf8" || charset == "binary";
}

CharsetConverter::CharsetConverter(const String & charset_)
    : charset(charset_)
{
    if (const UInt16 * table = findSingleByteTable(charset))
    {
        method = Method::SingleByte;
        single_byte_table = table;
        for (size_t byte = 0; byte < 256; ++byte)
            for (size_t before = 0; before < byte; ++before)
                if (table[byte] != undefined_character && table[before] == table[byte])
                {
                    is_other_byte_of_character[byte] = true;
                    break;
                }
    }
    else if (charset == "ucs2")
    {
        method = Method::UCS2;
    }
    else if (charset == "utf16")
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
            ucnv_setToUCallBack(icu->impl, onUnconvertibleBytes, &icu->context, nullptr, nullptr, &status);

        if (!U_SUCCESS(status))
            throw Exception(ErrorCodes::CANNOT_CREATE_CHARSET_CONVERTER,
                "Cannot convert the strings from the character set {} of MySQL to UTF-8: {}", charset, String(u_errorName(status)));

        /// What the library gives for the bytes of ASCII.
        for (size_t i = 0; i < 128; ++i)
            icu->ascii[i] = static_cast<UInt8>(i);
        for (size_t i = 0; i < 128; ++i)
        {
            const char byte = static_cast<char>(i);
            UChar unit = 0;
            status = U_ZERO_ERROR;
            ucnv_reset(icu->impl);
            icu->context = ConversionContext{};
            const int32_t units = ucnv_toUChars(icu->impl, &unit, 1, &byte, 1, &status);
            if (U_SUCCESS(status) && units == 1 && unit < 128 && unit != i)
            {
                icu->ascii[unit] = static_cast<UInt8>(i);
                icu->has_other_ascii = true;
            }
        }
#else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Cannot convert the strings from the character set {} of MySQL to UTF-8: ClickHouse is built without the ICU library", charset);
#endif
    }
}

CharsetConverter::~CharsetConverter() = default;

bool CharsetConverter::convert(std::string_view from, String & to)
{
    return convertImpl(from, to, false, false);
}

bool CharsetConverter::convertKey(std::string_view from, String & to)
{
    return convertImpl(from, to, false, true);
}

bool CharsetConverter::convertReplacingInvalid(std::string_view from, String & to)
{
    return convertImpl(from, to, true, false);
}

bool CharsetConverter::convertImpl(std::string_view from, String & to, bool replace_invalid, bool check_identity)
{
    if (from.empty())
        return true;

    const auto * data = reinterpret_cast<const UInt8 *>(from.data());
    bool is_exact = true;

    /// What a server does not keep in a column of the character set.
    auto on_invalid = [&](const char * what, UInt32 value)
    {
        if (!replace_invalid)
            throw Exception(ErrorCodes::CANNOT_CONVERT_CHARSET,
                "Cannot convert a string from the character set {} of MySQL to UTF-8: it has {} (0x{:X}), "
                "which a server does not keep in a column of this character set: the value is damaged",
                charset, what, value);

        appendCodePoint(0xFFFD, to);
        is_exact = false;
    };
    auto on_lone_surrogate = [&](UInt32 unit) { on_invalid("a surrogate without its pair", unit); };

    /// A server writes whole units: a part of a unit at the end is a damaged value, and it is not dropped silently.
    /// Returns the size of the whole units.
    auto check_units = [&](size_t unit_size)
    {
        const size_t rest = from.size() % unit_size;
        if (rest && !replace_invalid)
            throw Exception(ErrorCodes::CANNOT_CONVERT_CHARSET,
                "Cannot convert a string from the character set {} of MySQL to UTF-8: its size {} is not a multiple of {}",
                charset, from.size(), unit_size);
        return from.size() - rest;
    };
    auto finish_units = [&](size_t size_of_units)
    {
        if (size_of_units != from.size())
            on_invalid("a part of a character at the end", data[size_of_units]);
        return is_exact;
    };

    switch (method)
    {
        case Method::SingleByte:
        {
            for (size_t i = 0; i < from.size(); ++i)
            {
                const UInt16 code_point = single_byte_table[data[i]];
                if (code_point == undefined_character)
                {
                    /// The character set has no character for the byte. A server keeps it and shows a question mark.
                    to += '?';
                    is_exact = false;
                }
                else
                {
                    if (check_identity && is_other_byte_of_character[data[i]])
                        is_exact = false;
                    appendCodePoint(code_point, to);
                }
            }
            return is_exact;
        }
        case Method::UCS2:
        {
            /// Every unit is a character, a surrogate too: there are no pairs in this character set.
            const size_t size = check_units(2);
            for (size_t i = 0; i < size; i += 2)
                appendCodePoint((static_cast<UInt32>(data[i]) << 8) | data[i + 1], to);
            return finish_units(size);
        }
        case Method::UTF16BigEndian:
        {
            const size_t size = check_units(2);
            convertUTF16(
                size / 2, [&](size_t i) -> UInt32 { return (static_cast<UInt32>(data[2 * i]) << 8) | data[2 * i + 1]; },
                on_lone_surrogate, to);
            return finish_units(size);
        }
        case Method::UTF16LittleEndian:
        {
            const size_t size = check_units(2);
            convertUTF16(
                size / 2, [&](size_t i) -> UInt32 { return (static_cast<UInt32>(data[2 * i + 1]) << 8) | data[2 * i]; },
                on_lone_surrogate, to);
            return finish_units(size);
        }
        case Method::UTF32BigEndian:
        {
            const size_t size = check_units(4);
            for (size_t i = 0; i < size; i += 4)
            {
                const UInt32 code_point = (static_cast<UInt32>(data[i]) << 24) | (static_cast<UInt32>(data[i + 1]) << 16)
                    | (static_cast<UInt32>(data[i + 2]) << 8) | data[i + 3];
                /// MariaDB keeps a surrogate in this character set, as a character.
                if (code_point > 0x10FFFF)
                    on_invalid("a number which is not a character", code_point);
                else
                    appendCodePoint(code_point, to);
            }
            return finish_units(size);
        }
        case Method::ICU:
        {
#if USE_ICU
            ucnv_reset(icu->impl);
            icu->context = ConversionContext{.replace_invalid = replace_invalid, .is_replaced = false};

            /// One byte gives at most one unit of UTF-16 (two for the characters which are not in the basic plane,
            /// but they take at least two bytes in any character set).
            icu->buffer.resize(from.size() + 1);

            UErrorCode status = U_ZERO_ERROR;
            const int32_t units = ucnv_toUChars(
                icu->impl, icu->buffer.data(), static_cast<int32_t>(icu->buffer.size()), from.data(), static_cast<int32_t>(from.size()), &status);

            if (!U_SUCCESS(status))
                throw Exception(ErrorCodes::CANNOT_CONVERT_CHARSET,
                    "Cannot convert a string from the character set {} of MySQL to UTF-8 ({}): it has bytes which are not "
                    "a character of this character set, and a server does not keep such a value: the value is damaged",
                    charset, String(u_errorName(status)));

            /// The library can give the same characters for different bytes (the same character is in two areas
            /// of some character sets): the bytes which the characters are converted back to are the exact ones.
            if (check_identity)
            {
                icu->bytes.resize(from.size() + 1);
                ucnv_reset(icu->impl);
                status = U_ZERO_ERROR;
                const int32_t size = ucnv_fromUChars(
                    icu->impl, icu->bytes.data(), static_cast<int32_t>(icu->bytes.size()), icu->buffer.data(), units, &status);
                /// A different size does not fit or is not written: the bytes are different either way.
                if (!U_SUCCESS(status) || static_cast<size_t>(size) != from.size()
                    || std::string_view(icu->bytes.data(), from.size()) != from)
                    is_exact = false;
            }

            if (icu->has_other_ascii)
                for (int32_t i = 0; i < units; ++i)
                    if (icu->buffer[i] < 128)
                        icu->buffer[i] = static_cast<UChar>(static_cast<UInt16>(icu->ascii[icu->buffer[i]]));

            /// The library gives the pairs of the surrogates whole.
            convertUTF16(
                static_cast<size_t>(units), [&](size_t i) -> UInt32 { return static_cast<UInt16>(icu->buffer[i]); },
                on_lone_surrogate, to);

            if (icu->context.is_replaced)
                is_exact = false;
#endif
            return is_exact;
        }
    }

    return is_exact;
}

}

}

#pragma clang diagnostic pop
