#include <Core/MSSQL/Collation.h>

#include <Common/Exception.h>
#include <base/unaligned.h>

#include "config.h"

#if USE_ICU
#    include <unicode/ucnv.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_CONVERT_CHARSET;
    extern const int SUPPORT_IS_DISABLED;
}

namespace MSSQL
{

namespace
{

constexpr UInt32 CODE_PAGE_1252 = 1252;
constexpr UInt32 REPLACEMENT_CHARACTER = 0xFFFD;

/// The code page of a "SQL collation", by its sort order identifier (the `SortId` byte of the collation).
/// The list is the result of `SELECT name, COLLATIONPROPERTY(name, 'CodePage') FROM sys.fn_helpcollations()`
/// joined with the sort order identifiers that the server reports for these collations.
UInt32 getCodePageBySortId(UInt8 sort_id)
{
    switch (sort_id)
    {
        case 30: case 31: case 32: case 33: case 34:
            return 437;
        case 40: case 41: case 42: case 43: case 44: case 49:
        case 55: case 56: case 57: case 58: case 59: case 60: case 61:
            return 850;
        case 50: case 51: case 52: case 53: case 54:
        case 71: case 72: case 73: case 74: case 75:
            return 1252;
        case 80: case 81: case 82: case 83: case 84: case 85: case 86: case 87: case 88:
        case 89: case 90: case 91: case 92: case 93: case 94: case 95: case 96:
            return 1250;
        case 104: case 105: case 106: case 107: case 108:
            return 1251;
        case 112: case 113: case 114: case 120: case 121: case 122: case 124:
            return 1253;
        case 128: case 129: case 130:
            return 1254;
        case 136: case 137: case 138:
            return 1255;
        case 144: case 145: case 146:
            return 1256;
        case 152: case 153: case 154: case 155: case 156: case 157: case 158: case 159: case 160:
            return 1257;
        case 183: case 184: case 185: case 186:
            return 1252;
        case 192: case 193: case 200:
            return 932;
        case 194: case 195: case 201:
            return 949;
        case 196: case 197: case 202:
            return 950;
        case 198: case 199: case 203:
            return 936;
        case 204: case 205: case 206:
            return 874;
        case 210: case 211: case 212: case 213: case 214: case 215: case 216: case 217:
            return 1252;
        default:
            return 0;
    }
}

/// The ANSI code page of a Windows locale. Only the locales that have Windows collations in SQL Server
/// and whose code page is not 1252 are listed.
UInt32 getCodePageByLCID(UInt32 lcid)
{
    switch (lcid)
    {
        case 0x041E:
            return 874;
        case 0x0411: case 0x10411: case 0x40411:
            return 932;
        case 0x0804: case 0x1004: case 0x20804: case 0x21004:
            return 936;
        case 0x0412: case 0x10412:
            return 949;
        case 0x0404: case 0x0C04: case 0x1404: case 0x30404: case 0x21404:
            return 950;
        case 0x0405: case 0x040E: case 0x0415: case 0x0418: case 0x041A: case 0x041B: case 0x041C:
        case 0x0424: case 0x0442: case 0x081A: case 0x101A: case 0x141A: case 0x1040E:
            return 1250;
        case 0x0402: case 0x0419: case 0x0422: case 0x0423: case 0x042F: case 0x043F: case 0x0440:
        case 0x0444: case 0x046D: case 0x0485: case 0x082C: case 0x0843: case 0x0C1A: case 0x201A:
            return 1251;
        case 0x0408:
            return 1253;
        case 0x041F: case 0x042C: case 0x0443:
            return 1254;
        case 0x040D:
            return 1255;
        case 0x0401: case 0x0420: case 0x0429: case 0x0480: case 0x048C:
            return 1256;
        case 0x0425: case 0x0426: case 0x0427: case 0x0827:
            return 1257;
        case 0x042A:
            return 1258;
        default:
            return CODE_PAGE_1252;
    }
}

/// Unicode code points of the bytes 0x80 - 0x9F in the Windows code page 1252.
/// The bytes 0xA0 - 0xFF are the code points of the same value, like in ISO 8859-1.
constexpr UInt16 CP1252_HIGH[32] =
{
    0x20AC, 0x0081, 0x201A, 0x0192, 0x201E, 0x2026, 0x2020, 0x2021, 0x02C6, 0x2030, 0x0160, 0x2039, 0x0152, 0x008D, 0x017D, 0x008F,
    0x0090, 0x2018, 0x2019, 0x201C, 0x201D, 0x2022, 0x2013, 0x2014, 0x02DC, 0x2122, 0x0161, 0x203A, 0x0153, 0x009D, 0x017E, 0x0178,
};

/// Writes a code point of the Basic Multilingual Plane, returns the position after it.
inline UInt8 * writeBMPCodePoint(UInt32 code_point, UInt8 * dst)
{
    if (code_point < 0x80)
    {
        *dst++ = static_cast<UInt8>(code_point);
    }
    else if (code_point < 0x800)
    {
        *dst++ = static_cast<UInt8>(0xC0 | (code_point >> 6));
        *dst++ = static_cast<UInt8>(0x80 | (code_point & 0x3F));
    }
    else
    {
        *dst++ = static_cast<UInt8>(0xE0 | (code_point >> 12));
        *dst++ = static_cast<UInt8>(0x80 | ((code_point >> 6) & 0x3F));
        *dst++ = static_cast<UInt8>(0x80 | (code_point & 0x3F));
    }
    return dst;
}

inline bool isASCII(const char * data, size_t size)
{
    UInt8 mask = 0;
    for (size_t i = 0; i < size; ++i)
        mask |= static_cast<UInt8>(data[i]);
    return mask < 0x80;
}

#if USE_ICU
const char * getICUConverterName(UInt32 code_page)
{
    switch (code_page)
    {
        case 437: return "ibm-437";
        case 850: return "ibm-850";
        case 874: return "windows-874";
        case 932: return "windows-932";
        case 936: return "windows-936";
        case 949: return "windows-949";
        case 950: return "windows-950";
        case 1250: return "windows-1250";
        case 1251: return "windows-1251";
        case 1253: return "windows-1253";
        case 1254: return "windows-1254";
        case 1255: return "windows-1255";
        case 1256: return "windows-1256";
        case 1257: return "windows-1257";
        case 1258: return "windows-1258";
        default: return nullptr;
    }
}
#endif

}

UInt32 getCodePage(const Collation & collation)
{
    if (collation.isUTF8())
        return CODE_PAGE_UTF8;

    if (collation.sort_id)
        if (UInt32 code_page = getCodePageBySortId(collation.sort_id))
            return code_page;

    return getCodePageByLCID(collation.getLCID());
}

struct CodePageDecoder::Impl
{
#if USE_ICU
    UConverter * converter = nullptr;

    ~Impl()
    {
        if (converter)
            ucnv_close(converter);
    }
#endif
};

CodePageDecoder::CodePageDecoder(UInt32 code_page_)
    : code_page(code_page_)
    , impl(std::make_unique<Impl>())
{
    if (code_page == CODE_PAGE_UTF8 || code_page == CODE_PAGE_1252)
        return;

#if USE_ICU
    const char * name = getICUConverterName(code_page);
    if (!name)
        throw Exception(ErrorCodes::CANNOT_CONVERT_CHARSET, "The code page {} of a SQL Server collation is not supported", code_page);

    UErrorCode status = U_ZERO_ERROR;
    impl->converter = ucnv_open(name, &status);
    if (U_FAILURE(status) || !impl->converter)
        throw Exception(ErrorCodes::CANNOT_CONVERT_CHARSET,
            "Cannot create a converter for the code page {} of a SQL Server collation: {}", code_page, u_errorName(status));
#endif
}

CodePageDecoder::~CodePageDecoder() = default;

void CodePageDecoder::append(const char * data, size_t size, ColumnString::Chars & out)
{
    /// All the code pages of SQL Server collations are supersets of ASCII.
    if (code_page == CODE_PAGE_UTF8 || isASCII(data, size))
    {
        out.insert(data, data + size);
        return;
    }

    if (code_page == CODE_PAGE_1252)
    {
        size_t old_size = out.size();
        out.resize(old_size + size * 3);
        UInt8 * dst = out.data() + old_size;
        for (size_t i = 0; i < size; ++i)
        {
            UInt8 c = static_cast<UInt8>(data[i]);
            if (c < 0x80)
                *dst++ = c;
            else
                dst = writeBMPCodePoint(c < 0xA0 ? CP1252_HIGH[c - 0x80] : c, dst);
        }
        out.resize(dst - out.data());
        return;
    }

#if USE_ICU
    /// A character of these code pages takes at most three bytes in UTF-8 per byte of the source:
    /// one byte of a single-byte code page may become three, and two bytes of a double-byte one may become three.
    size_t old_size = out.size();
    size_t capacity = size * 3;
    out.resize(old_size + capacity);

    UErrorCode status = U_ZERO_ERROR;
    ucnv_resetToUnicode(impl->converter);
    int32_t result_size = ucnv_toAlgorithmic(
        UCNV_UTF8, impl->converter,
        reinterpret_cast<char *>(out.data() + old_size), static_cast<int32_t>(capacity),
        data, static_cast<int32_t>(size), &status);

    if (U_FAILURE(status) || result_size < 0 || static_cast<size_t>(result_size) > capacity)
    {
        out.resize(old_size);
        throw Exception(ErrorCodes::CANNOT_CONVERT_CHARSET,
            "Cannot convert a string from the code page {} to UTF-8: {}", code_page, u_errorName(status));
    }

    out.resize(old_size + result_size);
#else
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
        "Cannot convert a string with non-ASCII characters from the code page {} to UTF-8, "
        "because ClickHouse is built without ICU. Only the code page 1252 and UTF-8 collations are supported in this build",
        code_page);
#endif
}

void appendUTF16AsUTF8(const char * data, size_t size_in_bytes, ColumnString::Chars & out)
{
    const size_t num_units = size_in_bytes / 2;
    const size_t old_size = out.size();

    /// A code unit takes at most three bytes in UTF-8, and a surrogate pair (two units) takes four.
    out.resize(old_size + num_units * 3);
    UInt8 * dst = out.data() + old_size;

    for (size_t i = 0; i < num_units; ++i)
    {
        UInt32 unit = unalignedLoadLittleEndian<UInt16>(data + 2 * i);
        if (unit < 0x80)
        {
            *dst++ = static_cast<UInt8>(unit);
        }
        else if (unit < 0xD800 || unit >= 0xE000)
        {
            dst = writeBMPCodePoint(unit, dst);
        }
        else if (unit < 0xDC00 && i + 1 < num_units)
        {
            UInt32 next = unalignedLoadLittleEndian<UInt16>(data + 2 * (i + 1));
            if (next >= 0xDC00 && next < 0xE000)
            {
                UInt32 code_point = 0x10000 + ((unit - 0xD800) << 10) + (next - 0xDC00);
                *dst++ = static_cast<UInt8>(0xF0 | (code_point >> 18));
                *dst++ = static_cast<UInt8>(0x80 | ((code_point >> 12) & 0x3F));
                *dst++ = static_cast<UInt8>(0x80 | ((code_point >> 6) & 0x3F));
                *dst++ = static_cast<UInt8>(0x80 | (code_point & 0x3F));
                ++i;
            }
            else
                dst = writeBMPCodePoint(REPLACEMENT_CHARACTER, dst);
        }
        else
            dst = writeBMPCodePoint(REPLACEMENT_CHARACTER, dst);
    }

    out.resize(dst - out.data());
}

void appendUTF8AsUTF16(std::string_view utf8, PaddedPODArray<char> & out, bool throw_on_invalid)
{
    const size_t old_size = out.size();

    /// A byte of UTF-8 gives at most one code unit of UTF-16.
    out.resize(old_size + utf8.size() * 2);
    char * dst = out.data() + old_size;

    auto write_unit = [&](UInt32 unit)
    {
        unalignedStoreLittleEndian<UInt16>(dst, static_cast<UInt16>(unit));
        dst += 2;
    };

    const UInt8 * pos = reinterpret_cast<const UInt8 *>(utf8.data());
    const UInt8 * end = pos + utf8.size();

    while (pos < end)
    {
        UInt8 c = *pos;
        if (c < 0x80)
        {
            write_unit(c);
            ++pos;
            continue;
        }

        size_t length = 0;
        UInt32 code_point = 0;
        UInt32 min_code_point = 0;

        if ((c & 0xE0) == 0xC0)
        {
            length = 2;
            code_point = c & 0x1F;
            min_code_point = 0x80;
        }
        else if ((c & 0xF0) == 0xE0)
        {
            length = 3;
            code_point = c & 0x0F;
            min_code_point = 0x800;
        }
        else if ((c & 0xF8) == 0xF0)
        {
            length = 4;
            code_point = c & 0x07;
            min_code_point = 0x10000;
        }

        bool valid = length != 0 && static_cast<size_t>(end - pos) >= length;
        if (valid)
        {
            for (size_t i = 1; i < length; ++i)
            {
                if ((pos[i] & 0xC0) != 0x80)
                {
                    valid = false;
                    break;
                }
                code_point = (code_point << 6) | (pos[i] & 0x3F);
            }
        }

        /// Overlong encodings, surrogates and values outside of Unicode are not valid.
        if (valid && (code_point < min_code_point || code_point > 0x10FFFF || (code_point >= 0xD800 && code_point < 0xE000)))
            valid = false;

        if (!valid)
        {
            if (throw_on_invalid)
            {
                out.resize(old_size);
                throw Exception(ErrorCodes::CANNOT_CONVERT_CHARSET,
                    "Cannot convert a string to UTF-16 for SQL Server: it is not valid UTF-8 (at byte {})",
                    pos - reinterpret_cast<const UInt8 *>(utf8.data()));
            }

            write_unit(REPLACEMENT_CHARACTER);
            ++pos;
            continue;
        }

        if (code_point < 0x10000)
        {
            write_unit(code_point);
        }
        else
        {
            code_point -= 0x10000;
            write_unit(0xD800 + (code_point >> 10));
            write_unit(0xDC00 + (code_point & 0x3FF));
        }
        pos += length;
    }

    out.resize(dst - out.data());
}

}

}
