#include <Client/LineEditor/Unicode.h>

#include <Common/UTF8Helpers.h>

#include <Poco/Unicode.h>

#include <algorithm>

namespace DB::LineEditor
{

Text decodeUTF8(std::string_view text)
{
    Text res;
    res.reserve(text.size());

    const auto * pos = reinterpret_cast<const UInt8 *>(text.data());
    const auto * end = pos + text.size();
    while (pos < end)
    {
        if (*pos < 0x80)
        {
            res.push_back(static_cast<UInt32>(*pos));
            ++pos;
            continue;
        }

        const size_t length = UTF8::seqLength(*pos);
        if (length > static_cast<size_t>(end - pos) || !UTF8::isLegalSequence(pos, length))
        {
            res.push_back(REPLACEMENT_CHARACTER);
            ++pos;
            continue;
        }

        UInt32 code_point = 0;
        if (length == 2)
            code_point = ((pos[0] & 0x1Fu) << 6) | (pos[1] & 0x3Fu);
        else if (length == 3)
            code_point = ((pos[0] & 0x0Fu) << 12) | ((pos[1] & 0x3Fu) << 6) | (pos[2] & 0x3Fu);
        else
            code_point = ((pos[0] & 0x07u) << 18) | ((pos[1] & 0x3Fu) << 12) | ((pos[2] & 0x3Fu) << 6) | (pos[3] & 0x3Fu);

        res.push_back(code_point);
        pos += length;
    }
    return res;
}

void appendUTF8(std::string & out, UInt32 code_point)
{
    if (code_point > 0x10FFFF || UTF8::isSurrogateCodePoint(code_point))
        code_point = REPLACEMENT_CHARACTER;

    if (code_point < 0x80)
    {
        out.push_back(static_cast<char>(code_point));
    }
    else if (code_point < 0x800)
    {
        out.push_back(static_cast<char>(0xC0 | (code_point >> 6)));
        out.push_back(static_cast<char>(0x80 | (code_point & 0x3F)));
    }
    else if (code_point < 0x10000)
    {
        out.push_back(static_cast<char>(0xE0 | (code_point >> 12)));
        out.push_back(static_cast<char>(0x80 | ((code_point >> 6) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | (code_point & 0x3F)));
    }
    else
    {
        out.push_back(static_cast<char>(0xF0 | (code_point >> 18)));
        out.push_back(static_cast<char>(0x80 | ((code_point >> 12) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | ((code_point >> 6) & 0x3F)));
        out.push_back(static_cast<char>(0x80 | (code_point & 0x3F)));
    }
}

void appendUTF8(std::string & out, TextView text)
{
    out.reserve(out.size() + text.size());
    for (UInt32 code_point : text)
        appendUTF8(out, code_point);
}

std::string encodeUTF8(TextView text)
{
    std::string res;
    appendUTF8(res, text);
    return res;
}

int characterWidth(UInt32 c)
{
    return static_cast<int>(UTF8::codePointWidth(c));
}

bool isUpperCase(UInt32 c)
{
    return Poco::Unicode::isUpper(static_cast<int>(c));
}

bool isLowerCase(UInt32 c)
{
    return Poco::Unicode::isLower(static_cast<int>(c));
}

bool isWhitespace(UInt32 c)
{
    if (c < 0x80)
        return c == ' ' || (c >= '\t' && c <= '\r');
    return Poco::Unicode::isSpace(static_cast<int>(c));
}

UInt32 toUpperCase(UInt32 c)
{
    return static_cast<UInt32>(Poco::Unicode::toUpper(static_cast<int>(c)));
}

UInt32 toLowerCase(UInt32 c)
{
    return static_cast<UInt32>(Poco::Unicode::toLower(static_cast<int>(c)));
}

bool hasUpperCase(TextView text)
{
    return std::any_of(text.begin(), text.end(), isUpperCase);
}

}
