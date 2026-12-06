#include <Client/LineEditor/Unicode.h>

#include <Common/UTF8Helpers.h>

#include <Poco/Unicode.h>

#include <algorithm>

namespace DB::LineEditor
{

std::u32string decodeUTF8(std::string_view text)
{
    std::u32string res;
    res.reserve(text.size());

    const auto * pos = reinterpret_cast<const UInt8 *>(text.data());
    const auto * end = pos + text.size();
    while (pos < end)
    {
        if (*pos < 0x80)
        {
            res.push_back(static_cast<char32_t>(*pos));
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

        char32_t code_point = 0;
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

void appendUTF8(std::string & out, char32_t code_point)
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

void appendUTF8(std::string & out, std::u32string_view text)
{
    out.reserve(out.size() + text.size());
    for (char32_t code_point : text)
        appendUTF8(out, code_point);
}

std::string encodeUTF8(std::u32string_view text)
{
    std::string res;
    appendUTF8(res, text);
    return res;
}

int characterWidth(char32_t c)
{
    return static_cast<int>(UTF8::codePointWidth(c));
}

bool isUpperCase(char32_t c)
{
    return Poco::Unicode::isUpper(static_cast<int>(c));
}

bool isLowerCase(char32_t c)
{
    return Poco::Unicode::isLower(static_cast<int>(c));
}

bool isWhitespace(char32_t c)
{
    if (c < 0x80)
        return c == U' ' || (c >= U'\t' && c <= U'\r');
    return Poco::Unicode::isSpace(static_cast<int>(c));
}

char32_t toUpperCase(char32_t c)
{
    return static_cast<char32_t>(Poco::Unicode::toUpper(static_cast<int>(c)));
}

char32_t toLowerCase(char32_t c)
{
    return static_cast<char32_t>(Poco::Unicode::toLower(static_cast<int>(c)));
}

bool hasUpperCase(std::u32string_view text)
{
    return std::any_of(text.begin(), text.end(), isUpperCase);
}

}
