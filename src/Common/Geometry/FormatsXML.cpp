#include <Common/Geometry/FormatsXML.h>

#include <Common/Exception.h>
#include <Common/Geometry/FormatsJSON.h>
#include <Common/Geometry/Interrupt.h>
#include <Common/Geometry/InterruptibleSort.h>

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstring>
#include <functional>
#include <limits>
#include <span>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_PARSE_TEXT;
    extern const int TOO_DEEP_RECURSION;
}

namespace Geo
{

namespace
{

/// The limit of the nesting of the elements: it is the one of the reader of XML that PostGIS uses.
constexpr size_t MAX_DEPTH = 257;

/// The whitespace of XML.
bool isSpace(char c)
{
    return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

bool isDigit(char c)
{
    return c >= '0' && c <= '9';
}

bool isNameStart(char c)
{
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c == ':' || static_cast<unsigned char>(c) >= 0x80;
}

bool isNameChar(char c)
{
    return isNameStart(c) || isDigit(c) || c == '-' || c == '.';
}

/// The characters that a document of XML cannot have, among the ones of one byte.
bool isForbidden(char c)
{
    return static_cast<unsigned char>(c) < 0x20 && !isSpace(c);
}

bool equalsIgnoreCase(std::string_view text, std::string_view lower)
{
    if (text.size() != lower.size())
        return false;
    for (size_t i = 0; i < text.size(); ++i)
        if ((text[i] >= 'A' && text[i] <= 'Z' ? static_cast<char>(text[i] - 'A' + 'a') : text[i]) != lower[i])
            return false;
    return true;
}

/// Two numbers are the same if their bits are, as PostGIS compares the points: zero and the negative zero differ.
bool sameBits(Float64 left, Float64 right)
{
    return std::bit_cast<UInt64>(left) == std::bit_cast<UInt64>(right);
}

bool samePoint(const Point & left, const Point & right)
{
    return sameBits(left.x, right.x) && sameBits(left.y, right.y);
}

/// A number of GML as a whole: a sign, digits, a point with or without digits after it, an exponent, and whitespace
/// after all of it; whitespace can also be before it, where it is allowed. There is at least one digit before the
/// point, and a number ends after a point without digits: `5.` and `1.5e3` are numbers, and `.5` and `5.e3` are not.
/// A number that is too large is the infinity.
bool parseNumberOfGML(std::string_view text, bool can_start_with_whitespace, Float64 & value)
{
    /// The runs of digits and of whitespace can be all of a text of gigabytes: see `skipWithInterrupt`.
    size_t pos = 0;
    if (can_start_with_whitespace)
        pos = skipWithInterrupt(text, pos, isSpace);
    const size_t number_begin = pos;

    if (pos < text.size() && (text[pos] == '-' || text[pos] == '+'))
        ++pos;

    const size_t integer_begin = pos;
    pos = skipWithInterrupt(text, pos, isDigit);
    if (pos == integer_begin)
        return false;

    bool can_have_exponent = true;
    if (pos < text.size() && text[pos] == '.')
    {
        ++pos;
        const size_t fraction_begin = pos;
        pos = skipWithInterrupt(text, pos, isDigit);
        can_have_exponent = pos != fraction_begin;
    }

    if (can_have_exponent && pos < text.size() && (text[pos] == 'e' || text[pos] == 'E'))
    {
        ++pos;
        if (pos < text.size() && (text[pos] == '-' || text[pos] == '+'))
            ++pos;
        const size_t exponent_begin = pos;
        pos = skipWithInterrupt(text, pos, isDigit);
        if (pos == exponent_begin)
            return false;
    }

    const size_t number_end = pos;
    pos = skipWithInterrupt(text, pos, isSpace);
    if (pos != text.size())
        return false;

    bool is_overflow = false;
    return parseNumberOfC(text.substr(number_begin, number_end - number_begin), value, is_overflow);
}

/// Whether the digits of a number of C before its exponent have a digit other than zero.
bool hasNonZeroDigit(std::string_view text)
{
    if (!text.empty() && (text[0] == '-' || text[0] == '+'))
        text.remove_prefix(1);

    /// The digits can be all of a text of gigabytes: see `skipWithInterrupt`.
    if (text.size() > 2 && text[0] == '0' && (text[1] == 'x' || text[1] == 'X'))
    {
        const size_t end = skipWithInterrupt(text, 2, [](char c) { return c == '0' || c == '.'; });
        return end != text.size() && text[end] != 'p' && text[end] != 'P';
    }

    const size_t end = skipWithInterrupt(text, 0, [](char c) { return !(c >= '1' && c <= '9') && c != 'e' && c != 'E'; });
    return end != text.size() && text[end] != 'e' && text[end] != 'E';
}

/// A number of KML as a whole: what the function `strtod` of C reads, unless it reports that the number is out of
/// the range: one that is too large, or so small that it is zero or a subnormal number.
bool parseNumberOfKML(std::string_view text, Float64 & value)
{
    bool is_overflow = false;
    if (!parseNumberOfC(text, value, is_overflow) || is_overflow)
        return false;
    return !(std::isfinite(value) && std::abs(value) < std::numeric_limits<Float64>::min() && (value != 0 || hasNonZeroDigit(text)));
}


/** A reader of a document of XML, element by element. The document is read once, from the beginning to the end;
  * the reader keeps the names of the elements that are open, to check the end tags.
  */
class XMLReader
{
public:
    XMLReader(std::string_view text, std::string_view format_)
        : begin(text.data()), pos(text.data()), end(text.data() + text.size()), format(format_)
    {
    }

    [[noreturn]] void fail(std::string_view description) const
    {
        throw Exception(
            ErrorCodes::CANNOT_PARSE_TEXT, "Cannot parse a geometry from {}: {} at position {}", format, description, pos - begin);
    }

    /// Reads the document up to the start tag of its root element, which becomes the current element.
    void readRoot()
    {
        if (startsWith("\xEF\xBB\xBF"))
            pos += 3;
        if (startsWith("<?xml") && end - pos > 5 && isSpace(pos[5]))
            readDeclaration();
        skipMisc();
        if (pos == end)
            fail("the document has no element");
        if (startsWith("<!"))
            fail("a document type declaration is not supported");
        if (*pos != '<')
            fail("unexpected characters before the root element");
        readStartTag();
    }

    /// Reads the document after the end of the root element: only comments, processing instructions and whitespace
    /// can be there.
    void finish()
    {
        skipMisc();
        if (pos != end)
            fail("unexpected characters after the root element");
    }

    /// Reads up to the next child of the current element, which becomes the current element, and returns true;
    /// or up to the end of the current element, and returns false: then the parent is the current element again.
    bool nextChild()
    {
        while (true)
        {
            const Token token = next(nullptr);
            if (token == Token::Start)
                return true;
            if (token == Token::End)
                return false;
        }
    }

    /// Reads up to the end of the current element.
    void skipElement()
    {
        const size_t depth = stack.size();
        while (stack.size() >= depth)
            next(nullptr);
    }

    /// Reads up to the end of the current element, and appends its character data, with the one of the elements
    /// inside of it, to `out`.
    void readText(String & out)
    {
        const size_t depth = stack.size();
        while (stack.size() >= depth)
            next(&out);
    }

    /// The name of the current element without the namespace prefix.
    [[nodiscard]] std::string_view name() const
    {
        const std::string_view qualified = stack.back().name;
        const size_t colon = qualified.find(':');
        return colon == std::string_view::npos ? qualified : qualified.substr(colon + 1);
    }

    /// Whether the current element, whose start tag was just read, has nothing inside: `<a/>` or `<a></a>`.
    [[nodiscard]] bool hasNoContent() const
    {
        return stack.back().is_empty_tag || (end - pos >= 2 && pos[0] == '<' && pos[1] == '/');
    }

    /// Whether the element that was closed last had anything inside: elements, character data (also whitespace),
    /// comments or processing instructions.
    [[nodiscard]] bool hadChildNodes() const { return closed_had_child_nodes; }

    /// Finds an attribute of the current element by its name (with the prefix, if it is written with one).
    /// Its value is written to `value`, with the references replaced.
    bool attribute(std::string_view attribute_name, String & value) const
    {
        return findAttribute([&](std::string_view current_name, const char * value_begin, const char * value_end)
        {
            if (current_name != attribute_name)
                return false;
            readAttributeValue(value_begin, value_end, value);
            return true;
        });
    }

    /// Whether the current element refers to another element of the document in place of its content: it has
    /// an attribute `href` with a namespace prefix, `xlink:href`, whose value starts with `#`.
    bool hasReference(String & value) const
    {
        return findAttribute([&](std::string_view current_name, const char * value_begin, const char * value_end)
        {
            const size_t colon = current_name.find(':');
            if (colon == std::string_view::npos || colon == 0 || current_name.substr(colon + 1) != "href")
                return false;
            readAttributeValue(value_begin, value_end, value);
            return !value.empty() && value[0] == '#';
        });
    }

private:
    enum class Token : UInt8
    {
        Start,
        End,
        Text,
        Other,
    };

    struct Element
    {
        /// With the prefix: the end tag must have the same name.
        std::string_view name;
        /// The start tag after the name.
        const char * attributes_begin = nullptr;
        const char * attributes_end = nullptr;
        /// `<a/>`
        bool is_empty_tag = false;
        bool has_child_nodes = false;
    };

    const char * const begin;
    const char * pos;
    const char * const end;
    const std::string_view format;

    /// The elements that are open.
    Vector<Element> stack;
    bool closed_had_child_nodes = false;
    /// The names of the attributes of a start tag, to find the ones that are repeated.
    Vector<std::string_view> attribute_names;

    /// Calls `f(name, value_begin, value_end)` for the attributes of the current element, until it returns true.
    template <typename F>
    bool findAttribute(F && f) const
    {
        /// The start tag was checked when it was read.
        const Element & element = stack.back();
        const char * p = element.attributes_begin;
        const char * const tag_end = element.attributes_end;
        /// The runs of characters can be long: see `scanTokenWithInterrupt`.
        const auto skip_while = [&](auto && predicate)
        {
            scanTokenWithInterrupt(p, tag_end, [&]
            {
                if (!predicate(*p))
                    return false;
                ++p;
                return true;
            });
        };
        while (true)
        {
            skip_while(isSpace);
            if (p == tag_end || !isNameStart(*p))
                return false;

            const char * const name_begin = p;
            skip_while(isNameChar);
            const std::string_view current_name(name_begin, static_cast<size_t>(p - name_begin));

            skip_while([](char c) { return isSpace(c) || c == '='; });
            if (p == tag_end)
                return false;
            const char quote = *p;
            ++p;
            const char * const value_begin = p;
            skip_while([quote](char c) { return c != quote; });
            if (p == tag_end)
                return false;

            if (f(current_name, value_begin, p))
                return true;
            ++p;
        }
    }

    /// A whitespace character of the value of an attribute is a space, unless it is written as a reference.
    void readAttributeValue(const char * value_begin, const char * value_end, String & value) const
    {
        value.clear();
        const char * p = value_begin;
        scanTokenWithInterrupt(p, value_end, [&]
        {
            if (*p == '&')
            {
                readReference(p, value_end, &value);
            }
            else
            {
                value += isSpace(*p) ? ' ' : *p;
                ++p;
            }
            return true;
        });
    }

    [[nodiscard]] bool startsWith(std::string_view prefix) const
    {
        return static_cast<size_t>(end - pos) >= prefix.size() && std::memcmp(pos, prefix.data(), prefix.size()) == 0;
    }

    size_t skipSpaces()
    {
        const char * const from = pos;
        scanTokenWithInterrupt(pos, end, [&]
        {
            if (!isSpace(*pos))
                return false;
            ++pos;
            return true;
        });
        return static_cast<size_t>(pos - from);
    }

    void expect(char c, std::string_view description)
    {
        if (pos == end || *pos != c)
            fail(description);
        ++pos;
    }

    std::string_view readName()
    {
        if (pos == end || !isNameStart(*pos))
            fail("a name is expected");
        const char * const from = pos;
        scanTokenWithInterrupt(pos, end, [&]
        {
            if (!isNameChar(*pos))
                return false;
            ++pos;
            return true;
        });
        return std::string_view(from, static_cast<size_t>(pos - from));
    }

    void checkCharacters(const char * from, const char * to) const
    {
        /// A comment or a section of character data can be gigabytes.
        scanTokenWithInterrupt(from, to, [&]
        {
            if (isForbidden(*from))
                fail("a control character");
            ++from;
            return true;
        });
    }

    /// A reference at `p`: to a character, `&#49;` or `&#x31;`, or to one of the five predefined entities.
    /// The character is appended to `sink`, if there is one.
    void readReference(const char *& p, const char * limit, String * sink) const
    {
        ++p;
        UInt32 code = 0;
        if (p < limit && *p == '#')
        {
            ++p;
            const bool is_hexadecimal = p < limit && *p == 'x';
            if (is_hexadecimal)
                ++p;
            const char * const digits_begin = p;
            /// The reference is not bounded in length: leading zeroes can make it gigabytes.
            scanTokenWithInterrupt(p, limit, [&]
            {
                UInt32 digit = 0;
                if (isDigit(*p))
                    digit = static_cast<UInt32>(*p - '0');
                else if (is_hexadecimal && *p >= 'a' && *p <= 'f')
                    digit = static_cast<UInt32>(*p - 'a' + 10);
                else if (is_hexadecimal && *p >= 'A' && *p <= 'F')
                    digit = static_cast<UInt32>(*p - 'A' + 10);
                else
                    return false;
                /// A number that is too large stays too large.
                code = std::min<UInt32>(code * (is_hexadecimal ? 16 : 10) + digit, 0x110000);
                ++p;
                return true;
            });
            if (p == digits_begin || p == limit || *p != ';')
                fail("a reference to a character is not valid");
            ++p;

            const bool is_character = code == 0x9 || code == 0xA || code == 0xD || (code >= 0x20 && code <= 0xD7FF)
                || (code >= 0xE000 && code <= 0xFFFD) || (code >= 0x10000 && code <= 0x10FFFF);
            if (!is_character)
                fail("a reference to a character that a document cannot have");
        }
        else
        {
            const char * const name_begin = p;
            scanTokenWithInterrupt(p, limit, [&]
            {
                if (!isNameChar(*p))
                    return false;
                ++p;
                return true;
            });
            const std::string_view entity(name_begin, static_cast<size_t>(p - name_begin));
            if (p == limit || *p != ';')
                fail("a reference to an entity is not valid");
            ++p;

            if (entity == "lt")
                code = '<';
            else if (entity == "gt")
                code = '>';
            else if (entity == "amp")
                code = '&';
            else if (entity == "quot")
                code = '"';
            else if (entity == "apos")
                code = '\'';
            else
                fail("an entity is not defined");
        }

        if (!sink)
            return;
        if (code < 0x80)
        {
            *sink += static_cast<char>(code);
        }
        else if (code < 0x800)
        {
            *sink += static_cast<char>(0xC0 | (code >> 6));
            *sink += static_cast<char>(0x80 | (code & 0x3F));
        }
        else if (code < 0x10000)
        {
            *sink += static_cast<char>(0xE0 | (code >> 12));
            *sink += static_cast<char>(0x80 | ((code >> 6) & 0x3F));
            *sink += static_cast<char>(0x80 | (code & 0x3F));
        }
        else
        {
            *sink += static_cast<char>(0xF0 | (code >> 18));
            *sink += static_cast<char>(0x80 | ((code >> 12) & 0x3F));
            *sink += static_cast<char>(0x80 | ((code >> 6) & 0x3F));
            *sink += static_cast<char>(0x80 | (code & 0x3F));
        }
    }

    /// `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>`, at the very beginning of the document.
    void readDeclaration()
    {
        pos += 5;

        std::string_view value;
        if (!readPseudoAttribute("version", true, value))
            fail("the XML declaration has no version");
        /// The digits of the version can be all of a text of gigabytes: see `skipWithInterrupt`.
        const bool is_version = value.size() >= 2 && value[0] == '1' && value[1] == '.'
            && skipWithInterrupt(value, 2, [](char c) { return isDigit(c); }) == value.size();
        if (!is_version)
            fail("the version of XML is not supported");

        const bool has_encoding = readPseudoAttribute("encoding", true, value);
        if (has_encoding && !isSupportedEncoding(value))
            fail("the encoding of the document is not supported");

        /// As in the reader of PostGIS, whitespace is not needed between `encoding` and `standalone`.
        if (readPseudoAttribute("standalone", !has_encoding, value) && value != "yes" && value != "no")
            fail("the XML declaration is not valid");

        skipSpaces();
        if (!startsWith("?>"))
            fail("the XML declaration is not valid");
        pos += 2;
    }

    /// The bytes of the document are read as they are, so the encoding must keep the characters of ASCII as they are,
    /// and must not have their bytes inside of the other characters: UTF-8, ASCII, and the families of ISO 8859,
    /// of the code pages of Windows, of KOI8 and of EUC, under the names that PostGIS knows.
    static bool isSupportedEncoding(std::string_view name)
    {
        static constexpr std::string_view names[] = {"utf-8", "utf8", "us-ascii", "ascii", "koi8-r", "koi8-u", "koi8-ru", "koi8-t",
            "euc-jp", "euc-kr", "euc-cn", "euc-tw", "euc-jisx0213"};
        for (const std::string_view supported : names)
            if (equalsIgnoreCase(name, supported))
                return true;

        /// A name with a number: the bit `n` of `numbers` tells if the encoding with the number `n` exists.
        struct Family
        {
            std::string_view prefix;
            UInt32 numbers;
        };
        static constexpr Family families[] = {
            {"iso-8859-", 0x1EFFE}, {"iso8859-", 0x1EFFE}, {"iso_8859-", 0x1C7FE},
            {"latin", 0x7FE}, {"windows-125", 0x1FF}, {"cp125", 0x1FF}};
        for (const Family & family : families)
        {
            const size_t prefix_size = family.prefix.size();
            if (name.size() <= prefix_size || name.size() > prefix_size + 2
                || !equalsIgnoreCase(name.substr(0, prefix_size), family.prefix))
                continue;
            const std::string_view digits = name.substr(prefix_size);
            if (!isDigit(digits[0]) || (digits.size() == 2 && (digits[0] == '0' || !isDigit(digits[1]))))
                return false;
            UInt32 number = static_cast<UInt32>(digits[0] - '0');
            if (digits.size() == 2)
                number = number * 10 + static_cast<UInt32>(digits[1] - '0');
            return number < 32 && ((family.numbers >> number) & 1) != 0;
        }
        return false;
    }

    bool readPseudoAttribute(std::string_view attribute_name, bool requires_space, std::string_view & value)
    {
        const char * const from = pos;
        if ((skipSpaces() == 0 && requires_space) || !startsWith(attribute_name))
        {
            pos = from;
            return false;
        }
        pos += attribute_name.size();
        skipSpaces();
        expect('=', "the XML declaration is not valid");
        skipSpaces();
        if (pos == end || (*pos != '"' && *pos != '\''))
            fail("the XML declaration is not valid");
        const char quote = *pos;
        ++pos;
        const char * const value_begin = pos;
        /// The value can be all of a text of gigabytes: see `scanTokenWithInterrupt`.
        scanTokenWithInterrupt(pos, end, [&]
        {
            if (*pos == quote)
                return false;
            ++pos;
            return true;
        });
        if (pos == end)
            fail("the XML declaration is not valid");
        value = std::string_view(value_begin, static_cast<size_t>(pos - value_begin));
        ++pos;
        return true;
    }

    /// What can be around the root element: whitespace, comments and processing instructions.
    void skipMisc()
    {
        while (true)
        {
            checkInterrupt();
            skipSpaces();
            if (startsWith("<!--"))
                skipComment();
            else if (startsWith("<?"))
                skipProcessingInstruction();
            else
                break;
        }
    }

    void skipComment()
    {
        pos += 4;
        const std::string_view rest(pos, static_cast<size_t>(end - pos));
        const size_t length = findInTextWithInterrupt(rest, "--");
        if (length == std::string_view::npos)
            fail("a comment is not closed");
        checkCharacters(pos, pos + length);
        pos += length + 2;
        if (pos == end || *pos != '>')
            fail("'--' inside of a comment");
        ++pos;
    }

    void skipProcessingInstruction()
    {
        pos += 2;
        const std::string_view target = readName();
        if (equalsIgnoreCase(target, "xml"))
            fail("the XML declaration is not at the beginning of the document");
        if (!startsWith("?>") && skipSpaces() == 0)
            fail("a processing instruction is not valid");
        const std::string_view rest(pos, static_cast<size_t>(end - pos));
        const size_t length = findInTextWithInterrupt(rest, "?>");
        if (length == std::string_view::npos)
            fail("a processing instruction is not closed");
        checkCharacters(pos, pos + length);
        pos += length + 2;
    }

    void readCharacterData(String * sink)
    {
        /// The text of an element can be the coordinates of tens of millions of points, a gigabyte: it is gone
        /// through in blocks, with a look at the query between them, and the string that takes it grows
        /// with looks as well.
        constexpr size_t block_size = 1 << 20;
        const char * run_begin = pos;
        while (pos < end && *pos != '<')
        {
            const char * const block_begin = pos;
            const char * const block_end = pos + std::min<size_t>(static_cast<size_t>(end - pos), block_size);
            while (pos < block_end && *pos != '<')
            {
                if (*pos == '&')
                {
                    checkInterrupt();
                    if (sink)
                        sink->append(run_begin, pos);
                    readReference(pos, end, sink);
                    run_begin = pos;
                    continue;
                }
                if (*pos == ']' && startsWith("]]>"))
                    fail("']]>' in character data");
                if (isForbidden(*pos))
                    fail("a control character");
                ++pos;
            }
            if (sink)
            {
                reserveMoreWithInterrupt(*sink, static_cast<size_t>(pos - run_begin));
                sink->append(run_begin, pos);
                run_begin = pos;
            }
            /// The text of an element is gone through again by the one who reads it.
            checkInterruptAfterPass(static_cast<size_t>(pos - block_begin));
        }
    }

    void readCharacterDataSection(String * sink)
    {
        pos += 9;
        const std::string_view rest(pos, static_cast<size_t>(end - pos));
        const size_t length = findInTextWithInterrupt(rest, "]]>");
        if (length == std::string_view::npos)
            fail("a CDATA section is not closed");
        checkCharacters(pos, pos + length);
        if (sink)
            appendWithInterrupt(*sink, pos, pos + length);
        pos += length + 3;
    }

    /// `<name attribute="value" ...>` or `<name .../>`: the element becomes the current one.
    void readStartTag()
    {
        ++pos;
        const std::string_view tag_name = readName();
        const char * const attributes_begin = pos;

        attribute_names.clear();
        bool is_empty_tag = false;
        while (true)
        {
            checkInterrupt();
            const bool has_space = skipSpaces() != 0;
            if (pos == end)
                fail("a start tag is not closed");
            if (*pos == '>')
            {
                ++pos;
                break;
            }
            if (*pos == '/')
            {
                ++pos;
                expect('>', "a start tag is not valid");
                is_empty_tag = true;
                break;
            }
            if (!has_space)
                fail("a start tag is not valid");

            attribute_names.push_back(readName());
            skipSpaces();
            expect('=', "an attribute has no value");
            skipSpaces();
            if (pos == end || (*pos != '"' && *pos != '\''))
                fail("the value of an attribute is not quoted");
            const char quote = *pos;
            ++pos;
            scanTokenWithInterrupt(pos, end, [&]
            {
                if (*pos == quote)
                    return false;
                if (*pos == '<')
                    fail("'<' in the value of an attribute");
                if (isForbidden(*pos))
                    fail("a control character");
                if (*pos == '&')
                {
                    checkInterrupt();
                    readReference(pos, end, nullptr);
                }
                else
                    ++pos;
                return true;
            });
            if (pos == end)
                fail("the value of an attribute is not closed");
            ++pos;
        }

        if (attribute_names.size() > 1)
        {
            interruptibleSort(attribute_names.begin(), attribute_names.end(), std::less<>());
            if (std::adjacent_find(attribute_names.begin(), attribute_names.end()) != attribute_names.end())
                fail("an attribute is repeated");
        }

        if (stack.size() >= MAX_DEPTH)
            fail("the elements are nested too deep");

        Element element;
        element.name = tag_name;
        element.attributes_begin = attributes_begin;
        element.attributes_end = pos;
        element.is_empty_tag = is_empty_tag;
        stack.push_back(element);
    }

    void closeElement()
    {
        closed_had_child_nodes = stack.back().has_child_nodes;
        stack.pop_back();
    }

    /// Reads one piece of the content of the current element. The character data is appended to `sink`, if there
    /// is one.
    Token next(String * sink)
    {
        /// Every loop over the content of an element takes a piece of it here for a step.
        checkInterrupt();

        if (stack.back().is_empty_tag)
        {
            closeElement();
            return Token::End;
        }
        if (pos == end)
            fail("an element is not closed");

        if (*pos != '<')
        {
            stack.back().has_child_nodes = true;
            readCharacterData(sink);
            return Token::Text;
        }

        if (startsWith("</"))
        {
            pos += 2;
            if (readName() != stack.back().name)
                fail("an end tag does not match the start tag");
            skipSpaces();
            expect('>', "an end tag is not valid");
            closeElement();
            return Token::End;
        }

        stack.back().has_child_nodes = true;
        if (startsWith("<!--"))
        {
            skipComment();
            return Token::Other;
        }
        if (startsWith("<![CDATA["))
        {
            readCharacterDataSection(sink);
            return Token::Text;
        }
        if (startsWith("<?"))
        {
            skipProcessingInstruction();
            return Token::Other;
        }
        readStartTag();
        return Token::Start;
    }
};


/** The readers of the geometries of GML and KML. A geometry is built in the order of the document; the functions
  * that read an element are called when its start tag has been read, and return when its end tag has.
  */
class MarkupGeometryReader
{
public:
    MarkupGeometryReader(std::string_view document, std::string_view format, GeometryOrCollection & result_)
        : xml(document, format), result(result_)
    {
    }

    void readGML()
    {
        xml.readRoot();

        if (xml.name() == "MultiGeometry")
        {
            is_in_collection = true;
            result.startCollection();
            readCollectionOfGML(1);

            /// See `readMultiOfGML`: PostGIS fails for an empty geometry among the members of a collection, and of
            /// the multi-geometries inside of it, if no position of the document is without the third coordinate.
            if (has_empty_member_of_collection && !has_position_without_z)
                xml.fail("an empty geometry is in a geometry collection without positions of two coordinates");

            /// With such a position PostGIS makes the geometry two-dimensional: see `EmptyCollections`.
            if (has_position_without_z)
                empty_collections.removeFrom(result);
        }
        else
        {
            geometry = &result.startGeometry();
            if (!readGeometryOfGML())
                xml.fail("the root element is not a geometry of GML");
        }

        xml.finish();
    }

    void readKML()
    {
        xml.readRoot();

        const std::string_view name = xml.name();
        if (name == "MultiGeometry")
        {
            /// The geometries of every type are read into a member of the result of their own, as the parts
            /// of a multi-geometry, and the result is made of these members then.
            result.startCollection();
            for (const GeometryType type : SINGLE_TYPES_OF_KML)
                result.addMember(type);
            readMultiGeometryOfKML();
            takeMultiGeometryOfKML();
        }
        else
        {
            geometry = &result.startGeometry();
            GeometryType type = GeometryType::Point;
            if (name == "Point")
            {
                readPointOfKML();
            }
            else if (name == "LineString")
            {
                type = GeometryType::LineString;
                readLineStringOfKML();
            }
            else if (name == "Polygon")
            {
                type = GeometryType::Polygon;
                readPolygonOfKML();
            }
            else
            {
                xml.fail("the root element is not a geometry of KML");
            }
            geometry->type = type;
        }

        xml.finish();
    }

private:
    /// What a member of a multi-geometry of GML is.
    enum class Kind : UInt8
    {
        Point,
        Line,
        Polygon,
    };

    /// The positions of one sequence, which are the last points of `geometry`. The third coordinates are not kept,
    /// but two points are the same only if their third coordinates are, when all points of the sequence have them.
    struct Positions
    {
        size_t size = 0;
        bool has_z = true;
        Float64 first_z = 0;
        Float64 last_z = 0;
    };

    XMLReader xml;
    GeometryOrCollection & result;
    /// The geometry that is read now: the result, or a member of the collection.
    Geometry * geometry = nullptr;

    /// The root element of GML is a `MultiGeometry`, and whether an empty geometry is among its members or among
    /// the members of the multi-geometries inside of it.
    bool is_in_collection = false;
    bool has_empty_member_of_collection = false;
    /// The collections of GML whose members are all empty.
    EmptyCollections empty_collections;

    /// The types of the geometries of a `MultiGeometry` of KML, the types of several geometries of one type,
    /// and the numbers of the geometries of every type that were read, with the ones of the `MultiGeometry`
    /// elements inside of it.
    static constexpr size_t TYPE_COUNT_OF_KML = 3;
    static constexpr GeometryType SINGLE_TYPES_OF_KML[TYPE_COUNT_OF_KML]
        = {GeometryType::Point, GeometryType::LineString, GeometryType::Polygon};
    static constexpr GeometryType MULTI_TYPES_OF_KML[TYPE_COUNT_OF_KML]
        = {GeometryType::MultiPoint, GeometryType::MultiLineString, GeometryType::MultiPolygon};
    size_t counts_of_kml[TYPE_COUNT_OF_KML] = {};

    /// The character data of an element, and the part of it without the whitespace around.
    String text;
    size_t text_begin = 0;
    size_t text_end = 0;
    String attribute_value;

    /// Whether a position of GML was read, and whether one without the third coordinate was.
    bool has_position = false;
    bool has_position_without_z = false;

    /// The rings of the polygon that is being read.
    struct Ring
    {
        bool is_exterior = false;
        /// What the check of the third coordinates of a ring of GML needs.
        bool is_closed_in_z = true;
        bool has_position_without_z = false;
    };
    Vector<Ring> rings;
    Vector<Point> scratch_points;
    Vector<UInt64> scratch_ends;

    static bool isOtherGeometryOfGML(std::string_view name)
    {
        return name == "MultiGeometry" || name == "Triangle" || name == "Tin" || name == "TriangulatedSurface"
            || name == "PolyhedralSurface";
    }

    /// PostGIS reads the geometry that an element refers to in place of the element.
    void checkNoReference()
    {
        if (xml.hasReference(attribute_value))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "References to other elements (`xlink:href`) are not supported in GML");
    }

    void addPosition(Positions & positions, Float64 x, Float64 y, const Float64 * z)
    {
        geometry->add(x, y);
        has_position = true;
        has_position_without_z = has_position_without_z || !z;
        const Float64 z_or_zero = z ? *z : 0;
        if (positions.size == 0)
            positions.first_z = z_or_zero;
        positions.last_z = z_or_zero;
        positions.has_z = positions.has_z && z;
        ++positions.size;
    }

    /// Whether a sequence that ends at the end of `geometry` is closed.
    [[nodiscard]] bool isClosed(const Positions & positions) const
    {
        const size_t count = geometry->points.size();
        return samePoint(geometry->points[count - positions.size], geometry->points[count - 1])
            && (!positions.has_z || sameBits(positions.first_z, positions.last_z));
    }

    /// Reads the character data of the current element up to its end.
    void readTrimmedText()
    {
        text.clear();
        xml.readText(text);
        /// The whitespace can be gigabytes: the loops look at the query as they go.
        text_begin = skipWithInterrupt(text, 0, isSpace);
        text_end = text.size();
        while (text_end > text_begin && isSpace(text[text_end - 1]))
        {
            checkInterruptAtStep(text_end);
            --text_end;
        }
    }

    /// The rings of a polygon were added in the order of the document. Leaves the exterior ring, the last one if
    /// there are several, and the interior rings after it.
    void arrangeRings(size_t points_begin, size_t parts_begin)
    {
        const size_t ring_count = rings.size();
        size_t exterior = ring_count;
        size_t exterior_count = 0;
        for (size_t i = 0; i < ring_count; ++i)
        {
            if (rings[i].is_exterior)
            {
                exterior = i;
                ++exterior_count;
            }
        }
        /// The rings were counted when they were read, and this is one more pass over them.
        checkInterruptAfterPass(ring_count);
        if (exterior == ring_count)
            xml.fail("a polygon has no exterior ring");
        if (exterior == 0 && exterior_count == 1)
            return;

        /// The points of the polygon are copied and written again in the other order: both are passes over
        /// what can be millions of points, so the copy is made in blocks, with a look at the query between them
        /// (`addPart` does the same).
        scratch_points.clear();
        scratch_points.reserve(geometry->points.size() - points_begin);
        appendWithInterrupt(scratch_points, geometry->points.data() + points_begin, geometry->points.data() + geometry->points.size());
        scratch_ends.assign(geometry->part_ends.begin() + static_cast<std::ptrdiff_t>(parts_begin), geometry->part_ends.end());
        checkInterruptAfterPass(scratch_ends.size());
        geometry->points.resize(points_begin);
        geometry->part_ends.resize(parts_begin);

        auto add_ring = [&](size_t ring)
        {
            const size_t ring_begin = ring == 0 ? 0 : scratch_ends[ring - 1] - points_begin;
            const size_t ring_end = scratch_ends[ring] - points_begin;
            geometry->addPart(PointsView(scratch_points.data() + ring_begin, ring_end - ring_begin));
            /// The points of a ring that is shorter than the period of the looks.
            checkInterruptAfterPass(ring_end - ring_begin);
        };

        add_ring(exterior);
        for (size_t i = 0; i < ring_count; ++i)
        {
            checkInterrupt();
            if (!rings[i].is_exterior)
                add_ring(i);
        }
    }

    /// GML.

    Float64 readNumberOfGML(size_t from, size_t to, bool can_start_with_whitespace)
    {
        /// The number has been found, and it is gone through twice more: its step is counted where it is parsed.
        checkInterruptAfterToken(to - from);
        Float64 value = 0;
        if (!parseNumberOfGML(std::string_view(text.data() + from, to - from), can_start_with_whitespace, value))
            xml.fail("cannot parse a number");
        return value;
    }

    void readSeparator(std::string_view name, char & separator, bool can_be_empty)
    {
        if (!xml.attribute(name, attribute_value))
            return;
        if (attribute_value.empty() && can_be_empty)
        {
            /// No character: the text does not have the zero one.
            separator = 0;
            return;
        }
        if (attribute_value.size() != 1 || isDigit(attribute_value[0]))
            xml.fail("a separator of 'coordinates' is not one character");
        separator = attribute_value[0];
    }

    /** The texts of the positions are read as PostGIS reads them, which is more than the numbers and the separators.
      * A number ends at a separator, or at the end of the text, if there is a digit after the number before it:
      * so what has no digits is skipped at the end of the text (`1 2 x` is a position), and is a part of the next
      * number anywhere else, which is an error (`1 x 2`). Whitespace can be after a number (`1 2&#10; 3 4`).
      */

    /// `<gml:coordinates>1,2 3,4</gml:coordinates>`: the numbers of a position are separated by `cs`, and the
    /// positions by one `ts`. The character `decimal` is the point of the numbers; the point itself is read too.
    void readCoordinatesOfGML(Positions & positions)
    {
        char cs = ',';
        char ts = ' ';
        char decimal = '.';
        readSeparator("cs", cs, false);
        readSeparator("ts", ts, false);
        readSeparator("decimal", decimal, true);
        if (cs == ts || cs == decimal || ts == decimal)
            xml.fail("the separators of 'coordinates' are the same");

        text.clear();
        xml.readText(text);

        /// The text can be gigabytes, and it is gone through here again after `readText`: the loops look at the query
        /// as they go, as the ones of the reader do.
        size_t i = skipWithInterrupt(text, 0, isSpace);

        Float64 values[3] = {0, 0, 0};
        size_t count = 0;
        size_t number_begin = i;
        bool has_digit = false;
        for (; i < text.size(); ++i)
        {
            checkInterruptAtStep(i);
            const char c = text[i];
            has_digit = has_digit || isDigit(c);

            const bool is_last = i + 1 == text.size();
            if (c == cs)
            {
                if (!has_digit)
                    xml.fail("a number is expected before a separator");
            }
            else if (!has_digit || (c != ts && !is_last))
            {
                /// As in PostGIS, the last character of the text is not replaced.
                if (c == decimal)
                    text[i] = '.';
                continue;
            }

            if (count == 3)
                xml.fail("a position has more than three numbers");
            values[count] = readNumberOfGML(number_begin, c == cs || c == ts ? i : i + 1, false);
            ++count;
            number_begin = i + 1;
            has_digit = false;

            if (c != cs)
            {
                if (count < 2)
                    xml.fail("a position has fewer than two numbers");
                addPosition(positions, values[0], values[1], count == 3 ? &values[2] : nullptr);
                count = 0;
            }
        }
        if (count != 0)
            xml.fail("a number is expected after a separator");
    }

    /// The number of the numbers of a position of `pos` and `posList`: the attribute `srsDimension`, or `dimension`
    /// of the older documents; 2 by default. The number is read as the function `atoi` of C reads it.
    size_t readDimensionOfGML()
    {
        if (!xml.attribute("srsDimension", attribute_value) && !xml.attribute("dimension", attribute_value))
            return 2;

        /// The value has been read with looks at the query, and it is gone through once more here: it can be megabytes
        /// of whitespace or of zeros before the digit, so both runs are gone through with looks at the query as well.
        size_t i = skipWithInterrupt(attribute_value, 0, [](char c) { return isSpace(c) || c == '\v' || c == '\f'; });
        const bool is_negative = i < attribute_value.size() && attribute_value[i] == '-';
        if (i < attribute_value.size() && (attribute_value[i] == '-' || attribute_value[i] == '+'))
            ++i;
        size_t dimension = 0;
        const char * digit = attribute_value.data() + i;
        scanTokenWithInterrupt(digit, attribute_value.data() + attribute_value.size(), [&]
        {
            if (!isDigit(*digit))
                return false;
            dimension = std::min<size_t>(dimension * 10 + static_cast<size_t>(*digit - '0'), 1000);
            ++digit;
            return true;
        });

        if (is_negative || (dimension != 2 && dimension != 3))
            xml.fail("the dimension of the positions is not 2 or 3");
        return dimension;
    }

    /// `<gml:pos>1 2</gml:pos>` and `<gml:posList>1 2 3 4</gml:posList>`: the numbers are separated by spaces.
    /// Whitespace can be before a number too.
    void readPosOfGML(Positions & positions, bool is_list)
    {
        const size_t dimension = readDimensionOfGML();
        text.clear();
        xml.readText(text);

        Float64 values[3] = {0, 0, 0};
        size_t count = 0;
        size_t number_begin = 0;
        bool has_digit = false;
        /// See `readCoordinatesOfGML`.
        for (size_t i = 0; i < text.size(); ++i)
        {
            checkInterruptAtStep(i);
            const char c = text[i];
            has_digit = has_digit || isDigit(c);

            const bool is_last = i + 1 == text.size();
            if (!has_digit || (c != ' ' && !is_last))
                continue;

            if (count == dimension)
                xml.fail("the number of the coordinates does not match the dimension of the positions");
            values[count] = readNumberOfGML(number_begin, c == ' ' ? i : i + 1, true);
            ++count;
            number_begin = i + 1;
            has_digit = false;

            if (!is_list)
                continue;
            if (count == dimension)
            {
                addPosition(positions, values[0], values[1], dimension == 3 ? &values[2] : nullptr);
                count = 0;
            }
            else if (is_last)
            {
                /// The numbers at the end that do not make a position are an error only if the text ends with them.
                xml.fail("the number of the coordinates does not match the dimension of the positions");
            }
        }

        if (is_list)
            return;
        if (count != dimension)
            xml.fail("the number of the coordinates does not match the dimension of the positions");
        addPosition(positions, values[0], values[1], dimension == 3 ? &values[2] : nullptr);
    }

    /// `<gml:coord><gml:X>1</gml:X><gml:Y>2</gml:Y></gml:coord>`
    void readCoordOfGML(Positions & positions)
    {
        bool has_value[3] = {false, false, false};
        Float64 values[3] = {0, 0, 0};
        while (xml.nextChild())
        {
            const std::string_view name = xml.name();
            size_t index = 3;
            if (name == "X")
                index = 0;
            else if (name == "Y")
                index = 1;
            else if (name == "Z")
                index = 2;
            if (index == 3)
            {
                xml.skipElement();
                continue;
            }
            if (has_value[index])
                xml.fail("a coordinate of 'coord' is repeated");
            has_value[index] = true;
            text.clear();
            xml.readText(text);
            values[index] = readNumberOfGML(0, text.size(), true);
        }
        if (!has_value[0] || !has_value[1])
            xml.fail("'coord' has no X or no Y");
        addPosition(positions, values[0], values[1], has_value[2] ? &values[2] : nullptr);
    }

    /// The positions of an element: of all the forms, in the order of the document.
    void readPositionsOfGML(Positions & positions)
    {
        while (xml.nextChild())
        {
            const std::string_view name = xml.name();
            if (name == "coordinates")
            {
                readCoordinatesOfGML(positions);
            }
            else if (name == "pos")
            {
                readPosOfGML(positions, false);
            }
            else if (name == "posList")
            {
                readPosOfGML(positions, true);
            }
            else if (name == "coord")
            {
                readCoordOfGML(positions);
            }
            else if (name == "pointProperty" || name == "pointRep")
            {
                /// A point as an element `Point`.
                bool has_point = false;
                while (xml.nextChild())
                {
                    if (has_point || xml.name() != "Point")
                    {
                        xml.skipElement();
                        continue;
                    }
                    has_point = true;
                    checkNoReference();
                    const size_t size_before = positions.size;
                    readPositionsOfGML(positions);
                    if (positions.size != size_before + 1)
                        xml.fail("a point does not have one position");
                }
                if (!has_point)
                    xml.fail("a property has no point");
            }
            else
            {
                xml.skipElement();
            }
        }
    }

    void readPointOfGML()
    {
        checkNoReference();
        Positions positions;
        readPositionsOfGML(positions);
        /// An element without content is an empty point.
        if (positions.size != (xml.hadChildNodes() ? 1 : 0))
            xml.fail("a point does not have one position");
    }

    void readLineStringOfGML()
    {
        checkNoReference();
        Positions positions;
        readPositionsOfGML(positions);
        if (xml.hadChildNodes() && positions.size < 2)
            xml.fail("a line has fewer than two positions");
    }

    /** PostGIS reads the positions of GML as the ones with three coordinates, and makes the geometry two-dimensional
      * when it finds a position without the third one. So the third coordinates are compared, where two positions
      * must be the same, only if all positions that were read before that have them: `has_position_without_z` tells
      * it. The order matters: the exterior rings of a polygon are read before its interior rings, and the segments of
      * a curve are compared after all of them were read.
      */

    /// `<gml:Curve><gml:segments><gml:LineStringSegment>...`: the segments are joined.
    void readCurveOfGML()
    {
        checkNoReference();
        bool has_segments = false;
        bool has_step_of_z = false;
        size_t segment_count = 0;
        Positions previous;
        while (xml.nextChild())
        {
            if (has_segments || xml.name() != "segments")
            {
                xml.skipElement();
                continue;
            }
            has_segments = true;
            while (xml.nextChild())
            {
                if (xml.name() != "LineStringSegment")
                {
                    xml.skipElement();
                    continue;
                }
                if (xml.attribute("interpolation", attribute_value) && attribute_value != "linear")
                    xml.fail("the interpolation of a segment is not linear");

                const size_t segment_begin = geometry->points.size();
                Positions segment;
                readPositionsOfGML(segment);
                if (segment.size < 2)
                    xml.fail("a segment has fewer than two positions");

                if (segment_count != 0)
                {
                    /// A segment starts where the segment before it ends: this point is kept once.
                    if (!samePoint(geometry->points[segment_begin - 1], geometry->points[segment_begin]))
                        xml.fail("a segment does not start at the end of the segment before it");
                    has_step_of_z = has_step_of_z || !sameBits(previous.last_z, segment.first_z);
                    geometry->points.erase(geometry->points.begin() + static_cast<std::ptrdiff_t>(segment_begin));
                }
                previous = segment;
                ++segment_count;
            }
        }
        if (segment_count == 0)
            xml.fail("a curve has no segments");
        if (has_step_of_z && !has_position_without_z)
            xml.fail("a segment does not start at the end of the segment before it");
    }

    /// A ring: four or more positions, the last one is the first one (the negative zero is the zero here).
    /// The third coordinates are not compared: see `checkRingOfGML`.
    Ring readRingOfGML()
    {
        Positions positions;
        readPositionsOfGML(positions);
        if (positions.size < 4)
            xml.fail("a ring has fewer than four positions");

        const Point & first = geometry->points[geometry->points.size() - positions.size];
        const Point & last = geometry->points.back();
        if (first.x != last.x || first.y != last.y)
            xml.fail("a ring is not closed");

        Ring ring;
        ring.is_closed_in_z = positions.first_z == positions.last_z;
        ring.has_position_without_z = !positions.has_z;
        return ring;
    }

    /// `has_position_without_z_before` is what `has_position_without_z` is when PostGIS has read the ring.
    void checkRingOfGML(const Ring & ring, bool has_position_without_z_before)
    {
        if (!ring.is_closed_in_z && !has_position_without_z_before)
            xml.fail("a ring is not closed");
    }

    /// A ring that is a geometry: a polygon.
    void readLoneRingOfGML()
    {
        checkNoReference();
        const Ring ring = readRingOfGML();
        checkRingOfGML(ring, has_position_without_z);
        geometry->endPart();
    }

    void readPolygonOfGML(bool can_be_empty)
    {
        checkNoReference();
        const bool has_position_without_z_before = has_position_without_z;
        const size_t points_begin = geometry->points.size();
        const size_t parts_begin = geometry->part_ends.size();
        rings.clear();
        while (xml.nextChild())
        {
            const std::string_view name = xml.name();
            const bool is_exterior = name == "exterior" || name == "outerBoundaryIs";
            if (!is_exterior && name != "interior" && name != "innerBoundaryIs")
            {
                xml.skipElement();
                continue;
            }
            while (xml.nextChild())
            {
                if (xml.name() != "LinearRing")
                {
                    xml.skipElement();
                    continue;
                }
                Ring ring = readRingOfGML();
                ring.is_exterior = is_exterior;
                geometry->endPart();
                rings.push_back(ring);
            }
        }
        /// An element without content is an empty polygon.
        if (can_be_empty && !xml.hadChildNodes())
            return;

        /// In the order of PostGIS: the exterior rings, then the interior ones.
        bool has_position_without_z_now = has_position_without_z_before;
        for (const bool is_exterior : {true, false})
        {
            for (const Ring & ring : rings)
            {
                if (ring.is_exterior != is_exterior)
                    continue;
                has_position_without_z_now = has_position_without_z_now || ring.has_position_without_z;
                checkRingOfGML(ring, has_position_without_z_now);
            }
            checkInterruptAfterPass(rings.size());
        }
        arrangeRings(points_begin, parts_begin);
    }

    /// `<gml:Surface><gml:patches><gml:PolygonPatch>...`: a surface of one patch is a polygon.
    void readSurfaceOfGML()
    {
        checkNoReference();
        bool has_patches = false;
        size_t patch_count = 0;
        while (xml.nextChild())
        {
            if (has_patches || xml.name() != "patches")
            {
                xml.skipElement();
                continue;
            }
            has_patches = true;
            while (xml.nextChild())
            {
                if (xml.name() != "PolygonPatch")
                {
                    xml.skipElement();
                    continue;
                }
                if (xml.attribute("interpolation", attribute_value) && attribute_value != "planar")
                    xml.fail("the interpolation of a patch is not planar");
                ++patch_count;
                if (patch_count > 1)
                    xml.fail("a surface has more than one patch");
                readPolygonOfGML(false);
            }
        }
        if (patch_count == 0)
            xml.fail("a surface has no patches");
    }

    /// Reads the geometry of the current element, which is not a collection, into `geometry`.
    /// Returns false, having read nothing, if the element is not a geometry of GML.
    bool readGeometryOfGML()
    {
        const std::string_view name = xml.name();
        GeometryType type = GeometryType::Point;
        if (name == "Point")
        {
            readPointOfGML();
        }
        else if (name == "LineString")
        {
            type = GeometryType::LineString;
            readLineStringOfGML();
        }
        else if (name == "Curve")
        {
            type = GeometryType::LineString;
            readCurveOfGML();
        }
        else if (name == "Polygon")
        {
            type = GeometryType::Polygon;
            readPolygonOfGML(true);
        }
        else if (name == "LinearRing")
        {
            type = GeometryType::Polygon;
            readLoneRingOfGML();
        }
        else if (name == "Surface")
        {
            type = GeometryType::Polygon;
            readSurfaceOfGML();
        }
        else if (name == "MultiPoint")
        {
            type = GeometryType::MultiPoint;
            readMultiOfGML("pointMember", "pointMembers", Kind::Point);
        }
        else if (name == "MultiLineString")
        {
            type = GeometryType::MultiLineString;
            readMultiOfGML("lineStringMember", {}, Kind::Line);
        }
        else if (name == "MultiCurve")
        {
            type = GeometryType::MultiLineString;
            readMultiOfGML("curveMember", "curveMembers", Kind::Line);
        }
        else if (name == "MultiPolygon")
        {
            type = GeometryType::MultiPolygon;
            readMultiOfGML("polygonMember", {}, Kind::Polygon);
        }
        else if (name == "MultiSurface")
        {
            type = GeometryType::MultiPolygon;
            readMultiOfGML("surfaceMember", "surfaceMembers", Kind::Polygon);
        }
        else if (isOtherGeometryOfGML(name))
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Geometries of the type {} are not supported", name);
        }
        else
        {
            return false;
        }

        geometry->type = type;
        return true;
    }

    /// `<gml:MultiGeometry><gml:geometryMember>...</gml:geometryMember>...</gml:MultiGeometry>`: a collection
    /// of geometries of any types, which are added to the result as its members; the members of a `MultiGeometry`
    /// inside of it are added in its place.
    ///
    /// As PostGIS reads it: a member is the first element inside of `geometryMember`, `pointMember`, `lineStringMember`
    /// or `polygonMember`, whatever its type is; the other elements are skipped, and the members are read up to
    /// an element of a member without content.
    ///
    /// Returns whether all the members are empty.
    bool readCollectionOfGML(size_t depth)
    {
        if (depth > MAX_GEOMETRY_COLLECTION_NESTING_DEPTH)
            throw Exception(
                ErrorCodes::TOO_DEEP_RECURSION,
                "Cannot parse a geometry from GML: geometry collections are nested deeper than {} levels",
                MAX_GEOMETRY_COLLECTION_NESTING_DEPTH);

        checkNoReference();
        const size_t members_begin = result.size;
        bool is_empty = true;
        bool is_ended = false;
        while (xml.nextChild())
        {
            const std::string_view name = xml.name();
            const bool is_member = name == "geometryMember" || name == "pointMember" || name == "lineStringMember"
                || name == "polygonMember";
            if (is_ended || !is_member)
            {
                xml.skipElement();
                continue;
            }
            if (xml.hasNoContent())
            {
                is_ended = true;
                xml.skipElement();
                continue;
            }

            /// The first element is the geometry.
            bool has_geometry = false;
            while (xml.nextChild())
            {
                if (has_geometry)
                {
                    xml.skipElement();
                    continue;
                }
                has_geometry = true;

                if (xml.name() == "MultiGeometry")
                {
                    is_empty = readCollectionOfGML(depth + 1) && is_empty;
                    continue;
                }

                geometry = &result.addMember(GeometryType::Point);
                if (!readGeometryOfGML())
                    xml.fail("a member of a geometry collection is not a geometry of GML");
                is_empty = is_empty && geometry->points.empty();

                /// An element `Point`, `LineString` or `Polygon` without content. A multi-geometry without members
                /// is not such a geometry for PostGIS.
                const bool is_multi = geometry->type == GeometryType::MultiPoint || geometry->type == GeometryType::MultiLineString
                    || geometry->type == GeometryType::MultiPolygon;
                if (!is_multi && geometry->points.empty())
                    has_empty_member_of_collection = true;
            }
            if (!has_geometry)
                xml.fail("a member of a geometry collection has no geometry");
        }

        if (is_empty)
            empty_collections.add(members_begin, result.size);
        return is_empty;
    }

    /// A geometry inside of a multi-geometry: the current element. Returns false if the geometry is empty.
    bool readMemberOfGML(Kind kind)
    {
        const size_t point_count = geometry->points.size();
        const size_t part_count = geometry->part_ends.size();
        const std::string_view name = xml.name();
        Kind member_kind = Kind::Point;
        if (name == "Point")
        {
            member_kind = Kind::Point;
        }
        else if (name == "LineString" || name == "Curve")
        {
            member_kind = Kind::Line;
        }
        else if (name == "Polygon" || name == "LinearRing" || name == "Surface")
        {
            member_kind = Kind::Polygon;
        }
        else if (isOtherGeometryOfGML(name) || name == "MultiPoint" || name == "MultiLineString" || name == "MultiCurve"
            || name == "MultiPolygon" || name == "MultiSurface")
        {
            xml.fail("a multi-geometry has a member of another type");
        }
        else
        {
            xml.fail("a member of a multi-geometry is not a geometry of GML");
        }
        if (member_kind != kind)
            xml.fail("a multi-geometry has a member of another type");

        if (name == "Point")
        {
            /// An empty point cannot be held: it is skipped.
            readPointOfGML();
        }
        else if (name == "LineString")
        {
            readLineStringOfGML();
            geometry->endPart();
        }
        else if (name == "Curve")
        {
            readCurveOfGML();
            geometry->endPart();
        }
        else if (name == "Polygon")
        {
            readPolygonOfGML(true);
            geometry->endPolygon();
        }
        else if (name == "LinearRing")
        {
            readLoneRingOfGML();
            geometry->endPolygon();
        }
        else
        {
            readSurfaceOfGML();
            geometry->endPolygon();
        }
        return kind == Kind::Polygon ? geometry->part_ends.size() != part_count : geometry->points.size() != point_count;
    }

    /// The members are in the elements `member`, one in each, and in the elements `members`, if the multi-geometry
    /// has this form (the multi-geometries of GML 3 do). The other elements are skipped.
    void readMultiOfGML(std::string_view member, std::string_view members, Kind kind)
    {
        checkNoReference();
        const bool is_of_version_3 = !members.empty() && member != "pointMember";
        bool has_empty_member = false;
        while (xml.nextChild())
        {
            const std::string_view name = xml.name();
            if (name == member)
            {
                /// The first element is the geometry.
                bool has_geometry = false;
                while (xml.nextChild())
                {
                    if (has_geometry)
                    {
                        xml.skipElement();
                        continue;
                    }
                    has_geometry = true;
                    has_empty_member = !readMemberOfGML(kind) || has_empty_member;
                }
                if (!has_geometry && xml.hadChildNodes())
                    xml.fail("a member of a multi-geometry has no geometry");
            }
            else if (!members.empty() && name == members)
            {
                while (xml.nextChild())
                    has_empty_member = !readMemberOfGML(kind) || has_empty_member;
            }
            else if (member == "surfaceMember" && name == "Polygon")
            {
                /// A polygon of a `MultiSurface` can be without the element of a member.
                has_empty_member = !readMemberOfGML(kind) || has_empty_member;
            }
            else
            {
                xml.skipElement();
            }
        }

        /// PostGIS reads the positions as the ones with three coordinates and the empty geometries as the ones with
        /// two, and then makes everything two-dimensional if a position has no third coordinate. If none is such,
        /// it fails for an empty geometry among the members; but it reads a `MultiCurve` and a `MultiSurface` of
        /// only empty geometries. For a multi-geometry that is a member of a collection it is known at the end
        /// of the document, where a position after the multi-geometry counts too: the collection checks it.
        if (is_in_collection)
        {
            has_empty_member_of_collection = has_empty_member_of_collection || has_empty_member;
            return;
        }
        if (has_empty_member && !has_position_without_z && (has_position || !is_of_version_3))
            xml.fail("an empty geometry is in a multi-geometry without positions of two coordinates");
    }

    /// KML.

    /// `<coordinates>1,2 3,4</coordinates>`, or `1,2,100 3,4,200` with the altitudes. The numbers of a position are
    /// separated by commas, and the positions by whitespace; whitespace next to a comma does not separate positions.
    Positions readCoordinatesOfKML()
    {
        readTrimmedText();

        Positions positions;
        size_t dimension = 0;
        Float64 values[3] = {0, 0, 0};
        size_t count = 0;
        bool has_separator = false;

        auto end_position = [&]
        {
            if (count < 2)
                xml.fail("a position has fewer than two numbers");
            if (dimension != 0 && dimension != count)
                xml.fail("the positions have different numbers of coordinates");
            dimension = count;
            addPosition(positions, values[0], values[1], count == 3 ? &values[2] : nullptr);
            count = 0;
        };

        /// The text can be gigabytes, and it is gone through here again after it is read: the loops look at the query
        /// as they go, as the ones of the reader do.
        const std::string_view coordinates(text.data(), text_end);
        size_t i = text_begin;
        while (i < text_end)
        {
            checkInterruptAtStep(i);
            const char c = text[i];
            if (isSpace(c))
            {
                ++i;
                continue;
            }
            if (c == ',')
            {
                has_separator = true;
                ++i;
                continue;
            }
            if (!isDigit(c) && c != '+' && c != '-' && c != '.')
                xml.fail("cannot parse a number");

            const size_t number_begin = i;
            i = skipWithInterrupt(coordinates, i, [](char x) { return x != ',' && !isSpace(x); });
            Float64 value = 0;
            if (!parseNumberOfKML(std::string_view(text.data() + number_begin, i - number_begin), value))
                xml.fail("cannot parse a number");

            /// A number that does not follow a comma starts a position.
            if (count != 0 && !has_separator)
                end_position();
            if (count == 3)
                xml.fail("a position has more than three numbers");
            values[count] = value;
            ++count;
            has_separator = false;
        }
        /// As in PostGIS, the numbers of the last position are dropped if a comma is after them.
        if (count != 0 && !has_separator)
            end_position();
        return positions;
    }

    /// The first element `coordinates` of the current element; returns false if there is none.
    bool readFirstCoordinatesOfKML(Positions & positions)
    {
        bool has_coordinates = false;
        while (xml.nextChild())
        {
            if (has_coordinates || xml.name() != "coordinates")
            {
                xml.skipElement();
                continue;
            }
            has_coordinates = true;
            positions = readCoordinatesOfKML();
        }
        return has_coordinates;
    }

    void readPointOfKML()
    {
        Positions positions;
        if (!readFirstCoordinatesOfKML(positions) || positions.size != 1)
            xml.fail("a point does not have one position");
    }

    void readLineStringOfKML()
    {
        Positions positions;
        if (!readFirstCoordinatesOfKML(positions) || positions.size < 2)
            xml.fail("a line has fewer than two positions");
    }

    /// A ring: four or more positions; if the last one is not the first one, the ring is closed.
    void readRingOfKML()
    {
        Positions positions;
        if (!readFirstCoordinatesOfKML(positions) || positions.size < 4)
            xml.fail("a ring has fewer than four positions");
        if (!isClosed(positions))
        {
            const Point first = geometry->points[geometry->points.size() - positions.size];
            geometry->add(first);
        }
    }

    void readPolygonOfKML()
    {
        const size_t points_begin = geometry->points.size();
        const size_t parts_begin = geometry->part_ends.size();
        rings.clear();
        size_t exterior_count = 0;
        while (xml.nextChild())
        {
            const std::string_view name = xml.name();
            const bool is_exterior = name == "outerBoundaryIs";
            if (!is_exterior && name != "innerBoundaryIs")
            {
                xml.skipElement();
                continue;
            }
            while (xml.nextChild())
            {
                if (xml.name() != "LinearRing")
                {
                    xml.skipElement();
                    continue;
                }
                if (is_exterior)
                {
                    ++exterior_count;
                    if (exterior_count > 1)
                        xml.fail("a polygon has more than one exterior ring");
                }
                readRingOfKML();
                geometry->endPart();
                Ring ring;
                ring.is_exterior = is_exterior;
                rings.push_back(ring);
            }
        }
        arrangeRings(points_begin, parts_begin);
    }

    /// The geometries of a `MultiGeometry`, with the ones of the `MultiGeometry` elements inside of it: the geometries
    /// of one type are added to the member of the result for this type, as the parts of a multi-geometry.
    void readMultiGeometryOfKML()
    {
        while (xml.nextChild())
        {
            const std::string_view name = xml.name();
            /// The number of the type: a point, a line or a polygon.
            size_t kind = 0;
            const bool is_collection = name == "MultiGeometry";
            if (name == "LineString")
            {
                kind = 1;
            }
            else if (name == "Polygon")
            {
                kind = 2;
            }
            else if (name != "Point" && !is_collection)
            {
                xml.skipElement();
                continue;
            }

            /// As in PostGIS, the geometries of a `MultiGeometry` are read up to a geometry without content.
            if (xml.hasNoContent())
            {
                xml.skipElement();
                while (xml.nextChild())
                    xml.skipElement();
                return;
            }

            if (is_collection)
            {
                readMultiGeometryOfKML();
                continue;
            }

            geometry = &result.collection()[kind];
            ++counts_of_kml[kind];

            if (kind == 0)
            {
                readPointOfKML();
            }
            else if (kind == 1)
            {
                readLineStringOfKML();
                geometry->endPart();
            }
            else
            {
                readPolygonOfKML();
                geometry->endPolygon();
            }
        }
    }

    /// Makes the result of the geometries of a `MultiGeometry`, as PostGIS does it. One geometry is itself,
    /// and several geometries of one type are a multi-geometry. Geometries of different types are a collection
    /// of the points, the lines and the polygons, in this order whatever the order of the document is, each of them
    /// a geometry or a multi-geometry by the same rule; no geometries are a collection without members.
    void takeMultiGeometryOfKML()
    {
        const std::span<Geometry> members = result.collection();
        size_t types = 0;
        for (size_t i = 0; i < TYPE_COUNT_OF_KML; ++i)
        {
            if (counts_of_kml[i] == 0)
                continue;

            Geometry & member = members[i];
            if (counts_of_kml[i] != 1)
            {
                member.type = MULTI_TYPES_OF_KML[i];
            }
            else
            {
                member.type = SINGLE_TYPES_OF_KML[i];
                if (member.type == GeometryType::LineString)
                    member.part_ends.clear();
                else if (member.type == GeometryType::Polygon)
                    member.polygon_ends.clear();
            }

            /// The members with geometries go in front of the ones without, in their order.
            if (types != i)
                std::swap(members[types], member);
            ++types;
        }

        for (size_t i = types; i < TYPE_COUNT_OF_KML; ++i)
            result.removeLastMember();
        if (types == 1)
            std::swap(result.startGeometry(), members[0]);
    }
};

}

namespace
{

/// The result of a reader of collections for a caller that takes one geometry.
void takeGeometry(GeometryOrCollection & result, Geometry & geometry)
{
    if (result.is_collection)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Geometries of the type GeometryCollection are not supported");
    std::swap(result.geometry, geometry);
}

}

void readGML(std::string_view text, GeometryOrCollection & result)
{
    result.startGeometry().clear(GeometryType::Point);
    MarkupGeometryReader(text, "GML", result).readGML();
}

void readGML(std::string_view text, Geometry & geometry)
{
    GeometryOrCollection result;
    std::swap(result.geometry, geometry);
    readGML(text, result);
    takeGeometry(result, geometry);
}

void readKML(std::string_view text, GeometryOrCollection & result)
{
    result.startGeometry().clear(GeometryType::Point);
    MarkupGeometryReader(text, "KML", result).readKML();
}

void readKML(std::string_view text, Geometry & geometry)
{
    GeometryOrCollection result;
    std::swap(result.geometry, geometry);
    readKML(text, result);
    takeGeometry(result, geometry);
}

void geomFromGML(std::string_view text, GeometryOrCollection & result)
{
    readGML(text, result);
}

void geomFromGMLWithSRID(std::string_view text, Int64 /*srid*/, GeometryOrCollection & result)
{
    readGML(text, result);
}

void geomFromKML(std::string_view text, GeometryOrCollection & result)
{
    readKML(text, result);
}

}

}
