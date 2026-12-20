#include <Common/XML/Parser.h>

#include <Common/UTF8Helpers.h>

#include <algorithm>
#include <cstring>


namespace DB::XML
{

namespace
{

constexpr size_t initial_buffer_size = 32768;

/// The classes of bytes for skipping the characters that have no special meaning in a context.
enum ByteClass : uint8_t
{
    Plain,   /// An ASCII character without a special meaning.
    Special, /// An ASCII character that the context has to look at.
    Lead2,   /// The first byte of a UTF-8 sequence of two, three or four bytes.
    Lead3,
    Lead4,
    Invalid, /// A byte that is never allowed: a control character, or a byte that cannot start a UTF-8 sequence.
};

using ByteTable = std::array<uint8_t, 256>;

constexpr ByteTable makeByteTable(std::string_view special)
{
    ByteTable table{};
    for (size_t byte = 0; byte < table.size(); ++byte)
    {
        if (byte < 0x20)
            table[byte] = (byte == '\t' || byte == '\n' || byte == '\r') ? Plain : Invalid;
        else if (byte < 0x80)
            table[byte] = Plain;
        else if (byte < 0xC2)
            table[byte] = Invalid;
        else if (byte < 0xE0)
            table[byte] = Lead2;
        else if (byte < 0xF0)
            table[byte] = Lead3;
        else if (byte < 0xF5)
            table[byte] = Lead4;
        else
            table[byte] = Invalid;
    }
    for (char c : special)
        table[static_cast<uint8_t>(c)] = Special;
    return table;
}

constexpr ByteTable text_table = makeByteTable("<&]\r");
constexpr ByteTable attribute_value_table = makeByteTable("<&\"'\t\n\r");
constexpr ByteTable comment_table = makeByteTable("-\r");
constexpr ByteTable processing_instruction_table = makeByteTable("?\r");
constexpr ByteTable cdata_table = makeByteTable("]\r");
constexpr ByteTable literal_table = makeByteTable("\"'");

enum NameClass : uint8_t
{
    NotName,
    NameStart,    /// Can be anywhere in a name.
    NameContinue, /// Cannot be the first character of a name.
};

constexpr std::array<uint8_t, 128> ascii_name_table = []
{
    std::array<uint8_t, 128> table{};
    for (size_t c = 'a'; c <= 'z'; ++c)
        table[c] = NameStart;
    for (size_t c = 'A'; c <= 'Z'; ++c)
        table[c] = NameStart;
    table['_'] = NameStart;
    table[':'] = NameStart;
    for (size_t c = '0'; c <= '9'; ++c)
        table[c] = NameContinue;
    table['-'] = NameContinue;
    table['.'] = NameContinue;
    return table;
}();

/// The names are those of the fifth edition of XML 1.0. They include all the names of the earlier editions.
bool isNameStartCodePoint(char32_t c)
{
    return (c >= 0xC0 && c <= 0xD6) || (c >= 0xD8 && c <= 0xF6) || (c >= 0xF8 && c <= 0x2FF) || (c >= 0x370 && c <= 0x37D)
        || (c >= 0x37F && c <= 0x1FFF) || (c >= 0x200C && c <= 0x200D) || (c >= 0x2070 && c <= 0x218F) || (c >= 0x2C00 && c <= 0x2FEF)
        || (c >= 0x3001 && c <= 0xD7FF) || (c >= 0xF900 && c <= 0xFDCF) || (c >= 0xFDF0 && c <= 0xFFFD) || (c >= 0x10000 && c <= 0xEFFFF);
}

bool isNameCodePoint(char32_t c)
{
    return isNameStartCodePoint(c) || c == 0xB7 || (c >= 0x300 && c <= 0x36F) || (c >= 0x203F && c <= 0x2040);
}

bool isWhitespace(char c)
{
    return c == ' ' || c == '\t' || c == '\n' || c == '\r';
}

bool isASCIILetter(char c)
{
    return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
}

bool isDigit(char c)
{
    return c >= '0' && c <= '9';
}

bool isHexDigit(char c)
{
    return isDigit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F');
}

/// The length of a UTF-8 sequence by the class of its first byte.
size_t sequenceLength(uint8_t byte_class)
{
    return byte_class - Lead2 + 2;
}

/// Whether the bytes are a well-formed UTF-8 sequence of a character that is allowed in a document:
/// U+FFFE and U+FFFF are not.
bool isValidCharacter(const char * bytes, size_t length)
{
    const auto * sequence = reinterpret_cast<const UInt8 *>(bytes);
    return UTF8::isLegalSequence(sequence, length) && !(sequence[0] == 0xEF && sequence[1] == 0xBF && sequence[2] >= 0xBE);
}

/// The code point of a valid sequence of two to four bytes.
char32_t decodeCharacter(const char * bytes, size_t length)
{
    const auto * sequence = reinterpret_cast<const uint8_t *>(bytes);
    if (length == 2)
        return ((sequence[0] & 0x1F) << 6) | (sequence[1] & 0x3F);
    if (length == 3)
        return ((sequence[0] & 0x0F) << 12) | ((sequence[1] & 0x3F) << 6) | (sequence[2] & 0x3F);
    return ((sequence[0] & 0x07) << 18) | ((sequence[1] & 0x3F) << 12) | ((sequence[2] & 0x3F) << 6) | (sequence[3] & 0x3F);
}

/// Whether a character reference can refer to the code point: the same characters that can be written directly.
bool isCharacterAllowed(char32_t code_point)
{
    if (code_point < 0x20)
        return code_point == '\t' || code_point == '\n' || code_point == '\r';
    return code_point <= 0x10FFFF && !(code_point >= 0xD800 && code_point <= 0xDFFF) && code_point != 0xFFFE && code_point != 0xFFFF;
}

bool equalsCaseInsensitive(std::string_view left, std::string_view right)
{
    return std::ranges::equal(left, right, [](char a, char b)
    {
        auto lower = [](char c) { return (c >= 'A' && c <= 'Z') ? static_cast<char>(c - 'A' + 'a') : c; };
        return lower(a) == lower(b);
    });
}

constexpr std::string_view xml_namespace = "http://www.w3.org/XML/1998/namespace";
constexpr std::string_view xmlns_namespace = "http://www.w3.org/2000/xmlns/";

}


std::string_view getErrorMessage(ErrorCode code)
{
    switch (code)
    {
        case ErrorCode::SyntaxError:
            return "Syntax error";
        case ErrorCode::NoElementFound:
            return "No element found";
        case ErrorCode::InvalidToken:
            return "Invalid token";
        case ErrorCode::UnclosedToken:
            return "Unclosed token";
        case ErrorCode::PartialCharacter:
            return "Partial character";
        case ErrorCode::TagMismatch:
            return "Tag mismatch";
        case ErrorCode::DuplicateAttribute:
            return "Duplicate attribute";
        case ErrorCode::JunkAfterDocumentElement:
            return "Junk after document element";
        case ErrorCode::UndefinedEntity:
            return "Undefined entity";
        case ErrorCode::BadCharacterReference:
            return "Reference to invalid character number";
        case ErrorCode::MisplacedXMLDeclaration:
            return "XML processing instruction not at start of external entity";
        case ErrorCode::UnknownEncoding:
            return "Unknown encoding";
        case ErrorCode::IncorrectEncoding:
            return "Encoding specified in XML declaration is incorrect";
        case ErrorCode::UnclosedCDATASection:
            return "Unclosed CDATA section";
        case ErrorCode::BadXMLDeclaration:
            return "XML declaration not well-formed";
        case ErrorCode::BadPublicIdentifier:
            return "Illegal character(s) in public identifier";
        case ErrorCode::UnboundPrefix:
            return "Unbound prefix";
        case ErrorCode::UndeclaringPrefix:
            return "Must not undeclare prefix";
        case ErrorCode::ReservedPrefixXML:
            return "Reserved prefix 'xml' must not be undeclared or bound to another namespace name";
        case ErrorCode::ReservedPrefixXMLNS:
            return "Reserved prefix 'xmlns' must not be declared or undeclared";
        case ErrorCode::ReservedNamespaceURI:
            return "Prefix must not be bound to one of the reserved namespace names";
        case ErrorCode::InternalSubsetNotSupported:
            return "Internal subset of document type declaration is not supported";
    }
}


Parser::Parser(IInput & input_, IHandler & handler_, const ParserSettings & settings_)
    : handler(handler_)
    , settings(settings_)
    , decoder(input_)
    , buffer(new char[initial_buffer_size])
    , buffer_capacity(initial_buffer_size)
{
}

Parser::~Parser() = default;

void Parser::parse()
{
    while (parseNextTag())
    {
    }
}

Position Parser::getPosition()
{
    advancePosition(token);
    return position;
}

void Parser::fail(ErrorCode code, size_t offset)
{
    advancePosition(offset);
    throw Exception(code, position);
}

/// The input ends where a document cannot end, and nothing is unfinished there.
void Parser::failAtEndOfInput(ErrorCode code)
{
    /// Except for a half of a code unit of UTF-16, which is not a part of any character.
    fail(decoder.hasIncompleteCodeUnit() ? ErrorCode::UnclosedToken : code, pos);
}

/// Counts the lines and the columns up to the offset, which is not before the place that is already counted.
void Parser::advancePosition(size_t offset)
{
    if (offset <= position_offset)
        return;

    const char * data = buffer.get();
    for (size_t i = position_offset; i < offset; ++i)
    {
        char c = data[i];
        if (c == '\n')
        {
            /// The line feed of "\r\n" does not start one more line.
            if (!position_after_carriage_return)
                ++position.line;
            position.column = 0;
            position_after_carriage_return = false;
        }
        else if (c == '\r')
        {
            ++position.line;
            position.column = 0;
            position_after_carriage_return = true;
        }
        else
        {
            /// A column is a character: the continuation bytes of UTF-8 do not count.
            if ((static_cast<uint8_t>(c) & 0xC0) != 0x80)
                ++position.column;
            position_after_carriage_return = false;
        }
    }
    position_offset = offset;
}

/// Starts the next markup or piece of text at `pos`. What is before it will not be looked at again,
/// so this is the only place where the data is moved to the start of the buffer.
void Parser::beginToken()
{
    token = pos;

    /// Move when this copies no more bytes than were parsed since the previous move.
    if (token && end - token <= token)
    {
        advancePosition(token);
        memmove(buffer.get(), buffer.get() + token, end - token);
        pos -= token;
        end -= token;
        position_offset = 0;
        token = 0;
    }
}

/// Reads the next portion of the input to the end of the buffer. It returns false at the end of the input.
/// It keeps the offsets, but not the pointers to the buffer.
bool Parser::fill()
{
    if (input_finished)
        return false;

    if (buffer_capacity - end < InputDecoder::min_read_size)
    {
        size_t new_capacity = buffer_capacity * 2;
        std::unique_ptr<char[]> new_buffer(new char[new_capacity]);
        memcpy(new_buffer.get(), buffer.get(), end);
        buffer = std::move(new_buffer);
        buffer_capacity = new_capacity;
    }

    size_t count = decoder.read(buffer.get() + end, buffer_capacity - end);
    if (!count)
    {
        input_finished = true;
        return false;
    }

    end += count;
    return true;
}

/// Makes `count` bytes available at `pos`. It returns false if the input ends earlier.
bool Parser::ensure(size_t count)
{
    while (end - pos < count)
        if (!fill())
            return false;
    return true;
}

/// The byte at `pos`, or -1 at the end of the input.
int Parser::peek()
{
    if (pos == end && !fill())
        return -1;
    return static_cast<uint8_t>(buffer[pos]);
}

/// Moves `pos` over the characters that are not special in the table, and checks them.
/// It returns the special character at `pos`, or -1 at the end of the input.
int Parser::skipPlain(const ByteTable & table)
{
    while (true)
    {
        const auto * data = reinterpret_cast<const uint8_t *>(buffer.get());
        size_t i = pos;
        while (i < end && table[data[i]] == Plain)
            ++i;
        pos = i;

        if (i == end)
        {
            if (!fill())
                return -1;
            continue;
        }

        uint8_t byte_class = table[data[i]];
        if (byte_class == Special)
            return data[i];
        if (byte_class == Invalid)
            fail(ErrorCode::InvalidToken, pos);

        size_t length = sequenceLength(byte_class);
        if (!ensure(length))
            fail(ErrorCode::PartialCharacter, token);
        if (!isValidCharacter(buffer.get() + pos, length))
            fail(ErrorCode::InvalidToken, pos);
        pos += length;
    }
}

bool Parser::skipWhitespace()
{
    size_t begin = pos;
    while (true)
    {
        int c = peek();
        if (c < 0 || !isWhitespace(static_cast<char>(c)))
            break;
        ++pos;
    }
    return pos != begin;
}

/// Moves `pos` over a name. It returns false if there is no name at `pos`.
bool Parser::skipName()
{
    size_t begin = pos;
    while (true)
    {
        const auto * data = reinterpret_cast<const uint8_t *>(buffer.get());
        while (pos < end && data[pos] < 0x80)
        {
            uint8_t name_class = ascii_name_table[data[pos]];
            if (name_class == NotName || (name_class == NameContinue && pos == begin))
                return pos != begin;
            ++pos;
        }

        if (pos == end)
        {
            if (!fill())
                return pos != begin;
            continue;
        }

        uint8_t byte_class = text_table[data[pos]];
        if (byte_class == Invalid)
            fail(ErrorCode::InvalidToken, pos);

        size_t length = sequenceLength(byte_class);
        if (!ensure(length))
            fail(ErrorCode::PartialCharacter, token);
        if (!isValidCharacter(buffer.get() + pos, length))
            fail(ErrorCode::InvalidToken, pos);

        char32_t code_point = decodeCharacter(buffer.get() + pos, length);
        if (!(pos == begin ? isNameStartCodePoint(code_point) : isNameCodePoint(code_point)))
            return pos != begin;
        pos += length;
    }
}

/// Moves `pos` over a reference to an entity or to a character, and checks its syntax.
void Parser::skipReference()
{
    ++pos;
    int c = peek();
    if (c == '#')
    {
        ++pos;
        c = peek();
        bool hexadecimal = c == 'x';
        if (hexadecimal)
            ++pos;

        size_t digits_begin = pos;
        while (true)
        {
            c = peek();
            if (c < 0 || !(hexadecimal ? isHexDigit(static_cast<char>(c)) : isDigit(static_cast<char>(c))))
                break;
            ++pos;
        }
        if (c >= 0 && (pos == digits_begin || c != ';'))
            fail(ErrorCode::InvalidToken, pos);
    }
    else if (c >= 0)
    {
        if (!skipName() && peek() >= 0)
            fail(ErrorCode::InvalidToken, pos);
        c = peek();
        if (c >= 0 && c != ';')
            fail(ErrorCode::InvalidToken, pos);
    }

    if (c < 0)
        fail(ErrorCode::UnclosedToken, token);
    ++pos;
}

/// The XML declaration: `<?xml version="1.0" encoding="UTF-8" standalone="yes"?>`. `pos` is after "<?xml".
void Parser::parseXMLDeclaration()
{
    /// Find the end first, which also checks the characters.
    size_t declaration_end = 0;
    while (true)
    {
        int special = skipPlain(processing_instruction_table);
        if (special < 0)
            fail(ErrorCode::UnclosedToken, token);
        if (special == '?')
        {
            if (!ensure(2))
                fail(ErrorCode::UnclosedToken, token);
            if (buffer[pos + 1] == '>')
            {
                declaration_end = pos;
                break;
            }
        }
        ++pos;
    }

    const char * data = buffer.get();
    size_t i = token + strlen("<?xml");

    /// The declaration is a list of `name="value"`.
    /// Returns false if the next one is not well-formed: then `i` is the place of the error.
    /// The name is empty if there are no more of them.
    std::string_view name;
    size_t name_begin = 0;
    size_t value_begin = 0;
    size_t value_end = 0;
    auto parse_pseudo_attribute = [&]
    {
        name = {};
        if (i == declaration_end)
            return true;
        if (!isWhitespace(data[i]))
            return false;

        size_t start = i;
        while (i < declaration_end && isWhitespace(data[i]))
            ++i;
        if (i == declaration_end)
        {
            i = start;
            return true;
        }

        name_begin = i;
        while (i < declaration_end && data[i] != '=' && !isWhitespace(data[i]))
        {
            if (static_cast<uint8_t>(data[i]) >= 0x80)
                return false;
            ++i;
        }
        size_t name_end = i;
        while (i < declaration_end && isWhitespace(data[i]))
            ++i;
        if (i == declaration_end || data[i] != '=' || name_end == name_begin)
            return false;
        ++i;
        while (i < declaration_end && isWhitespace(data[i]))
            ++i;
        if (i == declaration_end || (data[i] != '"' && data[i] != '\''))
            return false;

        char quote = data[i];
        ++i;
        value_begin = i;
        while (i < declaration_end && data[i] != quote)
        {
            char c = data[i];
            if (!isASCIILetter(c) && !isDigit(c) && c != '.' && c != '-' && c != '_')
                return false;
            ++i;
        }
        if (i == declaration_end)
            return false;
        value_end = i;
        ++i;
        name = view(name_begin, name_end);
        return true;
    };

    if (!parse_pseudo_attribute() || name.empty())
        fail(ErrorCode::BadXMLDeclaration, i);
    if (name != "version")
        fail(ErrorCode::BadXMLDeclaration, name_begin);

    /// The version is "1." and digits. A document of a later version of XML 1 is read as XML 1.0.
    std::string_view version = view(value_begin, value_end);
    if (version.size() < 3 || !version.starts_with("1.") || !std::ranges::all_of(version.substr(2), isDigit))
        fail(ErrorCode::BadXMLDeclaration, value_begin);

    if (!parse_pseudo_attribute())
        fail(ErrorCode::BadXMLDeclaration, i);

    bool has_encoding = false;
    size_t encoding_begin = 0;
    size_t encoding_end = 0;
    if (name == "encoding")
    {
        if (value_begin == value_end || !isASCIILetter(data[value_begin]))
            fail(ErrorCode::BadXMLDeclaration, value_begin);
        has_encoding = true;
        encoding_begin = value_begin;
        encoding_end = value_end;
        if (!parse_pseudo_attribute())
            fail(ErrorCode::BadXMLDeclaration, i);
    }

    if (!name.empty())
    {
        if (name != "standalone")
            fail(ErrorCode::BadXMLDeclaration, name_begin);
        std::string_view value = view(value_begin, value_end);
        if (value != "yes" && value != "no")
            fail(ErrorCode::BadXMLDeclaration, value_begin);
        while (i < declaration_end && isWhitespace(data[i]))
            ++i;
        if (i != declaration_end)
            fail(ErrorCode::BadXMLDeclaration, i);
    }

    pos = declaration_end + 2;
    if (has_encoding)
        applyDeclaredEncoding(encoding_begin, encoding_end);
}

/// The encoding from the XML declaration. The declaration itself is read without it:
/// either the document is in UTF-16, or the declaration is in ASCII characters, which are single bytes in the other encodings.
void Parser::applyDeclaredEncoding(size_t name_begin, size_t name_end)
{
    std::string_view name = view(name_begin, name_end);

    bool is_utf16 = equalsCaseInsensitive(name, "UTF-16");
    bool is_utf16_little_endian = equalsCaseInsensitive(name, "UTF-16LE");
    bool is_utf16_big_endian = equalsCaseInsensitive(name, "UTF-16BE");
    bool is_utf8 = equalsCaseInsensitive(name, "UTF-8") || equalsCaseInsensitive(name, "UTF8");
    bool is_latin1 = equalsCaseInsensitive(name, "ISO-8859-1");
    bool is_ascii = equalsCaseInsensitive(name, "US-ASCII");

    if (decoder.isUTF16())
    {
        if (is_utf16 || (is_utf16_little_endian && !decoder.isBigEndian()) || (is_utf16_big_endian && decoder.isBigEndian()))
            return;
        fail(is_utf16_little_endian || is_utf16_big_endian || is_utf8 || is_latin1 || is_ascii
            ? ErrorCode::IncorrectEncoding : ErrorCode::UnknownEncoding, name_begin);
    }

    if (is_utf8)
        return;
    if (is_utf16 || is_utf16_little_endian || is_utf16_big_endian)
        fail(ErrorCode::IncorrectEncoding, name_begin);

    SingleByteEncoding table;
    if (is_latin1 || is_ascii)
    {
        for (size_t byte = 0; byte < table.size(); ++byte)
            table[byte] = (is_latin1 || byte < 0x80) ? static_cast<char32_t>(byte) : invalid_code_point;
    }
    else
    {
        if (!settings.unknown_encoding_handler || !settings.unknown_encoding_handler(name, table))
            fail(ErrorCode::UnknownEncoding, name_begin);

        /// The markup is recognized after the conversion, but the declaration was read before it.
        for (size_t byte = 0; byte < 0x80; ++byte)
            if (table[byte] != byte)
                fail(ErrorCode::UnknownEncoding, name_begin);
    }

    /// The rest of the buffer was read as UTF-8, which means as it is: return it to be read in the encoding.
    decoder.setSingleByteEncoding(table, view(pos, end));
    end = pos;
    input_finished = false;
}

/// What is before the root element: the XML declaration, comments, processing instructions, the document type declaration.
/// It ends with the start tag of the root element.
void Parser::parseProlog()
{
    /// The byte order mark is a character of the first line, although it is not in the buffer.
    bool has_byte_order_mark = decoder.detectEncoding();
    if (has_byte_order_mark)
        position.column = 1;

    /// A document cannot be one byte.
    if (!ensure(2) && end == 1 && !has_byte_order_mark)
        fail(ErrorCode::UnclosedToken, 0);

    /// The XML declaration is `<?xml` and a whitespace. Without the whitespace it is a processing instruction
    /// with a reserved target, unless it ends right there: then it is a declaration without the version.
    if (ensure(6) && view(0, 5) == "<?xml")
    {
        bool is_declaration = isWhitespace(buffer[5]);
        if (buffer[5] == '?')
        {
            if (!ensure(7))
                fail(ErrorCode::UnclosedToken, token);
            if (buffer[6] != '>')
                fail(ErrorCode::InvalidToken, 6);
            is_declaration = true;
        }

        if (is_declaration)
        {
            pos = 5;
            parseXMLDeclaration();
        }
    }

    bool has_document_type = false;
    while (true)
    {
        skipWhitespaceBetweenMarkup();

        int c = peek();
        if (c < 0)
            failAtEndOfInput(ErrorCode::NoElementFound);
        if (c != '<')
            failOnUnexpectedCharacter(ErrorCode::SyntaxError);
        if (!ensure(2))
            fail(ErrorCode::UnclosedToken, token);

        char next = buffer[pos + 1];
        if (next == '?')
        {
            parseProcessingInstruction(ErrorCode::MisplacedXMLDeclaration);
        }
        else if (next == '!')
        {
            if (!ensure(3))
                fail(ErrorCode::UnclosedToken, token);
            if (buffer[pos + 2] == '-')
            {
                parseComment();
            }
            else
            {
                parseDocumentType(!has_document_type);
                has_document_type = true;
            }
        }
        else
        {
            parseStartTag();
            return;
        }
    }
}

/// What is after the root element: comments and processing instructions.
void Parser::parseEpilog()
{
    while (true)
    {
        skipWhitespaceBetweenMarkup();

        int c = peek();
        if (c < 0)
        {
            if (decoder.hasIncompleteCodeUnit())
                fail(ErrorCode::UnclosedToken, pos);
            return;
        }
        if (c != '<')
            failOnUnexpectedCharacter(ErrorCode::JunkAfterDocumentElement);
        if (!ensure(2))
            fail(ErrorCode::UnclosedToken, token);

        char next = buffer[pos + 1];
        if (next == '?')
        {
            parseProcessingInstruction(ErrorCode::JunkAfterDocumentElement);
        }
        else if (next == '!')
        {
            if (!ensure(3))
                fail(ErrorCode::UnclosedToken, token);
            if (buffer[pos + 2] == '-')
            {
                parseComment();
            }
            else
            {
                skipDeclarationKeyword();
                fail(ErrorCode::JunkAfterDocumentElement, token);
            }
        }
        else
        {
            ++pos;
            if (skipName())
                fail(ErrorCode::JunkAfterDocumentElement, token);
            fail(ErrorCode::InvalidToken, pos);
        }
    }
}

/// Skips the whitespace between the markup of the prolog or of the epilog and starts a token after it.
/// The whitespace can be long, so it is not kept in the buffer.
void Parser::skipWhitespaceBetweenMarkup()
{
    while (true)
    {
        while (pos < end && isWhitespace(buffer[pos]))
            ++pos;
        beginToken();
        if (pos < end || !fill())
            return;
    }
}

/// Something that is not markup outside of the root element. The prolog and the epilog are read as a document type
/// definition would be, so the error is `code`, if this could be a part of one, and an invalid token otherwise.
void Parser::failOnUnexpectedCharacter(ErrorCode code)
{
    auto first = static_cast<uint8_t>(buffer[pos]);
    if (first < 0x80 && ascii_name_table[first] == NotName)
        fail(std::string_view("\"'%[]()|>,#").contains(static_cast<char>(first)) ? code : ErrorCode::InvalidToken, pos);

    /// A word. What can be after a name in a document type definition can be after it.
    while (true)
    {
        int c = peek();
        if (c < 0)
            break;

        if (c < 0x80)
        {
            if (ascii_name_table[c] != NotName)
            {
                ++pos;
                continue;
            }
            if (isWhitespace(static_cast<char>(c)) || std::string_view(">),|[%+*?").contains(static_cast<char>(c)))
                break;
            fail(ErrorCode::InvalidToken, pos);
        }

        uint8_t byte_class = text_table[c];
        if (byte_class == Invalid)
            fail(ErrorCode::InvalidToken, pos);
        size_t length = sequenceLength(byte_class);
        if (!ensure(length))
            fail(ErrorCode::PartialCharacter, token);
        if (!isValidCharacter(buffer.get() + pos, length) || !isNameCodePoint(decodeCharacter(buffer.get() + pos, length)))
            fail(ErrorCode::InvalidToken, pos);
        pos += length;
    }

    fail(code, token);
}

/// The keyword of a declaration: `<!` and letters, and something has to separate them from the rest. `pos` is at "<!".
/// It returns an empty string for the start of a conditional section, which is `<![`.
std::string_view Parser::skipDeclarationKeyword()
{
    pos += 2;
    size_t keyword_begin = pos;
    while (true)
    {
        int c = peek();
        if (c < 0)
            fail(ErrorCode::UnclosedToken, token);
        if (c >= 0x80 || ascii_name_table[c] != NameStart)
            break;
        ++pos;
    }

    if (pos == keyword_begin && buffer[pos] == '[')
        return {};
    if (pos == keyword_begin || (!isWhitespace(buffer[pos]) && buffer[pos] != '%'))
        fail(ErrorCode::InvalidToken, pos);
    return view(keyword_begin, pos);
}

/// `<!DOCTYPE name SYSTEM "system identifier">` or `<!DOCTYPE name PUBLIC "public identifier" "system identifier">`.
/// `pos` is at "<!". There can be only one such declaration: `is_allowed` is false for the next ones.
void Parser::parseDocumentType(bool is_allowed)
{
    std::string_view declaration_keyword = skipDeclarationKeyword();
    if (!is_allowed || declaration_keyword != "DOCTYPE")
        fail(ErrorCode::SyntaxError, token);

    /// The declaration is read piece by piece, so the end of the input between the pieces
    /// is the end of a document without the root element.
    auto fail_on_unexpected = [&]
    {
        if (peek() < 0)
            failAtEndOfInput(ErrorCode::NoElementFound);
        fail(ErrorCode::SyntaxError, pos);
    };

    /// Only some characters can be right after a name and after a quoted string.
    auto check_end_of_piece = [&](std::string_view allowed)
    {
        int c = peek();
        if (c >= 0 && !isWhitespace(static_cast<char>(c)) && !allowed.contains(static_cast<char>(c)))
            fail(ErrorCode::InvalidToken, pos);
    };
    static constexpr std::string_view allowed_after_name = ">),|[%+*?";
    static constexpr std::string_view allowed_after_literal = ">[%";

    skipWhitespace();
    size_t name_begin = pos;
    if (!skipName())
        fail_on_unexpected();
    size_t name_end = pos;
    check_end_of_piece(allowed_after_name);

    /// A quoted string. Returns the offsets of its contents.
    auto parse_literal = [&]
    {
        size_t literal_begin = pos;
        int quote = peek();
        if (quote != '"' && quote != '\'')
            fail_on_unexpected();
        ++pos;
        while (true)
        {
            int special = skipPlain(literal_table);
            if (special < 0)
                fail(ErrorCode::UnclosedToken, literal_begin);
            if (special == quote)
                break;
            ++pos;
        }
        ++pos;
        check_end_of_piece(allowed_after_literal);
        return std::pair(literal_begin + 1, pos - 1);
    };

    bool has_public_id = false;
    std::string_view system_id;
    std::pair<size_t, size_t> system_id_range;
    bool has_system_id = false;

    skipWhitespace();
    size_t external_id_begin = pos;
    if (skipName())
    {
        check_end_of_piece(allowed_after_name);
        std::string_view keyword = view(external_id_begin, pos);
        bool is_public = keyword == "PUBLIC";
        if (!is_public && keyword != "SYSTEM")
            fail(ErrorCode::SyntaxError, external_id_begin);

        if (is_public)
        {
            skipWhitespace();
            auto [begin, end_] = parse_literal();

            /// The public identifier has a limited set of characters, and its whitespace is normalized.
            scratch.clear();
            const char * data = buffer.get();
            for (size_t i = begin; i < end_; ++i)
            {
                char character = data[i];
                if (character == ' ' || character == '\r' || character == '\n')
                {
                    if (!scratch.empty() && scratch.back() != ' ')
                        scratch += ' ';
                }
                else if (isASCIILetter(character) || isDigit(character) || std::string_view("-'()+,./:=?;!*#@$_%").contains(character))
                    scratch += character;
                else
                    fail(ErrorCode::BadPublicIdentifier, i);
            }
            if (!scratch.empty() && scratch.back() == ' ')
                scratch.pop_back();
            has_public_id = true;
        }

        skipWhitespace();
        system_id_range = parse_literal();
        has_system_id = true;

        skipWhitespace();
    }

    int c = peek();
    if (c == '[')
        fail(ErrorCode::InternalSubsetNotSupported, pos);
    if (c != '>')
        fail_on_unexpected();

    /// The declaration is reported when it ends, which matters only for `getPosition`.
    token = pos;
    ++pos;

    if (has_system_id)
        system_id = view(system_id_range.first, system_id_range.second);

    handler.startDocumentType(view(name_begin, name_end), has_public_id ? std::string_view(scratch) : std::string_view(), system_id);
    handler.endDocumentType();
}

bool Parser::parseNextTag()
{
    if (!started)
    {
        parseProlog();
        started = true;
        return true;
    }

    while (!open_elements.empty())
    {
        beginToken();

        int c = peek();
        if (c < 0)
            failAtEndOfInput(ErrorCode::NoElementFound);

        if (c == '&')
        {
            parseReference();
        }
        else if (c != '<')
        {
            parseText();
        }
        else
        {
            if (!ensure(2))
                fail(ErrorCode::UnclosedToken, token);

            char next = buffer[pos + 1];
            if (next == '/')
            {
                parseEndTag();
                return true;
            }
            else if (next == '?')
            {
                parseProcessingInstruction(ErrorCode::MisplacedXMLDeclaration);
            }
            else if (next == '!')
            {
                if (!ensure(3))
                    fail(ErrorCode::UnclosedToken, token);
                if (buffer[pos + 2] == '-')
                    parseComment();
                else if (buffer[pos + 2] == '[')
                    parseCDATASection();
                else
                    fail(ErrorCode::InvalidToken, pos + 2);
            }
            else
            {
                parseStartTag();
                return true;
            }
        }
    }

    parseEpilog();
    return false;
}

/// `<name attribute="value" ...>` or `<name attribute="value" .../>`. `pos` is at "<".
void Parser::parseStartTag()
{
    /// The first pass finds the end of the tag and checks its syntax, so that the whole tag is in the buffer,
    /// and an error of syntax is reported in preference to an error in the names or in the values.
    ++pos;
    size_t name_begin = pos;
    if (!skipName())
        fail(ErrorCode::InvalidToken, pos);
    size_t name_end = pos;

    raw_attributes.clear();
    bool is_empty_element = false;
    while (true)
    {
        bool has_whitespace = skipWhitespace();

        int c = peek();
        if (c < 0)
            fail(ErrorCode::UnclosedToken, token);
        if (c == '>')
        {
            ++pos;
            break;
        }
        if (c == '/')
        {
            ++pos;
            c = peek();
            if (c < 0)
                fail(ErrorCode::UnclosedToken, token);
            if (c != '>')
                fail(ErrorCode::InvalidToken, pos);
            ++pos;
            is_empty_element = true;
            break;
        }
        if (!has_whitespace)
            fail(ErrorCode::InvalidToken, pos);

        RawAttribute attribute;
        attribute.name_begin = pos;
        if (!skipName())
            fail(ErrorCode::InvalidToken, pos);
        attribute.name_end = pos;

        skipWhitespace();
        c = peek();
        if (c < 0)
            fail(ErrorCode::UnclosedToken, token);
        if (c != '=')
            fail(ErrorCode::InvalidToken, pos);
        ++pos;

        skipWhitespace();
        int quote = peek();
        if (quote < 0)
            fail(ErrorCode::UnclosedToken, token);
        if (quote != '"' && quote != '\'')
            fail(ErrorCode::InvalidToken, pos);
        ++pos;

        attribute.value_begin = pos;
        while (true)
        {
            int special = skipPlain(attribute_value_table);
            if (special < 0)
                fail(ErrorCode::UnclosedToken, token);
            if (special == quote)
                break;
            if (special == '<')
                fail(ErrorCode::InvalidToken, pos);

            if (special == '&')
            {
                skipReference();
                attribute.needs_normalization = true;
            }
            else
            {
                /// A whitespace character to normalize, or the other quote.
                if (special != '"' && special != '\'')
                    attribute.needs_normalization = true;
                ++pos;
            }
        }
        attribute.value_end = pos;
        ++pos;

        raw_attributes.push_back(attribute);
    }

    /// The second pass. The buffer does not change anymore until the element is reported.
    Name name{.qualified_name = view(name_begin, name_end), .namespace_uri = {}, .local_name = {}};
    size_t declared_prefixes_begin = declared_prefixes.size();

    processAttributes();

    if (settings.namespaces)
    {
        resolveName(name, false);
        for (size_t i = declared_prefixes_begin; i < declared_prefixes.size(); ++i)
        {
            const std::string & prefix = declared_prefixes[i];
            handler.startPrefixMapping(prefix, namespace_bindings.find(prefix)->second.back());
        }
    }

    handler.startElement(name, attributes);

    if (is_empty_element)
    {
        /// The end of the element is after the tag, which matters only for `getPosition`.
        token = pos;
        endElement(name.qualified_name, declared_prefixes_begin);
    }
    else
    {
        open_elements.push_back({.name_offset = open_element_names.size(), .declared_prefixes_begin = declared_prefixes_begin});
        open_element_names += name.qualified_name;
    }
}

/// Fills `attributes` from `raw_attributes`.
void Parser::processAttributes()
{
    attributes.clear();
    attribute_values.clear();
    if (raw_attributes.empty())
        return;

    /// A normalized value is never longer than the value in the document. All of them are in `attribute_values`,
    /// which must not reallocate, because the attributes refer to it.
    size_t max_normalized_size = 0;
    for (const auto & raw : raw_attributes)
        if (raw.needs_normalization)
            max_normalized_size += raw.value_end - raw.value_begin;
    attribute_values.reserve(max_normalized_size);

    size_t duplicate = findDuplicateAttribute();

    for (size_t i = 0; i < raw_attributes.size(); ++i)
    {
        const RawAttribute & raw = raw_attributes[i];
        if (i == duplicate)
            fail(ErrorCode::DuplicateAttribute, raw.name_begin);

        std::string_view name = view(raw.name_begin, raw.name_end);
        std::string_view value = normalizeAttributeValue(raw);

        if (settings.namespaces)
        {
            if (name == "xmlns")
            {
                declareNamespace({}, value);
                continue;
            }
            if (name.starts_with("xmlns:"))
            {
                /// A declaration without a prefix after the colon declares nothing that a name can refer to.
                if (name.size() == strlen("xmlns:"))
                    fail(ErrorCode::InvalidToken, raw.name_begin);
                declareNamespace(name.substr(strlen("xmlns:")), value);
                continue;
            }
        }

        attributes.push_back({.name = {.qualified_name = name, .namespace_uri = {}, .local_name = {}}, .value = value});
    }

    if (!settings.namespaces)
        return;

    for (auto & attribute : attributes)
        resolveName(attribute.name, true);

    /// Two different prefixes can be bound to the same namespace, and then two attributes with different qualified names
    /// are the same attribute. An attribute without a prefix is not in a namespace, so it is different from all of them.
    attribute_order.clear();
    for (size_t i = 0; i < attributes.size(); ++i)
        if (!attributes[i].name.namespace_uri.empty())
            attribute_order.push_back(i);
    if (attribute_order.size() < 2)
        return;

    auto expanded_name = [&](size_t i) { return std::pair(attributes[i].name.namespace_uri, attributes[i].name.local_name); };
    std::ranges::sort(attribute_order, {}, expanded_name);
    for (size_t i = 1; i < attribute_order.size(); ++i)
        if (expanded_name(attribute_order[i - 1]) == expanded_name(attribute_order[i]))
            fail(ErrorCode::DuplicateAttribute, token);
}

/// The index of the first attribute that has the name of an attribute before it, or the number of the attributes if there is none.
size_t Parser::findDuplicateAttribute()
{
    size_t count = raw_attributes.size();
    auto name = [&](size_t i) { return view(raw_attributes[i].name_begin, raw_attributes[i].name_end); };

    /// The usual case of a few attributes.
    if (count <= 8)
    {
        for (size_t i = 1; i < count; ++i)
            for (size_t j = 0; j < i; ++j)
                if (name(i) == name(j))
                    return i;
        return count;
    }

    attribute_order.resize(count);
    for (size_t i = 0; i < count; ++i)
        attribute_order[i] = i;
    std::ranges::sort(attribute_order, [&](size_t left, size_t right)
    {
        auto order = name(left) <=> name(right);
        return order != 0 ? order < 0 : left < right;
    });

    size_t result = count;
    for (size_t i = 1; i < count; ++i)
        if (name(attribute_order[i - 1]) == name(attribute_order[i]))
            result = std::min(result, attribute_order[i]);
    return result;
}

/// The value of an attribute: the references are replaced, and every whitespace character becomes a space.
/// A line end of two characters becomes one space. A whitespace character that is written as a reference stays as it is.
std::string_view Parser::normalizeAttributeValue(const RawAttribute & attribute)
{
    if (!attribute.needs_normalization)
        return view(attribute.value_begin, attribute.value_end);

    const char * data = buffer.get();
    size_t begin = attribute_values.size();
    size_t i = attribute.value_begin;
    while (i < attribute.value_end)
    {
        char c = data[i];
        if (c == '&')
        {
            i = appendReference(i, attribute_values, true);
        }
        else if (c == '\t' || c == '\n' || c == '\r')
        {
            attribute_values += ' ';
            ++i;
            if (c == '\r' && i < attribute.value_end && data[i] == '\n')
                ++i;
        }
        else
        {
            size_t run_begin = i;
            while (i < attribute.value_end && attribute_value_table[static_cast<uint8_t>(data[i])] != Special)
                ++i;
            /// The quote of the other kind is special in the table as well.
            if (i == run_begin)
                ++i;
            attribute_values.append(data + run_begin, i - run_begin);
        }
    }
    return {attribute_values.data() + begin, attribute_values.size() - begin};
}

/// Appends what the reference at the offset refers to, and returns the offset after the reference.
/// The syntax of the reference is already checked.
size_t Parser::appendReference(size_t offset, std::string & out, bool in_attribute)
{
    const char * data = buffer.get();
    size_t i = offset + 1;

    if (data[i] == '#')
    {
        ++i;
        bool hexadecimal = data[i] == 'x';
        if (hexadecimal)
            ++i;

        char32_t code_point = 0;
        for (; data[i] != ';'; ++i)
        {
            char c = data[i];
            char32_t digit = isDigit(c) ? c - '0' : (c | 0x20) - 'a' + 10;
            code_point = code_point * (hexadecimal ? 16 : 10) + digit;
            /// Do not let a long number overflow: it is too large anyway.
            code_point = std::min<char32_t>(code_point, 0x110000);
        }

        if (!isCharacterAllowed(code_point))
            fail(ErrorCode::BadCharacterReference, offset);

        char encoded[4];
        out.append(encoded, writeUTF8(code_point, encoded));
        return i + 1;
    }

    size_t name_begin = i;
    while (data[i] != ';')
        ++i;
    std::string_view name = view(name_begin, i);

    if (name == "lt")
        out += '<';
    else if (name == "gt")
        out += '>';
    else if (name == "amp")
        out += '&';
    else if (name == "quot")
        out += '"';
    else if (name == "apos")
        out += '\'';
    else
        fail(ErrorCode::UndefinedEntity, in_attribute ? token : offset);

    return i + 1;
}

/// `xmlns="uri"` or `xmlns:prefix="uri"`.
void Parser::declareNamespace(std::string_view prefix, std::string_view uri)
{
    /// Only the default namespace can be undeclared.
    if (uri.empty() && !prefix.empty())
        fail(ErrorCode::UndeclaringPrefix, token);
    if (prefix == "xmlns")
        fail(ErrorCode::ReservedPrefixXMLNS, token);

    /// The prefix `xml` is always bound to its namespace, and nothing else is.
    bool is_xml_prefix = prefix == "xml";
    bool is_xml_namespace = uri == xml_namespace;
    if (is_xml_prefix != is_xml_namespace)
        fail(is_xml_prefix ? ErrorCode::ReservedPrefixXML : ErrorCode::ReservedNamespaceURI, token);
    if (uri == xmlns_namespace)
        fail(ErrorCode::ReservedNamespaceURI, token);

    auto it = namespace_bindings.find(prefix);
    if (it == namespace_bindings.end())
        it = namespace_bindings.emplace(prefix, std::vector<std::string>()).first;
    it->second.emplace_back(uri);
    declared_prefixes.emplace_back(prefix);
}

/// Fills the namespace and the local name from the qualified name.
/// An attribute without a prefix is not in a namespace, and an element without a prefix is in the default namespace.
/// The prefix is what is before the first colon. The syntax of the rest is not checked: it can be empty or have more colons,
/// which is not right, but the library that was here before allowed it.
void Parser::resolveName(Name & name, bool is_attribute)
{
    std::string_view qualified_name = name.qualified_name;
    size_t colon = qualified_name.find(':');

    std::string_view prefix;
    if (colon == std::string_view::npos)
    {
        name.local_name = qualified_name;
        if (is_attribute)
            return;
    }
    else
    {
        prefix = qualified_name.substr(0, colon);
        name.local_name = qualified_name.substr(colon + 1);
        /// The empty prefix is the default namespace in `namespace_bindings`, and a name cannot refer to it with a colon.
        if (prefix.empty())
            fail(ErrorCode::UnboundPrefix, token);
    }

    auto it = namespace_bindings.find(prefix);
    if (it != namespace_bindings.end() && !it->second.empty())
        name.namespace_uri = it->second.back();
    else if (prefix == "xml")
        name.namespace_uri = xml_namespace;
    else if (!prefix.empty())
        fail(ErrorCode::UnboundPrefix, token);
}

/// Reports the end of an element and of the namespaces that it declares.
void Parser::endElement(std::string_view qualified_name, size_t declared_prefixes_begin)
{
    Name name{.qualified_name = qualified_name, .namespace_uri = {}, .local_name = {}};
    if (settings.namespaces)
        resolveName(name, false);

    handler.endElement(name);

    while (declared_prefixes.size() > declared_prefixes_begin)
    {
        handler.endPrefixMapping(declared_prefixes.back());
        namespace_bindings.find(declared_prefixes.back())->second.pop_back();
        declared_prefixes.pop_back();
    }
}

/// `</name>`. `pos` is at "</".
void Parser::parseEndTag()
{
    pos += 2;
    size_t name_begin = pos;
    if (!skipName())
        fail(peek() < 0 ? ErrorCode::UnclosedToken : ErrorCode::InvalidToken, peek() < 0 ? token : pos);
    size_t name_end = pos;

    skipWhitespace();
    int c = peek();
    if (c < 0)
        fail(ErrorCode::UnclosedToken, token);
    if (c != '>')
        fail(ErrorCode::InvalidToken, pos);
    ++pos;

    OpenElement element = open_elements.back();
    std::string_view open_name = std::string_view(open_element_names).substr(element.name_offset);
    if (view(name_begin, name_end) != open_name)
        fail(ErrorCode::TagMismatch, name_begin);

    endElement(open_name, element.declared_prefixes_begin);

    open_element_names.resize(element.name_offset);
    open_elements.pop_back();
}

/// `<!-- text -->`. `pos` is at "<!-".
void Parser::parseComment()
{
    if (!ensure(4))
        fail(ErrorCode::UnclosedToken, token);
    if (buffer[pos + 3] != '-')
        fail(ErrorCode::InvalidToken, pos + 3);
    pos += 4;

    size_t text_begin = pos;
    size_t text_end = 0;
    bool has_carriage_return = false;
    while (true)
    {
        int special = skipPlain(comment_table);
        if (special < 0)
            fail(ErrorCode::UnclosedToken, token);

        if (special == '\r')
        {
            has_carriage_return = true;
        }
        else
        {
            /// Two hyphens are allowed only at the end of the comment.
            if (!ensure(2))
                fail(ErrorCode::UnclosedToken, token);
            if (buffer[pos + 1] == '-')
            {
                if (!ensure(3))
                    fail(ErrorCode::UnclosedToken, token);
                if (buffer[pos + 2] != '>')
                    fail(ErrorCode::InvalidToken, pos + 2);
                text_end = pos;
                pos += 3;
                break;
            }
        }
        ++pos;
    }

    handler.comment(has_carriage_return ? normalizeLineEnds(text_begin, text_end) : view(text_begin, text_end));
}

/// `<?target data?>`. `pos` is at "<?". The XML declaration is read separately, so here it is not in its place.
void Parser::parseProcessingInstruction(ErrorCode xml_declaration_error)
{
    pos += 2;
    size_t target_begin = pos;
    if (!skipName())
        fail(peek() < 0 ? ErrorCode::UnclosedToken : ErrorCode::InvalidToken, peek() < 0 ? token : pos);
    size_t target_end = pos;

    /// The target `xml` in any case is reserved, and in the lower case it is the XML declaration.
    std::string_view target = view(target_begin, target_end);
    bool is_xml_declaration = target == "xml";
    if (!is_xml_declaration && equalsCaseInsensitive(target, "xml"))
        fail(ErrorCode::InvalidToken, target_end);

    size_t data_begin = 0;
    size_t data_end = 0;
    bool has_carriage_return = false;

    int c = peek();
    if (c < 0)
        fail(ErrorCode::UnclosedToken, token);

    if (c == '?')
    {
        if (!ensure(2))
            fail(ErrorCode::UnclosedToken, token);
        if (buffer[pos + 1] != '>')
            fail(ErrorCode::InvalidToken, pos + 1);
        data_begin = pos;
        data_end = pos;
        pos += 2;
    }
    else if (isWhitespace(static_cast<char>(c)))
    {
        skipWhitespace();
        data_begin = pos;
        while (true)
        {
            int special = skipPlain(processing_instruction_table);
            if (special < 0)
                fail(ErrorCode::UnclosedToken, token);

            if (special == '\r')
            {
                has_carriage_return = true;
            }
            else
            {
                if (!ensure(2))
                    fail(ErrorCode::UnclosedToken, token);
                if (buffer[pos + 1] == '>')
                {
                    data_end = pos;
                    pos += 2;
                    break;
                }
            }
            ++pos;
        }
    }
    else
        fail(ErrorCode::InvalidToken, pos);

    if (is_xml_declaration)
        fail(xml_declaration_error, token);

    handler.processingInstruction(
        view(target_begin, target_end), has_carriage_return ? normalizeLineEnds(data_begin, data_end) : view(data_begin, data_end));
}

/// A copy of a part of the buffer where every line end is a line feed.
std::string_view Parser::normalizeLineEnds(size_t begin, size_t end_)
{
    scratch.clear();
    const char * data = buffer.get();
    for (size_t i = begin; i < end_; ++i)
    {
        if (data[i] == '\r')
        {
            scratch += '\n';
            if (i + 1 < end_ && data[i + 1] == '\n')
                ++i;
        }
        else
            scratch += data[i];
    }
    return scratch;
}

/// A reference in the content: `&name;`, `&#decimal;` or `&#xhexadecimal;`. `pos` is at "&".
void Parser::parseReference()
{
    skipReference();
    scratch.clear();
    appendReference(token, scratch, false);
    handler.characters(scratch);
}

/// Character data up to the next markup or reference, or up to the end of the data in the buffer.
void Parser::parseText()
{
    while (true)
    {
        const auto * data = reinterpret_cast<const uint8_t *>(buffer.get());
        size_t i = pos;
        while (i < end && text_table[data[i]] == Plain)
            ++i;
        pos = i;

        /// The caller continues with the next portion of the input.
        if (i == end)
            break;

        uint8_t byte = data[i];
        uint8_t byte_class = text_table[byte];
        if (byte_class == Special)
        {
            if (byte == '<' || byte == '&')
                break;
            if (!skipSpecialCharacterOfText())
            {
                /// The end of a CDATA section without its start.
                flushText();
                fail(ErrorCode::InvalidToken, pos + 2);
            }
        }
        else
            skipNonASCIICharacterOfText(byte_class);
    }

    flushText();
}

/// The common part of a text and of a CDATA section: a carriage return or a closing square bracket at `pos`.
/// Returns false if it is the "]]>".
bool Parser::skipSpecialCharacterOfText()
{
    if (buffer[pos] == ']')
    {
        if (ensureInText(3) && buffer[pos + 1] == ']' && buffer[pos + 2] == '>')
            return false;
        ++pos;
    }
    else if (ensureInText(2) && buffer[pos + 1] == '\n')
    {
        /// The carriage return of "\r\n" is dropped: the text before it is reported, and the next piece starts after it.
        flushText();
        ++pos;
        beginToken();
    }
    else
    {
        /// A carriage return alone is a line end as well.
        buffer[pos] = '\n';
        ++pos;
    }
    return true;
}

/// The text before a wrong character is reported before the error, so that what the handler gets
/// does not depend on how the input is split into portions.
void Parser::skipNonASCIICharacterOfText(uint8_t byte_class)
{
    if (byte_class == Invalid)
    {
        flushText();
        fail(ErrorCode::InvalidToken, pos);
    }

    size_t length = sequenceLength(byte_class);
    if (!ensureInText(length))
        fail(ErrorCode::PartialCharacter, token);
    if (!isValidCharacter(buffer.get() + pos, length))
    {
        flushText();
        fail(ErrorCode::InvalidToken, pos);
    }
    pos += length;
}

/// Makes `count` bytes available at `pos` like `ensure`, but reports the text before `pos` instead of keeping it in the buffer.
bool Parser::ensureInText(size_t count)
{
    while (end - pos < count)
    {
        flushText();
        if (!fill())
            return false;
    }
    return true;
}

/// Reports the text from the start of the token to `pos` and starts the next token.
void Parser::flushText()
{
    if (pos != token)
        handler.characters(view(token, pos));
    beginToken();
}

/// `<![CDATA[text]]>`. `pos` is at "<![".
void Parser::parseCDATASection()
{
    static constexpr std::string_view opening = "<![CDATA[";
    if (!ensure(opening.size()))
        fail(ErrorCode::UnclosedToken, token);
    for (size_t i = 3; i < opening.size(); ++i)
        if (buffer[pos + i] != opening[i])
            fail(ErrorCode::InvalidToken, pos + i);

    handler.startCDATA();
    pos += opening.size();
    beginToken();

    while (true)
    {
        const auto * data = reinterpret_cast<const uint8_t *>(buffer.get());
        size_t i = pos;
        while (i < end && cdata_table[data[i]] == Plain)
            ++i;
        pos = i;

        if (i == end)
        {
            flushText();
            if (!fill())
                fail(ErrorCode::UnclosedCDATASection, token);
            continue;
        }

        uint8_t byte_class = cdata_table[data[i]];
        if (byte_class == Special)
        {
            if (!skipSpecialCharacterOfText())
                break;
        }
        else
            skipNonASCIICharacterOfText(byte_class);
    }

    flushText();
    pos += strlen("]]>");
    handler.endCDATA();
}

}
