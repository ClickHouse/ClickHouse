#include <Formats/CapnProtoSchemaSyntax.h>

#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>
#include <base/arithmeticOverflow.h>
#include <base/scope_guard.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_PARSE_CAPN_PROTO_SCHEMA;
    extern const int TOO_DEEP_RECURSION;
}

namespace CapnProto
{

void throwSchemaIsNestedTooDeeply()
{
    throw Exception(
        ErrorCodes::CANNOT_PARSE_CAPN_PROTO_SCHEMA, "The CapnProto schema is nested too deeply: the limit is {}", max_schema_nesting_depth);
}

void checkSchemaStackSize()
{
    try
    {
        checkStackSize();
    }
    catch (const Exception & e)
    {
        if (e.code() != ErrorCodes::TOO_DEEP_RECURSION)
            throw;
        throw Exception(ErrorCodes::CANNOT_PARSE_CAPN_PROTO_SCHEMA, "The CapnProto schema is nested too deeply");
    }
}

namespace
{

struct Token
{
    enum class Kind : UInt8
    {
        End,
        Identifier,
        Text,
        Data,
        Integer,
        Float,
        /// A sequence of punctuation characters, such as `@`, `:`, `=`, `$`, `.` or `->`.
        Operator,
        OpenParenthesis,
        CloseParenthesis,
        OpenBracket,
        CloseBracket,
        Comma,
        Semicolon,
        OpenBrace,
        CloseBrace,
    };

    Kind kind = Kind::End;
    /// The identifier, the operator or the value of the text.
    String text;
    UInt64 integer = 0;
    UInt32 line = 1;

    [[nodiscard]] bool isIdentifier(std::string_view name) const { return kind == Kind::Identifier && text == name; }
    [[nodiscard]] bool isOperator(std::string_view name) const { return kind == Kind::Operator && text == name; }
};

bool isOperatorChar(char c)
{
    static constexpr std::string_view operator_chars = "!$%&*+-./:<=>?@^|~";
    return operator_chars.contains(c);
}

bool isOctalDigit(char c)
{
    return c >= '0' && c <= '7';
}

/// A number must not be followed by these characters.
bool isNameCharOrDot(char c)
{
    return isAlphaASCII(c) || c == '_' || c == '.';
}

class Lexer
{
public:
    Lexer(std::string_view text, const String & file_name_) : pos(text.data()), end(text.data() + text.size()), file_name(file_name_) { }

    Token next()
    {
        skipWhitespaceAndComments();

        Token token;
        token.line = line;
        if (pos == end)
            return token;

        char c = *pos;
        if (isAlphaASCII(c) || c == '_')
        {
            const char * begin = pos;
            while (pos < end && isWordCharASCII(*pos))
                ++pos;
            token.kind = Token::Kind::Identifier;
            token.text.assign(begin, pos);
        }
        else if (c == '"')
        {
            token.kind = Token::Kind::Text;
            readQuotedText(token.text);
        }
        else if (c == '`')
        {
            /// A text that ends at the end of the line. The line break is a part of the text.
            ++pos;
            const char * begin = pos;
            while (pos < end && *pos != '\r' && *pos != '\n')
                ++pos;
            token.kind = Token::Kind::Text;
            token.text.assign(begin, pos);
            token.text += '\n';
        }
        else if (isNumericASCII(c))
        {
            if (end - pos >= 3 && pos[0] == '0' && pos[1] == 'x' && pos[2] == '"')
            {
                token.kind = Token::Kind::Data;
                skipHexData();
            }
            else
                readNumber(token);
        }
        else if (isOperatorChar(c))
        {
            const char * begin = pos;
            while (pos < end && isOperatorChar(*pos))
                ++pos;
            token.kind = Token::Kind::Operator;
            token.text.assign(begin, pos);
        }
        else
        {
            switch (c)
            {
                case '(': token.kind = Token::Kind::OpenParenthesis; break;
                case ')': token.kind = Token::Kind::CloseParenthesis; break;
                case '[': token.kind = Token::Kind::OpenBracket; break;
                case ']': token.kind = Token::Kind::CloseBracket; break;
                case ',': token.kind = Token::Kind::Comma; break;
                case ';': token.kind = Token::Kind::Semicolon; break;
                case '{': token.kind = Token::Kind::OpenBrace; break;
                case '}': token.kind = Token::Kind::CloseBrace; break;
                default: throwError(line, "unexpected character");
            }
            ++pos;
        }

        return token;
    }

    [[noreturn]] void throwError(UInt32 error_line, std::string_view message) const
    {
        throw Exception(ErrorCodes::CANNOT_PARSE_CAPN_PROTO_SCHEMA, "Cannot parse CapnProto schema {}:{}: {}", file_name, error_line, message);
    }

private:
    void skipWhitespace()
    {
        while (pos < end && isWhitespaceASCII(*pos))
        {
            if (*pos == '\n')
                ++line;
            ++pos;
        }
    }

    void skipWhitespaceAndComments()
    {
        static constexpr std::string_view utf8_byte_order_mark = "\xEF\xBB\xBF";

        while (true)
        {
            skipWhitespace();
            if (pos == end)
                break;

            if (*pos == '#')
            {
                while (pos < end && *pos != '\n')
                    ++pos;
            }
            else if (std::string_view(pos, end).starts_with(utf8_byte_order_mark))
                pos += utf8_byte_order_mark.size();
            else
                break;
        }
    }

    /// A text in double quotes with the escape sequences of C. It cannot have a line break.
    void readQuotedText(String & text)
    {
        ++pos;
        while (true)
        {
            if (pos == end || *pos == '\n')
                throwError(line, "text is not terminated");

            char c = *pos;
            ++pos;
            if (c == '"')
                break;

            if (c != '\\')
            {
                text += c;
                continue;
            }

            if (pos == end)
                throwError(line, "text is not terminated");

            c = *pos;
            ++pos;
            switch (c)
            {
                case 'a': text += '\a'; break;
                case 'b': text += '\b'; break;
                case 'f': text += '\f'; break;
                case 'n': text += '\n'; break;
                case 'r': text += '\r'; break;
                case 't': text += '\t'; break;
                case 'v': text += '\v'; break;
                case '\'':
                case '"':
                case '\\':
                case '?':
                    text += c;
                    break;
                case 'x':
                    if (end - pos < 2 || !isHexDigit(pos[0]) || !isHexDigit(pos[1]))
                        throwError(line, "invalid escape sequence in text");
                    text += static_cast<char>(unhex2(pos));
                    pos += 2;
                    break;
                default:
                {
                    if (!isOctalDigit(c))
                        throwError(line, "invalid escape sequence in text");

                    /// Up to three octal digits.
                    UInt8 value = static_cast<UInt8>(c - '0');
                    for (size_t i = 0; i < 2 && pos < end && isOctalDigit(*pos); ++i, ++pos)
                        value = static_cast<UInt8>((value << 3) | (*pos - '0'));
                    text += static_cast<char>(value);
                }
            }
        }
    }

    /// `0x"01 02 03"`: bytes as pairs of hexadecimal digits. There can be whitespace, including line breaks, between the bytes.
    void skipHexData()
    {
        pos += 3;
        size_t bytes = 0;
        while (true)
        {
            skipWhitespace();
            if (pos < end && *pos == '"' && bytes)
            {
                ++pos;
                break;
            }

            if (end - pos < 2 || !isHexDigit(pos[0]) || !isHexDigit(pos[1]))
                throwError(line, "invalid data literal");
            pos += 2;
            ++bytes;
        }
    }

    void readNumber(Token & token)
    {
        /// An integer: hexadecimal with the prefix `0x`, octal with the prefix `0`, or decimal.
        const char * p = pos;
        UInt64 base = 10;
        if (end - p >= 3 && p[0] == '0' && p[1] == 'x' && isHexDigit(p[2]))
        {
            base = 16;
            p += 2;
        }
        else if (p[0] == '0')
        {
            base = 8;
            ++p;
        }

        UInt64 value = 0;
        bool overflow = false;
        for (; p < end; ++p)
        {
            UInt64 digit = 0;
            if (base == 16 && isHexDigit(*p))
                digit = unhex(*p);
            else if (base == 10 && isNumericASCII(*p))
                digit = static_cast<UInt64>(*p - '0');
            else if (base == 8 && isOctalDigit(*p))
                digit = static_cast<UInt64>(*p - '0');
            else
                break;

            overflow |= common::mulOverflow(value, base, value) || common::addOverflow(value, digit, value);
        }

        if (p == end || !isNameCharOrDot(*p))
        {
            token.kind = Token::Kind::Integer;
            token.integer = overflow ? std::numeric_limits<UInt64>::max() : value;
            pos = p;
            return;
        }

        /// A floating point number: digits, a fraction and an exponent.
        p = pos;
        while (p < end && isNumericASCII(*p))
            ++p;

        if (p < end && *p == '.')
        {
            ++p;
            while (p < end && isNumericASCII(*p))
                ++p;
        }

        if (p < end && (*p == 'e' || *p == 'E'))
        {
            ++p;
            if (p < end && (*p == '+' || *p == '-'))
                ++p;
            while (p < end && isNumericASCII(*p))
                ++p;
        }

        if (p < end && isNameCharOrDot(*p))
            throwError(line, "invalid number");

        token.kind = Token::Kind::Float;
        pos = p;
    }

    const char * pos;
    const char * end;
    const String & file_name;
    UInt32 line = 1;
};

class Parser
{
public:
    Parser(std::string_view text, const String & file_name) : lexer(text, file_name)
    {
        token = lexer.next();
        next_token = lexer.next();
    }

    Declaration parseFile()
    {
        Declaration file;
        file.kind = Declaration::Kind::File;
        file.line = 1;

        bool has_id = false;
        while (token.kind != Token::Kind::End)
        {
            if (token.isOperator("@"))
            {
                /// The unique identifier of the file. It is not used: types are found by their names.
                if (has_id)
                    throwError("file can only have one ID");
                has_id = true;
                skipUniqueId();
                parseLineEnd();
            }
            else if (token.isOperator("$"))
            {
                skipAnnotations();
                parseLineEnd();
            }
            else
                parseGenericDeclaration(file);
        }

        return file;
    }

private:
    [[noreturn]] void throwError(std::string_view message) const { lexer.throwError(token.line, message); }

    void advance()
    {
        token = std::move(next_token);
        next_token = lexer.next();
    }

    void expect(Token::Kind kind, std::string_view message)
    {
        if (token.kind != kind)
            throwError(message);
        advance();
    }

    void expectOperator(std::string_view name, std::string_view message)
    {
        if (!token.isOperator(name))
            throwError(message);
        advance();
    }

    String parseName()
    {
        if (token.kind != Token::Kind::Identifier)
            throwError("expected name");
        String name = std::move(token.text);
        advance();
        return name;
    }

    /// `@0x...`: the unique identifier of a declaration.
    void skipUniqueId()
    {
        advance();
        if (token.kind != Token::Kind::Integer)
            throwError("expected ID after '@'");
        if (token.integer < (1ULL << 63))
            throwError("invalid ID: an ID is a 64-bit number with the highest bit set");
        advance();
    }

    void skipOptionalUniqueId()
    {
        if (token.isOperator("@"))
            skipUniqueId();
    }

    /// `@N`: the number of a field or of an enumerant.
    UInt32 parseOrdinal()
    {
        expectOperator("@", "expected '@' and a number");
        if (token.kind != Token::Kind::Integer)
            throwError("expected number after '@'");
        if (token.integer > std::numeric_limits<UInt16>::max())
            throwError("ordinals cannot be greater than 65535");
        UInt32 ordinal = static_cast<UInt32>(token.integer);
        advance();
        return ordinal;
    }

    /// `$name(value)`
    void skipAnnotations()
    {
        while (token.isOperator("$"))
        {
            advance();
            parseExpression();
        }
    }

    void parseLineEnd()
    {
        if (token.kind == Token::Kind::OpenBrace)
            throwError("this statement should end with a semicolon, not a block");
        expect(Token::Kind::Semicolon, "expected ';'");
    }

    /// The members of a declaration in braces.
    void parseBlock(Declaration & declaration)
    {
        if (token.kind == Token::Kind::Semicolon)
            throwError("this statement should end with a block, not a semicolon");
        if (token.kind != Token::Kind::OpenBrace)
            throwError("expected '{'");

        checkSchemaStackSize();
        ++nesting;
        if (nesting > max_schema_nesting_depth)
            throwSchemaIsNestedTooDeeply();
        SCOPE_EXIT({ --nesting; });

        advance();
        while (token.kind != Token::Kind::CloseBrace)
        {
            if (token.kind == Token::Kind::End)
                throwError("expected '}'");

            switch (declaration.kind)
            {
                case Declaration::Kind::Enum:
                    parseEnumerant(declaration);
                    break;
                case Declaration::Kind::Interface:
                    parseInterfaceMember(declaration);
                    break;
                default:
                    parseStructMember(declaration);
                    break;
            }
        }
        advance();
    }

    /// A list of items in brackets, separated by commas. A comma is allowed after the last item.
    template <typename ParseItem>
    void parseList(Token::Kind close, ParseItem && parse_item)
    {
        checkSchemaStackSize();
        ++nesting;
        if (nesting > max_schema_nesting_depth)
            throwSchemaIsNestedTooDeeply();
        SCOPE_EXIT({ --nesting; });

        advance();
        while (token.kind != close)
        {
            parse_item();
            if (token.kind == Token::Kind::Comma)
                advance();
            else if (token.kind != close)
                throwError("expected ',' or closing bracket");
        }
        advance();
    }

    /// `(A, B)`: the names of the parameters of a generic declaration.
    void parseParameterNames(Token::Kind close, VectorWithMemoryTracking<String> & names)
    {
        parseList(close, [&] { names.push_back(parseName()); });
    }

    /// `(value, name = value)`. Returns whether there are values with names.
    bool parseTuple(VectorWithMemoryTracking<Expression> & elements)
    {
        bool has_names = false;
        parseList(Token::Kind::CloseParenthesis, [&]
        {
            if (token.kind == Token::Kind::Identifier && next_token.isOperator("="))
            {
                has_names = true;
                advance();
                advance();
            }
            elements.push_back(parseExpression());
        });
        return has_names;
    }

    static UInt32 getMaxDepth(const VectorWithMemoryTracking<Expression> & expressions)
    {
        UInt32 depth = 0;
        for (const auto & expression : expressions)
            depth = std::max(depth, expression.depth);
        return depth;
    }

    Expression parseExpression()
    {
        checkSchemaStackSize();

        Expression result;
        result.line = token.line;

        switch (token.kind)
        {
            case Token::Kind::Integer:
            case Token::Kind::Float:
            case Token::Kind::Data:
                advance();
                break;
            case Token::Kind::Text:
                /// Adjacent texts are concatenated.
                while (token.kind == Token::Kind::Text)
                    advance();
                break;
            case Token::Kind::OpenBracket:
            {
                /// A list of values.
                UInt32 depth = 0;
                parseList(Token::Kind::CloseBracket, [&] { depth = std::max(depth, parseExpression().depth); });
                result.depth = depth + 1;
                break;
            }
            case Token::Kind::OpenParenthesis:
            {
                VectorWithMemoryTracking<Expression> elements;
                bool has_names = parseTuple(elements);
                if (elements.size() == 1 && !has_names)
                {
                    /// Just an expression in parentheses.
                    result = std::move(elements[0]);
                }
                else
                {
                    /// The value of a struct.
                    result.depth = getMaxDepth(elements) + 1;
                }
                break;
            }
            case Token::Kind::Operator:
            {
                if (token.text == "-")
                {
                    /// A negative number.
                    advance();
                    if (token.kind != Token::Kind::Integer && token.kind != Token::Kind::Float && !token.isIdentifier("inf"))
                        throwError("expected number after '-'");
                    advance();
                }
                else if (token.text == "." && next_token.kind == Token::Kind::Identifier)
                {
                    advance();
                    result.kind = Expression::Kind::AbsoluteName;
                    result.name = std::move(token.text);
                    advance();
                }
                else
                    throwError("expected type or value");
                break;
            }
            case Token::Kind::Identifier:
            {
                if (token.text == "import" && next_token.kind == Token::Kind::Text)
                {
                    advance();
                    result.kind = Expression::Kind::Import;
                    result.name = std::move(token.text);
                }
                else if (token.text == "embed" && next_token.kind == Token::Kind::Text)
                {
                    /// The contents of a file as a value.
                    advance();
                }
                else
                {
                    result.kind = Expression::Kind::RelativeName;
                    result.name = std::move(token.text);
                }
                advance();
                break;
            }
            default:
                throwError("expected type or value");
        }

        while (true)
        {
            if (token.isOperator(".") && next_token.kind == Token::Kind::Identifier)
            {
                advance();
                Expression member;
                member.kind = Expression::Kind::Member;
                member.name = std::move(token.text);
                member.line = token.line;
                member.depth = result.depth + 1;
                member.base = std::make_unique<Expression>(std::move(result));
                result = std::move(member);
                advance();
            }
            else if (token.kind == Token::Kind::OpenParenthesis)
            {
                Expression application;
                application.kind = Expression::Kind::Application;
                application.line = token.line;
                application.has_named_arguments = parseTuple(application.arguments);
                application.depth = std::max(result.depth, getMaxDepth(application.arguments)) + 1;
                application.base = std::make_unique<Expression>(std::move(result));
                result = std::move(application);
            }
            else
                break;

            /// Every suffix makes the tree one level deeper, and the tree is processed and destroyed recursively.
            if (result.depth > max_schema_nesting_depth)
                throwSchemaIsNestedTooDeeply();
        }

        return result;
    }

    [[nodiscard]] Declaration makeDeclaration(Declaration::Kind kind) const
    {
        Declaration declaration;
        declaration.kind = kind;
        declaration.line = token.line;
        return declaration;
    }

    /// The declarations that can be in a file, in a struct and in an interface.
    void parseGenericDeclaration(Declaration & parent)
    {
        if (token.isIdentifier("using"))
        {
            auto declaration = makeDeclaration(Declaration::Kind::Using);
            advance();
            bool has_name = token.kind == Token::Kind::Identifier && next_token.isOperator("=");
            if (has_name)
            {
                declaration.name = std::move(token.text);
                advance();
                advance();
            }

            declaration.type = parseExpression();
            if (!has_name)
            {
                /// `using Outer.Inner;` is the same as `using Inner = Outer.Inner;`
                if (declaration.type.kind != Expression::Kind::Member)
                    throwError("'using' declaration without '=' must specify a named declaration from a different scope");
                declaration.name = declaration.type.name;
            }

            parseLineEnd();
            parent.nested.push_back(std::move(declaration));
        }
        else if (token.isIdentifier("const"))
        {
            /// `const name :Type = value;`
            auto declaration = makeDeclaration(Declaration::Kind::Const);
            advance();
            declaration.name = parseName();
            skipOptionalUniqueId();
            expectOperator(":", "expected ':' and the type of the constant");
            parseExpression();
            expectOperator("=", "expected '=' and the value of the constant");
            parseExpression();
            skipAnnotations();
            parseLineEnd();
            parent.nested.push_back(std::move(declaration));
        }
        else if (token.isIdentifier("annotation"))
        {
            /// `annotation name(targets) :Type;`
            auto declaration = makeDeclaration(Declaration::Kind::Annotation);
            advance();
            declaration.name = parseName();
            skipOptionalUniqueId();
            if (token.kind != Token::Kind::OpenParenthesis)
                throwError("expected '(' and the targets of the annotation");
            parseList(Token::Kind::CloseParenthesis, [&]
            {
                if (token.kind != Token::Kind::Identifier && !token.isOperator("*"))
                    throwError("expected the target of the annotation");
                advance();
            });
            expectOperator(":", "expected ':' and the type of the annotation");
            parseExpression();
            skipAnnotations();
            parseLineEnd();
            parent.nested.push_back(std::move(declaration));
        }
        else if (token.isIdentifier("enum"))
        {
            auto declaration = makeDeclaration(Declaration::Kind::Enum);
            advance();
            declaration.name = parseName();
            skipOptionalUniqueId();
            skipAnnotations();
            parseBlock(declaration);
            parent.nested.push_back(std::move(declaration));
        }
        else if (token.isIdentifier("struct") || token.isIdentifier("interface"))
        {
            bool is_struct = token.text == "struct";
            auto declaration = makeDeclaration(is_struct ? Declaration::Kind::Struct : Declaration::Kind::Interface);
            advance();
            declaration.name = parseName();
            skipOptionalUniqueId();
            if (token.kind == Token::Kind::OpenParenthesis)
                parseParameterNames(Token::Kind::CloseParenthesis, declaration.parameters);

            if (!is_struct && token.isIdentifier("extends") && next_token.kind == Token::Kind::OpenParenthesis)
            {
                advance();
                parseList(Token::Kind::CloseParenthesis, [&] { parseExpression(); });
            }

            skipAnnotations();
            parseBlock(declaration);
            parent.nested.push_back(std::move(declaration));
        }
        else
            throwError("expected declaration");
    }

    void parseEnumerant(Declaration & parent)
    {
        auto declaration = makeDeclaration(Declaration::Kind::Enumerant);
        declaration.name = parseName();
        declaration.ordinal = parseOrdinal();
        skipAnnotations();
        parseLineEnd();
        parent.nested.push_back(std::move(declaration));
    }

    /// The words `union`, `group`, `struct` and so on are not reserved and can be the names of fields,
    /// so the kind of a declaration is found by what follows its first word.
    void parseStructMember(Declaration & parent)
    {
        if (token.kind != Token::Kind::Identifier)
            throwError("expected declaration");

        if (next_token.isOperator("@"))
        {
            auto declaration = makeDeclaration(Declaration::Kind::Field);
            declaration.name = parseName();
            declaration.ordinal = parseOrdinal();

            bool has_exclamation_mark = token.isOperator("!");
            if (has_exclamation_mark)
                advance();

            bool has_colon = token.isOperator(":");
            if (has_colon)
                advance();

            bool is_union = token.isIdentifier("union")
                && (next_token.kind == Token::Kind::OpenBrace || next_token.kind == Token::Kind::Semicolon || next_token.isOperator("$"));

            if (is_union)
            {
                /// `name @N! :union { ... }`: a union with a number, for compatibility with old schemas.
                if (!has_exclamation_mark)
                    throwError(
                        "unions do not need numbers. If the number is needed for compatibility with an old schema, "
                        "add an exclamation mark after it: `name @N! :union`");
                if (!has_colon)
                    throwError("the 'union' keyword should be prefixed with a colon for named unions: `name :union`");

                declaration.kind = Declaration::Kind::Union;
                advance();
                skipAnnotations();
                parseBlock(declaration);
            }
            else
            {
                /// `name @N :Type = default;`
                if (has_exclamation_mark || !has_colon)
                    throwError("expected ':' and the type of the field");

                declaration.type = parseExpression();
                if (token.isOperator("="))
                {
                    advance();
                    parseExpression();
                }
                skipAnnotations();
                parseLineEnd();
            }

            parent.nested.push_back(std::move(declaration));
        }
        else if (next_token.isOperator(":"))
        {
            /// `name :union { ... }` or `name :group { ... }`
            auto declaration = makeDeclaration(Declaration::Kind::Union);
            declaration.name = parseName();
            advance();
            if (token.isIdentifier("group"))
                declaration.kind = Declaration::Kind::Group;
            else if (!token.isIdentifier("union"))
                throwError("expected 'union' or 'group'. A field must have a number: `name @N :Type`");

            advance();
            skipAnnotations();
            parseBlock(declaration);
            parent.nested.push_back(std::move(declaration));
        }
        else if (token.text == "union" && (next_token.kind == Token::Kind::OpenBrace || next_token.kind == Token::Kind::Semicolon))
        {
            /// `union { ... }`: a union without a name.
            auto declaration = makeDeclaration(Declaration::Kind::Union);
            advance();
            parseBlock(declaration);
            parent.nested.push_back(std::move(declaration));
        }
        else
            parseGenericDeclaration(parent);
    }

    void parseInterfaceMember(Declaration & parent)
    {
        if (token.kind != Token::Kind::Identifier || !next_token.isOperator("@"))
        {
            parseGenericDeclaration(parent);
            return;
        }

        /// `name @N [T] (parameters) -> (results);`
        auto declaration = makeDeclaration(Declaration::Kind::Method);
        declaration.name = parseName();
        declaration.ordinal = parseOrdinal();
        if (token.kind == Token::Kind::OpenBracket)
        {
            VectorWithMemoryTracking<String> names;
            parseParameterNames(Token::Kind::CloseBracket, names);
        }

        skipMethodParameters();
        if (token.isOperator("->"))
        {
            advance();
            skipMethodParameters();
        }

        skipAnnotations();
        parseLineEnd();
        parent.nested.push_back(std::move(declaration));
    }

    /// `(name :Type = default, ...)`, a struct type, or `stream`.
    void skipMethodParameters()
    {
        if (token.kind == Token::Kind::OpenParenthesis)
        {
            parseList(Token::Kind::CloseParenthesis, [&]
            {
                parseName();
                expectOperator(":", "expected ':' and the type of the parameter");
                parseExpression();
                if (token.isOperator("="))
                {
                    advance();
                    parseExpression();
                }
                skipAnnotations();
            });
        }
        else if (token.isIdentifier("stream") && !next_token.isOperator(".") && next_token.kind != Token::Kind::OpenParenthesis)
            advance();
        else
            parseExpression();
    }

    Lexer lexer;
    Token token;
    /// One token of lookahead.
    Token next_token;
    /// The number of the currently open brackets and blocks.
    size_t nesting = 0;
};

}

Declaration parseSchema(std::string_view text, const String & file_name)
{
    return Parser(text, file_name).parseFile();
}

}

}
