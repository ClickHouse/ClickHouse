#include <Parsers/ParserDataType.h>

#include <string_view>
#include <unordered_set>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTEnumDataType.h>
#include <Parsers/ASTTupleDataType.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTNameTypePair.h>
#include <Parsers/ASTIdentifier_fwd.h>
#include <Parsers/ASTObjectTypeArgument.h>
#include <Parsers/CommonParsers.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/ParserCreateQuery.h>
#include <Common/StringUtils.h>
#include <Common/checkStackSize.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

/// Integer type names (and MySQL aliases) that accept the MySQL display-width modifier `(N)` and the
/// SIGNED/UNSIGNED suffix. Matched by exact (uppercased) name: a loose substring test on "INT" also
/// matched unrelated names like `quantileInterpolatedWeighted`, silently eating their first `(...)`
/// group as a display width and breaking the parse round-trip.
bool isIntegerTypeName(const String & type_name_upper)
{
    static const UnorderedSetWithMemoryTracking<std::string_view> integer_type_names
    {
        "INT8", "INT16", "INT32", "INT64", "INT128", "INT256", "INT512",
        "UINT8", "UINT16", "UINT32", "UINT64", "UINT128", "UINT256", "UINT512",
        "TINYINT", "SMALLINT", "MEDIUMINT", "INT", "INTEGER", "BIGINT", "INT1",
    };
    return integer_type_names.contains(type_name_upper);
}

namespace
{

bool isEnumType(const String & type_name_upper)
{
    return type_name_upper == "ENUM" || type_name_upper == "ENUM8" || type_name_upper == "ENUM16";
}

/// Parse enum values directly into the vector without creating ASTLiteral nodes.
/// Format: 'name1' = value1, 'name2' = value2, ...
/// Only handles fully explicit enums (all values must have = number).
/// Returns false to fall back to generic parser for auto-assigned values or special literals.
bool parseEnumValues(
    IParser::Pos & pos,
    ASTEnumDataType::Values & values,
    Expected & expected)
{
    bool first_element = true;

    while (true)
    {
        if (!first_element)
        {
            if (pos->type != TokenType::Comma)
                break;
            ++pos;
        }
        first_element = false;

        if (pos->type != TokenType::StringLiteral)
        {
            expected.add(pos, "string literal for enum element name");
            return false;
        }

        String elem_name;
        char first_char = *pos->begin;
        if (first_char == 'b' || first_char == 'B' || first_char == 'x' || first_char == 'X')
        {
            /// Binary/hex string literals (b'...', x'...') - use full parser to decode
            ASTPtr literal_ast;
            ParserStringLiteral string_literal_parser;
            if (!string_literal_parser.parse(pos, literal_ast, expected))
                return false;
            elem_name = literal_ast->as<ASTLiteral &>().value.safeGet<String>();
        }
        else
        {
            ReadBufferFromMemory in(pos->begin, pos->size());
            if (!tryReadQuotedStringWithSQLStyle(elem_name, in) || in.count() != pos->size())
                return false;
            ++pos;
        }

        /// Must have explicit value - if not, fall back to generic parser for auto-assignment
        if (pos->type != TokenType::Equals)
            return false;
        ++pos;

        bool negative = false;
        if (pos->type == TokenType::Minus)
        {
            negative = true;
            ++pos;
        }

        if (pos->type != TokenType::Number)
        {
            expected.add(pos, "number for enum element value");
            return false;
        }

        UInt64 abs_value = 0;
        ReadBufferFromMemory num_in(pos->begin, pos->size());
        if (!tryReadIntText(abs_value, num_in) || num_in.count() != pos->size())
            return false;
        ++pos;

        /// Values are stored as Int64. A magnitude above Int64 cannot be stored faithfully:
        /// a plain cast would silently wrap (e.g. UInt64 18446744073709551615 to -1) and pass
        /// the downstream range check. Such a value is out of range for any Enum anyway, so
        /// fall back to the generic parser, which rejects it.
        if (abs_value > static_cast<UInt64>(std::numeric_limits<Int64>::max()))
            return false;

        Int64 elem_value = negative ? -static_cast<Int64>(abs_value) : static_cast<Int64>(abs_value);
        values.emplace_back(elem_name, elem_value);
    }

    return !values.empty();
}

/// Parser of Dynamic type argument: Dynamic(max_types=N)
class DynamicArgumentParser : public IParserBase
{
private:
    [[nodiscard]] const char * getName() const override { return "Dynamic data type optional argument"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override
    {
        ASTPtr identifier;
        ParserIdentifier identifier_parser;
        if (!identifier_parser.parse(pos, identifier, expected))
            return false;

        if (pos->type != TokenType::Equals)
        {
            expected.add(pos, "equals operator");
            return false;
        }

        ++pos;

        ASTPtr number;
        ParserNumber number_parser;
        if (!number_parser.parse(pos, number, expected))
            return false;

        node = makeASTOperator("equals", identifier, number);
        return true;
    }
};

/// Parser of Object type argument. For example: JSON(some_parameter=N, some.path SomeType, SKIP skip.path, ...)
class ObjectArgumentParser : public IParserBase
{
private:
    [[nodiscard]] const char * getName() const override { return "JSON data type optional argument"; }
    bool parseImpl(Pos & pos, ASTPtr & node, Expected & expected) override
    {
        auto argument = make_intrusive<ASTObjectTypeArgument>();

        /// SKIP arguments
        if (ParserKeyword(Keyword::SKIP).ignore(pos))
        {
            /// SKIP REGEXP '<some_regexp>'
            if (ParserKeyword(Keyword::REGEXP).ignore(pos))
            {
                ParserStringLiteral literal_parser;
                ASTPtr literal;
                if (!literal_parser.parse(pos, literal, expected))
                    return false;
                argument->skip_path_regexp = literal;
                argument->children.push_back(argument->skip_path_regexp);
            }
            /// SKIP some.path
            else
            {
                ParserCompoundIdentifier compound_identifier_parser;
                ASTPtr compound_identifier;
                if (!compound_identifier_parser.parse(pos, compound_identifier, expected))
                    return false;

                argument->skip_path = compound_identifier;
                argument->children.push_back(argument->skip_path);
            }

            node = argument;
            return true;
        }

        ParserCompoundIdentifier compound_identifier_parser;
        ParserDataType type_parser;
        ASTPtr identifier;
        ASTPtr type;

        /// `path Type` with the first word as the path wins when it ends the argument, since a path may be named
        /// `shared` (older servers wrote it unquoted) or `SHARED`, as in `shared DOUBLE PRECISION`; otherwise SHARED
        /// is the keyword of `SHARED some.path Type`.
        bool shared = false;
        Pos begin = pos;
        bool has_identifier = compound_identifier_parser.parse(pos, identifier, expected);
        Pos after_identifier = pos;
        bool has_type = has_identifier && type_parser.parse(pos, type, expected);
        Pos after_type = pos;
        bool plain_path = has_type && (pos->type == TokenType::Comma || pos->type == TokenType::ClosingRoundBracket);
        if (!plain_path)
        {
            pos = begin;
            ASTPtr shared_identifier;
            ASTPtr shared_type;
            if (ParserKeyword(Keyword::SHARED).ignore(pos) && compound_identifier_parser.parse(pos, shared_identifier, expected)
                && type_parser.parse(pos, shared_type, expected))
            {
                shared = true;
                identifier = std::move(shared_identifier);
                type = std::move(shared_type);
            }
        }

        if (!shared && !plain_path)
        {
            /// The first reading stands: parsing the type again from the same position would double the work of
            /// every nesting level of a malformed type.
            if (!has_identifier)
                return false;
            pos = after_identifier;

            /// some_parameter=N
            if (pos->type == TokenType::Equals)
            {
                ++pos;
                ASTPtr number;
                ParserNumber number_parser;
                if (!number_parser.parse(pos, number, expected))
                    return false;

                argument->parameter = makeASTOperator("equals", identifier, number);
                argument->children.push_back(argument->parameter);
                node = argument;
                return true;
            }

            if (!has_type)
                return false;
            pos = after_type;
        }

        auto name_and_type = make_intrusive<ASTObjectTypedPathArgument>();
        name_and_type->path = getIdentifierName(identifier);
        name_and_type->type = type;
        name_and_type->shared = shared;
        name_and_type->children.push_back(name_and_type->type);
        argument->path_with_type = name_and_type;
        argument->children.push_back(argument->path_with_type);
        node = argument;
        return true;
    }
};

/// The result of `parseTupleFastPath`.
enum class TupleFastPathResult : uint8_t
{
    /// `node` is the parsed `ASTTupleDataType`.
    Parsed,
    /// The argument list is not a valid tuple.
    Failed,
    /// An element has a `DEFAULT` expression: `expr_list_args` holds the elements parsed so far,
    /// and the generic argument parser continues with the next one.
    ContinueWithGenericParser,
};

/// The fast path for `Tuple(...)` of `ParserDataType::parseImpl`, see the comment there. It is kept
/// out of line, because `parseImpl` recurses once per nesting level of every data type, e.g.
/// `Array(Array(...))`, and the locals of this path would otherwise enlarge each of its frames. The
/// WebAssembly build of the parser has little stack, so its frame size limits the nesting depth.
NO_INLINE TupleFastPathResult parseTupleFastPath(
    IParser::Pos & pos, const String & type_name, ASTPtr & node, ASTPtr & expr_list_args, Expected & expected)
{
    ++pos;

    auto tuple_node = make_intrusive<ASTTupleDataType>();
    tuple_node->name = type_name;
    auto arguments = make_intrusive<ASTExpressionList>();
    tuple_node->children.push_back(arguments);

    bool has_named_elements = false;
    bool has_element_default = false;
    Strings element_names_tmp;
    ASTPtr default_element_identifier;
    ASTPtr default_element_type;
    bool first_element = true;

    while (true)
    {
        if (!first_element)
        {
            if (pos->type == TokenType::Comma)
                ++pos;
            else
                break;
        }
        first_element = false;

        /// Try to parse: identifier Type (named element)
        /// or just: Type (unnamed element)
        ParserIdentifier identifier_parser;
        ParserDataType type_parser;
        ASTPtr identifier_node;
        ASTPtr type_node;

        auto element_pos = pos;
        if (identifier_parser.parse(pos, identifier_node, expected) && type_parser.parse(pos, type_node, expected))
        {
            if (ParserKeyword(Keyword::DEFAULT).checkWithoutMoving(pos, expected))
            {
                has_element_default = true;
                default_element_identifier = std::move(identifier_node);
                default_element_type = std::move(type_node);
                break;
            }

            /// Named element: name Type
            String elem_name;
            tryGetIdentifierNameInto(identifier_node, elem_name);
            element_names_tmp.push_back(elem_name);
            arguments->children.push_back(type_node);
            has_named_elements = true;
        }
        else
        {
            /// Try just Type (unnamed element)
            pos = element_pos;
            if (type_parser.parse(pos, type_node, expected))
            {
                /// Empty placeholder needed to detect mixed named/unnamed tuples.
                /// The factory validates that all names are non-empty when element_names is set.
                element_names_tmp.push_back("");
                arguments->children.push_back(type_node);
            }
            else
            {
                /// Could not parse element
                break;
            }
        }
    }

    if (!has_element_default)
    {
        if (pos->type == TokenType::ClosingRoundBracket && !arguments->children.empty())
        {
            ++pos;
            /// Only store element_names if tuple has any named elements
            if (has_named_elements)
            {
                element_names_tmp.shrink_to_fit();
                tuple_node->element_names = std::move(element_names_tmp);
            }
            arguments->children.shrink_to_fit();
            node = tuple_node;
            return TupleFastPathResult::Parsed;
        }

        return TupleFastPathResult::Failed;
    }

    /// An element carries a `DEFAULT` expression. Convert the elements parsed so far to the
    /// representation of the generic parser (the same nodes it would have produced for them),
    /// finish the current element with its default, and let the generic parser below continue
    /// with the next one.
    for (size_t i = 0; i < arguments->children.size(); ++i)
    {
        if (element_names_tmp[i].empty())
        {
            expr_list_args->children.push_back(arguments->children[i]);
        }
        else
        {
            auto name_type_pair = make_intrusive<ASTNameTypePair>();
            name_type_pair->name = element_names_tmp[i];
            name_type_pair->type = arguments->children[i];
            name_type_pair->children.push_back(name_type_pair->type);
            expr_list_args->children.push_back(std::move(name_type_pair));
        }
    }

    auto name_type_pair = make_intrusive<ASTNameTypePair>();
    tryGetIdentifierNameInto(default_element_identifier, name_type_pair->name);
    name_type_pair->type = default_element_type;
    name_type_pair->children.push_back(name_type_pair->type);

    ParserKeyword(Keyword::DEFAULT).ignore(pos, expected);
    ParserExpression expr_parser;
    ASTPtr default_expression;
    if (!expr_parser.parse(pos, default_expression, expected))
        return TupleFastPathResult::Failed;
    name_type_pair->default_expression = default_expression;
    name_type_pair->children.push_back(std::move(default_expression));
    expr_list_args->children.push_back(std::move(name_type_pair));

    return TupleFastPathResult::ContinueWithGenericParser;
}

/// Not inlined, to keep its variables out of the frame of `ParserDataType::parseImpl`, which can recurse on a small coroutine stack.
NO_INLINE bool parseTypeName(IParser::Pos & pos, String & type_name, String & type_name_upper, Expected & expected)
{
    ParserIdentifier name_parser;
    ASTPtr identifier;
    if (!name_parser.parse(pos, identifier, expected))
        return false;
    tryGetIdentifierNameInto(identifier, type_name);

    /// When parsing we accept quoted type names (e.g. `UInt64`), but when formatting we print them
    /// unquoted (e.g. UInt64). This introduces problems when the string in the quotes is garbage:
    ///  * Array(`x.y`) -> Array(x.y) -> fails to parse
    ///  * `Null` -> Null -> parses as keyword instead of type name
    ///  * `8` -> 8 -> parses as a numeric literal instead of a type name
    ///  * Nullable(`true`) -> Nullable(true) -> the argument parses back as a bool literal
    /// Here we check for these cases and reject.
    if (type_name.empty()
        || isNumericASCII(type_name[0])
        || !std::all_of(type_name.begin(), type_name.end(), [](char c) { return isWordCharASCII(c) || c == '$'; }))
    {
        expected.add(pos, "type name");
        return false;
    }
    /// Keywords that IParserColumnDeclaration recognizes before the type name.
    /// E.g. reject CREATE TABLE a (x `Null`) because in "x Null" the Null would be parsed as
    /// column attribute rather than type name.
    {
        String n = type_name;
        toUpperASCII(n);
        if (n == "NOT" || n == "NULL" || n == "DEFAULT" || n == "MATERIALIZED" || n == "EPHEMERAL" || n == "ALIAS" || n == "AUTO" || n == "PRIMARY" || n == "TTL" || n == "COMMENT" || n == "CODEC"
            || n == "SETTINGS" || n == "STATISTICS")
        {
            expected.add(pos, "type name");
            return false;
        }
        /// Bareword literals (Bool and inf/nan Float64): in data type argument position
        /// literals are parsed before nested types, so these names cannot round-trip.
        if (n == "TRUE" || n == "FALSE" || n == "INF" || n == "INFINITY" || n == "NAN")
        {
            expected.add(pos, "type name");
            return false;
        }
    }

    type_name_upper = Poco::toUpper(type_name);
    String type_name_suffix;

    /// Special cases for compatibility with SQL standard. We can parse several words as type name
    /// only for certain first words, otherwise we don't know how many words to parse
    if (type_name_upper == "NATIONAL")
    {
        if (ParserKeyword(Keyword::CHARACTER_LARGE_OBJECT).ignore(pos))
            type_name_suffix = toStringView(Keyword::CHARACTER_LARGE_OBJECT);
        else if (ParserKeyword(Keyword::CHARACTER_VARYING).ignore(pos))
            type_name_suffix = toStringView(Keyword::CHARACTER_VARYING);
        else if (ParserKeyword(Keyword::CHAR_VARYING).ignore(pos))
            type_name_suffix = toStringView(Keyword::CHAR_VARYING);
        else if (ParserKeyword(Keyword::CHARACTER).ignore(pos))
            type_name_suffix = toStringView(Keyword::CHARACTER);
        else if (ParserKeyword(Keyword::CHAR).ignore(pos))
            type_name_suffix = toStringView(Keyword::CHAR);
    }
    else if (type_name_upper == "BINARY" ||
             type_name_upper == "CHARACTER" ||
             type_name_upper == "CHAR" ||
             type_name_upper == "NCHAR")
    {
        if (ParserKeyword(Keyword::LARGE_OBJECT).ignore(pos))
            type_name_suffix = toStringView(Keyword::LARGE_OBJECT);
        else if (ParserKeyword(Keyword::VARYING).ignore(pos))
            type_name_suffix = toStringView(Keyword::VARYING);
    }
    else if (type_name_upper == "DOUBLE")
    {
        if (ParserKeyword(Keyword::PRECISION).ignore(pos))
            type_name_suffix = toStringView(Keyword::PRECISION);
    }
    else if (isIntegerTypeName(type_name_upper))
    {
        /// Support SIGNED and UNSIGNED integer type modifiers for compatibility with MySQL
        if (ParserKeyword(Keyword::SIGNED).ignore(pos, expected))
            type_name_suffix = toStringView(Keyword::SIGNED);
        else if (ParserKeyword(Keyword::UNSIGNED).ignore(pos, expected))
            type_name_suffix = toStringView(Keyword::UNSIGNED);
        else if (pos->type == TokenType::OpeningRoundBracket)
        {
            ++pos;
            if (pos->type == TokenType::Number)
                ++pos;
            if (pos->type != TokenType::ClosingRoundBracket)
               return false;
            ++pos;
            if (ParserKeyword(Keyword::SIGNED).ignore(pos, expected))
                type_name_suffix = toStringView(Keyword::SIGNED);
            else if (ParserKeyword(Keyword::UNSIGNED).ignore(pos, expected))
                type_name_suffix = toStringView(Keyword::UNSIGNED);
        }

    }

    if (!type_name_suffix.empty())
        type_name = type_name_upper + " " + type_name_suffix;

    /// The SQL standard, PostgreSQL and Trino spell the composite types case-insensitively,
    /// e.g. ARRAY(INTEGER), MAP(VARCHAR, BIGINT).
    if (pos->type == TokenType::OpeningRoundBracket)
    {
        if (type_name_upper == "ARRAY")
            type_name = "Array";
        else if (type_name_upper == "MAP")
            type_name = "Map";
    }

    /// skip trailing comma in types, e.g. Tuple(Int, String,)
    if (pos->type == TokenType::Comma)
    {
        Expected test_expected;
        auto test_pos = pos;
        ++test_pos;
        if (ParserToken(TokenType::ClosingRoundBracket).ignore(test_pos, test_expected))
        { // the end of the type definition was reached and there was a trailing comma
            ++pos;
        }
    }

    return true;
}

/// Not inlined for the same reason as `parseTypeName`. Returns false to fall back to the generic parser.
NO_INLINE bool parseEnumType(IParser::Pos & pos, const String & type_name, ASTPtr & node, Expected & expected)
{
    auto saved_pos = pos;
    ++pos;

    auto enum_node = make_intrusive<ASTEnumDataType>();
    enum_node->name = type_name;

    if (parseEnumValues(pos, enum_node->values, expected) && pos->type == TokenType::ClosingRoundBracket)
    {
        ++pos;
        enum_node->values.shrink_to_fit();
        node = enum_node;
        return true;
    }
    pos = saved_pos;
    return false;
}

}

bool ParserDataType::parseImpl(Pos & pos, ASTPtr & node, Expected & expected)
{
    checkStackSize();

    String type_name;
    String type_name_upper;
    if (!parseTypeName(pos, type_name, type_name_upper, expected))
        return false;

    /// Handle Enum types specially - parse directly into ASTEnumDataType
    /// to avoid creating hundreds of ASTLiteral nodes for large enums.
    /// Only handles fully explicit enums; falls back to generic parser for auto-assigned values.
    if (isEnumType(type_name_upper) && pos->type == TokenType::OpeningRoundBracket && parseEnumType(pos, type_name, node, expected))
        return true;

    /// Handle Tuple types specially - parse directly into ASTTupleDataType
    /// to avoid creating ASTNameTypePair nodes for each named element.
    ///
    /// `Tuple()` is the one form this fast path rejects and the generic argument parser below
    /// accepts, so detect an empty argument list up front and leave it to the generic parser. For
    /// every other argument list this fast path is authoritative: the generic parser applies exactly
    /// the same element parsers (`ParserNameTypePair` is `ParserIdentifier` followed by
    /// `ParserDataType`), so it stops at the same token and fails the same way. Falling through on
    /// failure used to parse the argument list a second time, which doubled the work at every
    /// nesting level - a malformed `Tuple(Tuple(...))` of depth N cost 2^N and exhausted
    /// `max_parser_backtracks` instead of reporting a syntax error.
    ///
    /// The one exception is an element `DEFAULT` expression, e.g. `Tuple(s String DEFAULT 'Hello')`:
    /// `ASTTupleDataType` has nowhere to keep it, so such a tuple is represented by the generic
    /// `ASTDataType` with `ASTNameTypePair` elements carrying the default. When the first `DEFAULT`
    /// is met, the elements parsed so far are converted to that representation and the rest of the
    /// list is parsed by the generic parser below. The elements are never parsed twice: rewinding
    /// would reparse every preceding nested type, and a valid tuple nesting element defaults at every
    /// level would again cost 2^N.
    bool use_tuple_fast_path = type_name == "Tuple" && pos->type == TokenType::OpeningRoundBracket;
    if (use_tuple_fast_path)
    {
        auto after_bracket = pos;
        ++after_bracket;
        use_tuple_fast_path = after_bracket->type != TokenType::ClosingRoundBracket;
    }

    auto data_type_node = make_intrusive<ASTDataType>();
    data_type_node->name = type_name;

    ASTPtr expr_list_args = make_intrusive<ASTExpressionList>();
    size_t arg_num = 0;

    bool continue_tuple_with_generic_parser = false;

    if (use_tuple_fast_path)
    {
        switch (parseTupleFastPath(pos, type_name, node, expr_list_args, expected))
        {
            case TupleFastPathResult::Parsed:
                return true;
            case TupleFastPathResult::Failed:
                return false;
            case TupleFastPathResult::ContinueWithGenericParser:
                arg_num = expr_list_args->children.size();
                continue_tuple_with_generic_parser = true;
                break;
        }
    }

    if (!continue_tuple_with_generic_parser)
    {
        if (pos->type != TokenType::OpeningRoundBracket)
        {
            node = data_type_node;
            return true;
        }
        ++pos;
    }

    /// Parse optional parameters
    /// Allow mixed lists of nested and normal types.
    /// Parameters are either:
    /// - Nested table element;
    /// - Tuple element
    /// - Enum element in form of 'a' = 1;
    /// - literal;
    /// - Dynamic type argument;
    /// - JSON type argument;
    /// - another data type (or identifier);

    bool have_version_of_aggregate_function = false;
    while (true)
    {
        if (arg_num > 0)
        {
            if (pos->type == TokenType::Comma)
                ++pos;
            else
                break;
        }

        ASTPtr arg;
        if (type_name == "Dynamic")
        {
            DynamicArgumentParser parser;
            parser.parse(pos, arg, expected);
        }
        else if (equalsCaseInsensitive(type_name, "json"))
        {
            ObjectArgumentParser parser;
            parser.parse(pos, arg, expected);
        }
        else if (type_name == "Nested")
        {
            ParserNameTypePairWithDefault name_and_type_parser;
            name_and_type_parser.parse(pos, arg, expected);
        }
        else if (type_name == "Tuple")
        {
            ParserNameTypePairWithDefault name_and_type_parser;
            ParserDataType only_type_parser;
            name_and_type_parser.parse(pos, arg, expected) || only_type_parser.parse(pos, arg, expected);
        }
        else if (type_name == "AggregateFunction" || type_name == "SimpleAggregateFunction")
        {
            /// This is less trivial.
            /// The first optional argument for AggregateFunction is a numeric literal, defining the version.
            /// The next argument is the function name, optionally with parameters.
            /// Subsequent arguments are data types.

            if (arg_num == 0 && type_name == "AggregateFunction")
            {
                ParserUnsignedInteger version_parser;
                if (version_parser.parse(pos, arg, expected))
                {
                    have_version_of_aggregate_function = true;
                    expr_list_args->children.emplace_back(std::move(arg));
                    ++arg_num;
                    continue;
                }
            }

            if (arg_num == (have_version_of_aggregate_function ? 1 : 0))
            {
                ParserFunction function_parser;
                ParserIdentifier identifier_parser;
                function_parser.parse(pos, arg, expected)
                    || identifier_parser.parse(pos, arg, expected);
            }
            else
            {
                ParserDataType data_type_parser;
                data_type_parser.parse(pos, arg, expected);
            }
        }
        else
        {
            ParserDataType data_type_parser;
            /// Only accept simple literals (numbers, strings, NULL, ...) as
            /// data-type arguments. We deliberately do NOT accept collection
            /// literals like `(1)`, `[1, 2]` or `{a: 1}` here: no real data
            /// type takes a tuple/array/map literal as an argument, and
            /// accepting them produces an `ASTLiteral` with `Field::Tuple`
            /// (or `Field::Array`) inside the type's argument list. The
            /// formatter then prints such a Tuple literal as `tuple(...)`
            /// (the explicit function form -- see
            /// `FieldVisitorToString::operator()(const Tuple &)`), and
            /// re-parsing `tuple(...)` in this context yields an
            /// `ASTDataType("tuple")` instead of an `ASTLiteral`, breaking
            /// the AST round-trip check in `executeQuery` (DEBUG/sanitizer
            /// builds). See STID 1941-1bfa.
            ParserLiteral literal_parser;

            const char * operators[] = {"=", "equals", nullptr};
            ParserLeftAssociativeBinaryOperatorList enum_parser(operators, std::make_unique<ParserLiteral>());

            enum_parser.parse(pos, arg, expected)
               || literal_parser.parse(pos, arg, expected)
               || data_type_parser.parse(pos, arg, expected);
        }

        if (!arg)
            break;

        expr_list_args->children.emplace_back(std::move(arg));
        ++arg_num;
    }

    if (pos->type != TokenType::ClosingRoundBracket)
        return false;
    ++pos;

    /// Only attach arguments if non-empty, so that e.g. `Tuple()` produces the same
    /// AST as `Tuple` (no children). This keeps the formatting roundtrip consistent:
    /// formatImpl omits parentheses for empty arguments, and reparsing without
    /// parentheses produces a node with no children.
    if (!expr_list_args->children.empty())
        data_type_node->children.push_back(expr_list_args);

    node = data_type_node;
    return true;
}

}
