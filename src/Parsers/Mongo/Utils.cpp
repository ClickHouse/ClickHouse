#include <Parsers/Mongo/Utils.h>

#include <algorithm>
#include <charconv>
#include <limits>
#include <optional>
#include <string>

#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTOrderByElement.h>
#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int TOO_DEEP_RECURSION;
}

namespace Mongo
{

std::pair<const char *, const char *> getMetadataSubstring(const char * begin, const char * end)
{
    const char * position = findKth<'('>(begin, end, 1);
    if (position == end)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid query: can not parse metadata in query");
    }
    /// The whitespace around the namespace is not part of it: a query sent as is to the server
    /// may start with a line break, which must not become a part of the name of the database.
    while (begin != position && isWhitespaceASCII(*begin))
        ++begin;
    const char * metadata_end = position;
    while (metadata_end != begin && isWhitespaceASCII(*(metadata_end - 1)))
        --metadata_end;
    return {begin, metadata_end};
}

namespace
{

/// The parenthesis that closes the one at `begin`, or `end` if there is none.
const char * findMatchingParenthesisOrEnd(const char * begin, const char * end)
{
    /// The parenthesis that closes the one at `begin`, and not the first one in the text: a
    /// parenthesis inside a string literal - a regular expression such as `(?:www\.)?` for
    /// instance - is part of the argument, and so is a parenthesis of a nested call.
    size_t depth = 0;
    bool inside_string = false;
    char quote = 0;
    for (const char * position = begin; position != end; ++position)
    {
        if (inside_string)
        {
            if (*position == '\\' && position + 1 != end)
                ++position;
            else if (*position == quote)
                inside_string = false;
            continue;
        }

        if (*position == '"' || *position == '\'')
        {
            inside_string = true;
            quote = *position;
        }
        else if (*position == '(')
            ++depth;
        else if (*position == ')')
        {
            --depth;
            if (depth == 0)
                return position;
        }
    }

    return end;
}

}

const char * findMatchingParenthesis(const char * begin, const char * end)
{
    const char * position = findMatchingParenthesisOrEnd(begin, end);
    if (position == end)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid query: can not find settings in your query ");
    return position;
}

std::pair<const char *, const char *> getSettingsSubstring(const char * begin, const char * end)
{
    const char * position_start = findKth<'('>(begin, end, 1);
    if (position_start == end)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid query: can not find settings in query");
    }

    const char * position_end = findMatchingParenthesis(position_start, end);
    return {position_start + 1, position_end};
}

const char * findStatementEnd(const char * begin, const char * end)
{
    bool inside_string = false;
    char quote = 0;
    for (const char * position = begin; position != end; ++position)
    {
        if (inside_string)
        {
            if (*position == '\\' && position + 1 != end)
                ++position;
            else if (*position == quote)
                inside_string = false;
        }
        else if (*position == '"' || *position == '\'')
        {
            inside_string = true;
            quote = *position;
        }
        else if (*position == ';')
            return position;
    }
    return end;
}

std::optional<UInt32> decimalScaleOfNumberDecimal(std::string_view text)
{
    /// The precision of `Decimal128`.
    static constexpr Int64 max_precision = 38;

    size_t pos = 0;
    if (pos < text.size() && (text[pos] == '+' || text[pos] == '-'))
        ++pos;

    const size_t integer_begin = pos;
    while (pos < text.size() && isNumericASCII(text[pos]))
        ++pos;
    const size_t integer_end = pos;

    size_t fractional_begin = pos;
    size_t fractional_end = pos;
    if (pos < text.size() && text[pos] == '.')
    {
        ++pos;
        fractional_begin = pos;
        while (pos < text.size() && isNumericASCII(text[pos]))
            ++pos;
        fractional_end = pos;
    }

    if (integer_end == integer_begin && fractional_end == fractional_begin)
        return std::nullopt;

    Int64 exponent = 0;
    if (pos < text.size() && (text[pos] == 'e' || text[pos] == 'E'))
    {
        ++pos;
        bool negative_exponent = false;
        if (pos < text.size() && (text[pos] == '+' || text[pos] == '-'))
        {
            negative_exponent = text[pos] == '-';
            ++pos;
        }
        const size_t exponent_begin = pos;
        while (pos < text.size() && isNumericASCII(text[pos]))
        {
            exponent = exponent * 10 + (text[pos] - '0');
            /// Mongo caps the exponent at four digits; anything this far out cannot fit anyway,
            /// and the early exit keeps the accumulator from overflowing.
            if (exponent > 10000)
                return std::nullopt;
            ++pos;
        }
        if (pos == exponent_begin)
            return std::nullopt;
        if (negative_exponent)
            exponent = -exponent;
    }

    if (pos != text.size())
        return std::nullopt;

    /// The count of significant digits of the coefficient: leading zeros carry no information,
    /// while trailing fractional zeros do - they widen the scale.
    size_t first_significant = integer_begin;
    while (first_significant < integer_end && text[first_significant] == '0')
        ++first_significant;
    Int64 significant = integer_end - first_significant;
    if (significant == 0)
    {
        first_significant = fractional_begin;
        while (first_significant < fractional_end && text[first_significant] == '0')
            ++first_significant;
        significant = fractional_end - first_significant;
    }
    else
        significant += fractional_end - fractional_begin;

    const Int64 fractional_digits = fractional_end - fractional_begin;
    const Int64 scale = std::max<Int64>(0, fractional_digits - exponent);
    /// The value scaled by `10^scale` is an integer of this many digits; it must fit the type.
    const Int64 precision = significant + std::max<Int64>(0, exponent - fractional_digits);
    if (scale > max_precision || precision > max_precision)
        return std::nullopt;
    return static_cast<UInt32>(scale);
}

bool isInFieldSubtree(std::string_view column, std::string_view path)
{
    return column.starts_with(path) && (column.size() == path.size() || column[path.size()] == '.');
}

String makeFieldSubtreePattern(const VectorWithMemoryTracking<String> & paths)
{
    String pattern = "^(?:";
    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (i != 0)
            pattern += '|';
        /// Every ASCII character but a letter, a digit and `_` is escaped, so a field name is
        /// matched literally, the same way as `RE2::QuoteMeta` quotes it.
        for (const char symbol : paths[i])
        {
            if (symbol == '\0')
            {
                pattern += "\\x00";
                continue;
            }
            if (!isAlphaNumericASCII(symbol) && symbol != '_' && static_cast<unsigned char>(symbol) < 0x80)
                pattern += '\\';
            pattern += symbol;
        }
    }
    pattern += ")(?:\\.|$)";
    return pattern;
}

std::optional<rapidjson::Value>
findField(const rapidjson::Value & value, const std::string & key, rapidjson::Document::AllocatorType & allocator)
{
    for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it)
    {
        if (it->name.GetString() == key)
        {
            return copyValue(it->value, allocator);
        }
    }
    return std::nullopt;
}

namespace
{

/** Converts Mongo shell style single quoted string literals into JSON double quoted ones,
  * respecting string boundaries: apostrophes inside double quoted strings are preserved
  * (`{"name": "O'Reilly"}` stays intact), double quotes inside single quoted strings are
  * escaped, and backslash escape sequences are honored in both kinds of strings.
  */
std::string normalizeQuotes(const std::string & input)
{
    enum class State
    {
        Outside,
        InsideDoubleQuoted,
        InsideSingleQuoted,
    };

    std::string result;
    result.reserve(input.size());
    State state = State::Outside;

    for (size_t i = 0; i < input.size(); ++i)
    {
        const char c = input[i];
        switch (state)
        {
            case State::Outside:
            {
                if (c == '"')
                {
                    state = State::InsideDoubleQuoted;
                    result.push_back(c);
                }
                else if (c == '\'')
                {
                    state = State::InsideSingleQuoted;
                    result.push_back('"');
                }
                else
                    result.push_back(c);
                break;
            }
            case State::InsideDoubleQuoted:
            {
                if (c == '\\' && i + 1 < input.size())
                {
                    result.push_back(c);
                    ++i;
                    result.push_back(input[i]);
                }
                else
                {
                    if (c == '"')
                        state = State::Outside;
                    result.push_back(c);
                }
                break;
            }
            case State::InsideSingleQuoted:
            {
                if (c == '\\' && i + 1 < input.size())
                {
                    ++i;
                    const char next = input[i];
                    /// `\'` is an escaped apostrophe in a single quoted string; JSON needs it bare.
                    if (next == '\'')
                        result.push_back('\'');
                    else
                    {
                        result.push_back('\\');
                        result.push_back(next);
                    }
                }
                else if (c == '\'')
                {
                    state = State::Outside;
                    result.push_back('"');
                }
                else if (c == '"')
                    result.append("\\\"");
                else
                    result.push_back(c);
                break;
            }
        }
    }

    /// An unterminated string literal is left as-is; the JSON parser below reports it.
    return result;
}

}

void checkNameIsNotReserved(std::string_view name)
{
    if (name.starts_with(reserved_name_prefix))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The field name '{}' starts with '{}', which is reserved for the names the translation of a Mongo query generates",
            name,
            reserved_name_prefix);
}

namespace
{

/** The depth of the nesting is bounded before anything recursive - the copy below, the translation
  * of a filter or an expression - walks the value, and this check itself recurses no deeper than
  * the bound. A `max_depth` of zero does not bound it.
  *
  * The name of a field must not contain a zero byte: BSON stores a name as a NUL-terminated string,
  * so no Mongo document has such a field, and the translation passes names on as C strings, which
  * would end at the zero byte. `{"x\u0000ignored": 1}` would then filter - or delete - by `x`.
  *
  * Nor may it start with the prefix of the generated names, see `reserved_name_prefix`.
  */
void checkDocument(const rapidjson::Value & value, size_t depth, size_t max_depth)
{
    if (max_depth && depth > max_depth)
        throw Exception(
            ErrorCodes::TOO_DEEP_RECURSION,
            "Maximum parse depth ({}) exceeded by the nesting of the Mongo query. Consider rising max_parser_depth parameter.",
            max_depth);

    if (value.IsObject())
    {
        for (const auto & member : value.GetObject())
        {
            std::string_view name(member.name.GetString(), member.name.GetStringLength());
            if (const size_t zero = name.find('\0'); zero != std::string_view::npos)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "The name of a field that starts with '{}' contains a zero byte, which a Mongo field name cannot contain",
                    name.substr(0, zero));
            checkNameIsNotReserved(name);
            checkDocument(member.value, depth + 1, max_depth);
        }
    }
    else if (value.IsArray())
    {
        for (const auto & element : value.GetArray())
            checkDocument(element, depth + 1, max_depth);
    }
}

}

rapidjson::Value
parseData(const char * begin, const char * end, rapidjson::Document::AllocatorType & allocator, size_t max_depth, bool wrap_into_array)
{
    std::string input(begin, end);
    if (wrap_into_array)
        input = "[" + input + "]";
    input = normalizeQuotes(input);

    rapidjson::Document document;

    /// The iterative parser does not recurse, so a deeply nested input cannot exhaust the stack
    /// before its depth is checked. Without full precision a number may be rounded to a
    /// neighbouring double.
    if (document.Parse<rapidjson::kParseIterativeFlag | rapidjson::kParseFullPrecisionFlag>(input.data()).HasParseError())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Error while parsing json in parseData {}", input);
    }
    checkDocument(document, 0, max_depth);
    return copyValue(document, allocator);
}

ASTPtr makeMongoSortKey(ASTPtr key)
{
    auto array_prefix = [] { return make_intrusive<ASTLiteral>(Field(String("Array("))); };
    auto type_name = [&] { return makeASTFunction("toTypeName", key->clone()); };
    /// A `Dynamic` (with any `max_types`) or a `Variant` column can hold an array in some rows, so for them the type of
    /// every value is checked as well. The constant condition makes `and` fold to `0` for any
    /// other column, so that the conversion to `Dynamic` is not evaluated for them.
    auto may_hold_array = makeASTFunction(
        "or",
        makeASTFunction("startsWith", type_name(), make_intrusive<ASTLiteral>(Field(String("Dynamic")))),
        makeASTFunction("startsWith", type_name(), make_intrusive<ASTLiteral>(Field(String("Variant(")))));
    auto value_is_array = makeASTFunction(
        "startsWith",
        makeASTFunction(
            "dynamicType", makeASTFunction("CAST", key->clone(), make_intrusive<ASTLiteral>(Field(String("Dynamic"))))),
        array_prefix());
    auto is_array = makeASTFunction(
        "or",
        makeASTFunction("startsWith", type_name(), array_prefix()),
        makeASTFunction("and", std::move(may_hold_array), std::move(value_is_array)));
    auto guard = makeASTFunction(
        "throwIf",
        std::move(is_array),
        make_intrusive<ASTLiteral>(Field(String(
            "A sort on an array is not supported: Mongo sorts an array by its smallest or its largest element, "
            "and ClickHouse compares arrays element by element"))));
    return makeASTFunction("if", std::move(guard), key->clone(), key);
}

namespace
{

ASTPtr makeIsDynamicType(const ASTPtr & value)
{
    return makeASTFunction(
        "startsWith", makeASTFunction("toTypeName", value->clone()), make_intrusive<ASTLiteral>(Field(String("Dynamic"))));
}

}

namespace
{

/// The name of the type of `value` in each row: the type of its value for a `Dynamic`, its own type otherwise.
ASTPtr makeRuntimeTypeName(const ASTPtr & value)
{
    /// `dynamicType` only accepts a `Dynamic`, so the value is cast to it, which is a no-op for a
    /// `Dynamic` and analyzes for the other types too, which the constant condition then drops.
    return makeASTFunction(
        "if",
        makeIsDynamicType(value),
        makeASTFunction("dynamicType", makeASTFunction("CAST", value->clone(), make_intrusive<ASTLiteral>(Field(String("Dynamic"))))),
        makeASTFunction("toTypeName", value->clone()));
}

}

ASTPtr makeIsRuntimeArray(ASTPtr value)
{
    return makeASTFunction("startsWith", makeRuntimeTypeName(value), make_intrusive<ASTLiteral>(Field(String("Array("))));
}

ASTPtr makeIsRuntimeString(ASTPtr value)
{
    return makeASTFunction(
        "match",
        makeRuntimeTypeName(value),
        make_intrusive<ASTLiteral>(Field(String(R"(^(Nullable\(|LowCardinality\()*(String|FixedString\(\d+\))\)*$)"))));
}

ASTPtr makeRuntimeArraySize(ASTPtr value)
{
    return makeASTFunction(
        "if",
        makeIsDynamicType(value),
        makeASTFunction("JSONArrayLength", makeASTFunction("toJSONString", value->clone())),
        makeASTFunction("length", value->clone()));
}

ASTPtr makeMongoSortPrefix(const ASTPtr & key)
{
    auto dynamic = makeASTFunction("CAST", key->clone(), make_intrusive<ASTLiteral>(Field(String("Dynamic"))));
    auto type = makeASTFunction("dynamicType", dynamic->clone());
    const auto type_matches = [&](const char * pattern)
    { return makeASTFunction("match", type->clone(), make_intrusive<ASTLiteral>(Field(String(pattern)))); };
    /// The place of the type in the BSON order: `null`, the numbers, the strings, the documents,
    /// the arrays (rejected by `makeMongoSortKey`), `ObjectId`, the booleans, the dates.
    auto rank = makeASTFunction(
        "multiIf",
        makeASTFunction("equals", type->clone(), make_intrusive<ASTLiteral>(Field(String("None")))),
        make_intrusive<ASTLiteral>(Field(UInt64(1))),
        type_matches(R"(^(U?Int\d+|B?Float\d+|Decimal\d*\(.*\))$)"),
        make_intrusive<ASTLiteral>(Field(UInt64(2))),
        type_matches(R"(^(String|FixedString\(\d+\))$)"),
        make_intrusive<ASTLiteral>(Field(UInt64(3))),
        type_matches(R"(^UUID$)"),
        make_intrusive<ASTLiteral>(Field(UInt64(7))),
        type_matches(R"(^Bool$)"),
        make_intrusive<ASTLiteral>(Field(UInt64(8))),
        type_matches(R"(^(Date|DateTime))"),
        make_intrusive<ASTLiteral>(Field(UInt64(9))),
        make_intrusive<ASTLiteral>(Field(UInt64(4))));
    const auto cast_or_null = [&](const char * type_name)
    { return makeASTFunction("accurateCastOrNull", dynamic->clone(), make_intrusive<ASTLiteral>(Field(String(type_name)))); };
    /** The number, by value whatever its type, and the instant of a date whatever its type; zero for
      * a value of another type, which the key itself orders. An integer that `Float64` does not hold
      * exactly is rounded to the nearest `Float64`, which keeps the order, and values of one type
      * that round to the same number are then ordered by the key itself. A date is the number of
      * microseconds since the epoch, which `Float64` holds exactly, so that a `DateTime` and a
      * `DateTime64` are ordered by their instants rather than by the names of their types.
      */
    auto number = makeASTFunction(
        "multiIf",
        type_matches(R"(^(U?Int\d+|B?Float\d+|Decimal\d*\(.*\))$)"),
        makeASTFunction(
            "coalesce",
            cast_or_null("Float64"),
            makeASTFunction("toFloat64", cast_or_null("Int256")),
            makeASTFunction("toFloat64", cast_or_null("UInt256")),
            make_intrusive<ASTLiteral>(Field(Float64(0)))),
        type_matches(R"(^(Date|DateTime))"),
        makeASTFunction(
            "ifNull",
            makeASTFunction("toFloat64", makeASTFunction("toUnixTimestamp64Micro", cast_or_null("DateTime64(6, 'UTC')"))),
            make_intrusive<ASTLiteral>(Field(Float64(0)))),
        make_intrusive<ASTLiteral>(Field(Float64(0))));
    /// A `Variant` compares the values of its alternatives by the order of their types in it - `String`
    /// before `UInt64` - so it is ordered as a `Dynamic` is. The condition is a constant, so the prefix
    /// folds to a constant for any other type.
    auto holds_several_types = makeASTFunction(
        "or",
        makeIsDynamicType(key),
        makeASTFunction("startsWith", makeASTFunction("toTypeName", key->clone()), make_intrusive<ASTLiteral>(Field(String("Variant(")))));
    return makeASTFunction(
        "if",
        std::move(holds_several_types),
        makeASTFunction("tuple", std::move(rank), std::move(number)),
        makeASTFunction("tuple", make_intrusive<ASTLiteral>(Field(UInt64(0))), make_intrusive<ASTLiteral>(Field(Float64(0)))));
}

ASTs makeMongoOrderByElements(ASTPtr key, int direction)
{
    ASTs result;
    for (auto expression : {makeMongoSortPrefix(key), makeMongoSortKey(key)})
    {
        auto element = make_intrusive<ASTOrderByElement>();
        element->children.push_back(std::move(expression));
        element->direction = direction;
        /// `nulls_direction` equal to `direction` means `NULLS LAST`, the opposite one `NULLS FIRST`.
        element->nulls_direction = -1;
        element->nulls_direction_was_explicitly_specified = true;
        result.push_back(std::move(element));
    }
    return result;
}

std::optional<size_t> MongoQueryKeyNameExtractor::findPosition(const char * begin, const char * end)
{
    size_t size_str = end - begin;
    /// The pattern and the parenthesis that must follow it have to fit, and the subtraction below
    /// is unsigned: a text shorter than the pattern would wrap it around into a huge count.
    if (size_str < pattern.size() + 1)
        return std::nullopt;

    size_t nesting = 0;
    char quote = 0;
    for (size_t i = 0; i + pattern.size() < size_str; ++i)
    {
        const char c = begin[i];
        if (quote)
        {
            if (c == '\\' && i + 1 < size_str)
            {
                ++i;
                continue;
            }
            if (c == quote)
                quote = 0;
            continue;
        }
        if (c == '\'' || c == '\"')
        {
            quote = c;
            continue;
        }
        if (c == '(')
        {
            ++nesting;
            continue;
        }
        if (c == ')')
        {
            if (nesting)
                --nesting;
            continue;
        }
        if (nesting)
            continue;

        bool match = true;
        for (size_t j = 0; j < pattern.size(); ++j)
        {
            if (begin[i + j] != pattern[j])
            {
                match = false;
                break;
            }
        }
        if (match)
        {
            if (begin[i + pattern.size()] == '(')
                return i + pattern.size() + 1;
        }
    }
    return std::nullopt;
}

std::optional<Int64> MongoQueryKeyNameExtractor::extractInt(const char * begin, const char * end)
{
    auto maybe_start_position = findPosition(begin, end);
    if (!maybe_start_position)
    {
        return std::nullopt;
    }
    auto start_position = *maybe_start_position;
    /// The end of the text bounds the walk: an unclosed `(` would otherwise read past it.
    const char * value_begin = begin + start_position;
    while (begin + start_position != end && begin[start_position] != ')')
    {
        if ((begin[start_position] < '0' || begin[start_position] > '9') && (start_position != *maybe_start_position || begin[start_position] != '-'))
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect query : pattern {} should contain only numbers", pattern);
        }
        ++start_position;
    }
    if (begin + start_position == end)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect query : the '{}' is not closed", pattern);
    const char * value_end = begin + start_position;
    if (value_begin == value_end || (value_end == value_begin + 1 && *value_begin == '-'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect query : the '{}' has no argument", pattern);
    Int64 result{};
    const auto [parse_end, error] = std::from_chars(value_begin, value_end, result);
    if (error != std::errc{} || parse_end != value_end)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect query : the '{}' is out of range", pattern);
    }
    return result;
}

namespace
{

/// Whether `accurateCast` can check the value at all, see `makeRepresentableConstant`.
bool isCheckableConstant(const ASTPtr & ast)
{
    if (ast->as<ASTLiteral>())
        return true;
    /// The Extended JSON wrappers lower into functions of literals - a `CAST` for `$numberDecimal`,
    /// `fromUnixTimestamp64Milli` for `$date` - and arrays nest. An embedded document becomes a
    /// `JSON` value, which has no range to check.
    const auto * function = ast->as<ASTFunction>();
    if (!function || !function->arguments)
        return false;
    if (function->name == "CAST")
    {
        const auto & arguments = function->arguments->children;
        const auto * type = arguments.size() == 2 ? arguments[1]->as<ASTLiteral>() : nullptr;
        if (!type || (type->value.getType() == Field::Types::String && type->value.safeGet<String>() == "JSON"))
            return false;
    }
    for (const auto & argument : function->arguments->children)
        if (!isCheckableConstant(argument))
            return false;
    return true;
}

/// Whether a checkable constant holds a value that `accurateCast` may truncate: a decimal, which loses
/// the digits past the scale of a decimal column or the fraction for an integer one, a double, or a
/// date with milliseconds, which loses them in a `DateTime`, and the time of day in a `Date`.
bool hasFractionalConstant(const ASTPtr & ast)
{
    if (const auto * literal = ast->as<ASTLiteral>())
        return literal->value.getType() == Field::Types::Float64;
    const auto * function = ast->as<ASTFunction>();
    if (!function || !function->arguments)
        return false;
    if (function->name == "fromUnixTimestamp64Milli" || function->name == "parseDateTime64BestEffort")
        return true;
    if (function->name == "CAST")
    {
        const auto & arguments = function->arguments->children;
        const auto * type = arguments.size() == 2 ? arguments[1]->as<ASTLiteral>() : nullptr;
        if (type && type->value.getType() == Field::Types::String && type->value.safeGet<String>().starts_with("Decimal"))
            return true;
    }
    for (const auto & argument : function->arguments->children)
        if (hasFractionalConstant(argument))
            return true;
    return false;
}

/// Whether a checkable constant holds a literal of the type `type`, which may be an element of an array.
bool hasConstantOfType(const ASTPtr & ast, Field::Types::Which type)
{
    if (const auto * literal = ast->as<ASTLiteral>())
        return literal->value.getType() == type;
    const auto * function = ast->as<ASTFunction>();
    if (!function || !function->arguments || function->name != "array")
        return false;
    for (const auto & argument : function->arguments->children)
        if (hasConstantOfType(argument, type))
            return true;
    return false;
}

/// Whether a checkable constant holds an integer, which may be an element of an array.
bool hasIntegerConstant(const ASTPtr & ast)
{
    if (const auto * literal = ast->as<ASTLiteral>())
    {
        const auto type = literal->value.getType();
        return type == Field::Types::UInt64 || type == Field::Types::Int64 || type == Field::Types::UInt128
            || type == Field::Types::Int128 || type == Field::Types::UInt256 || type == Field::Types::Int256;
    }
    const auto * function = ast->as<ASTFunction>();
    if (!function || !function->arguments || function->name != "array")
        return false;
    for (const auto & argument : function->arguments->children)
        if (hasIntegerConstant(argument))
            return true;
    return false;
}

/// A copy of an array constant with every element that has fractional digits replaced by `0`, which
/// keeps only the integers to check, see `makeRepresentableConstant`.
ASTPtr withoutFractionalElements(const ASTPtr & ast)
{
    const auto * function = ast->as<ASTFunction>();
    if (!function || !function->arguments || function->name != "array")
        return hasFractionalConstant(ast) ? make_intrusive<ASTLiteral>(Field(UInt64(0))) : ast->clone();
    auto result = makeASTFunction("array");
    for (const auto & argument : function->arguments->children)
        result->arguments->children.push_back(withoutFractionalElements(argument));
    return result;
}

/** The kinds of the scalars of a checkable constant, through all levels of its arrays: the type of a
  * literal, an integer being one kind whatever its sign, and the name of the function of any other
  * element. Whether there is more than one of them goes to `mixed`.
  */
void collectScalarKinds(const ASTPtr & ast, std::optional<String> & first_kind, bool & mixed)
{
    String kind;
    if (const auto * literal = ast->as<ASTLiteral>())
    {
        const auto field_type = literal->value.getType();
        kind = fieldTypeToString(field_type == Field::Types::UInt64 ? Field::Types::Int64 : field_type);
    }
    else if (const auto * function = ast->as<ASTFunction>())
    {
        if (function->name == "array" && function->arguments)
        {
            for (const auto & argument : function->arguments->children)
                collectScalarKinds(argument, first_kind, mixed);
            return;
        }
        kind = function->name;
    }
    else
        kind = "?";
    if (!first_kind)
        first_kind = std::move(kind);
    else if (*first_kind != kind)
        mixed = true;
}

/** The form of a checkable constant for a column whose elements are `Dynamic`, see
  * `withIntegersAsInt64ForDynamic`: its integers that fit an `Int64` converted to it, and, when
  * `mixed`, its scalars converted to `Dynamic`, as well as its arrays that are elements of an array
  * that also has scalars. Whether anything is converted goes to `changed`.
  */
ASTPtr makeDynamicElementsForm(const ASTPtr & ast, bool mixed, bool & changed)
{
    const auto to_type = [&](ASTPtr value, const char * type)
    {
        changed = true;
        return makeASTFunction("CAST", std::move(value), make_intrusive<ASTLiteral>(Field(String(type))));
    };

    const auto * function = ast->as<ASTFunction>();
    if (function && function->name == "array" && function->arguments)
    {
        bool has_scalars = false;
        for (const auto & argument : function->arguments->children)
        {
            const auto * element_function = argument->as<ASTFunction>();
            if (!element_function || element_function->name != "array")
                has_scalars = true;
        }
        auto result = makeASTFunction("array");
        for (const auto & argument : function->arguments->children)
        {
            const auto * element_function = argument->as<ASTFunction>();
            const bool is_array = element_function && element_function->name == "array";
            auto element = makeDynamicElementsForm(argument, mixed, changed);
            if (mixed && is_array && has_scalars)
                element = to_type(std::move(element), "Dynamic");
            result->arguments->children.push_back(std::move(element));
        }
        return result;
    }

    ASTPtr result = ast->clone();
    if (const auto * literal = ast->as<ASTLiteral>())
    {
        const auto & value = literal->value;
        const bool fits_int64 = value.getType() == Field::Types::Int64
            || (value.getType() == Field::Types::UInt64 && value.safeGet<UInt64>() <= static_cast<UInt64>(std::numeric_limits<Int64>::max()));
        if (fits_int64)
            result = to_type(std::move(result), "Int64");
    }
    if (mixed)
        result = to_type(std::move(result), "Dynamic");
    return result;
}

/** A checkable constant whose integers are converted to `Int64` when the elements of the column -
  * the type `type` folds to, flattened through its arrays - are `Dynamic`. A literal has the
  * narrowest type that holds its value, so `7` would go into a `Dynamic` as a `UInt8`, while an
  * insert through the wire protocol stores any integer that fits as an `Int64` and a double as a
  * `Float64`: a `$push` or `$addToSet` of `7` to `[NULL, 7]` would append a value that `has` does
  * not find equal to the existing one, and `$addToSet` would add it again. For a column of any
  * other type the constant is kept as it is. An integer beyond the range of `Int64` is kept as it
  * is.
  *
  * The scalars of an array of values of different kinds, at any level of its nested arrays, are
  * converted to `Dynamic` as well, so that the array does not convert them to their common type:
  * `[true, 2]` would otherwise become `[1, 2]`, which an `Array(Dynamic)` column holds as two
  * integers, and so would `[[true], [2]]` in an `Array(Array(Dynamic))`.
  *
  * The constant is chosen by its position in a tuple of both forms, which keeps the type of each:
  *
  *     tupleElement((<the form for Dynamic>, <the constant>), if(match(<type>, '^(Array\()*Dynamic'), 1, 2))
  *
  * so that the type, which may be long - it is the type of the inserted value itself for a column
  * that does not exist - is in the query once rather than once for each element.
  */
ASTPtr withIntegersAsInt64ForDynamic(const ASTPtr & ast, const ASTPtr & type)
{
    std::optional<String> first_kind;
    bool mixed = false;
    collectScalarKinds(ast, first_kind, mixed);
    bool changed = false;
    auto dynamic_form = makeDynamicElementsForm(ast, mixed, changed);
    if (!changed)
        return ast->clone();
    return makeASTFunction(
        "tupleElement",
        makeASTFunction("tuple", std::move(dynamic_form), ast->clone()),
        makeASTFunction(
            "if",
            makeASTFunction("match", type->clone(), make_intrusive<ASTLiteral>(Field(String(R"(^(Array\()*Dynamic)")))),
            make_intrusive<ASTLiteral>(Field(UInt64(1))),
            make_intrusive<ASTLiteral>(Field(UInt64(2)))));
}

/// The check of `withFoldedCheck` alone, to be evaluated along with a value.
ASTPtr makeFoldedGuard(ASTPtr failed, const String & message)
{
    return makeASTFunction(
        "CAST",
        makeASTFunction("if", std::move(failed), make_intrusive<ASTLiteral>(Field(message)), make_intrusive<ASTLiteral>(Field(String()))),
        make_intrusive<ASTLiteral>(Field(String("Enum8('' = 0)"))));
}

}

ASTPtr withFoldedCheck(ASTPtr value, ASTPtr failed, const String & message)
{
    return makeASTFunction(
        "tupleElement",
        makeASTFunction("tuple", std::move(value), makeFoldedGuard(std::move(failed), message)),
        make_intrusive<ASTLiteral>(Field(UInt64(1))));
}

namespace
{

bool isNumericField(Field::Types::Which type)
{
    switch (type)
    {
        case Field::Types::UInt64:
        case Field::Types::Int64:
        case Field::Types::Float64:
        case Field::Types::UInt128:
        case Field::Types::Int128:
        case Field::Types::UInt256:
        case Field::Types::Int256:
        case Field::Types::Decimal32:
        case Field::Types::Decimal64:
        case Field::Types::Decimal128:
        case Field::Types::Decimal256:
            return true;
        default:
            return false;
    }
}

/** Whether the scalars of the array `ast`, at any level of its nested arrays, are all literals, and
  * whether one of them is a boolean and another one a number.
  */
void collectBooleansAndNumbers(const ASTPtr & ast, bool & only_literals, bool & has_boolean, bool & has_number)
{
    if (const auto * function = ast->as<ASTFunction>(); function && function->name == "array" && function->arguments)
    {
        for (const auto & argument : function->arguments->children)
            collectBooleansAndNumbers(argument, only_literals, has_boolean, has_number);
        return;
    }
    const auto * literal = ast->as<ASTLiteral>();
    if (!literal)
    {
        only_literals = false;
        return;
    }
    if (literal->value.getType() == Field::Types::Bool)
        has_boolean = true;
    else if (isNumericField(literal->value.getType()))
        has_number = true;
}

}

ASTPtr makeMongoArrayKeepingBooleans(ASTPtr array)
{
    const auto * function = array->as<ASTFunction>();
    if (!function || function->name != "array" || !function->arguments || function->arguments->children.size() < 2)
        return array;
    const auto & elements = function->arguments->children;

    bool only_literals = true;
    bool has_boolean = false;
    bool has_number = false;
    collectBooleansAndNumbers(array, only_literals, has_boolean, has_number);
    if (only_literals)
    {
        if (!has_boolean || !has_number)
            return array;
        bool changed = false;
        return makeDynamicElementsForm(array, /* mixed = */ true, changed);
    }

    /// An element that is a boolean operator, which the parser marks with `toBool`, is known to be a
    /// boolean without its type. When another element is not known to be one, all of them are
    /// converted to `Dynamic` statically, as for literals: then no element is copied.
    const auto is_boolean = [](const ASTPtr & element)
    {
        if (const auto * literal = element->as<ASTLiteral>())
            return literal->value.getType() == Field::Types::Bool;
        const auto * element_function = element->as<ASTFunction>();
        return element_function && element_function->name == "toBool";
    };
    const bool has_boolean_operator = std::ranges::any_of(elements, [](const ASTPtr & element)
    {
        const auto * element_function = element->as<ASTFunction>();
        return element_function && element_function->name == "toBool";
    });
    if (has_boolean_operator)
    {
        if (std::ranges::all_of(elements, is_boolean))
            return array;
        bool changed = false;
        return makeDynamicElementsForm(array, /* mixed = */ true, changed);
    }

    /// The types of fields are only known when the query is analyzed. An element that is neither a
    /// literal nor a field is not copied, so that nested arrays do not multiply the query.
    for (const auto & element : elements)
        if (!element->as<ASTLiteral>() && !element->as<ASTIdentifier>())
            return array;

    auto dynamic_form = makeASTFunction("array");
    auto categories = makeASTFunction("array");
    for (const auto & element : elements)
    {
        ASTPtr value = element;
        if (const auto * literal = element->as<ASTLiteral>())
        {
            const auto & field = literal->value;
            if (field.getType() == Field::Types::Int64
                || (field.getType() == Field::Types::UInt64 && field.safeGet<UInt64>() <= static_cast<UInt64>(std::numeric_limits<Int64>::max())))
                value = makeASTFunction("CAST", element->clone(), make_intrusive<ASTLiteral>(Field(String("Int64"))));
        }
        dynamic_form->arguments->children.push_back(
            makeASTFunction("CAST", value->clone(), make_intrusive<ASTLiteral>(Field(String("Dynamic")))));
        categories->arguments->children.push_back(makeMongoTypeCategory(makeASTFunction("toTypeName", element->clone())));
    }
    /// The categories of the elements differ, and one of them holds a boolean: the distinct ones,
    /// joined by `|`, have both a `|` and a `Bool`. This is also so when the other element is a
    /// `Dynamic`, which keeps the booleans anyway, and is then converted to a `Dynamic` without harm.
    auto converts_boolean = makeASTFunction(
        "match",
        makeASTFunction("arrayStringConcat", makeASTFunction("arrayDistinct", std::move(categories)), make_intrusive<ASTLiteral>(Field(String("|")))),
        make_intrusive<ASTLiteral>(Field(String(R"(Bool.*\||\|.*Bool)"))));
    return makeASTFunction(
        "tupleElement",
        makeASTFunction("tuple", std::move(dynamic_form), std::move(array)),
        makeASTFunction(
            "if", std::move(converts_boolean), make_intrusive<ASTLiteral>(Field(UInt64(1))), make_intrusive<ASTLiteral>(Field(UInt64(2)))));
}

ASTPtr makeMongoTypeCategory(const ASTPtr & type_name)
{
    /// No lambda, so that the analyzer folds it also while a mutation is validated, and the type name
    /// only once, because the checks of consecutive `$unionWith` stages add up to the size of the query.
    return makeASTFunction(
        "replaceRegexpAll",
        makeASTFunction(
            "arrayStringConcat",
            makeASTFunction(
                "extractAll",
                type_name->clone(),
                make_intrusive<ASTLiteral>(Field(String(R"(^Dynamic|\b(?:Bool|U?Int\d+|B?Float\d+|Decimal\d*)\b)"))))),
        make_intrusive<ASTLiteral>(Field(String(R"(\b(?:U?Int\d+|B?Float\d+|Decimal\d*)\b)"))),
        make_intrusive<ASTLiteral>(Field(String("Number"))));
}

ASTPtr makeMongoCategoriesConvertBoolean(const ASTPtr & ours, const ASTPtr & theirs)
{
    /// Only the category of a `Dynamic` has a `D`.
    return makeASTFunction(
        "and",
        makeASTFunction("notEquals", ours->clone(), theirs->clone()),
        makeASTFunction(
            "match",
            makeASTFunction("concat", ours->clone(), theirs->clone()),
            make_intrusive<ASTLiteral>(Field(String("^[^D]*Bool[^D]*$")))));
}

ASTPtr makeMongoTupleElementNames(const ASTPtr & type_name)
{
    return makeASTFunction(
        "extractAll",
        type_name->clone(),
        make_intrusive<ASTLiteral>(Field(String(R"re((?:Tuple\(\s*|,\s+)(`(?:[^`\\]|\\.)*`|[A-Za-z_][A-Za-z0-9_]*)[ ])re"))));
}

ASTPtr makeMongoTupleNamesDiffer(const ASTPtr & ours, const ASTPtr & theirs)
{
    auto mentions_tuple = [](const ASTPtr & type_name)
    {
        return makeASTFunction(
            "greater",
            makeASTFunction("position", type_name->clone(), make_intrusive<ASTLiteral>(Field(String("Tuple(")))),
            make_intrusive<ASTLiteral>(Field(UInt64(0))));
    };
    return makeASTFunction(
        "and",
        mentions_tuple(ours),
        mentions_tuple(theirs),
        makeASTFunction("notEquals", makeMongoTupleElementNames(ours), makeMongoTupleElementNames(theirs)));
}

ASTPtr makeMongoDatesShift(const ASTPtr & ours, const ASTPtr & theirs)
{
    /// A `Date` or a `Date32`, not the beginning of the name of a `DateTime`.
    auto mentions_date = [](const ASTPtr & type_name)
    {
        return makeASTFunction("match", type_name->clone(), make_intrusive<ASTLiteral>(Field(String("Date(32)?([^T0-9]|$)"))));
    };
    /// A `DateTime` or a `DateTime64` in any time zone other than an explicit `UTC`.
    auto mentions_local_timestamp = [](const ASTPtr & type_name)
    {
        auto without_utc = makeASTFunction(
            "replaceRegexpAll",
            type_name->clone(),
            make_intrusive<ASTLiteral>(Field(String(R"(DateTime(\('UTC'\)|64\([0-9]+, 'UTC'\)))"))),
            make_intrusive<ASTLiteral>(Field(String(""))));
        return makeASTFunction(
            "greater",
            makeASTFunction("position", std::move(without_utc), make_intrusive<ASTLiteral>(Field(String("DateTime")))),
            make_intrusive<ASTLiteral>(Field(UInt64(0))));
    };
    /** A `Date32` on one side and a `DateTime` (not a `DateTime64`) in any time zone on the other: their
      * common type is a `DateTime64(0)` without a time zone, the one of the session. Both names are
      * matched at once, joined by a `;`, so that each of them is referenced once: a `;` inside one of the
      * names, such as in the value of an `Enum`, can only make the check reject more.
      */
    auto date32_with_datetime = makeASTFunction(
        "match",
        makeASTFunction("concat", ours->clone(), make_intrusive<ASTLiteral>(Field(String(";"))), theirs->clone()),
        make_intrusive<ASTLiteral>(Field(String(R"((?s)Date32.*;.*DateTime([^6]|$)|DateTime([^6]|$).*;.*Date32)"))));
    return makeASTFunction(
        "or",
        makeASTFunction("and", mentions_date(ours), mentions_local_timestamp(theirs)),
        makeASTFunction("and", mentions_local_timestamp(ours), mentions_date(theirs)),
        std::move(date32_with_datetime));
}

ASTPtr makeRepresentableConstant(ASTPtr value, ASTPtr type, const String & message)
{
    if (!isCheckableConstant(value))
        return value;

    /// The conversion, followed by the checks of the value that the conversion does not make.
    auto checked = makeASTFunction("tuple");
    auto & elements = checked->arguments->children;

    /** A string is no number in Mongo, while `accurateCast` parses it into a numeric column, and the
      * parser of decimals drops the digits past the scale: `"1.25"` would be stored as `1.2` in a
      * `Decimal(38, 1)`. A string is a value of another type than the column holds, so it is
      * rejected for a numeric column - also as an element of an array.
      */
    ASTPtr string_check;
    if (hasConstantOfType(value, Field::Types::String))
        string_check = makeFoldedGuard(
            makeASTFunction(
                "match",
                type->clone(),
                make_intrusive<ASTLiteral>(Field(String(R"(^((Array|Nullable|LowCardinality)\()*(U?Int\d+|B?Float\d+|Decimal\d*\(.*\)|Bool)\)*$)")))),
            message);

    /** A boolean is no number in Mongo either, while `accurateCast` turns `true` into the `1` of a
      * numeric column: `$set: {"x": true}` on an `Int32` would store `1`, which a filter on `true`
      * does not find. So a boolean is rejected for a column of numbers - also as an element of an
      * array - while a `Bool` column takes it.
      */
    ASTPtr boolean_check;
    if (hasConstantOfType(value, Field::Types::Bool))
        boolean_check = makeFoldedGuard(
            makeASTFunction(
                "match",
                type->clone(),
                make_intrusive<ASTLiteral>(Field(String(R"(^((Array|Nullable|LowCardinality)\()*(U?Int\d+|B?Float\d+|Decimal\d*\(.*\))\)*$)")))),
            message);

    /// A floating point column narrower than a double rounds a value rather than misrepresenting it,
    /// the way any double is already a rounded number, so a double is only checked to be a double:
    /// `0.1` goes into a `Float32` column, which `accurateCast` would reject as inexact. An integer is
    /// checked against the type of the column itself, which does not hold `16777217` exactly.
    const bool fractional = hasFractionalConstant(value);
    ASTPtr original_type = type->clone();
    if (fractional)
        type = makeASTFunction(
            "replaceRegexpAll",
            std::move(type),
            make_intrusive<ASTLiteral>(Field(String("\\b(BFloat16|Float32)\\b"))),
            make_intrusive<ASTLiteral>(Field(String("Float64"))));
    auto converted = makeASTFunction("accurateCast", withIntegersAsInt64ForDynamic(value, type), type->clone());
    elements.push_back(converted);
    if (string_check)
        elements.push_back(std::move(string_check));
    if (boolean_check)
        elements.push_back(std::move(boolean_check));

    /// An array may mix doubles with integers, as in `[16777217, 0.1]`. The type for the doubles
    /// would let the integers through as well, so the integers alone are also checked against the
    /// type of the column.
    if (fractional && hasIntegerConstant(value))
        elements.push_back(makeASTFunction("accurateCast", withoutFractionalElements(value), std::move(original_type)));

    /** `accurateCast` turns any number into a `Bool` - `2` becomes `true`, and in an array it even
      * keeps the `2` - so the value is also converted to the type with an enumeration of `0` and
      * `1` in place of `Bool`, which fails for any other number. For any other type that is the
      * same conversion once more.
      */
    elements.push_back(makeASTFunction(
        "accurateCast",
        value->clone(),
        makeASTFunction(
            "replaceRegexpAll",
            type->clone(),
            make_intrusive<ASTLiteral>(Field(String("\\bBool\\b"))),
            make_intrusive<ASTLiteral>(Field(String("Enum8('false' = 0, 'true' = 1)"))))));

    /** `accurateCast` truncates the digits a decimal type does not keep - `1.5` becomes `1` in an
      * `Int32` and `1.25` becomes `1.2` in a `Decimal(38, 1)` - so a value with fractional digits is
      * also checked to come back unchanged when its conversion is converted back to its own type,
      * which compares the two whatever the type of the column is. The check has to be folded while
      * the query is analyzed, like the conversion, see `withFoldedCheck`.
      */
    if (fractional)
    {
        auto converted_back = makeASTFunction("accurateCast", converted->clone(), makeASTFunction("toTypeName", value->clone()));
        auto exact = makeASTFunction(
            "or", makeASTFunction("isNull", value->clone()), makeASTFunction("equals", std::move(converted_back), value->clone()));
        elements.push_back(makeFoldedGuard(makeASTFunction("not", std::move(exact)), message));
    }

    return makeASTFunction("tupleElement", std::move(checked), make_intrusive<ASTLiteral>(Field(UInt64(1))));
}

std::optional<std::string> MongoQueryKeyNameExtractor::extractString(const char * begin, const char * end)
{
    auto maybe_start_position = findPosition(begin, end);
    if (!maybe_start_position)
    {
        return std::nullopt;
    }
    /// The argument ends at the parenthesis that closes the one after the pattern, and not at the
    /// first `)`: a field name such as `x)y` in the sort document is a string literal.
    const char * argument_begin = begin + *maybe_start_position;
    const char * argument_end = findMatchingParenthesisOrEnd(argument_begin - 1, end);
    if (argument_end == end)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect query : the '{}' is not closed", pattern);
    return std::string(argument_begin, argument_end);
}

}

}
