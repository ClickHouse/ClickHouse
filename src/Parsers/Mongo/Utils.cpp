#include <Parsers/Mongo/Utils.h>

#include <charconv>
#include <optional>
#include <string>

#include <Common/StringUtils.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>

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
    return {begin, position};
}

const char * findMatchingParenthesis(const char * begin, const char * end)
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

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid query: can not find settings in your query ");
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

/// Whether the text written so far ends - ignoring whitespace - where a member of an object starts.
bool opensMember(const std::string & written)
{
    for (auto it = written.rbegin(); it != written.rend(); ++it)
    {
        if (isWhitespaceASCII(*it))
            continue;
        return *it == '{' || *it == ',';
    }
    return false;
}

/** Converts the object literals of the Mongo shell into JSON.
  *
  * Single quoted string literals become double quoted ones, respecting string boundaries:
  * apostrophes inside double quoted strings are preserved (`{"name": "O'Reilly"}` stays intact),
  * double quotes inside single quoted strings are escaped, and backslash escape sequences are
  * honored in both kinds of strings.
  *
  * A bare key - an identifier right after the `{` or `,` that opens a member and right before
  * its `:`, as in `{_id: 1, $set: {a: 2}}` - is quoted, the way the shell reads it. A bare word in
  * any other place (a value, an element of an array) is left as-is, so `true`, `false` and `null`
  * keep their meaning and anything else is reported by the JSON parser.
  */
std::string normalizeShellLiterals(const std::string & input)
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
                else if ((isAlphaASCII(c) || c == '_' || c == '$') && opensMember(result))
                {
                    size_t word_end = i + 1;
                    while (word_end < input.size() && (isWordCharASCII(input[word_end]) || input[word_end] == '$'))
                        ++word_end;
                    size_t next = word_end;
                    while (next < input.size() && isWhitespaceASCII(input[next]))
                        ++next;
                    const bool is_key = next < input.size() && input[next] == ':';
                    if (is_key)
                        result.push_back('"');
                    result.append(input, i, word_end - i);
                    if (is_key)
                        result.push_back('"');
                    i = word_end - 1;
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

/** The deepest nesting of the arrays and documents of a JSON text, outside of its string literals.
  * It is counted without recursion, so that a text nested deeper than the stack could hold is refused
  * rather than parsed.
  */
size_t jsonNestingDepth(const std::string & input)
{
    size_t depth = 0;
    size_t max_depth = 0;
    bool in_string = false;
    bool escaped = false;
    for (const char c : input)
    {
        if (in_string)
        {
            if (escaped)
                escaped = false;
            else if (c == '\\')
                escaped = true;
            else if (c == '"')
                in_string = false;
            continue;
        }

        if (c == '"')
            in_string = true;
        else if (c == '[' || c == '{')
        {
            ++depth;
            max_depth = std::max(max_depth, depth);
        }
        else if ((c == ']' || c == '}') && depth > 0)
            --depth;
    }
    return max_depth;
}

}

namespace
{

/** A field name holding a zero byte, which JSON spells as `\u0000`, cannot be a BSON name, and
  * every consumer that reads the name as a C string - a filter, a sort, a projection, an update -
  * would silently cut it at that byte and act on a different field: a delete would remove the
  * documents matching another field. Such a name is refused before anything is translated. The
  * walk keeps its own stack, as the nesting of the request is bounded only by the caller.
  */
void rejectFieldNamesWithZeroBytes(const rapidjson::Value & root)
{
    VectorWithMemoryTracking<const rapidjson::Value *> stack{&root};
    while (!stack.empty())
    {
        const rapidjson::Value * value = stack.back();
        stack.pop_back();
        if (value->IsObject())
        {
            for (auto it = value->MemberBegin(); it != value->MemberEnd(); ++it)
            {
                std::string_view name(it->name.GetString(), it->name.GetStringLength());
                if (name.find('\0') != std::string_view::npos)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "A field name must not contain a zero byte");
                stack.push_back(&it->value);
            }
        }
        else if (value->IsArray())
        {
            for (const auto & element : value->GetArray())
                stack.push_back(&element);
        }
    }
}

}

rapidjson::Value
parseData(const char * begin, const char * end, rapidjson::Document::AllocatorType & allocator, bool wrap_into_array, size_t max_depth)
{
    std::string input(begin, end);
    if (wrap_into_array)
        input = "[" + input + "]";
    input = normalizeShellLiterals(input);

    /// The array the request is wrapped into is not a level of the request itself.
    if (max_depth)
    {
        const size_t depth = jsonNestingDepth(input) - (wrap_into_array ? 1 : 0);
        if (depth > max_depth)
            throw Exception(
                ErrorCodes::TOO_DEEP_RECURSION,
                "The documents of the Mongo query are nested {} levels deep, more than the maximum of {} (the setting 'max_parser_depth')",
                depth,
                max_depth);
    }

    rapidjson::Document document;

    if (document.Parse(input.data(), input.size()).HasParseError())
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Error while parsing json in parseData {}", input);
    }
    rejectFieldNamesWithZeroBytes(document);
    return copyValue(document, allocator);
}

namespace
{

/** Every ASCII character that is not a letter, a digit or an underscore is taken literally in the
  * pattern. A byte of a multibyte UTF-8 sequence is no metacharacter and is kept as it is: a
  * backslash between the bytes of a character would make the pattern invalid UTF-8.
  */
std::string quoteForPattern(const std::string & text)
{
    std::string result;
    for (const char c : text)
    {
        if (!isWordCharASCII(c) && static_cast<unsigned char>(c) < 0x80)
            result.push_back('\\');
        result.push_back(c);
    }
    return result;
}

std::string unquoteFromPattern(const std::string & pattern)
{
    std::string result;
    for (size_t i = 0; i < pattern.size(); ++i)
    {
        if (pattern[i] == '\\' && i + 1 < pattern.size())
            ++i;
        result.push_back(pattern[i]);
    }
    return result;
}

constexpr std::string_view SUBTREE_PATTERN_SUFFIX = R"((\.|$))";

}

std::string fieldSubtreePattern(const std::string & path)
{
    return "^" + quoteForPattern(path) + std::string(SUBTREE_PATTERN_SUFFIX);
}

ASTPtr makeSortKeyIsNotArrayCondition(const std::string & field)
{
    auto is_array = makeASTFunction(
        "startsWith",
        makeASTFunction("toTypeName", make_intrusive<ASTIdentifier>(field)),
        make_intrusive<ASTLiteral>(Field(String("Array"))));
    auto message = make_intrusive<ASTLiteral>(Field(fmt::format(
        "Sorting on the array field '{}' is not supported: Mongo orders a document by the smallest or the largest element of the "
        "array, which a sort of ClickHouse does not",
        field)));
    return makeASTFunction("not", makeASTFunction("throwIf", std::move(is_array), std::move(message)));
}

ASTPtr makeFieldSubtreeMatcher(const std::string & path)
{
    auto matcher = make_intrusive<ASTColumnsRegexpMatcher>();
    matcher->setPattern(fieldSubtreePattern(path));
    return matcher;
}

std::optional<std::string> fieldOfSubtreeMatcher(const IAST & node)
{
    const auto * matcher = node.as<ASTColumnsRegexpMatcher>();
    if (!matcher)
        return std::nullopt;

    const auto & pattern = matcher->getPattern();
    if (!pattern.starts_with("^") || !pattern.ends_with(SUBTREE_PATTERN_SUFFIX))
        return std::nullopt;

    return unquoteFromPattern(pattern.substr(1, pattern.size() - 1 - SUBTREE_PATTERN_SUFFIX.size()));
}

std::optional<VectorWithMemoryTracking<std::string>> fieldsOfSubtreePattern(const std::string & pattern)
{
    /// The pattern is `^<field>(\.|$)` joined by `|`, and a field is quoted so that every
    /// ASCII character that is not a word character is escaped. The suffix therefore cannot appear
    /// inside a quoted field - its `(` would carry a backslash there - so it delimits the fields.
    VectorWithMemoryTracking<std::string> fields;
    size_t position = 0;
    while (position < pattern.size())
    {
        if (pattern[position] != '^')
            return std::nullopt;
        ++position;

        const auto suffix = pattern.find(SUBTREE_PATTERN_SUFFIX, position);
        if (suffix == std::string::npos)
            return std::nullopt;

        fields.push_back(unquoteFromPattern(pattern.substr(position, suffix - position)));
        position = suffix + SUBTREE_PATTERN_SUFFIX.size();

        if (position == pattern.size())
            break;
        if (pattern[position] != '|')
            return std::nullopt;
        ++position;
    }

    return fields;
}

std::optional<size_t> MongoQueryKeyNameExtractor::findPosition(const char * begin, const char * end)
{
    size_t size_str = end - begin;
    /// The pattern and the parenthesis that must follow it have to fit, and the subtraction below
    /// is unsigned: a text shorter than the pattern would wrap it around into a huge count.
    if (size_str < pattern.size() + 1)
        return std::nullopt;

    /** The suffix is looked for outside of the arguments of the suffixes that come before it: the
      * argument of a `.sort(...)` is a document, and a field of a document is free to be named
      * `limit` or to be a dotted path that ends in one, so `db.t.find({}).sort({"profile.limit": 1})`
      * holds the text `.limit` inside an argument while asking for no limit at all. A string literal
      * is skipped for the same reason.
      *
      * A suffix that is called again replaces the value of the earlier call, the way the options of
      * a Mongo cursor do, so `.limit(1).limit(2)` limits to two: the last call is the one taken.
      */
    std::optional<size_t> last;
    size_t depth = 0;
    for (size_t i = 0; i + pattern.size() < size_str; ++i)
    {
        const char c = begin[i];

        if (c == '"' || c == '\'')
        {
            const char quote = c;
            ++i;
            while (i < size_str && begin[i] != quote)
            {
                if (begin[i] == '\\' && i + 1 < size_str)
                    ++i;
                ++i;
            }
            /// An unterminated literal ends the search: the text that follows it is inside it.
            if (i >= size_str)
                return last;
            continue;
        }

        if (c == '(' || c == '[' || c == '{')
        {
            ++depth;
            continue;
        }

        if (c == ')' || c == ']' || c == '}')
        {
            if (depth == 0)
                return last;
            --depth;
            continue;
        }

        if (depth != 0)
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
            if (begin[i + pattern.size()] != '(')
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect query : after {} should be (", pattern);
            }
            last = i + pattern.size() + 1;
            i += pattern.size() - 1;
        }
    }
    return last;
}

std::optional<Int64> MongoQueryKeyNameExtractor::extractInt(const char * begin, const char * end)
{
    auto maybe_start_position = findPosition(begin, end);
    if (!maybe_start_position)
    {
        return std::nullopt;
    }
    auto start_position = *maybe_start_position;
    std::string str_representation;
    /// The end of the text bounds the walk: an unclosed `(` would otherwise read past it.
    /// Mongo whole-number options are signed 64-bit values. The caller decides whether a
    /// negative value has a meaning for the option it is parsing.
    if (begin + start_position != end && (begin[start_position] == '-' || begin[start_position] == '+'))
    {
        str_representation.push_back(begin[start_position]);
        ++start_position;
    }
    while (begin + start_position != end && begin[start_position] != ')')
    {
        if (begin[start_position] < '0' || begin[start_position] > '9')
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect query : pattern {} should contain a signed whole number", pattern);
        }
        str_representation.push_back(begin[start_position]);
        ++start_position;
    }
    if (begin + start_position == end)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect query : the '{}' is not closed", pattern);
    if (str_representation.empty() || str_representation == "-" || str_representation == "+")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect query : the '{}' has no argument", pattern);

    const char * number_begin = str_representation.data();
    if (*number_begin == '+')
        ++number_begin;

    Int64 result = 0;
    const auto [position, error] = std::from_chars(
        number_begin, str_representation.data() + str_representation.size(), result);
    if (error != std::errc{} || position != str_representation.data() + str_representation.size())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect query : the '{}' argument is outside the Int64 range", pattern);
    return result;
}

std::optional<std::string> MongoQueryKeyNameExtractor::extractString(const char * begin, const char * end)
{
    auto maybe_start_position = findPosition(begin, end);
    if (!maybe_start_position)
    {
        return std::nullopt;
    }
    auto start_position = *maybe_start_position;
    std::string result;
    while (begin + start_position != end && begin[start_position] != ')')
    {
        result.push_back(begin[start_position]);
        ++start_position;
    }
    if (begin + start_position == end)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Incorrect query : the '{}' is not closed", pattern);
    return result;
}

}

}
