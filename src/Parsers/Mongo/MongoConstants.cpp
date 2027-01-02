#include <Parsers/Mongo/MongoConstants.h>

#include <cmath>
#include <limits>
#include <tuple>

#include <Core/Field.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Mongo/Utils.h>
#include <Common/DateLUT.h>
#include <Common/Exception.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <fmt/format.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int NOT_IMPLEMENTED;
}

namespace Mongo
{

namespace
{

ASTPtr makeLiteral(Field value)
{
    return make_intrusive<ASTLiteral>(std::move(value));
}

std::string_view stringView(const rapidjson::Value & value)
{
    return {value.GetString(), value.GetStringLength()};
}

/// Names the field an Extended JSON wrapper belongs to in an error message, when the caller knows
/// it: the value of a filter or of an update operator is not attached to a field of its own.
std::string describeMongoField(std::string_view field_name)
{
    if (field_name.empty())
        return {};
    return fmt::format(" of the field '{}'", field_name);
}

/// A whole number narrowed to the width the wrapper names. A value that does not fit is an error
/// rather than a different number: `{"$numberInt": 2147483648}` names no `Int32`, and wrapping it
/// around would make an insert, a filter or an update act on a value the client never sent.
template <typename T>
T narrowExtendedJSONNumber(Int64 number, std::string_view wrapper)
{
    if (number < static_cast<Int64>(std::numeric_limits<T>::min()) || number > static_cast<Int64>(std::numeric_limits<T>::max()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value {} of '{}' is out of range", number, wrapper);
    return static_cast<T>(number);
}

/// The value of an Extended JSON number wrapper is a string in the canonical form and a number
/// in the relaxed one; both are accepted.
template <typename T>
T extendedJSONNumber(const rapidjson::Value & value, std::string_view wrapper)
{
    if (value.IsString())
    {
        auto text = stringView(value);
        ReadBufferFromMemory buffer(text.data(), text.size());
        if constexpr (std::is_floating_point_v<T>)
        {
            T result{};
            if (!tryReadText(result, buffer) || !buffer.eof())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of '{}' is not a number: '{}'", wrapper, text);
            return result;
        }
        else
        {
            /// The text is read as the widest integer and narrowed afterwards, so that a value
            /// outside the range of the wrapper is reported rather than truncated.
            Int64 number = 0;
            if (!tryReadText(number, buffer) || !buffer.eof())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of '{}' is not a number: '{}'", wrapper, text);
            return narrowExtendedJSONNumber<T>(number, wrapper);
        }
    }
    if constexpr (std::is_floating_point_v<T>)
    {
        if (value.IsNumber())
            return static_cast<T>(value.GetDouble());
    }
    else
    {
        if (value.IsInt64())
            return narrowExtendedJSONNumber<T>(value.GetInt64(), wrapper);
        /// A number too large for a signed 64-bit integer is out of the range of every integer
        /// wrapper there is.
        if (value.IsUint64())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value {} of '{}' is out of range", value.GetUint64(), wrapper);
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of '{}' must be a number or a string", wrapper);
}

bool isExtendedModeWhitespace(char c)
{
    return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v';
}

/** The pattern of Mongo's extended mode (the `x` option) as an ordinary one: whitespace is
  * dropped and `#` starts a comment that runs to the end of the line, unless they are escaped or
  * inside a character class. RE2 does not implement this mode, so it is applied to the text.
  */
std::string removeExtendedModeWhitespace(std::string_view pattern)
{
    std::string result;
    result.reserve(pattern.size());
    bool in_class = false;
    for (size_t pos = 0; pos < pattern.size(); ++pos)
    {
        const char c = pattern[pos];
        if (c == '\\' && pos + 1 < pattern.size())
        {
            ++pos;
            const char escaped = pattern[pos];
            if (escaped == 'Q')
            {
                /// `\Q...\E` quotes its text literally, whitespace included.
                const size_t end = pattern.find("\\E", pos + 1);
                const size_t stop = end == std::string_view::npos ? pattern.size() : end + 2;
                result.append(pattern.substr(pos - 1, stop - (pos - 1)));
                pos = stop - 1;
            }
            else if (isExtendedModeWhitespace(escaped))
            {
                /// An escaped whitespace is the character itself, which RE2 reads unescaped.
                result.push_back(escaped);
            }
            else
            {
                result.push_back(c);
                result.push_back(escaped);
            }
            continue;
        }

        if (in_class)
        {
            if (c == '[' && pos + 1 < pattern.size() && pattern[pos + 1] == ':')
            {
                /// A named class such as `[:alpha:]` ends with a `]` of its own.
                const size_t end = pattern.find(":]", pos + 2);
                if (end != std::string_view::npos)
                {
                    result.append(pattern.substr(pos, end + 2 - pos));
                    pos = end + 1;
                    continue;
                }
            }
            if (c == ']')
                in_class = false;
            result.push_back(c);
            continue;
        }

        if (c == '[')
        {
            in_class = true;
            result.push_back(c);
            /// A `]` right after the opening bracket, or after its `^`, is a member of the class.
            if (pos + 1 < pattern.size() && pattern[pos + 1] == '^')
            {
                ++pos;
                result.push_back(pattern[pos]);
            }
            if (pos + 1 < pattern.size() && pattern[pos + 1] == ']')
            {
                ++pos;
                result.push_back(pattern[pos]);
            }
            continue;
        }

        if (isExtendedModeWhitespace(c))
            continue;

        if (c == '#')
        {
            while (pos + 1 < pattern.size() && pattern[pos + 1] != '\n')
                ++pos;
            continue;
        }

        result.push_back(c);
    }
    return result;
}

}

ASTPtr tryParseMongoConstant(const rapidjson::Value & value)
{
    if (value.IsNull())
        return makeLiteral(Field());
    if (value.IsBool())
        return makeLiteral(Field(value.GetBool()));
    if (value.IsInt())
        return makeLiteral(Field(value.GetInt()));
    if (value.IsInt64())
        return makeLiteral(Field(value.GetInt64()));
    if (value.IsUint64())
        return makeLiteral(Field(value.GetUint64()));
    if (value.IsNumber())
        return makeLiteral(Field(value.GetDouble()));
    if (value.IsString())
        return makeLiteral(Field(String(stringView(value))));

    if (!value.IsObject() || value.MemberCount() != 1)
        return nullptr;

    const auto & member = *value.MemberBegin();
    const std::string_view wrapper = stringView(member.name);

    if (wrapper == "$numberInt")
        return makeLiteral(Field(extendedJSONNumber<Int32>(member.value, wrapper)));
    if (wrapper == "$numberLong")
        return makeLiteral(Field(extendedJSONNumber<Int64>(member.value, wrapper)));
    if (wrapper == "$numberDouble")
        return makeLiteral(Field(extendedJSONNumber<Float64>(member.value, wrapper)));
    if (wrapper == "$numberDecimal")
    {
        if (!member.value.IsString())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of '$numberDecimal' must be a string");
        /// Mongo's `Decimal128` is a 34 digit decimal floating point number with an exponent of its
        /// own, so no single fixed point type holds all of them: the scale is derived from the
        /// value, and a value that fits no scale is rejected rather than silently rounded.
        std::string_view text = stringView(member.value);
        auto scale = decimalScaleOfNumberDecimal(text);
        if (!scale)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "The value '{}' of '$numberDecimal' cannot be represented exactly by a Decimal128", text);
        return makeASTFunction("CAST", makeLiteral(Field(String(text))), makeLiteral(Field(String(fmt::format("Decimal128({})", *scale)))));
    }
    if (wrapper == "$oid")
    {
        if (!member.value.IsString())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of '$oid' must be a string");
        return makeLiteral(Field(String(stringView(member.value))));
    }
    if (wrapper == "$date")
    {
        /// A Mongo date is an instant in UTC. The canonical Extended JSON spells it as the number
        /// of milliseconds since the epoch, and the relaxed one as an ISO 8601 string - the drivers
        /// send the first and a query written by hand usually the second.
        if (member.value.IsString())
            return makeASTFunction(
                "parseDateTime64BestEffort",
                makeLiteral(Field(String(stringView(member.value)))),
                makeLiteral(Field(UInt64(3))),
                makeLiteral(Field(String("UTC"))));
        /// The canonical form nests the milliseconds in a `$numberLong`. Only that exact shape is
        /// read: any other document - `{"$date": {}}` or `{"$date": {"oops": 1}}` - names no value
        /// to convert, and reading its first member regardless would accept a request that says
        /// something else.
        Int64 milliseconds = 0;
        if (member.value.IsObject())
        {
            if (member.value.MemberCount() != 1 || stringView(member.value.MemberBegin()->name) != "$numberLong")
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "The document form of '$date' must be a single '$numberLong' holding the number of milliseconds since the epoch");
            milliseconds = extendedJSONNumber<Int64>(member.value.MemberBegin()->value, "$date");
        }
        else
            milliseconds = extendedJSONNumber<Int64>(member.value, "$date");
        return makeASTFunction("fromUnixTimestamp64Milli", makeLiteral(Field(milliseconds)), makeLiteral(Field(String("UTC"))));
    }

    return nullptr;
}

namespace
{

/// The pattern and the options of a document holding the Extended JSON `$regularExpression`.
std::pair<std::string_view, std::string_view> parseMongoRegularExpressionParts(const rapidjson::Value & value)
{
    auto it = value.FindMember("$regularExpression");
    chassert(it != value.MemberEnd());
    if (!it->value.IsObject())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of '$regularExpression' must be a document");
    auto pattern_it = it->value.FindMember("pattern");
    if (pattern_it == it->value.MemberEnd() || !pattern_it->value.IsString())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "'$regularExpression' must have a string 'pattern'");
    std::string_view options;
    if (auto options_it = it->value.FindMember("options"); options_it != it->value.MemberEnd() && options_it->value.IsString())
        options = stringView(options_it->value);
    return {stringView(pattern_it->value), options};
}

}

std::optional<std::string> tryParseMongoRegularExpression(const rapidjson::Value & value)
{
    if (!value.IsObject())
        return std::nullopt;

    std::string_view pattern;
    std::string_view options;

    if (value.FindMember("$regularExpression") != value.MemberEnd())
    {
        std::tie(pattern, options) = parseMongoRegularExpressionParts(value);
    }
    else if (auto regex_it = value.FindMember("$regex"); regex_it != value.MemberEnd())
    {
        std::string_view sibling_options;
        if (auto options_it = value.FindMember("$options"); options_it != value.MemberEnd())
        {
            if (!options_it->value.IsString())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of '$options' must be a string");
            sibling_options = stringView(options_it->value);
        }

        if (regex_it->value.IsObject())
        {
            /** The driver may nest the Extended JSON form under `$regex`. A sibling `$options`
              * still applies to it, as Mongo applies it to a BSON regular expression that has no
              * options of its own; options given in both places are refused, as Mongo does,
              * rather than letting one of them silently win.
              */
            if (regex_it->value.FindMember("$regularExpression") == regex_it->value.MemberEnd())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The document value of '$regex' must be a '$regularExpression'");
            auto nested = parseMongoRegularExpressionParts(regex_it->value);
            pattern = nested.first;
            options = nested.second;
            if (!sibling_options.empty())
            {
                if (!options.empty())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The options of a regular expression are set both in '$regex' and in '$options'");
                options = sibling_options;
            }
        }
        else
        {
            if (!regex_it->value.IsString())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The value of '$regex' must be a string");
            pattern = stringView(regex_it->value);
            options = sibling_options;
        }
    }
    else
        return std::nullopt;

    return applyMongoRegularExpressionOptions(pattern, options);
}

std::string applyMongoRegularExpressionOptions(std::string_view pattern, std::string_view options)
{
    /** RE2 spells the Mongo options `i`, `m` and `s` as inline flags; `u` only says the pattern is
      * UTF-8, which RE2 already is. ClickHouse compiles a pattern with the dot matching a newline,
      * while Mongo's dot does not match one unless `s` is given, so its absence is spelled out as
      * `-s`. The flags precede the pattern, so an inline flag of the pattern itself still overrides
      * them. RE2 has no extended mode, so `x` is applied to the pattern here (see
      * `removeExtendedModeWhitespace`).
      */
    std::string flags;
    bool dot_matches_newline = false;
    bool extended = false;
    for (char option : options)
    {
        switch (option)
        {
            case 's': dot_matches_newline = true; [[fallthrough]];
            case 'i': [[fallthrough]];
            case 'm':
                if (!flags.contains(option))
                    flags.push_back(option);
                break;
            case 'x': extended = true; break;
            case 'u': break;
            default: throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported regular expression option '{}'", option);
        }
    }
    if (!dot_matches_newline)
        flags += "-s";

    return "(?" + flags + ")" + (extended ? removeExtendedModeWhitespace(pattern) : std::string(pattern));
}

bool isMongoExtendedJSONWrapper(const rapidjson::Value & value)
{
    if (!value.IsObject() || value.ObjectEmpty())
        return false;
    auto name = stringView(value.MemberBegin()->name);
    return !name.empty() && name.front() == '$';
}

std::pair<std::string, rapidjson::Value> convertMongoExtendedJSONWrapper(
    const rapidjson::Value & wrapper, std::string_view field_name, rapidjson::Document::AllocatorType & allocator)
{
    const auto & member = *wrapper.MemberBegin();
    auto name = stringView(member.name);

    /** Each wrapper converted below is a document of that one field, and the whole document is
      * replaced by the value it wraps. A document that has other fields next to it is not such a
      * wrapper, and converting it would silently drop those fields from an acknowledged write, so it
      * is refused instead.
      */
    static const UnorderedSetWithMemoryTracking<std::string_view> single_field_wrappers
        = {"$oid", "$numberInt", "$numberLong", "$numberDouble", "$numberDecimal", "$date"};
    if (single_field_wrappers.contains(name) && wrapper.MemberCount() != 1)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "A document whose first field is '{}'{} must have no other fields, got {} fields",
            name,
            describeMongoField(field_name),
            wrapper.MemberCount());

    if (name == "$oid" && member.value.IsString())
    {
        rapidjson::Value value;
        value.CopyFrom(member.value, allocator);
        return {"String", std::move(value)};
    }

    /// The numeric wrappers are read and range-checked the same way as a direct value, in
    /// `tryParseMongoConstant`: an embedded document must not accept a number its field would refuse.
    if (name == "$numberInt")
    {
        rapidjson::Value value;
        value.SetInt(extendedJSONNumber<Int32>(member.value, name));
        return {"Int32", std::move(value)};
    }

    if (name == "$numberLong")
    {
        rapidjson::Value value;
        value.SetInt64(extendedJSONNumber<Int64>(member.value, name));
        return {"Int64", std::move(value)};
    }

    if (name == "$numberDouble")
    {
        const Float64 number = extendedJSONNumber<Float64>(member.value, name);
        /// JSON has no spelling for a NaN or an infinity, so such a value cannot be a part of a
        /// stored document, and writing it would produce a document that cannot be parsed.
        if (!std::isfinite(number))
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "The non-finite value of '$numberDouble'{} is not supported inside a document",
                describeMongoField(field_name));
        rapidjson::Value value;
        value.SetDouble(number);
        return {"Float64", std::move(value)};
    }

    if (name == "$numberDecimal" && member.value.IsString())
    {
        /// The scale is derived from the value, the same way the filters do it for
        /// `$numberDecimal`: a fixed scale would silently round part of the value space of
        /// Mongo's `Decimal128`, which is a decimal floating point type.
        auto text = stringView(member.value);
        auto scale = decimalScaleOfNumberDecimal(text);
        if (!scale)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The value '{}' of '$numberDecimal'{} cannot be represented exactly by a Decimal128",
                text,
                describeMongoField(field_name));
        rapidjson::Value value;
        value.CopyFrom(member.value, allocator);
        return {fmt::format("Decimal128({})", *scale), std::move(value)};
    }

    if (name == "$date")
    {
        /// A Mongo date is an instant in UTC: the legacy Extended JSON spells it as the number of
        /// milliseconds since the epoch and the canonical one wraps that in `$numberLong`. It is
        /// written as ISO 8601 text with the `Z` designator, so that the instant it names does not
        /// depend on any setting, nor on the time zone of whichever context parses it: a value of a
        /// `JSON` column carries no declared type, so a text without the designator would be read
        /// as a local time - and the context that parses it is the session for an insert and the
        /// server for a mutation, which would make the two write different instants.
        std::optional<Int64> milliseconds;
        if (member.value.IsString())
        {
            rapidjson::Value value;
            value.CopyFrom(member.value, allocator);
            return {"DateTime64(3, 'UTC')", std::move(value)};
        }
        if (member.value.IsInt64())
            milliseconds = member.value.GetInt64();
        else if (
            member.value.IsObject() && member.value.MemberCount() == 1 && stringView(member.value.MemberBegin()->name) == "$numberLong"
            && member.value.MemberBegin()->value.IsString())
        {
            Int64 parsed = 0;
            auto text = stringView(member.value.MemberBegin()->value);
            ReadBufferFromMemory buffer(text.data(), text.size());
            if (tryReadText(parsed, buffer) && buffer.eof())
                milliseconds = parsed;
        }
        if (milliseconds)
        {
            WriteBufferFromOwnString formatted;
            writeDateTimeTextISO(DateTime64(*milliseconds), 3, formatted, DateLUT::instance("UTC"));
            rapidjson::Value value;
            value.SetString(formatted.str().c_str(), static_cast<rapidjson::SizeType>(formatted.str().size()), allocator);
            return {"DateTime64(3, 'UTC')", std::move(value)};
        }
    }

    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "The BSON type '{}'{} is not supported by an insert", name, describeMongoField(field_name));
}

namespace
{

/// Whether the first field of a document is a keyword of Extended JSON that names a BSON type, as
/// opposed to any other `$`-named field such as an operator.
bool isMongoExtendedJSONTypeWrapper(const rapidjson::Value & value)
{
    static const UnorderedSetWithMemoryTracking<std::string_view> type_keywords
        = {"$oid",
           "$symbol",
           "$numberInt",
           "$numberLong",
           "$numberDouble",
           "$numberDecimal",
           "$binary",
           "$uuid",
           "$code",
           "$scope",
           "$timestamp",
           "$regularExpression",
           "$regex",
           "$options",
           "$dbPointer",
           "$date",
           "$minKey",
           "$maxKey",
           "$undefined"};
    return isMongoExtendedJSONWrapper(value) && type_keywords.contains(stringView(value.MemberBegin()->name));
}

}

rapidjson::Value convertMongoExtendedJSONWrappersDeep(
    const rapidjson::Value & value,
    std::string_view field_name,
    rapidjson::Document::AllocatorType & allocator,
    bool keep_operator_documents)
{
    if (keep_operator_documents ? isMongoExtendedJSONTypeWrapper(value) : isMongoExtendedJSONWrapper(value))
        return convertMongoExtendedJSONWrapper(value, field_name, allocator).second;

    if (value.IsObject())
    {
        rapidjson::Value out(rapidjson::kObjectType);
        for (auto it = value.MemberBegin(); it != value.MemberEnd(); ++it)
        {
            rapidjson::Value key;
            key.CopyFrom(it->name, allocator);
            rapidjson::Value converted = convertMongoExtendedJSONWrappersDeep(it->value, field_name, allocator, keep_operator_documents);
            out.AddMember(key, converted, allocator);
        }
        return out;
    }

    if (value.IsArray())
    {
        rapidjson::Value out(rapidjson::kArrayType);
        for (const auto & element : value.GetArray())
        {
            rapidjson::Value converted = convertMongoExtendedJSONWrappersDeep(element, field_name, allocator, keep_operator_documents);
            out.PushBack(converted, allocator);
        }
        return out;
    }

    rapidjson::Value out;
    out.CopyFrom(value, allocator);
    return out;
}

ASTPtr makeMongoJSONValue(const rapidjson::Value & value, std::string_view field_name, bool keep_operator_documents)
{
    /// The wrappers are converted before the document is serialized, so that a `{"$date": ...}` of
    /// an embedded document becomes the same stored value the wire insert path writes rather than
    /// a `JSON` object with a `$`-named field.
    rapidjson::Document converted_document;
    auto converted = convertMongoExtendedJSONWrappersDeep(value, field_name, converted_document.GetAllocator(), keep_operator_documents);

    rapidjson::StringBuffer buffer;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
    converted.Accept(writer);

    return makeASTFunction("CAST", makeLiteral(Field(String(buffer.GetString(), buffer.GetSize()))), makeLiteral(Field(String("JSON"))));
}

}

}
